import os
from pathlib import Path
import select
import shlex
import subprocess
import sys
import tempfile
import threading
import time


def worker(command):
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL)
    try:
        while process.poll() is None:
            if select.select([sys.stdin], [], [], 0.25)[0]:
                break
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
        status = process.wait()
        print("TOP DPU stopped", flush=True)
    return status


def ssh(node, *command):
    return ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", "--", node,
            shlex.join([str(arg) for arg in command])]


class Dpu:
    def __init__(self, node, command):
        self.node = node
        self.listening = threading.Event()
        self.ready = threading.Event()
        self.stopped = threading.Event()
        self.process = subprocess.Popen(ssh(node, *command), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True, errors="replace")
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        for line in self.process.stdout:
            print(f"[{self.node}] {line}", end="", flush=True)
            if "Waiting for client to establish connection" in line:
                self.listening.set()
            if "Workers released; entering scheduler loop" in line:
                self.ready.set()
            if line.rstrip() == "TOP DPU stopped":
                self.stopped.set()


def supervise(submit):
    hosts = os.environ["TOP_HOSTS"].split(",")
    executors = os.environ.get("TOP_HOST_SSH", ",".join(hosts)).split(",")
    dpus = os.environ["TOP_DPU_SSH"].split(",")
    if len(hosts) != len(dpus) or len(hosts) != len(executors) or 32 % len(hosts):
        raise ValueError("Each executor host needs one DPU and an equal share of the 32 partitions")
    root = Path(os.environ.get("TOP_DPU_ROOT", Path(__file__).resolve().parents[1]))
    command = [*shlex.split(os.environ.get("TOP_DPU_PREFIX", "")), "python3", "-u", root / "spark/session.py",
               "worker", root / "build/top_dpu", *shlex.split(os.environ.get("TOP_DPU_EAL", "")),
               "--", os.environ["TOP_DPU_CONFIG"]]
    profile = os.environ["TOP_CONFIG"]
    deadline = time.monotonic() + float(os.environ.get("TOP_TIMEOUT", "3600"))
    control = Path(tempfile.mkdtemp(prefix="top-shuffle-"))
    print(f"TOP control directory: {control}", flush=True)
    workers = []
    job = None

    def check():
        for dpu in workers:
            if dpu.process.poll() is not None:
                raise RuntimeError(f"DPU on {dpu.node} exited before the shuffle finished")
        if time.monotonic() >= deadline:
            raise TimeoutError("TOP shuffle timed out")
        time.sleep(0.1)

    try:
        for node in executors:
            subprocess.run(ssh(node, "mkdir", "-p", control), check=True)
        for node in dpus:
            workers.append(Dpu(node, command))
        while not all(d.listening.is_set() for d in workers):
            check()
        options = ["--conf", f"spark.top.hosts={','.join(hosts)}", "--conf", f"spark.top.config={profile}",
                   "--conf", f"spark.top.control={control}", "--executor-cores", str(32 // len(hosts)),
                   "--total-executor-cores", "32", "--deploy-mode", "client"]
        job = subprocess.Popen([submit[0], *options, *submit[1:]])
        started = False
        while job.poll() is None and not (control / "finished").exists():
            if not started and all(d.ready.is_set() for d in workers) and (control / "initialized").exists():
                (control / "start").touch()
                started = True
            check()
    finally:
        for dpu in workers:
            dpu.process.stdin.close()
        try:
            for dpu in workers:
                dpu.process.wait(timeout=60)
                dpu.reader.join()
                if not dpu.stopped.is_set():
                    raise RuntimeError(f"DPU shutdown on {dpu.node} could not be confirmed")
            if job is not None:
                for node in executors:
                    subprocess.run(ssh(node, "touch", control / "dpu-stopped"), check=True)
                (control / "dpu-stopped").touch()
        finally:
            if job is not None:
                try:
                    job.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    job.terminate()
                    try:
                        job.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        job.kill()
                        job.wait()
    return job.returncode


if __name__ == "__main__":
    if sys.argv[1] == "worker":
        sys.exit(worker(sys.argv[2:]))
    sys.exit(supervise(sys.argv[1:]))
