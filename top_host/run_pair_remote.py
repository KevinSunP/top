#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import sys
import time
from pathlib import Path


SCRIPT_PATH = Path(__file__).resolve()
TOP_HOST_ROOT = SCRIPT_PATH.parent
TOP_DPU_ROOT = TOP_HOST_ROOT.parent / "top_dpu"
TOP_HOST_SYNC = TOP_HOST_ROOT / ".sync" / "sync_push.py"
TOP_DPU_SYNC = TOP_DPU_ROOT / ".sync" / "sync_push.py"
TOP_HOST_TARGETS = TOP_HOST_ROOT / ".sync" / "targets.json"
TOP_DPU_TARGETS = TOP_DPU_ROOT / ".sync" / "targets.json"


class ScriptError(Exception):
    pass


def log(message: str) -> None:
    print(message, flush=True)


def run_local(cmd: list[str], cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    log("+ " + " ".join(shlex.quote(part) for part in cmd))
    return subprocess.run(
        cmd,
        cwd=cwd,
        text=True,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def run_remote(host: str, remote_cmd: str) -> subprocess.CompletedProcess[str]:
    cmd = ["ssh", host, f"bash -lc {shlex.quote(remote_cmd)}"]
    log("+ " + " ".join(shlex.quote(part) for part in cmd))
    return subprocess.run(
        cmd,
        text=True,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def load_target(path: Path, host_alias: str) -> dict:
    if not path.is_file():
        raise ScriptError(f"Missing sync target file: {path}")

    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)

    hosts = data.get("hosts")
    defaults = data.get("default", {})
    if not isinstance(hosts, dict) or host_alias not in hosts:
        raise ScriptError(f"Host alias {host_alias!r} not found in {path}")

    merged = dict(defaults)
    merged.update(hosts[host_alias])
    remote_dir = merged.get("remote_dir")
    if not isinstance(remote_dir, str) or not remote_dir:
        raise ScriptError(f"Host alias {host_alias!r} has no remote_dir in {path}")
    return merged


def repo_relative_path(repo_root: Path, raw_path: str) -> str:
    path = Path(raw_path)
    if path.is_absolute():
        resolved = path.resolve()
    else:
        resolved = (repo_root / path).resolve()

    try:
        return resolved.relative_to(repo_root.resolve()).as_posix()
    except ValueError as exc:
        raise ScriptError(f"Path {raw_path!r} is outside repo {repo_root}") from exc


def require_existing(repo_root: Path, raw_path: str) -> str:
    relative = repo_relative_path(repo_root, raw_path)
    full_path = repo_root / relative
    if not full_path.is_file():
        raise ScriptError(f"Missing file: {full_path}")
    return relative


def sync_repo(sync_script: Path, host_alias: str) -> None:
    if not sync_script.is_file():
        raise ScriptError(f"Missing sync script: {sync_script}")
    result = run_local([sys.executable, str(sync_script), host_alias])
    if result.stdout:
        print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, end="", file=sys.stderr)


def remote_make(host: str, remote_dir: str, clean_first: bool, make_cmd: str) -> None:
    if clean_first:
        remote_cmd = f"cd {shlex.quote(remote_dir)} && make clean && {make_cmd}"
    else:
        remote_cmd = f"cd {shlex.quote(remote_dir)} && {make_cmd}"
    result = run_remote(host, remote_cmd)
    if result.stdout:
        print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, end="", file=sys.stderr)


def remote_start_dpu(
    host: str,
    remote_dir: str,
    dpu_config_rel: str,
    eal_args: str,
    log_dir: str,
    use_sudo: bool,
) -> tuple[str, str]:
    timestamp = time.strftime("%Y%m%d_%H%M%S")
    stdout_path = f"{log_dir}/top_dpu_{timestamp}.log"
    prefix = "sudo " if use_sudo else ""
    remote_cmd = (
        f"cd {shlex.quote(remote_dir)} && "
        f"mkdir -p {shlex.quote(log_dir)} && "
        f"nohup {prefix}./build/top_dpu {eal_args} -- {shlex.quote(dpu_config_rel)} "
        f"> {shlex.quote(stdout_path)} 2>&1 < /dev/null & echo $!"
    )
    result = run_remote(host, remote_cmd)
    pid = result.stdout.strip().splitlines()[-1].strip()
    if not pid.isdigit():
        raise ScriptError(f"Failed to parse remote DPU pid from output: {result.stdout!r}")
    return pid, stdout_path


def remote_stop_dpu(host: str, pid: str, use_sudo: bool) -> None:
    prefix = "sudo " if use_sudo else ""
    remote_cmd = f"{prefix}kill -INT {shlex.quote(pid)} || true"
    result = run_remote(host, remote_cmd)
    if result.stdout:
        print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, end="", file=sys.stderr)


def remote_run_host(host: str, remote_dir: str, host_config_rel: str) -> int:
    remote_cmd = f"cd {shlex.quote(remote_dir)} && ./build/top_host {shlex.quote(host_config_rel)}"
    cmd = ["ssh", host, f"bash -lc {shlex.quote(remote_cmd)}"]
    log("+ " + " ".join(shlex.quote(part) for part in cmd))
    proc = subprocess.run(cmd, text=True)
    return proc.returncode


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Push top_host to gpu1 and top_dpu to dpu1 with .sync, compile both "
            "repos remotely, and optionally launch one local-mode host/DPU test pair."
        )
    )
    parser.add_argument(
        "--mode",
        choices=("local",),
        default="local",
        help="Run mode. Only one host plus one DPU local-mode testing is supported now.",
    )
    parser.add_argument(
        "--host-alias",
        default="gpu1",
        help="SSH host alias for top_host. Default: %(default)s",
    )
    parser.add_argument(
        "--dpu-alias",
        default="dpu1",
        help="SSH host alias for top_dpu. Default: %(default)s",
    )
    parser.add_argument(
        "--host-config",
        required=True,
        help="Host config path relative to top_host or absolute path.",
    )
    parser.add_argument(
        "--dpu-config",
        required=True,
        help="DPU config path relative to top_dpu or absolute path.",
    )
    parser.add_argument(
        "--skip-sync",
        action="store_true",
        help="Skip pushing the repos before compile/run.",
    )
    parser.add_argument(
        "--skip-clean",
        action="store_true",
        help="Do not run make clean before make on remote hosts.",
    )
    parser.add_argument(
        "--compile-only",
        action="store_true",
        help="Stop after remote compile.",
    )
    parser.add_argument(
        "--dpu-eal-args",
        default="-l 0-7 -n 4",
        help="DPDK EAL args passed to top_dpu. Default: %(default)s",
    )
    parser.add_argument(
        "--startup-delay-sec",
        type=float,
        default=2.0,
        help="Seconds to wait after launching top_dpu before starting top_host.",
    )
    parser.add_argument(
        "--dpu-log-dir",
        default="logs/pair_run",
        help="Remote directory under top_dpu repo for DPU stdout/stderr logs.",
    )
    parser.add_argument(
        "--no-sudo-dpu",
        action="store_true",
        help="Run top_dpu without sudo.",
    )
    parser.add_argument(
        "--leave-dpu-running",
        action="store_true",
        help="Do not stop the background DPU process after the host process exits.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    try:
        host_target = load_target(TOP_HOST_TARGETS, args.host_alias)
        dpu_target = load_target(TOP_DPU_TARGETS, args.dpu_alias)

        host_config_rel = require_existing(TOP_HOST_ROOT, args.host_config)
        dpu_config_rel = require_existing(TOP_DPU_ROOT, args.dpu_config)

        if not args.skip_sync:
            log("==> Sync top_host")
            sync_repo(TOP_HOST_SYNC, args.host_alias)
            log("==> Sync top_dpu")
            sync_repo(TOP_DPU_SYNC, args.dpu_alias)

        log("==> Compile top_host remotely")
        remote_make(
            args.host_alias,
            host_target["remote_dir"],
            not args.skip_clean,
            "make TOP_LOCAL_BUILD=0 TOP_HOST_WITH_DOCA=1",
        )
        log("==> Compile top_dpu remotely")
        remote_make(
            args.dpu_alias,
            dpu_target["remote_dir"],
            not args.skip_clean,
            "make",
        )

        if args.compile_only:
            log("Compile stage finished.")
            return 0

        use_sudo = not args.no_sudo_dpu
        log("==> Launch top_dpu remotely")
        dpu_pid, dpu_log = remote_start_dpu(
            args.dpu_alias,
            dpu_target["remote_dir"],
            dpu_config_rel,
            args.dpu_eal_args,
            args.dpu_log_dir,
            use_sudo,
        )
        log(f"DPU pid={dpu_pid} log={dpu_log}")

        try:
            time.sleep(args.startup_delay_sec)
            log("==> Launch top_host remotely")
            host_rc = remote_run_host(
                args.host_alias,
                host_target["remote_dir"],
                host_config_rel,
            )
        finally:
            if not args.leave_dpu_running:
                log("==> Stop top_dpu")
                remote_stop_dpu(args.dpu_alias, dpu_pid, use_sudo)

        return host_rc
    except subprocess.CalledProcessError as exc:
        if exc.stdout:
            print(exc.stdout, end="")
        if exc.stderr:
            print(exc.stderr, end="", file=sys.stderr)
        print(f"Command failed with exit code {exc.returncode}", file=sys.stderr)
        return exc.returncode
    except ScriptError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
