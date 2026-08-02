#!/usr/bin/env python3

from __future__ import annotations

import argparse
import math
import os
import re
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
TOP_DPU_ROOT = SCRIPT_DIR.parent
SYNC_SCRIPT = TOP_DPU_ROOT / ".sync" / "sync_push.py"
REMOTE_ROOT = "/home/ubuntu/top_dpu"
REMOTE_RNET_DIR = f"{REMOTE_ROOT}/rnet"
META_SIZE = 48
SIZE_LIST = [64 << 10, 128 << 10, 256 << 10, 512 << 10, 1 << 20, 2 << 20]
BYTES_PER_100GBPS_10S = 125_000_000_000


class ScriptError(RuntimeError):
    pass


@dataclass
class PeerInfo:
    host: str
    ip: str
    dev_name: str
    gid_index: int
    port_num: int


@dataclass
class RunResult:
    host: str
    elapsed_sec: float
    total_goodput_mbps: float
    retries: int
    no_buf: int
    queue_full: int
    output_path: Path


@dataclass
class RemoteRun:
    host: str
    pid: int
    remote_log: str
    local_log: Path


def run_local(cmd: list[str], cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=cwd,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )


def run_ssh(host: str, remote_cmd: str, timeout: int | None = None) -> subprocess.CompletedProcess[str]:
    cmd = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, remote_cmd]
    last_exc: Exception | None = None
    for attempt in range(3):
        try:
            return subprocess.run(
                cmd,
                text=True,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=timeout,
            )
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            last_exc = exc
            if attempt < 2:
                time.sleep(1 + attempt)
    raise last_exc  # type: ignore[misc]


def discover_peer(host: str) -> PeerInfo:
    result = run_ssh(host, "show_gids")
    best: PeerInfo | None = None

    for line in result.stdout.splitlines():
        line = line.strip()
        if not line or line.startswith("DEV") or line.startswith("---") or "n_gids_found=" in line:
            continue
        parts = line.split()
        if len(parts) < 6:
            continue
        dev_name = parts[0]
        port_num = int(parts[1])
        gid_index = int(parts[2])
        ipv4 = parts[4] if re.match(r"\d+\.\d+\.\d+\.\d+", parts[4]) else ""
        if not ipv4:
            continue
        best = PeerInfo(
            host=host,
            ip=ipv4,
            dev_name=dev_name,
            gid_index=gid_index,
            port_num=port_num,
        )
        break

    if not best:
        raise ScriptError(f"could not find an IPv4 RoCE GID on {host}\n{result.stdout}")
    return best


def sync_and_build(hosts: list[str], do_sync: bool, do_build: bool) -> None:
    if do_sync:
        cmd = [sys.executable, str(SYNC_SCRIPT), *hosts]
        print("+", " ".join(shlex.quote(part) for part in cmd), flush=True)
        run_local(cmd, cwd=TOP_DPU_ROOT)
    if do_build:
        for host in hosts:
            cmd = f"cd {shlex.quote(REMOTE_RNET_DIR)} && make clean && make"
            print(f"+ ssh {host} {cmd}", flush=True)
            result = run_ssh(host, cmd)
            if result.stdout:
                print(result.stdout, end="")


def compute_k(bytes_target: int, mappers: int, reducers: int, msg_size: int) -> int:
    return math.ceil(bytes_target / (mappers * reducers * msg_size))


def steady_send_pool_blocks(msg_size: int) -> int:
    target_bytes = 256 << 20
    blocks = max(128, target_bytes // msg_size)
    return min(4096, blocks)


def launch_remote(
    peer: PeerInfo,
    peer_ip: str,
    oob_port: int,
    mappers: int,
    reducers: int,
    k_blocks: int,
    block_size: int,
    env: dict[str, str],
    log_path: Path,
) -> RemoteRun:
    env_prefix = " ".join(
        f"{key}={shlex.quote(value)}" for key, value in sorted(env.items())
    )
    ts = int(time.time())
    remote_log = f"/tmp/rnet_stress_{peer.host}_{oob_port}_{ts}.log"
    pid_file = f"/tmp/rnet_stress_{peer.host}_{oob_port}_{ts}.pid"

    # Use ssh -f to fork SSH to background client-side, so we don't block
    # waiting for the remote shell to exit (it would wait for the test process).
    # The test process PID is written to a file for later retrieval.
    remote_cmd = (
        f"cd {shlex.quote(REMOTE_RNET_DIR)} && "
        f"nohup env {env_prefix} ./build/rnet_mr_test "
        f"{shlex.quote(peer.ip)} {oob_port} {shlex.quote(peer_ip)} {oob_port} "
        f"{shlex.quote(peer.dev_name)} {mappers} {reducers} {k_blocks} {block_size} {peer.port_num} "
        f"> {shlex.quote(remote_log)} 2>&1 < /dev/null "
        f"& echo $! > {shlex.quote(pid_file)}"
    )
    ssh_cmd = ["ssh", "-f", "-o", "BatchMode=yes", peer.host, remote_cmd]
    subprocess.run(ssh_cmd, stdin=subprocess.DEVNULL, check=True, timeout=30)

    # Wait briefly for PID file to appear, then read it
    pid_text = ""
    for _ in range(10):
        time.sleep(0.5)
        try:
            result = run_ssh(peer.host, f"cat {shlex.quote(pid_file)}")
            pid_text = result.stdout.strip().splitlines()[-1].strip() if result.stdout else ""
            if pid_text.isdigit():
                break
        except subprocess.CalledProcessError:
            continue

    if not pid_text.isdigit():
        raise ScriptError(f"could not parse remote pid for {peer.host} (pid_file={pid_file})")
    return RemoteRun(
        host=peer.host,
        pid=int(pid_text),
        remote_log=remote_log,
        local_log=log_path,
    )


def wait_remote(run: RemoteRun) -> str:
    while True:
        try:
            probe = run_ssh(
                run.host,
                f"if kill -0 {run.pid} 2>/dev/null; then echo RUNNING; else echo DONE; fi",
            )
        except subprocess.CalledProcessError:
            time.sleep(2)
            continue
        state = probe.stdout.strip().splitlines()[-1].strip() if probe.stdout else ""
        if state == "DONE":
            break
        time.sleep(2)

    output = run_ssh(run.host, f"cat {shlex.quote(run.remote_log)}").stdout
    run.local_log.write_text(output, encoding="utf-8")
    return output


def parse_result(host: str, output: str, output_path: Path) -> RunResult:
    if "TEST FAILED" in output:
        raise ScriptError(f"{host} reported TEST FAILED\n{output}")

    elapsed_match = re.search(r"elapsed\s+:\s+([0-9.]+)\s+s", output)
    goodput_match = re.search(r"total_goodput\s+:\s+([0-9.]+)\s+Mbps", output)
    backpressure_match = re.search(
        r"backpressure\s+:\s+retries=(\d+)\s+no_buf=(\d+)\s+queue_full=(\d+)",
        output,
    )
    blocks_match = re.search(r"Blocks expected:\s+(\d+)\s+received:\s+(\d+)", output)

    if not elapsed_match or not goodput_match or not backpressure_match or not blocks_match:
        raise ScriptError(f"could not parse test output for {host}\n{output}")
    if blocks_match.group(1) != blocks_match.group(2):
        raise ScriptError(f"block mismatch on {host}\n{output}")

    return RunResult(
        host=host,
        elapsed_sec=float(elapsed_match.group(1)),
        total_goodput_mbps=float(goodput_match.group(1)),
        retries=int(backpressure_match.group(1)),
        no_buf=int(backpressure_match.group(2)),
        queue_full=int(backpressure_match.group(3)),
        output_path=output_path,
    )


def run_pair(
    peer_a: PeerInfo,
    peer_b: PeerInfo,
    oob_port: int,
    mappers: int,
    reducers: int,
    k_blocks: int,
    block_size: int,
    env_a: dict[str, str],
    env_b: dict[str, str],
    log_dir: Path,
    delay_second_sec: int = 0,
) -> tuple[RunResult, RunResult]:
    log_dir.mkdir(parents=True, exist_ok=True)
    log_a = log_dir / f"{peer_a.host}.log"
    log_b = log_dir / f"{peer_b.host}.log"

    run_a = launch_remote(peer_a, peer_b.ip, oob_port, mappers, reducers,
                          k_blocks, block_size, env_a, log_a)
    if delay_second_sec > 0:
        time.sleep(delay_second_sec)
    run_b = launch_remote(peer_b, peer_a.ip, oob_port, mappers, reducers,
                          k_blocks, block_size, env_b, log_b)

    out_a = wait_remote(run_a)
    out_b = wait_remote(run_b)

    return (
        parse_result(peer_a.host, out_a, log_a),
        parse_result(peer_b.host, out_b, log_b),
    )


def print_summary(title: str, msg_size: int, k_blocks: int, results: tuple[RunResult, RunResult]) -> None:
    print(f"\n== {title} ==")
    print(f"message_size={msg_size} bytes k={k_blocks}")
    for result in results:
        print(
            f"{result.host}: elapsed={result.elapsed_sec:.3f}s "
            f"goodput={result.total_goodput_mbps:.2f}Mbps "
            f"retries={result.retries} no_buf={result.no_buf} "
            f"queue_full={result.queue_full} log={result.output_path}"
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stress-test RNET remotely on dpu1 and dpu2.")
    parser.add_argument("--host-a", default="dpu1")
    parser.add_argument("--host-b", default="dpu2")
    parser.add_argument("--mode", choices=("all", "steady", "delay"), default="all")
    parser.add_argument("--mappers", type=int, default=8)
    parser.add_argument("--reducers", type=int, default=8)
    parser.add_argument("--sizes", default="all",
                        help="Comma-separated message sizes in bytes, or 'all'.")
    parser.add_argument("--bytes-target", type=int, default=BYTES_PER_100GBPS_10S)
    parser.add_argument("--base-port", type=int, default=18000)
    parser.add_argument("--delay-port", type=int, default=18100)
    parser.add_argument("--delay-second-sec", type=int, default=30)
    parser.add_argument("--delay-msg-size", type=int, default=64 << 10)
    parser.add_argument("--delay-k", type=int, default=4096)
    parser.add_argument("--skip-sync", action="store_true")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--output-dir", default=str(SCRIPT_DIR / "stress_logs"))
    return parser.parse_args()


def selected_sizes(raw: str) -> list[int]:
    if raw == "all":
        return list(SIZE_LIST)
    sizes: list[int] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        sizes.append(int(item, 0))
    if not sizes:
        raise ScriptError("no message sizes selected")
    return sizes


def main() -> int:
    args = parse_args()
    log_root = Path(args.output_dir).resolve()
    log_root.mkdir(parents=True, exist_ok=True)
    sizes = selected_sizes(args.sizes)

    sync_and_build([args.host_a, args.host_b], not args.skip_sync, not args.skip_build)

    peer_a = discover_peer(args.host_a)
    peer_b = discover_peer(args.host_b)

    if peer_a.dev_name != peer_b.dev_name:
        raise ScriptError(
            f"device mismatch: {peer_a.host} uses {peer_a.dev_name}, {peer_b.host} uses {peer_b.dev_name}"
        )

    print(
        f"discovered {peer_a.host}: ip={peer_a.ip} dev={peer_a.dev_name} "
        f"gid_index={peer_a.gid_index} port={peer_a.port_num}"
    )
    print(
        f"discovered {peer_b.host}: ip={peer_b.ip} dev={peer_b.dev_name} "
        f"gid_index={peer_b.gid_index} port={peer_b.port_num}"
    )

    base_env_a = {
        "RNET_GID_INDEX": str(peer_a.gid_index),
        "RNET_STARTUP_DELAY_SEC": "0",
        "RNET_SKIP_PAYLOAD_VERIFY": "1",
        "RNET_SEND_QUEUE_DEPTH": "256",
        "RNET_RECV_QUEUE_DEPTH": "256",
        "RNET_RECV_SLOTS": "256",
        "RNET_INITIAL_CREDITS": "256",
    }
    base_env_b = {
        "RNET_GID_INDEX": str(peer_b.gid_index),
        "RNET_STARTUP_DELAY_SEC": "0",
        "RNET_SKIP_PAYLOAD_VERIFY": "1",
        "RNET_SEND_QUEUE_DEPTH": "256",
        "RNET_RECV_QUEUE_DEPTH": "256",
        "RNET_RECV_SLOTS": "256",
        "RNET_INITIAL_CREDITS": "256",
    }

    if args.mode in ("all", "steady"):
        for index, msg_size in enumerate(sizes):
            fixed_payload = msg_size - META_SIZE
            k_blocks = compute_k(args.bytes_target, args.mappers, args.reducers, msg_size)
            env_a = dict(base_env_a)
            env_b = dict(base_env_b)
            send_pool_blocks = steady_send_pool_blocks(msg_size)
            env_a["RNET_FIXED_PAYLOAD_BYTES"] = str(fixed_payload)
            env_b["RNET_FIXED_PAYLOAD_BYTES"] = str(fixed_payload)
            env_a["RNET_SEND_POOL_BLOCKS"] = str(send_pool_blocks)
            env_b["RNET_SEND_POOL_BLOCKS"] = str(send_pool_blocks)
            env_a["RNET_MAX_PENDING_PER_PEER"] = str(send_pool_blocks)
            env_b["RNET_MAX_PENDING_PER_PEER"] = str(send_pool_blocks)

            results = run_pair(
                peer_a,
                peer_b,
                args.base_port + index,
                args.mappers,
                args.reducers,
                k_blocks,
                msg_size,
                env_a,
                env_b,
                log_root / f"steady_{msg_size}",
            )
            print_summary("Steady-State", msg_size, k_blocks, results)

    delay_env_a = dict(base_env_a)
    delay_env_b = dict(base_env_b)
    delay_env_a.update({
        "RNET_FIXED_PAYLOAD_BYTES": str(args.delay_msg_size - META_SIZE),
        "RNET_STARTUP_DELAY_SEC": "0",
        "RNET_SKIP_PAYLOAD_VERIFY": "1",
        "RNET_SEND_POOL_BLOCKS": "32",
        "RNET_MAX_PENDING_PER_PEER": "8192",
    })
    delay_env_b.update({
        "RNET_FIXED_PAYLOAD_BYTES": str(args.delay_msg_size - META_SIZE),
        "RNET_STARTUP_DELAY_SEC": "0",
        "RNET_SKIP_PAYLOAD_VERIFY": "1",
        "RNET_SEND_POOL_BLOCKS": "32",
        "RNET_MAX_PENDING_PER_PEER": "8192",
    })

    if args.mode in ("all", "delay"):
        delayed_results = run_pair(
            peer_a,
            peer_b,
            args.delay_port,
            args.mappers,
            args.reducers,
            args.delay_k,
            args.delay_msg_size,
            delay_env_a,
            delay_env_b,
            log_root / f"delay_{args.delay_msg_size}",
            delay_second_sec=args.delay_second_sec,
        )
        print_summary("Delayed Start", args.delay_msg_size, args.delay_k, delayed_results)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except ScriptError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
