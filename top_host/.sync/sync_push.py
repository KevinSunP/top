#!/usr/bin/env python3

from __future__ import annotations

import argparse
import hashlib
import json
import os
import select
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, List, Sequence


SCRIPT_PATH = Path(__file__).resolve()
SYNC_DIR_NAME = ".sync"

if SCRIPT_PATH.parent.name == SYNC_DIR_NAME:
    CONTROL_DIR = SCRIPT_PATH.parent
    PROJECT_DIR = CONTROL_DIR.parent
else:
    PROJECT_DIR = SCRIPT_PATH.parent
    CONTROL_DIR = PROJECT_DIR / SYNC_DIR_NAME

CONFIG_PATH = CONTROL_DIR / "targets.json"
OVERLAYS_DIR = CONTROL_DIR / "overlays"
SCRIPT_RELATIVE_PATH = SCRIPT_PATH.relative_to(PROJECT_DIR).as_posix()


class SyncError(Exception):
    pass


@dataclass
class SyncPlan:
    targets: List[tuple[str, dict]]
    base_files: List[str]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "One-way sync the project controlled by this script to one or more "
            "SSH hosts defined in ~/.ssh/config."
        )
    )
    parser.add_argument(
        "hosts",
        nargs="*",
        help="SSH Host aliases to sync. Defaults to all hosts defined in .sync/targets.json.",
    )
    parser.add_argument(
        "--config",
        default=str(CONFIG_PATH),
        help="Path to the JSON config file. Default: %(default)s",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show rsync actions without modifying the remote host.",
    )
    parser.add_argument(
        "--list-hosts",
        action="store_true",
        help="Print configured host names and exit.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print commands before executing them.",
    )
    parser.add_argument(
        "--watch",
        action="store_true",
        help="Keep watching local files and sync again whenever they change.",
    )
    parser.add_argument(
        "--watch-interval",
        type=float,
        default=1.0,
        help="Polling interval in seconds for --watch mode. Default: %(default)s",
    )
    parser.add_argument(
        "--watch-backend",
        choices=("auto", "fswatch", "poll"),
        default="auto",
        help="Watch backend to use. Default: %(default)s",
    )
    parser.add_argument(
        "--reset-remote",
        action="store_true",
        help="Delete all contents of each target remote_dir before syncing.",
    )
    return parser.parse_args()


def load_config(path: Path) -> dict:
    if not path.is_file():
        raise SyncError(f"Config file not found: {path}")

    try:
        with path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except json.JSONDecodeError as exc:
        raise SyncError(f"Invalid JSON in {path}: {exc}") from exc

    if not isinstance(data, dict):
        raise SyncError(f"Top-level config in {path} must be a JSON object.")

    hosts = data.get("hosts")
    if not isinstance(hosts, dict):
        raise SyncError(f"{path} must contain a 'hosts' object.")

    defaults = data.get("default", {})
    if defaults is None:
        defaults = {}
    if not isinstance(defaults, dict):
        raise SyncError(f"'default' in {path} must be a JSON object if present.")

    return {"default": defaults, "hosts": hosts}


def resolve_targets(config: dict, requested_hosts: Sequence[str]) -> List[tuple[str, dict]]:
    all_hosts = config["hosts"]
    selected = list(requested_hosts) if requested_hosts else list(all_hosts.keys())

    if not selected:
        raise SyncError("No hosts configured. Add entries to .sync/targets.json.")

    targets = []
    for host in selected:
        if host not in all_hosts:
            raise SyncError(f"Host '{host}' is not defined in the config.")

        entry = all_hosts[host]
        if not isinstance(entry, dict):
            raise SyncError(f"Config for host '{host}' must be a JSON object.")

        merged = dict(config["default"])
        merged.update(entry)
        remote_dir = merged.get("remote_dir")
        if not isinstance(remote_dir, str) or not remote_dir.strip():
            raise SyncError(f"Host '{host}' is missing a non-empty 'remote_dir'.")

        overlays = merged.get("overlays")
        if overlays is None:
            overlays = [host]
        if not isinstance(overlays, list) or not all(isinstance(item, str) and item for item in overlays):
            raise SyncError(f"Host '{host}' must define 'overlays' as an array of strings if present.")

        merged["remote_dir"] = remote_dir
        merged["overlays"] = overlays
        targets.append((host, merged))

    return targets


def run_command(cmd: Sequence[str], *, cwd: Path | None = None, verbose: bool = False) -> subprocess.CompletedProcess:
    if verbose:
        print("+", " ".join(shlex.quote(part) for part in cmd), file=sys.stderr)
    return subprocess.run(cmd, cwd=cwd, check=True, text=False, capture_output=True)


def log(message: str, *, error: bool = False) -> None:
    stream = sys.stderr if error else sys.stdout
    print(message, file=stream, flush=True)


def timestamp() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def detect_watch_backend() -> str:
    if shutil.which("fswatch"):
        return "fswatch"
    return "poll"


def resolve_watch_backend(requested_backend: str) -> str:
    if requested_backend == "auto":
        return detect_watch_backend()
    if requested_backend == "fswatch" and not shutil.which("fswatch"):
        raise SyncError("fswatch was requested but is not installed on this machine.")
    return requested_backend


def detect_git_root() -> Path | None:
    try:
        result = run_command(
            ["git", "-C", str(PROJECT_DIR), "rev-parse", "--show-toplevel"],
            verbose=False,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None

    git_root = Path(result.stdout.decode("utf-8").strip()).resolve()
    try:
        PROJECT_DIR.relative_to(git_root)
    except ValueError:
        return None
    return git_root


def project_relative(path: Path) -> str:
    return path.relative_to(PROJECT_DIR).as_posix()


def should_skip_relative_path(relative_path: str) -> bool:
    if relative_path == SCRIPT_RELATIVE_PATH:
        return True
    if relative_path == SYNC_DIR_NAME:
        return True
    return relative_path.startswith(f"{SYNC_DIR_NAME}/")


def ensure_supported_path(relative_path: str) -> None:
    if "\n" in relative_path or "\r" in relative_path:
        raise SyncError(
            f"Unsupported path containing a newline: {relative_path!r}. "
            "Rename the file before syncing."
        )


def collect_git_files(git_root: Path) -> List[str]:
    prefix = PROJECT_DIR.relative_to(git_root)
    git_args = ["git", "-C", str(git_root), "ls-files", "--cached", "--others", "--exclude-standard", "-z"]
    if str(prefix) != ".":
        git_args.extend(["--", prefix.as_posix()])

    result = run_command(git_args)
    items = [entry.decode("utf-8") for entry in result.stdout.split(b"\0") if entry]

    files: List[str] = []
    for item in items:
        path_from_git_root = Path(item)
        if prefix.parts:
            try:
                relative_path = path_from_git_root.relative_to(prefix).as_posix()
            except ValueError:
                continue
        else:
            relative_path = path_from_git_root.as_posix()

        if not relative_path or should_skip_relative_path(relative_path):
            continue
        ensure_supported_path(relative_path)

        full_path = PROJECT_DIR / relative_path
        if not os.path.lexists(full_path):
            continue
        if not (full_path.is_file() or full_path.is_symlink()):
            continue

        files.append(relative_path)

    return sorted(set(files))


def collect_plain_files() -> List[str]:
    files: List[str] = []
    for root, dirnames, filenames in os.walk(PROJECT_DIR):
        root_path = Path(root)
        relative_root = "." if root_path == PROJECT_DIR else project_relative(root_path)

        filtered_dirs = []
        for dirname in dirnames:
            child_relative = dirname if relative_root == "." else f"{relative_root}/{dirname}"
            if not should_skip_relative_path(child_relative):
                filtered_dirs.append(dirname)
        dirnames[:] = filtered_dirs

        for filename in filenames:
            relative_path = filename if relative_root == "." else f"{relative_root}/{filename}"
            if should_skip_relative_path(relative_path):
                continue
            ensure_supported_path(relative_path)
            files.append(relative_path)

    return sorted(set(files))


def collect_base_files() -> List[str]:
    git_root = detect_git_root()
    if git_root is not None:
        return collect_git_files(git_root)
    return collect_plain_files()


def collect_overlay_watch_files() -> List[str]:
    if not OVERLAYS_DIR.is_dir():
        return []

    files: List[str] = []
    for root, _, filenames in os.walk(OVERLAYS_DIR):
        root_path = Path(root)
        relative_root = root_path.relative_to(OVERLAYS_DIR).as_posix()

        for filename in filenames:
            relative_path = filename if relative_root == "." else f"{relative_root}/{filename}"
            if "/" not in relative_path:
                continue
            files.append(relative_path)

    return sorted(set(files))


def update_watch_digest(hasher: "hashlib._Hash", path: Path, label: str) -> None:
    hasher.update(label.encode("utf-8", errors="surrogateescape"))
    hasher.update(b"\0")

    try:
        stat_result = path.lstat()
    except FileNotFoundError:
        hasher.update(b"missing\0")
        return

    for value in (stat_result.st_mode, stat_result.st_size, stat_result.st_mtime_ns):
        hasher.update(str(value).encode("ascii"))
        hasher.update(b"\0")

    if path.is_symlink():
        hasher.update(os.readlink(path).encode("utf-8", errors="surrogateescape"))
        hasher.update(b"\0")


def collect_watch_signature(config_path: Path) -> str:
    base_files = collect_base_files()
    overlay_files = collect_overlay_watch_files()

    hasher = hashlib.sha256()
    update_watch_digest(hasher, config_path, "config")

    for relative_path in base_files:
        update_watch_digest(hasher, PROJECT_DIR / relative_path, f"base:{relative_path}")

    for relative_path in overlay_files:
        update_watch_digest(hasher, OVERLAYS_DIR / relative_path, f"overlay:{relative_path}")

    return hasher.hexdigest()


def build_file_list_file(files: Iterable[str]) -> tempfile.NamedTemporaryFile:
    handle = tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False)
    try:
        for relative_path in files:
            handle.write(relative_path)
            handle.write("\n")
        handle.flush()
        return handle
    except Exception:
        handle.close()
        os.unlink(handle.name)
        raise


def base_rsync_command(file_list_path: str, host: str, remote_dir: str, dry_run: bool) -> List[str]:
    cmd = [
        "rsync",
        "-az",
        "--partial",
        "--files-from",
        file_list_path,
    ]
    if dry_run:
        cmd.append("--dry-run")
    cmd.extend([f"{PROJECT_DIR.as_posix()}/", f"{host}:{remote_dir.rstrip('/')}/"])
    return cmd


def overlay_rsync_command(overlay_dir: Path, host: str, remote_dir: str, dry_run: bool) -> List[str]:
    cmd = ["rsync", "-az", "--partial"]
    if dry_run:
        cmd.append("--dry-run")
    cmd.extend([f"{overlay_dir.as_posix()}/", f"{host}:{remote_dir.rstrip('/')}/"])
    return cmd


def ensure_remote_dir(host: str, remote_dir: str, verbose: bool) -> None:
    quoted_remote_dir = shlex.quote(remote_dir)
    run_command(["ssh", host, f"mkdir -p {quoted_remote_dir}"], verbose=verbose)


def validate_reset_remote_dir(remote_dir: str) -> None:
    normalized = remote_dir.rstrip("/") or "/"
    if normalized in {"/", ".", ".."}:
        raise SyncError(f"Refusing to reset unsafe remote_dir: {remote_dir!r}")
    if not remote_dir.startswith("/"):
        raise SyncError(
            f"Refusing to reset non-absolute remote_dir: {remote_dir!r}. "
            "Use an absolute path for --reset-remote."
        )


def reset_remote_dir(host: str, remote_dir: str, dry_run: bool, verbose: bool) -> None:
    validate_reset_remote_dir(remote_dir)
    if dry_run:
        log(f"--> dry-run reset {host}:{remote_dir}")
        return

    quoted_remote_dir = shlex.quote(remote_dir)
    run_command(["ssh", host, f"mkdir -p {quoted_remote_dir}"], verbose=verbose)
    run_command(
        ["ssh", host, f"find {quoted_remote_dir} -mindepth 1 -exec rm -rf -- {{}} +"],
        verbose=verbose,
    )


def sync_host(host: str, entry: dict, base_file_list: str | None, args: argparse.Namespace) -> None:
    remote_dir = entry["remote_dir"]
    overlays = entry["overlays"]

    log(f"==> {host} -> {remote_dir}")

    if args.reset_remote:
        reset_remote_dir(host, remote_dir, args.dry_run, args.verbose)
    elif not args.dry_run:
        ensure_remote_dir(host, remote_dir, args.verbose)

    if base_file_list is not None:
        run_command(
            base_rsync_command(base_file_list, host, remote_dir, args.dry_run),
            verbose=args.verbose,
        )

    for overlay_name in overlays:
        overlay_dir = OVERLAYS_DIR / overlay_name
        if not overlay_dir.is_dir():
            continue

        run_command(
            overlay_rsync_command(overlay_dir, host, remote_dir, args.dry_run),
            verbose=args.verbose,
        )


def build_sync_plan(config_path: Path, requested_hosts: Sequence[str]) -> SyncPlan:
    config = load_config(config_path)
    targets = resolve_targets(config, requested_hosts)
    base_files = collect_base_files()
    return SyncPlan(targets=targets, base_files=base_files)


def execute_sync_plan(plan: SyncPlan, args: argparse.Namespace) -> None:
    file_list_path: str | None = None
    if plan.base_files:
        file_list_handle = build_file_list_file(plan.base_files)
        file_list_path = file_list_handle.name
        file_list_handle.close()

    try:
        for host, entry in plan.targets:
            sync_host(host, entry, file_list_path, args)
    finally:
        if file_list_path is not None:
            os.unlink(file_list_path)


def print_command_failure(exc: subprocess.CalledProcessError) -> None:
    command_text = " ".join(shlex.quote(part) for part in exc.cmd)
    stderr_text = exc.stderr.decode("utf-8", errors="replace").strip()
    stdout_text = exc.stdout.decode("utf-8", errors="replace").strip()
    log(f"command failed: {command_text}", error=True)
    if stdout_text:
        log(stdout_text, error=True)
    if stderr_text:
        log(stderr_text, error=True)


def sync_once_for_watch(args: argparse.Namespace, config_path: Path) -> str | None:
    try:
        plan = build_sync_plan(config_path, args.hosts)
        execute_sync_plan(plan, args)
        return None
    except SyncError as exc:
        return f"error: {exc}"
    except subprocess.CalledProcessError as exc:
        command_text = " ".join(shlex.quote(part) for part in exc.cmd)
        stderr_text = exc.stderr.decode("utf-8", errors="replace").strip()
        stdout_text = exc.stdout.decode("utf-8", errors="replace").strip()
        return "\n".join(
            part
            for part in (
                f"command failed: {command_text}",
                stdout_text if stdout_text else "",
                stderr_text if stderr_text else "",
            )
            if part
        )


def run_sync_once(args: argparse.Namespace, config_path: Path) -> int:
    try:
        plan = build_sync_plan(config_path, args.hosts)
        execute_sync_plan(plan, args)
    except SyncError as exc:
        log(f"error: {exc}", error=True)
        return 1
    except subprocess.CalledProcessError as exc:
        print_command_failure(exc)
        return exc.returncode or 1
    return 0


def run_poll_watch_mode(args: argparse.Namespace, config_path: Path) -> int:
    log(
        f"[{timestamp()}] watching {PROJECT_DIR} with polling every "
        f"{args.watch_interval:.3f}s"
    )

    last_observed_signature: str | None = None
    last_synced_signature: str | None = None
    last_error: str | None = None

    try:
        while True:
            current_signature = collect_watch_signature(config_path)
            is_new_state = current_signature != last_observed_signature

            if last_observed_signature is None:
                log(f"[{timestamp()}] initial sync")
            elif is_new_state:
                log(f"[{timestamp()}] change detected")

            if last_synced_signature != current_signature:
                error_text = sync_once_for_watch(args, config_path)
                if error_text is None:
                    last_synced_signature = current_signature
                    last_error = None
                    log(f"[{timestamp()}] sync complete")
                else:
                    if error_text != last_error or is_new_state:
                        log(error_text, error=True)
                        log(
                            f"[{timestamp()}] sync failed; retrying in {args.watch_interval:.3f}s",
                            error=True,
                        )
                    last_error = error_text

            last_observed_signature = current_signature
            time.sleep(args.watch_interval)
    except KeyboardInterrupt:
        log(f"[{timestamp()}] watch stopped")
        return 130


def start_fswatch_process(args: argparse.Namespace) -> subprocess.Popen:
    cmd = ["fswatch", "-or", "--latency", str(max(args.watch_interval, 0.2)), str(PROJECT_DIR)]
    if args.verbose:
        print("+", " ".join(shlex.quote(part) for part in cmd), file=sys.stderr)
    return subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )


def drain_fswatch_events(process: subprocess.Popen) -> int:
    if process.stdout is None:
        return 0

    drained = 0
    while True:
        ready, _, _ = select.select([process.stdout], [], [], 0)
        if not ready:
            return drained

        line = process.stdout.readline()
        if not line:
            return drained
        drained += 1


def run_fswatch_mode(args: argparse.Namespace, config_path: Path) -> int:
    log(f"[{timestamp()}] watching {PROJECT_DIR} with fswatch")

    process = start_fswatch_process(args)
    last_error: str | None = None
    pending_sync = True
    should_log_change = False

    try:
        while True:
            if pending_sync:
                if should_log_change:
                    log(f"[{timestamp()}] change detected")
                else:
                    log(f"[{timestamp()}] initial sync")

                error_text = sync_once_for_watch(args, config_path)
                if error_text is None:
                    last_error = None
                    pending_sync = False
                    should_log_change = False
                    log(f"[{timestamp()}] sync complete")
                else:
                    if error_text != last_error or should_log_change:
                        log(error_text, error=True)
                        log(
                            f"[{timestamp()}] sync failed; retrying in {args.watch_interval:.3f}s",
                            error=True,
                        )
                    last_error = error_text
                    time.sleep(args.watch_interval)
                    continue

            if process.stdout is None:
                raise SyncError("fswatch did not provide a readable stdout stream.")

            line = process.stdout.readline()
            if not line:
                stderr_text = ""
                if process.stderr is not None:
                    stderr_text = process.stderr.read().strip()
                message = "error: fswatch exited unexpectedly."
                if stderr_text:
                    message = f"{message} {stderr_text}"
                log(message, error=True)
                return process.wait() or 1

            drain_fswatch_events(process)
            pending_sync = True
            should_log_change = True
    except KeyboardInterrupt:
        log(f"[{timestamp()}] watch stopped")
        return 130
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def run_watch_mode(args: argparse.Namespace, config_path: Path) -> int:
    if args.watch_interval <= 0:
        log("error: --watch-interval must be greater than 0.", error=True)
        return 1
    if args.reset_remote:
        log("error: --reset-remote cannot be combined with --watch.", error=True)
        return 1

    try:
        backend = resolve_watch_backend(args.watch_backend)
    except SyncError as exc:
        log(f"error: {exc}", error=True)
        return 1

    if backend == "fswatch":
        try:
            return run_fswatch_mode(args, config_path)
        except OSError as exc:
            log(f"error: fswatch backend failed to start: {exc}", error=True)
            if args.watch_backend == "auto":
                log(f"[{timestamp()}] falling back to polling", error=True)
                return run_poll_watch_mode(args, config_path)
            return 1
    return run_poll_watch_mode(args, config_path)


def main() -> int:
    args = parse_args()
    config_path = Path(args.config).expanduser().resolve()

    if args.list_hosts:
        try:
            config = load_config(config_path)
        except SyncError as exc:
            log(f"error: {exc}", error=True)
            return 1

        for host in config["hosts"].keys():
            print(host)
        return 0

    if args.watch:
        return run_watch_mode(args, config_path)
    return run_sync_once(args, config_path)


if __name__ == "__main__":
    sys.exit(main())
