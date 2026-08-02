# Sync Layout

`.sync/sync_push.py` is meant to live inside `.sync/` and sync the parent project directory to one or more SSH hosts.

You can copy the whole `.sync/` folder into another project and reuse it there.

## Host Input

Hosts are the aliases from your local `~/.ssh/config`.

Examples:

```bash
./.sync/sync_push.py host1 host2
./.sync/sync_push.py
./.sync/sync_push.py --dry-run host1
./.sync/sync_push.py --reset-remote host1
./.sync/sync_push.py --watch host1
./.sync/sync_push.py --list-hosts
```

If you pass no host names, the script syncs every host in `.sync/targets.json`.

## Base Sync Rules

- Sync is one-way: local -> remote only.
- The script never deletes remote files unless you explicitly use `--reset-remote`.
- The script never downloads remote files.
- The script does not sync itself.
- The script does not sync the `.sync/` control directory.
- If this directory is inside a Git worktree, the base sync respects `.gitignore` by asking Git for the file list.

## Remote Reset Mode

Use `--reset-remote` when you want to fully clear the target remote directory contents and then upload the current local state again.

Examples:

```bash
./.sync/sync_push.py --reset-remote host1
./.sync/sync_push.py --reset-remote host1 host2
./.sync/sync_push.py --reset-remote --dry-run host1
```

Reset behavior:

- It deletes everything currently under each host's `remote_dir`.
- It keeps the `remote_dir` itself and then syncs the current local project state into it.
- It also reapplies overlays after the cleanup, just like normal sync.
- For safety, reset mode only accepts absolute `remote_dir` values and refuses to clean remote `/`.
- `--reset-remote` cannot be combined with `--watch`.

## Watch Mode

Use `--watch` to keep the process running and push again whenever local content changes.

Examples:

```bash
./.sync/sync_push.py --watch host1
./.sync/sync_push.py --watch --watch-interval 0.5 host1 host2
./.sync/sync_push.py --watch --watch-backend poll host1
nohup ./.sync/sync_push.py --watch host1 > sync_push.log 2>&1 &
```

Watch behavior:

- The script does an initial sync when watch mode starts.
- If `fswatch` is installed locally, watch mode uses it by default for event-based triggering.
- Otherwise it falls back to the built-in polling watcher.
- You can override the backend with `--watch-backend auto|fswatch|poll`.
- In polling mode, it scans every `--watch-interval` seconds.
- In `fswatch` mode, `--watch-interval` is used as the event batching latency and as the retry delay after a failed sync.
- Changes to the base project files, `.sync/targets.json`, and overlay files trigger another sync.
- If a sync fails, the process stays alive and retries after `--watch-interval` until the state syncs successfully.

## Per-Host Differentiated Files

Store differentiated files under `.sync/overlays/<overlay-name>/`.

Each overlay directory mirrors the project's relative paths:

```text
.sync/
  overlays/
    common-prod/
      src/config.json
    host1/
      src/config.json
      src/master_config.json
    host2/
      src/config.json
```

Semantics:

- If an overlay file path matches a normal project file, the overlay version overwrites it on that host.
- If an overlay file path only exists in the overlay, that file is added only on the hosts using that overlay.
- Overlays are applied in the order listed in `.sync/targets.json`. Later overlays win.

## Config Format

`.sync/targets.json` maps host alias -> remote directory and overlay list.

```json
{
  "default": {
    "remote_dir": "/srv/myapp"
  },
  "hosts": {
    "host1": {
      "overlays": ["common-prod", "host1"]
    },
    "host2": {
      "remote_dir": "/srv/other-app",
      "overlays": ["common-prod", "host2"]
    }
  }
}
```

Notes:

- `default.remote_dir` is optional, but each host needs an effective `remote_dir`.
- `overlays` is optional. If omitted, the script uses `[host-name]`.
- Missing overlay directories are ignored, so you can add them only where needed.
