#!/usr/bin/env python3
# SPDX-FileCopyrightText: Kruk2 and contributors
# SPDX-License-Identifier: AGPL-3.0-only

"""Watch a PikPak folder and remove mosaics with one Kukkiri worker.

rclone copies new videos to a local inbox. One ``kukkiri restore`` process runs
at a time, using the free default model ``kiyo-v4`` (no license code). Finished
files are copied to another PikPak folder. Idle polls wait ``--poll`` seconds
(default 10). Queued files start immediately.

Setup (once), from the Vast machine:

    git clone https://github.com/asd177588-ops/kukkiri.git /root/kukkiri
    cd /root/kukkiri && ./install.sh
    python3 scripts/pikpak_ltx_worker.py --source INCOMING --dest DONE --kukkiri /root/kukkiri/.venv/bin/kukkiri

``--model kiyo-ltx-v1.2`` is optional and larger. It still does not need a paid
license, but its weights use the LTX community license. Do not put a PikPak
password on the command line.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path


VIDEO_SUFFIXES = {
    ".mp4", ".mkv", ".mov", ".avi", ".webm", ".m4v",
    ".wmv", ".ts", ".m2ts", ".mpg", ".mpeg", ".flv",
}
INCLUDE_GLOBS = tuple(f"*{suffix}" for suffix in sorted(VIDEO_SUFFIXES))


@dataclass
class Config:
    remote: str
    source: str
    dest: str
    local_input: Path
    local_output: Path
    state_path: Path
    kukkiri: str
    model: str
    weights: str
    poll_seconds: float
    max_attempts: int
    max_cycles: int | None
    log_level: str
    rclone: str


@dataclass(frozen=True)
class Job:
    rel: str
    size: int
    stage: str


class CmdResult:
    def __init__(self, returncode: int, stdout: str = "", stderr: str = "") -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


def log(message: str) -> None:
    stamp = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{stamp}] {message}", flush=True)


def remote_spec(remote: str, folder: str) -> str:
    """Return an rclone path such as ``pikpak:incoming``."""
    name = remote.strip()
    if not name or ":" in name:
        raise ValueError("remote must be an rclone remote name, without ':'")
    cleaned = folder.strip().strip("/")
    if not cleaned:
        return f"{name}:"
    return f"{name}:{cleaned}"


def remote_file(remote: str, folder: str, rel: str) -> str:
    base = remote_spec(remote, folder)
    if base.endswith(":"):
        return base + rel
    return f"{base}/{rel}"


def safe_rel(path: str) -> str | None:
    """Keep a remote-relative path, rejecting absolute paths and ``..``."""
    if not path or path.startswith(("/", "\\")) or "\\" in path:
        return None
    parts = Path(path).parts
    if not parts or any(part in ("", ".", "..") for part in parts):
        return None
    return path


def is_video(path: str) -> bool:
    return Path(path).suffix.lower() in VIDEO_SUFFIXES


def output_rel(rel: str) -> str:
    path = Path(rel)
    return path.with_name(f"{path.stem}_restored.mp4").as_posix()


def load_state(path: Path) -> dict:
    empty = {"done": {}, "failed": {}}
    if not path.is_file():
        return empty
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return empty
    if not isinstance(data, dict):
        return empty
    done = data.get("done")
    failed = data.get("failed")
    return {
        "done": done if isinstance(done, dict) else {},
        "failed": failed if isinstance(failed, dict) else {},
    }


def save_state(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def subprocess_runner(cmd: list[str], env: dict | None = None, cwd: str | None = None) -> CmdResult:
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, cwd=cwd)
    return CmdResult(proc.returncode, proc.stdout, proc.stderr)


def sync_remote(config: Config, runner) -> dict[str, int]:
    """Copy videos from PikPak, then return ``{relative path: size}`` for complete files."""
    spec = remote_spec(config.remote, config.source)
    config.local_input.mkdir(parents=True, exist_ok=True)
    copy_cmd = [
        config.rclone,
        "copy",
        spec,
        str(config.local_input),
        "--ignore-case",
        "--size-only",
        "--retries",
        "3",
        "--low-level-retries",
        "10",
        "--transfers",
        "4",
    ]
    for pattern in INCLUDE_GLOBS:
        copy_cmd.extend(["--include", pattern])
    copied = runner(copy_cmd)
    if copied.returncode != 0:
        detail = (copied.stderr or copied.stdout or "rclone copy failed").strip()
        raise RuntimeError(detail[:500])
    listed = runner([config.rclone, "lsjson", spec, "--recursive", "--files-only"])
    if listed.returncode != 0:
        detail = (listed.stderr or listed.stdout or "rclone lsjson failed").strip()
        raise RuntimeError(detail[:500])
    manifest: dict[str, int] = {}
    for item in json.loads(listed.stdout or "[]"):
        if not isinstance(item, dict) or item.get("IsDir"):
            continue
        rel = safe_rel(str(item.get("Path") or ""))
        if rel is None or not is_video(rel):
            continue
        size = int(item.get("Size") or 0)
        if size > 0:
            manifest[rel] = size
    return manifest


def claim_next(config: Config, manifest: dict[str, int], state: dict) -> Job | None:
    """Pick one fully downloaded video that still needs restore or upload."""
    for rel in sorted(manifest):
        size = manifest[rel]
        if safe_rel(rel) is None or not is_video(rel) or size <= 0:
            continue
        local = config.local_input / rel
        if not local.is_file() or local.stat().st_size != size:
            continue
        done = state["done"].get(rel)
        if isinstance(done, dict) and done.get("size") == size:
            if not config.dest or done.get("uploaded"):
                continue
            attempts = int(done.get("upload_attempts") or 0)
            if attempts >= config.max_attempts:
                continue
            out = config.local_output / str(done.get("output") or "")
            if out.is_file() and out.stat().st_size > 0:
                return Job(rel, size, "upload")
        failed = state["failed"].get(rel)
        if isinstance(failed, dict) and failed.get("size") == size:
            if int(failed.get("attempts") or 0) >= config.max_attempts:
                continue
        return Job(rel, size, "restore")
    return None


def _record_failure(state: dict, rel: str, size: int) -> None:
    entry = state["failed"].get(rel)
    if not isinstance(entry, dict) or entry.get("size") != size:
        entry = {"size": size, "attempts": 0}
    entry["attempts"] = int(entry.get("attempts") or 0) + 1
    entry["size"] = size
    state["failed"][rel] = entry
    state["done"].pop(rel, None)


def _upload(config: Config, runner, state: dict, rel: str) -> bool:
    done = state["done"].get(rel)
    if not isinstance(done, dict):
        return False
    out = config.local_output / str(done.get("output") or "")
    if not out.is_file() or out.stat().st_size <= 0:
        return False
    destination = remote_file(config.remote, config.dest, str(done["output"]))
    log(f"upload {done['output']}")
    result = runner([config.rclone, "copyto", str(out), destination])
    if result.returncode != 0:
        done["uploaded"] = False
        done["upload_attempts"] = int(done.get("upload_attempts") or 0) + 1
        detail = (result.stderr or result.stdout or "rclone copyto failed").strip()
        log(f"upload failed {rel}: {detail[:300]}")
        save_state(config.state_path, state)
        return False
    done["uploaded"] = True
    save_state(config.state_path, state)
    log(f"uploaded {rel}")
    return True


def _restore(config: Config, runner, state: dict, job: Job) -> bool:
    local = config.local_input / job.rel
    restored = output_rel(job.rel)
    out = config.local_output / restored
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        out.unlink()
    cmd = [
        config.kukkiri,
        "restore",
        str(local),
        "-o",
        str(out),
        "--model",
        config.model,
    ]
    if config.weights:
        cmd.extend(["--weights", config.weights])
    log(f"restore {job.rel} model={config.model}")
    result = runner(cmd)
    if result.returncode != 0 or not out.is_file() or out.stat().st_size <= 0:
        if out.exists():
            out.unlink()
        _record_failure(state, job.rel, job.size)
        save_state(config.state_path, state)
        attempts = state["failed"][job.rel]["attempts"]
        detail = (result.stderr or result.stdout or "kukkiri restore failed").strip()
        log(f"restore failed {job.rel} attempts={attempts}: {detail[:300]}")
        return False
    state["failed"].pop(job.rel, None)
    state["done"][job.rel] = {
        "size": job.size,
        "output": restored,
        "uploaded": not bool(config.dest),
        "upload_attempts": 0,
    }
    save_state(config.state_path, state)
    log(f"restored {job.rel}")
    if config.dest:
        return _upload(config, runner, state, job.rel)
    return True


def process_job(config: Config, runner, state: dict, job: Job) -> bool:
    if job.stage == "upload":
        return _upload(config, runner, state, job.rel)
    return _restore(config, runner, state, job)


def run(config: Config, runner=None, sleep_fn=time.sleep) -> int:
    """Poll PikPak until stopped. ``max_cycles`` limits idle polls for tests."""
    if runner is None:
        runner = subprocess_runner
    config.local_input.mkdir(parents=True, exist_ok=True)
    config.local_output.mkdir(parents=True, exist_ok=True)
    state = load_state(config.state_path)
    idle_rounds = 0
    while True:
        try:
            manifest = sync_remote(config, runner)
        except Exception as exc:
            log(f"sync failed: {exc}")
            manifest = {}
        processed = False
        while True:
            job = claim_next(config, manifest, state)
            if job is None:
                break
            process_job(config, runner, state, job)
            processed = True
        if processed:
            if config.max_cycles is not None:
                return 0
            continue
        idle_rounds += 1
        if config.max_cycles is not None and idle_rounds >= config.max_cycles:
            return 0
        log(f"idle; next poll in {config.poll_seconds:g}s")
        sleep_fn(config.poll_seconds)


def parse_args(argv: list[str] | None = None) -> Config:
    parser = argparse.ArgumentParser(description="Pull PikPak videos and remove mosaics with Kukkiri.")
    parser.add_argument("--remote", default=os.environ.get("PIKPAK_REMOTE", "pikpak"))
    parser.add_argument("--source", default=os.environ.get("PIKPAK_SOURCE", ""), help="PikPak folder to pull from")
    parser.add_argument("--dest", default=os.environ.get("PIKPAK_DEST", ""), help="PikPak folder for finished videos")
    parser.add_argument("--local-input", default=os.environ.get("LOCAL_INPUT", "/root/work/input"))
    parser.add_argument("--local-output", default=os.environ.get("LOCAL_OUTPUT", "/root/work/output"))
    parser.add_argument("--state", default=os.environ.get("STATE_PATH", "/root/work/state.json"))
    parser.add_argument("--kukkiri", default=os.environ.get("KUKKIRI_BIN", "kukkiri"))
    parser.add_argument("--model", default=os.environ.get("KUKKIRI_MODEL", "kiyo-v4"))
    parser.add_argument("--weights", default=os.environ.get("KUKKIRI_WEIGHTS", ""), help="Kukkiri weights directory")
    parser.add_argument("--poll", type=float, default=float(os.environ.get("POLL_SECONDS", "10")))
    parser.add_argument("--max-attempts", type=int, default=2)
    parser.add_argument("--max-cycles", type=int, default=None, help="Stop after this many idle polls (tests)")
    parser.add_argument("--rclone", default=os.environ.get("RCLONE_BIN", "rclone"))
    args = parser.parse_args(argv)
    if not args.source:
        parser.error("--source is required (or set PIKPAK_SOURCE)")
    if args.poll < 0:
        parser.error("--poll must be >= 0")
    if args.max_attempts < 1:
        parser.error("--max-attempts must be >= 1")
    if not args.model:
        parser.error("--model is required")
    return Config(
        remote=args.remote,
        source=args.source,
        dest=args.dest,
        local_input=Path(args.local_input),
        local_output=Path(args.local_output),
        state_path=Path(args.state),
        kukkiri=args.kukkiri,
        model=args.model,
        weights=args.weights,
        poll_seconds=args.poll,
        max_attempts=args.max_attempts,
        max_cycles=args.max_cycles,
        log_level="info",
        rclone=args.rclone,
    )


def main(argv: list[str] | None = None) -> int:
    config = parse_args(argv)
    try:
        return run(config)
    except KeyboardInterrupt:
        log("stopped")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
