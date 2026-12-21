#!/usr/bin/env python3
# SPDX-FileCopyrightText: Kruk2 and contributors
# SPDX-License-Identifier: AGPL-3.0-only

"""Watch a PikPak folder and remove mosaics with one Kukkiri worker.

rclone copies new videos to a local inbox. One ``kukkiri restore`` process runs
at a time, using the free default model ``kiyo-v4`` (no license code). Finished
files are copied to another PikPak folder. Idle polls wait ``--poll`` seconds
(default 10). Queued files start immediately.

``--state`` (default ``/root/work/state.json``) is the queue history. A restore
that succeeds is recorded there and the local source file is deleted. After the
restored file is uploaded, that local copy is deleted too. Later polls exclude
the queue paths, so they are not downloaded from PikPak again.

Setup (once), from the Vast machine:

    git clone https://github.com/asd177588-ops/kukkiri.git /root/kukkiri
    cd /root/kukkiri && ./install.sh
    python3 scripts/pikpak_ltx_worker.py --source INCOMING --dest DONE --kukkiri /root/kukkiri/.venv/bin/kukkiri

If ``--kukkiri`` is missing, the worker uses this checkout's ``.venv/bin/kukkiri``
when that file exists.

``--model kiyo-ltx-v1.2`` is optional and larger. It still does not need a paid
license, but its weights use the LTX community license. Do not put a PikPak
password on the command line.
"""

from __future__ import annotations

import argparse
import codecs
import fcntl
import json
import os
import re
import shutil
import signal
import subprocess
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent


VIDEO_SUFFIXES = {
    ".mp4", ".mkv", ".mov", ".avi", ".webm", ".m4v",
    ".wmv", ".ts", ".m2ts", ".mpg", ".mpeg", ".flv",
}
INCLUDE_GLOBS = tuple(f"*{suffix}" for suffix in sorted(VIDEO_SUFFIXES))
# Fail a stalled transfer instead of retrying until the worker looks stuck.
RCLONE_FAILFAST = (
    "--retries",
    "1",
    "--low-level-retries",
    "2",
    "--retries-sleep",
    "1s",
    "--timeout",
    "30s",
    "--contimeout",
    "15s",
)
RCLONE_STALL_S = 45.0
# copyto prints nothing until --stats is set, so a large upload used to be killed at 45s.
RCLONE_UPLOAD_STALL_S = 15 * 60
# SIGTERM first so rclone can cancel the PikPak ticket. SIGKILL leaves an invisible placeholder.
STALL_STOP_GRACE_S = 2.0
UPLOAD_STOP_GRACE_S = 15.0
UPLOAD_FAIL_BACKOFF_S = 30.0
# A name mismatch returns in about a second. Do not retry it on the next poll.
UPLOAD_NAME_BACKOFF_S = 120.0
_NAME_MISMATCH_RE = re.compile(
    r'uploaded file name mismatch: expected "(?P<expected>[^"]+)", got "(?P<got>[^"]+)"'
)
LOCAL_PENDING_LIMIT = 3
PENDING_UPLOAD_LIMIT = 2
MIN_FREE_FOR_RESTORE = 8 * 1024 ** 3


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
    local_pending_limit: int = LOCAL_PENDING_LIMIT
    role: str = "all"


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


def history_entry(state: dict, rel: str, size: int) -> dict | None:
    """Return the history row when this queue path and size were already restored."""
    entry = state.get("done", {}).get(rel)
    if isinstance(entry, dict) and entry.get("size") == size:
        return entry
    return None


def rclone_exclude_pattern(rel: str) -> str:
    """Anchor one relative path for an rclone exclude rule."""
    escaped = "".join("\\" + char if char in "*?[]\\" else char for char in rel)
    return "/" + escaped


def exclude_filter_path(config: Config) -> Path:
    return config.state_path.with_name("processed.excludes")


def write_exclude_filter(path: Path, rels: list[str], include: list[str] | None = None) -> None:
    """Write rclone rules. The first match wins, so excludes come before includes."""
    lines = ["- /state.json"]
    lines.extend(f"- {rclone_exclude_pattern(rel)}" for rel in sorted(rels))
    if include is None:
        lines.extend(f"+ {pattern}" for pattern in INCLUDE_GLOBS)
    else:
        lines.extend(f"+ {rclone_exclude_pattern(rel)}" for rel in include)
    lines.append("- *")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def local_video_ready(config: Config, rel: str, size: int) -> bool:
    local = config.local_input / rel
    return local.is_file() and local.stat().st_size == size


def restore_in_progress(config: Config, rel: str) -> bool:
    """True when this source still has a restore part or job directory."""
    out = config.local_output / output_rel(rel)
    return Path(str(out) + ".part").exists() or Path(str(out) + ".kukkiri-job").exists()


def choose_local_pending(config: Config, manifest: dict[str, int], state: dict) -> list[str]:
    """Up to ``local_pending_limit`` queue files that may stay on disk."""
    pending = [
        rel for rel in sorted(manifest)
        if history_entry(state, rel, manifest[rel]) is None
    ]
    inflight = state.get("inflight") or ""
    pinned = [
        rel for rel in pending
        if rel == inflight or restore_in_progress(config, rel)
    ]
    chosen: list[str] = []
    for rel in pinned + pending:
        if rel in chosen:
            continue
        chosen.append(rel)
        if len(chosen) >= config.local_pending_limit:
            break
    return chosen


def release_extra_local_videos(config: Config, keep: set[str]) -> None:
    """Delete local queue files that are past the pending limit."""
    if not config.local_input.is_dir():
        return
    for path in config.local_input.rglob("*"):
        if not path.is_file() or not is_video(path.name):
            continue
        rel = path.relative_to(config.local_input).as_posix()
        if rel in keep or restore_in_progress(config, rel):
            continue
        try:
            path.unlink()
        except OSError as exc:
            log(f"could not remove local source {rel}: {exc}")
            continue
        log(f"removed local source {rel}")


def command_failure(result: CmdResult, fallback: str) -> str:
    raw = f"{result.stderr or ''}\n{result.stdout or ''}".replace("\r", "\n")
    lines = [" ".join(line.split()) for line in raw.splitlines() if line.strip()]
    errors = [line for line in lines if any(word in line.lower() for word in ("error", "failed", "fatal"))]
    picked = errors[-3:] or lines[-3:]
    detail = " | ".join(picked) if picked else fallback
    return f"exit {result.returncode}: {detail}"[:500]


def remove_local_source(config: Config, rel: str, size: int) -> None:
    """Delete a processed inbox file. A different size is left in place."""
    local = config.local_input / rel
    if not local.is_file():
        return
    try:
        if local.stat().st_size != size:
            return
        local.unlink()
    except OSError as exc:
        log(f"could not remove local source {rel}: {exc}")
        return
    log(f"removed local source {rel}")


def _remove_path(path: Path) -> bool:
    if path.is_symlink() or path.is_file():
        path.unlink()
        return True
    if path.is_dir():
        shutil.rmtree(path)
        return True
    return False


def remove_local_output(config: Config, restored: str) -> None:
    """Delete an uploaded restore result and its temporary job files."""
    if not restored or safe_rel(restored) is None:
        return
    out = config.local_output / restored
    for path in (out, Path(str(out) + ".part"), Path(str(out) + ".kukkiri-job.lock"), Path(str(out) + ".kukkiri-job")):
        try:
            removed = _remove_path(path)
        except OSError as exc:
            log(f"could not remove {path.name}: {exc}")
            continue
        if removed:
            log(f"removed local output {path.name}")


def reclaim_uploaded(config: Config, state: dict) -> None:
    """Free disk for queue files that are already restored and uploaded."""
    if not config.dest:
        return
    for rel, entry in state.get("done", {}).items():
        if not isinstance(entry, dict) or not entry.get("uploaded"):
            continue
        size = entry.get("size")
        if isinstance(size, int) and size > 0:
            remove_local_source(config, rel, size)
        remove_local_output(config, str(entry.get("output") or ""))


def load_state(path: Path) -> dict:
    empty = {"done": {}, "failed": {}, "inflight": ""}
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
    inflight = data.get("inflight")
    return {
        "done": done if isinstance(done, dict) else {},
        "failed": failed if isinstance(failed, dict) else {},
        "inflight": inflight if isinstance(inflight, str) else "",
    }


@contextmanager
def state_lock(config: Config):
    """Exclusive lock so the restore and transfer processes can share the history."""
    path = config.state_path.with_name("state.lock")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def commit_entries(config: Config, state: dict, rels: set[str], inflight: str | None = None) -> None:
    """Write this process's rows into the latest history without dropping other rows."""
    with state_lock(config):
        fresh = load_state(config.state_path)
        for rel in rels:
            if rel in state.get("done", {}):
                fresh["done"][rel] = state["done"][rel]
            else:
                fresh["done"].pop(rel, None)
            if rel in state.get("failed", {}):
                fresh["failed"][rel] = state["failed"][rel]
            else:
                fresh["failed"].pop(rel, None)
        if inflight is not None:
            fresh["inflight"] = inflight
        save_state(config.state_path, fresh)
        state["done"] = fresh["done"]
        state["failed"] = fresh["failed"]
        state["inflight"] = fresh.get("inflight", "")


def save_state(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def publish_state(config: Config, runner) -> None:
    """Overwrite ``state.json`` in the process queue so the next machine can pull it."""
    if not config.state_path.is_file():
        return
    destination = remote_file(config.remote, config.source, config.state_path.name)
    result = runner([config.rclone, "copyto", str(config.state_path), destination, *RCLONE_FAILFAST])
    if result.returncode != 0:
        log(f"state upload failed: {command_failure(result, 'rclone copyto failed')}")
        return
    log(f"uploaded state {destination}")


def is_runnable(name: str) -> bool:
    path = Path(name)
    if path.is_file() and os.access(path, os.X_OK):
        return True
    return os.sep not in name and shutil.which(name) is not None


def resolve_executable(requested: str, extra: list[Path] | None = None) -> str:
    """Return the first runnable command among ``requested``, ``extra``, and ``PATH``."""
    names: list[str] = []
    if requested:
        names.append(requested)
    names.extend(str(path) for path in (extra or ()))
    seen: set[str] = set()
    for name in names:
        if name in seen:
            continue
        seen.add(name)
        path = Path(name)
        if path.is_file() and os.access(path, os.X_OK):
            return str(path)
        if os.sep not in name:
            found = shutil.which(name)
            if found:
                return found
    return requested


def kukkiri_search_paths() -> list[Path]:
    return [REPO_ROOT / ".venv" / "bin" / "kukkiri"]


_PROGRESS_RE = re.compile(
    r"^(?P<stage>preparing|remaster|remux|mosaic|cut|apply|download):\s+(?P<pct>\d+(?:\.\d+)?)%"
)
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_RCLONE_STATS_RE = re.compile(
    r"(?P<done>\d+(?:\.\d+)?\s*[KMGT]?i?B)\s*/\s*(?P<total>\d+(?:\.\d+)?\s*[KMGT]?i?B),"
    r"\s*(?P<pct>\d+)%(?:,\s*(?P<speed>[^,]+))?(?:,\s*ETA\s*(?P<eta>\S+))?",
    re.IGNORECASE,
)


def _show_restore_line(text: str) -> bool:
    if _PROGRESS_RE.match(text):
        return True
    lowered = text.lower()
    if "warning" in lowered or "warn(" in lowered or "/site-packages/" in text:
        return False
    return True


class _ProgressEcho:
    """Turn kukkiri's ``\\r`` progress updates into log lines while a restore runs."""

    def __init__(self, on_line, clock=time.monotonic, min_interval: float = 10.0) -> None:
        self._on_line = on_line
        self._clock = clock
        self._min_interval = min_interval
        self._pending = ""
        self._stage = ""
        self._bucket: int | None = None
        self._at = 0.0
        self._latest = ""
        self._logged_latest = False

    def feed(self, chunk: str) -> None:
        if not chunk:
            return
        self._pending += chunk
        while True:
            cuts = [i for i in (self._pending.find("\r"), self._pending.find("\n")) if i >= 0]
            if not cuts:
                return
            cut = min(cuts)
            segment = self._pending[:cut]
            self._pending = self._pending[cut + 1:]
            self._handle(segment)
        held = " ".join(self._pending.split())
        if held and _PROGRESS_RE.match(held):
            pending = self._pending
            self._pending = ""
            self._handle(pending)

    def finish(self) -> None:
        if self._pending:
            self._handle(self._pending)
            self._pending = ""
        if self._latest and not self._logged_latest:
            self._on_line(self._latest)
            self._logged_latest = True

    def _handle(self, segment: str) -> None:
        text = " ".join(segment.split())
        if not text or not _show_restore_line(text):
            return
        match = _PROGRESS_RE.match(text)
        if match is None:
            self._flush_progress()
            self._on_line(text)
            return
        stage = match.group("stage")
        bucket = int(float(match.group("pct")))
        if stage != self._stage:
            self._flush_progress()
        now = self._clock()
        due = (
            stage != self._stage
            or bucket != self._bucket
            or now - self._at >= self._min_interval
        )
        self._latest = text
        self._logged_latest = False
        if not due:
            return
        self._stage = stage
        self._bucket = bucket
        self._at = now
        self._on_line(text)
        self._logged_latest = True

    def _flush_progress(self) -> None:
        if self._latest and not self._logged_latest:
            self._on_line(self._latest)
        self._latest = ""
        self._logged_latest = True


def normalize_rclone_line(segment: str, label: str = "download") -> str | None:
    """Turn one rclone stats line into ``download: 12.0%, 10 MiB / 100 MiB``."""
    text = " ".join(_ANSI_RE.sub("", segment).split())
    if not text:
        return None
    match = _RCLONE_STATS_RE.search(text)
    if match is None:
        if "ERROR" in text or text.startswith("Failed"):
            return text
        return None
    line = f"{label}: {float(match.group('pct')):.1f}%, {match.group('done')} / {match.group('total')}"
    speed = (match.group("speed") or "").strip()
    if speed and speed != "-":
        line += f", {speed}"
    eta = (match.group("eta") or "").strip()
    if eta and eta != "-":
        line += f", ETA {eta}"
    return line


class _RcloneStats:
    """Keep rclone's one-line stats and forward them as transfer progress."""

    def __init__(self, echo: _ProgressEcho, label: str = "download") -> None:
        self._echo = echo
        self._label = label
        self._pending = ""

    def feed(self, chunk: str) -> None:
        if not chunk:
            return
        self._pending += chunk
        while True:
            cuts = [i for i in (self._pending.find("\r"), self._pending.find("\n")) if i >= 0]
            if not cuts:
                self._hold_stats()
                return
            cut = min(cuts)
            segment = self._pending[:cut]
            self._pending = self._pending[cut + 1:]
            self._forward(segment)

    def finish(self) -> None:
        if self._pending:
            self._forward(self._pending)
            self._pending = ""
        self._echo.finish()

    def _hold_stats(self) -> None:
        line = normalize_rclone_line(self._pending, self._label)
        if line is None or not line.startswith(f"{self._label}:"):
            return
        self._pending = ""
        self._echo.feed("\r" + line)

    def _forward(self, segment: str) -> None:
        line = normalize_rclone_line(segment, self._label)
        if line:
            self._echo.feed(line + "\n")


def _stream_pipe(pipe, collect: list[str], echo: _ProgressEcho | None, activity: list[float] | None = None) -> None:
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    try:
        while True:
            chunk = pipe.read(4096)
            if not chunk:
                break
            if activity is not None:
                activity[0] = time.monotonic()
            text = decoder.decode(chunk)
            collect.append(text)
            if echo is not None:
                echo.feed(text)
        tail = decoder.decode(b"", final=True)
        if tail:
            collect.append(tail)
            if echo is not None:
                echo.feed(tail)
        if echo is not None:
            echo.finish()
    finally:
        pipe.close()


def _stream_echo(cmd: list[str]) -> _ProgressEcho | _RcloneStats | None:
    if len(cmd) < 2:
        return None
    if cmd[1] == "restore":
        return _ProgressEcho(log)
    if Path(cmd[0]).name == "rclone" and cmd[1] in ("copy", "copyto"):
        label = "upload" if cmd[1] == "copyto" else "download"
        return _RcloneStats(_ProgressEcho(log), label)
    return None


def subprocess_runner(cmd: list[str], env: dict | None = None, cwd: str | None = None, stall_s: float | None = None) -> CmdResult:
    echo = _stream_echo(cmd)
    is_rclone = bool(cmd) and Path(cmd[0]).name == "rclone"
    is_upload = is_rclone and len(cmd) > 1 and cmd[1] == "copyto"
    if stall_s is None and is_upload:
        limit = RCLONE_UPLOAD_STALL_S
    elif stall_s is None and is_rclone:
        limit = RCLONE_STALL_S
    else:
        limit = stall_s
    if echo is None and limit is None:
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, env=env, cwd=cwd)
        except FileNotFoundError as exc:
            missing = exc.filename or (cmd[0] if cmd else "command")
            return CmdResult(127, "", f"command not found: {missing}")
        return CmdResult(proc.returncode, proc.stdout, proc.stderr)
    try:
        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0, env=env, cwd=cwd, start_new_session=True
        )
    except FileNotFoundError as exc:
        missing = exc.filename or (cmd[0] if cmd else "command")
        return CmdResult(127, "", f"command not found: {missing}")
    stdout_parts: list[str] = []
    stderr_parts: list[str] = []
    activity = [time.monotonic()]
    assert proc.stdout is not None and proc.stderr is not None
    threads = [
        threading.Thread(target=_stream_pipe, args=(proc.stdout, stdout_parts, None, activity), daemon=True),
        threading.Thread(target=_stream_pipe, args=(proc.stderr, stderr_parts, echo, activity), daemon=True),
    ]
    for thread in threads:
        thread.start()
    grace = UPLOAD_STOP_GRACE_S if is_upload else STALL_STOP_GRACE_S
    returncode = proc.wait() if limit is None else _wait_or_stall(proc, activity, limit, stderr_parts, grace)
    for thread in threads:
        thread.join(timeout=2)
    return CmdResult(returncode, "".join(stdout_parts), "".join(stderr_parts))


def _stop_process_group(proc: subprocess.Popen, grace_s: float) -> None:
    """Ask rclone to exit, then kill it. A hard kill skips PikPak's upload cancel."""
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + grace_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.05)
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass


def _wait_or_stall(
    proc: subprocess.Popen,
    activity: list[float],
    stall_s: float,
    stderr_parts: list[str],
    grace_s: float = STALL_STOP_GRACE_S,
) -> int:
    """Return when the process exits. Stop it when it goes silent."""
    while True:
        code = proc.poll()
        if code is not None:
            return code
        if time.monotonic() - activity[0] > stall_s:
            stderr_parts.append(f"\nrclone stalled for {stall_s:g}s\n")
            _stop_process_group(proc, grace_s)
            return 124
        time.sleep(0.05)


def _manifest_from_lsjson(stdout: str) -> dict[str, int]:
    manifest: dict[str, int] = {}
    for item in json.loads(stdout or "[]"):
        if not isinstance(item, dict) or item.get("IsDir"):
            continue
        rel = safe_rel(str(item.get("Path") or ""))
        if rel is None or not is_video(rel):
            continue
        size = int(item.get("Size") or 0)
        if size > 0:
            manifest[rel] = size
    return manifest


def sync_remote(config: Config, runner, state: dict, only_one: bool = False) -> tuple[dict[str, int], int]:
    """Copy new videos from PikPak. History entries are not downloaded again."""
    spec = remote_spec(config.remote, config.source)
    config.local_input.mkdir(parents=True, exist_ok=True)
    listed = runner([config.rclone, "lsjson", spec, "--recursive", "--files-only", *RCLONE_FAILFAST])
    if listed.returncode != 0:
        log(f"rclone lsjson failed: {command_failure(listed, 'rclone lsjson failed')}")
        return {}, 0
    manifest = _manifest_from_lsjson(listed.stdout)
    skip = [rel for rel, size in manifest.items() if history_entry(state, rel, size)]
    keep = choose_local_pending(config, manifest, state)
    release_extra_local_videos(config, set(keep))
    needed = [rel for rel in keep if not local_video_ready(config, rel, manifest[rel])]
    if only_one:
        needed = needed[:1]
    for rel in skip:
        remove_local_source(config, rel, manifest[rel])
    if not needed:
        log(f"local queue {sum(1 for rel in keep if local_video_ready(config, rel, manifest[rel]))}/{config.local_pending_limit}, nothing to download")
        return manifest, 0
    total = sum(manifest[rel] for rel in needed)
    log(f"download {len(needed)} file(s), {total / 1e6:.0f} MB (local limit {config.local_pending_limit})")
    filter_path = exclude_filter_path(config)
    # Include only the files that fit. Excludes stay first so finished files
    # cannot match a later include. Do not also pass --include.
    write_exclude_filter(filter_path, skip, include=needed)
    copy_cmd = [
        config.rclone,
        "copy",
        spec,
        str(config.local_input),
        "--ignore-case",
        "--size-only",
        "--transfers",
        "1",
        "--filter-from",
        str(filter_path),
        *RCLONE_FAILFAST,
        "--stats",
        "10s",
        "--stats-one-line",
        "--stats-log-level",
        "NOTICE",
    ]
    copied = runner(copy_cmd)
    if copied.returncode != 0:
        log(f"rclone copy failed: {command_failure(copied, 'rclone copy failed')}")
    return manifest, len(needed)


def claim_next(
    config: Config,
    manifest: dict[str, int],
    state: dict,
    stages: tuple[str, ...] = ("restore", "upload"),
) -> Job | None:
    """Pick one video that still needs restore or upload. History skips finished paths."""
    for rel in sorted(manifest):
        size = manifest[rel]
        if safe_rel(rel) is None or not is_video(rel) or size <= 0:
            continue
        done = history_entry(state, rel, size)
        if done is not None:
            if "upload" not in stages or not config.dest or done.get("uploaded"):
                continue
            attempts = int(done.get("upload_attempts") or 0)
            if attempts >= config.max_attempts:
                continue
            out = config.local_output / str(done.get("output") or "")
            if out.is_file() and out.stat().st_size > 0:
                return Job(rel, size, "upload")
            continue
        local = config.local_input / rel
        if not local.is_file() or local.stat().st_size != size:
            continue
        failed = state["failed"].get(rel)
        if isinstance(failed, dict) and failed.get("size") == size:
            if int(failed.get("attempts") or 0) >= config.max_attempts:
                continue
        if "restore" not in stages:
            continue
        return Job(rel, size, "restore")
    return None


def _failure_detail(result: CmdResult) -> str:
    raw = result.stderr or result.stdout or "kukkiri restore failed"
    lines = [" ".join(line.split()) for line in raw.replace("\r", "\n").splitlines()]
    text = "\n".join(line for line in lines if line) or "kukkiri restore failed"
    return text[-300:]


def _nothing_to_restore(result: CmdResult) -> bool:
    text = f"{result.stderr or ''}\n{result.stdout or ''}".lower()
    return "nothing to restore" in text or "nothing to remaster" in text


def _give_up(config: Config, state: dict, rel: str, size: int, detail: str) -> None:
    """Stop retrying one video, forget it in the queue, and delete the local copy."""
    state["failed"].pop(rel, None)
    state["done"][rel] = {
        "size": size,
        "output": "",
        "uploaded": True,
        "upload_attempts": 0,
        "skipped": True,
    }
    commit_entries(config, state, {rel}, inflight="")
    remove_local_source(config, rel, size)
    remove_local_output(config, output_rel(rel))
    log(f"skipped {rel} after {config.max_attempts} failures: {detail[:200]}")


def _record_failure(state: dict, rel: str, size: int) -> None:
    entry = state["failed"].get(rel)
    if not isinstance(entry, dict) or entry.get("size") != size:
        entry = {"size": size, "attempts": 0}
    entry["attempts"] = int(entry.get("attempts") or 0) + 1
    entry["size"] = size
    state["failed"][rel] = entry
    state["done"].pop(rel, None)


def remote_object_size(config: Config, runner, remote_path: str) -> int | None:
    """Return the size of one remote file, or None when it is missing."""
    result = runner([config.rclone, "lsjson", remote_path, *RCLONE_FAILFAST])
    if result.returncode != 0:
        return None
    try:
        items = json.loads(result.stdout or "[]")
    except json.JSONDecodeError:
        return None
    if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict):
        return None
    name = remote_path.rstrip("/").split("/")[-1]
    item = items[0]
    if item.get("IsDir") or item.get("Name") != name:
        return None
    size = int(item.get("Size") or 0)
    return size or None


def _finish_upload(config: Config, state: dict, rel: str) -> None:
    done = state["done"][rel]
    done["uploaded"] = True
    commit_entries(config, state, {rel})
    log(f"uploaded {rel}")
    reclaim_uploaded(config, state)


def _delete_remote(config: Config, runner, remote_path: str) -> None:
    result = runner([config.rclone, "deletefile", remote_path, *RCLONE_FAILFAST])
    if result.returncode != 0:
        log(f"could not delete remote {remote_path}: {command_failure(result, 'rclone deletefile failed')}")


def _sibling_upload(config: Config, destination: str, got_name: str) -> str | None:
    """Return the remote path of a PikPak ``name(1)`` duplicate."""
    folder, _name = destination.rsplit("/", 1) if "/" in destination else (destination, "")
    if not got_name or "/" in got_name or got_name == destination.rsplit("/", 1)[-1]:
        return None
    if ":" in folder and "/" not in folder:
        return f"{folder}/{got_name}"
    return f"{folder}/{got_name}"


def _upload_landed(config: Config, runner, destination: str, local_size: int, detail: str) -> bool:
    """True when PikPak renamed a duplicate but the expected file is already complete."""
    match = _NAME_MISMATCH_RE.search(detail)
    if match is None:
        return False
    if remote_object_size(config, runner, destination) != local_size:
        return False
    extra = _sibling_upload(config, destination, match.group("got"))
    if extra is not None:
        log(f"removing duplicate upload {match.group('got')}")
        _delete_remote(config, runner, extra)
    return True


def _upload(config: Config, runner, state: dict, rel: str) -> bool:
    done = state["done"].get(rel)
    if not isinstance(done, dict):
        return False
    out = config.local_output / str(done.get("output") or "")
    if not out.is_file() or out.stat().st_size <= 0:
        return False
    destination = remote_file(config.remote, config.dest, str(done["output"]))
    local_size = out.stat().st_size
    existing = remote_object_size(config, runner, destination)
    if existing == local_size:
        log(f"already uploaded {done['output']}")
        _finish_upload(config, state, rel)
        return True
    if existing is not None:
        log(f"replace remote {done['output']} ({existing} bytes) with {local_size} bytes")
        _delete_remote(config, runner, destination)
    log(f"upload {done['output']}")
    result = runner([
        config.rclone, "copyto", str(out), destination,
        "--stats", "10s", "--stats-one-line", "--stats-log-level", "NOTICE",
        *RCLONE_FAILFAST,
    ])
    detail = (result.stderr or result.stdout or "rclone copyto failed").strip()
    if result.returncode != 0 and _upload_landed(config, runner, destination, local_size, detail):
        _finish_upload(config, state, rel)
        return True
    if result.returncode != 0 and _NAME_MISMATCH_RE.search(detail):
        # PikPak renamed the ticket before any bytes moved. An incomplete
        # placeholder with the real name is invisible to rclone ls, so counting
        # this burns the attempt budget in a few seconds and never uploads.
        done["uploaded"] = False
        log(f"upload renamed by pikpak {rel}; retry later without using an attempt: {detail[:300]}")
        commit_entries(config, state, {rel})
        return False
    if result.returncode != 0:
        done["uploaded"] = False
        done["upload_attempts"] = int(done.get("upload_attempts") or 0) + 1
        log(f"upload failed {rel}: {detail[:300]}")
        commit_entries(config, state, {rel})
        return False
    _finish_upload(config, state, rel)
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
    if _nothing_to_restore(result):
        if out.exists():
            out.unlink()
        state["failed"].pop(job.rel, None)
        state["done"][job.rel] = {
            "size": job.size,
            "output": "",
            "uploaded": True,
            "upload_attempts": 0,
            "skipped": True,
        }
        commit_entries(config, state, {job.rel}, inflight="")
        remove_local_source(config, job.rel, job.size)
        log(f"skipped {job.rel}: nothing to restore")
        return True
    if result.returncode != 0 or not out.is_file() or out.stat().st_size <= 0:
        if out.exists():
            out.unlink()
        _record_failure(state, job.rel, job.size)
        commit_entries(config, state, {job.rel})
        attempts = state["failed"][job.rel]["attempts"]
        detail = _failure_detail(result)
        log(f"restore failed {job.rel} attempts={attempts}: {detail}")
        if attempts >= config.max_attempts:
            _give_up(config, state, job.rel, job.size, detail)
        return False
    state["failed"].pop(job.rel, None)
    state["done"][job.rel] = {
        "size": job.size,
        "output": restored,
        "uploaded": not bool(config.dest),
        "upload_attempts": 0,
    }
    commit_entries(config, state, {job.rel}, inflight="")
    log(f"restored {job.rel}")
    remove_local_source(config, job.rel, job.size)
    if config.dest and config.role != "restore":
        return _upload(config, runner, state, job.rel)
    return True


def process_job(config: Config, runner, state: dict, job: Job) -> bool:
    if job.stage == "upload":
        return _upload(config, runner, state, job.rel)
    return _restore(config, runner, state, job)


def local_manifest(config: Config) -> dict[str, int]:
    """Sizes of complete videos already in the local inbox."""
    found: dict[str, int] = {}
    if not config.local_input.is_dir():
        return found
    for path in config.local_input.rglob("*"):
        if not path.is_file() or path.name.endswith(".partial") or not is_video(path.name):
            continue
        rel = path.relative_to(config.local_input).as_posix()
        if safe_rel(rel) is None:
            continue
        found[rel] = path.stat().st_size
    return found


def pending_upload_rels(config: Config, state: dict) -> list[str]:
    """Restored videos still on disk that have upload attempts left."""
    found = []
    for rel, done in state.get("done", {}).items():
        if not isinstance(done, dict) or done.get("uploaded") or done.get("skipped"):
            continue
        if int(done.get("upload_attempts") or 0) >= config.max_attempts:
            continue
        out = config.local_output / str(done.get("output") or "")
        if out.is_file() and out.stat().st_size > 0:
            found.append(rel)
    return sorted(found)


def waiting_upload_count(config: Config, state: dict) -> int:
    """Local restored files that are not on PikPak yet, including ones past the attempt cap."""
    count = 0
    for _rel, done in state.get("done", {}).items():
        if not isinstance(done, dict) or done.get("uploaded") or done.get("skipped"):
            continue
        out = config.local_output / str(done.get("output") or "")
        if out.is_file() and out.stat().st_size > 0:
            count += 1
    return count


def restore_allowed(config: Config, state: dict) -> bool:
    """False when finished files or low disk should stop another restore."""
    for rel in local_manifest(config):
        if restore_in_progress(config, rel) or state.get("inflight") == rel:
            return True
    if waiting_upload_count(config, state) >= PENDING_UPLOAD_LIMIT:
        return False
    try:
        free = shutil.disk_usage(config.local_output).free
    except OSError:
        free = shutil.disk_usage("/").free
    return free >= MIN_FREE_FOR_RESTORE


def _idle(config: Config, sleep_fn, idle_rounds: int) -> tuple[int, bool]:
    idle_rounds += 1
    if config.max_cycles is not None and idle_rounds >= config.max_cycles:
        return idle_rounds, True
    log(f"idle; next poll in {config.poll_seconds:g}s")
    sleep_fn(config.poll_seconds)
    return idle_rounds, False


def run_restore(config: Config, runner, sleep_fn) -> int:
    """Restore one local video at a time. Downloads and uploads stay in the other process."""
    config.local_input.mkdir(parents=True, exist_ok=True)
    config.local_output.mkdir(parents=True, exist_ok=True)
    idle_rounds = 0
    while True:
        state = load_state(config.state_path)
        if not restore_allowed(config, state):
            log(f"restore paused: {waiting_upload_count(config, state)} upload(s) waiting or disk is low")
            idle_rounds, stopped = _idle(config, sleep_fn, idle_rounds)
            if stopped:
                return 0
            continue
        job = claim_next(config, local_manifest(config), state, stages=("restore",))
        if job is None:
            idle_rounds, stopped = _idle(config, sleep_fn, idle_rounds)
            if stopped:
                return 0
            continue
        idle_rounds = 0
        state["inflight"] = job.rel
        commit_entries(config, state, set(), inflight=job.rel)
        try:
            process_job(config, runner, state, job)
        finally:
            fresh = load_state(config.state_path)
            if fresh.get("inflight") == job.rel:
                commit_entries(config, fresh, set(), inflight="")
        if config.max_cycles is not None:
            return 0


def run_transfer(config: Config, runner, sleep_fn) -> int:
    """Download, upload, and publish history. Only one rclone command runs at a time."""
    config.local_input.mkdir(parents=True, exist_ok=True)
    config.local_output.mkdir(parents=True, exist_ok=True)
    published = config.state_path.stat().st_mtime if config.state_path.is_file() else 0.0
    idle_rounds = 0
    while True:
        state = load_state(config.state_path)
        uploads = pending_upload_rels(config, state)
        copied = 0
        if uploads:
            rel = uploads[0]
            before = int(state["done"][rel].get("upload_attempts") or 0)
            uploaded = _upload(config, runner, state, rel)
            if not uploaded:
                fresh = load_state(config.state_path)
                entry = fresh.get("done", {}).get(rel, {})
                after = int(entry.get("upload_attempts") or 0) if isinstance(entry, dict) else before
                wait = UPLOAD_NAME_BACKOFF_S if after == before else UPLOAD_FAIL_BACKOFF_S
                log(f"upload backoff {wait:g}s for {rel}")
                sleep_fn(wait)
        else:
            try:
                _manifest, copied = sync_remote(config, runner, state, only_one=True)
            except Exception as exc:
                log(f"sync failed: {exc}")
                copied = 0
        mtime = config.state_path.stat().st_mtime if config.state_path.is_file() else 0.0
        if mtime > published:
            publish_state(config, runner)
            published = config.state_path.stat().st_mtime if config.state_path.is_file() else mtime
        if uploads or copied:
            idle_rounds = 0
            if config.max_cycles is not None:
                return 0
            continue
        idle_rounds, stopped = _idle(config, sleep_fn, idle_rounds)
        if stopped:
            return 0


def run(config: Config, runner=None, sleep_fn=time.sleep) -> int:
    """Poll PikPak until stopped. ``max_cycles`` limits idle polls for tests."""
    if runner is None:
        runner = subprocess_runner
    if config.role == "restore":
        return run_restore(config, runner, sleep_fn)
    if config.role == "transfer":
        return run_transfer(config, runner, sleep_fn)
    config.local_input.mkdir(parents=True, exist_ok=True)
    config.local_output.mkdir(parents=True, exist_ok=True)
    state = load_state(config.state_path)
    log(f"history {config.state_path} processed={len(state['done'])}")
    idle_rounds = 0
    while True:
        reclaim_uploaded(config, state)
        try:
            manifest, _copied = sync_remote(config, runner, state)
        except Exception as exc:
            log(f"sync failed: {exc}")
            manifest = {}
        processed = False
        while True:
            job = claim_next(config, manifest, state)
            if job is None:
                break
            process_job(config, runner, state, job)
            publish_state(config, runner)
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
    parser.add_argument(
        "--state",
        default=os.environ.get("STATE_PATH", "/root/work/state.json"),
        help="JSON history of processed queue files",
    )
    parser.add_argument("--kukkiri", default=os.environ.get("KUKKIRI_BIN", "kukkiri"))
    parser.add_argument("--model", default=os.environ.get("KUKKIRI_MODEL", "kiyo-v4"))
    parser.add_argument("--weights", default=os.environ.get("KUKKIRI_WEIGHTS", ""), help="Kukkiri weights directory")
    parser.add_argument("--poll", type=float, default=float(os.environ.get("POLL_SECONDS", "10")))
    parser.add_argument("--max-attempts", type=int, default=3, help="Skip a video after this many restore failures")
    parser.add_argument("--max-cycles", type=int, default=None, help="Stop after this many idle polls (tests)")
    parser.add_argument("--rclone", default=os.environ.get("RCLONE_BIN", "rclone"))
    parser.add_argument(
        "--role",
        choices=("all", "restore", "transfer"),
        default="all",
        help="all runs the whole queue in one process; restore and transfer split that work",
    )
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
        local_pending_limit=LOCAL_PENDING_LIMIT,
        role=args.role,
    )


def main(argv: list[str] | None = None) -> int:
    config = parse_args(argv)
    requested = config.kukkiri
    resolved = resolve_executable(requested, kukkiri_search_paths())
    if resolved != requested and not is_runnable(requested):
        log(f"kukkiri binary {requested} not found; using {resolved}")
    config.kukkiri = resolved
    if not is_runnable(config.kukkiri):
        log(f"kukkiri binary not found: {requested}")
        return 1
    try:
        return run(config)
    except KeyboardInterrupt:
        log("stopped")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
