# SPDX-FileCopyrightText: Kruk2 and contributors
# SPDX-License-Identifier: AGPL-3.0-only

"""CPU-only tests for the PikPak to Kukkiri worker. No rclone, GPU, or network."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import pikpak_ltx_worker as worker


class FakeRclone:
    def __init__(self, remote, fail_restore=0, fail_uploads=0, truncate=None, fail_copy=0, skip_restore=False):
        self.remote = dict(remote)
        self.fail_restore = fail_restore
        self.fail_uploads = fail_uploads
        self.truncate = set(truncate or ())
        self.fail_copy = fail_copy
        self.skip_restore = skip_restore
        self.restore_calls = []
        self.uploads = []
        self.state_uploads = []
        self.dest_files = {}
        self.deleted = []
        self.envs = []
        self.commands = []

    def __call__(self, cmd, env=None, cwd=None):
        self.envs.append(env)
        self.commands.append(list(cmd))
        if Path(cmd[0]).name == "rclone":
            return self._rclone(cmd)
        return self._restore(cmd)

    def _excluded(self, cmd) -> set[str]:
        if "--filter-from" not in cmd:
            return set()
        path = Path(cmd[cmd.index("--filter-from") + 1])
        found = set()
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.startswith("- /"):
                continue
            pattern = line[3:]
            chars = []
            index = 0
            while index < len(pattern):
                if pattern[index] == "\\" and index + 1 < len(pattern):
                    chars.append(pattern[index + 1])
                    index += 2
                else:
                    chars.append(pattern[index])
                    index += 1
            found.add("".join(chars))
        return found

    def _included(self, cmd) -> set[str] | None:
        if "--filter-from" not in cmd:
            return None
        path = Path(cmd[cmd.index("--filter-from") + 1])
        found = set()
        explicit = False
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.startswith("+ /"):
                continue
            explicit = True
            pattern = line[3:]
            chars = []
            index = 0
            while index < len(pattern):
                if pattern[index] == "\\" and index + 1 < len(pattern):
                    chars.append(pattern[index + 1])
                    index += 2
                else:
                    chars.append(pattern[index])
                    index += 1
            found.add("".join(chars))
        return found if explicit else None

    def _rclone(self, cmd):
        op = cmd[1]
        if op == "copy":
            if self.fail_copy > 0:
                self.fail_copy -= 1
                return worker.CmdResult(1, "", "directory not found")
            dest = Path(cmd[3])
            dest.mkdir(parents=True, exist_ok=True)
            excluded = self._excluded(cmd)
            included = self._included(cmd)
            for rel, data in self.remote.items():
                if rel in excluded or worker.safe_rel(rel) is None or not worker.is_video(rel):
                    continue
                if included is not None and rel not in included:
                    continue
                target = dest / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                payload = data[:1] if rel in self.truncate else data
                if not target.exists() or target.stat().st_size != len(payload):
                    target.write_bytes(payload)
            return worker.CmdResult(0)
        if op == "lsjson" and cmd[2] in self.dest_files:
            size = self.dest_files[cmd[2]]
            name = cmd[2].split("/")[-1]
            return worker.CmdResult(0, json.dumps([{"Path": name, "Name": name, "Size": size, "IsDir": False}]))
        if op == "deletefile":
            self.deleted.append(cmd[2])
            self.dest_files.pop(cmd[2], None)
            return worker.CmdResult(0)
        if op == "lsjson":
            items = [
                {"Path": rel, "Name": Path(rel).name, "Size": len(data), "IsDir": False}
                for rel, data in sorted(self.remote.items())
            ]
            return worker.CmdResult(0, json.dumps(items))
        if op == "copyto":
            dest = cmd[3]
            if dest.endswith("/state.json") or dest.endswith(":state.json"):
                self.state_uploads.append((cmd[2], dest, Path(cmd[2]).read_bytes()))
                return worker.CmdResult(0)
            if self.fail_uploads > 0:
                self.fail_uploads -= 1
                message = getattr(self, "upload_error", "") or "upload failed"
                if "name mismatch" in message and getattr(self, "mismatch_lands", True):
                    self.dest_files[dest] = Path(cmd[2]).stat().st_size
                return worker.CmdResult(1, "", message)
            self.dest_files[dest] = Path(cmd[2]).stat().st_size
            self.uploads.append((cmd[2], cmd[3]))
            return worker.CmdResult(0)
        return worker.CmdResult(1, "", f"unknown rclone op {op}")

    def _restore(self, cmd):
        self.restore_calls.append(cmd)
        flag = "--output" if "--output" in cmd else "-o"
        out = Path(cmd[cmd.index(flag) + 1])
        out.parent.mkdir(parents=True, exist_ok=True)
        if self.fail_restore > 0:
            self.fail_restore -= 1
            out.write_bytes(b"partial")
            return worker.CmdResult(1, "", "restore failed")
        if getattr(self, "skip_restore", False):
            return worker.CmdResult(1, "", "skipped: nothing to restore (nothing to remaster)")
        out.write_bytes(b"restored-video")
        return worker.CmdResult(0)


class WorkerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.sleeps = []

    def tearDown(self):
        self.tmp.cleanup()

    def config(self, **overrides):
        values = dict(
            remote="pikpak",
            source="incoming",
            dest="done",
            local_input=self.root / "input",
            local_output=self.root / "output",
            state_path=self.root / "state.json",
            kukkiri=str(self.root / "kukkiri-venv" / "bin" / "kukkiri"),
            model="kiyo-v4",
            weights="",
            poll_seconds=10,
            max_attempts=2,
            max_cycles=1,
            log_level="info",
            rclone="rclone",
            local_pending_limit=3,
        )
        values.update(overrides)
        return worker.Config(**values)

    def test_restores_uploads_and_skips_on_second_run(self):
        remote = {"clip.mp4": b"video-bytes", "nested/clip.mkv": b"nested-bytes", "notes.txt": b"skip"}
        fake = FakeRclone(remote)
        config = self.config(weights="/root/kukkiri-weights")
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(len(fake.restore_calls), 2)
        for call in fake.restore_calls:
            self.assertEqual(call[1], "restore")
            self.assertIn("-o", call)
            self.assertEqual(call[call.index("--model") + 1], "kiyo-v4")
            self.assertEqual(call[call.index("--weights") + 1], "/root/kukkiri-weights")
        self.assertEqual(
            sorted(remote_path for _local, remote_path in fake.uploads),
            ["pikpak:done/clip_restored.mp4", "pikpak:done/nested/clip_restored.mp4"],
        )
        self.assertFalse((self.root / "output" / "clip_restored.mp4").exists())
        self.assertFalse((config.local_input / "clip.mp4").exists())
        self.assertFalse((config.local_input / "nested" / "clip.mkv").exists())
        self.assertFalse(self.sleeps)
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])
        again = FakeRclone(remote)
        self.assertEqual(worker.run(config, again, self.sleeps.append), 0)
        self.assertEqual(again.restore_calls, [])
        self.assertEqual(again.uploads, [])
        self.assertEqual(again.state_uploads, [])
        self.assertTrue(fake.state_uploads)
        self.assertTrue(all(dest == "pikpak:incoming/state.json" for _src, dest, _body in fake.state_uploads))
        saved = json.loads(fake.state_uploads[-1][2])
        self.assertIn("clip.mp4", saved["done"])
        self.assertIn("nested/clip.mkv", saved["done"])
        self.assertFalse(any(cmd[1] == "copy" for cmd in again.commands))
        self.assertFalse((config.local_input / "clip.mp4").exists())

    def test_skips_partial_download_and_unsafe_path(self):
        remote = {"partial.mp4": b"0123456789", "../escape.mp4": b"nope"}
        fake = FakeRclone(remote, truncate={"partial.mp4"})
        config = self.config()
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(fake.restore_calls, [])
        self.assertEqual(fake.uploads, [])
        self.assertFalse((self.root.parent / "escape.mp4").exists())

    def test_retries_restore_then_stops(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes"}, fail_restore=5)
        config = self.config(max_attempts=3)
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(len(fake.restore_calls), 3)
        self.assertEqual(fake.uploads, [])
        self.assertFalse((self.root / "output" / "clip_restored.mp4").exists())
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertNotIn("clip.mp4", state["failed"])
        self.assertTrue(state["done"]["clip.mp4"]["skipped"])
        self.assertFalse((config.local_input / "clip.mp4").exists())
        again = FakeRclone({"clip.mp4": b"video-bytes"}, fail_restore=5)
        self.assertEqual(worker.run(config, again, self.sleeps.append), 0)
        self.assertEqual(again.restore_calls, [])

    def test_upload_skips_when_dest_already_has_the_same_size(self):
        config = self.config()
        source = config.local_input / "clip.mp4"
        output = config.local_output / "clip_restored.mp4"
        source.parent.mkdir(parents=True)
        output.parent.mkdir(parents=True)
        source.write_bytes(b"video-bytes")
        output.write_bytes(b"restored-video")
        config.state_path.write_text(json.dumps({
            "done": {"clip.mp4": {"size": source.stat().st_size, "output": "clip_restored.mp4",
                                  "uploaded": False, "upload_attempts": 0}},
            "failed": {},
        }), encoding="utf-8")
        fake = FakeRclone({"clip.mp4": b"video-bytes"})
        fake.dest_files["pikpak:done/clip_restored.mp4"] = output.stat().st_size
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(fake.uploads, [])
        self.assertFalse(output.exists())
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])

    def test_name_mismatch_keeps_the_complete_remote_file(self):
        config = self.config()
        source = config.local_input / "clip.mp4"
        output = config.local_output / "clip_restored.mp4"
        source.parent.mkdir(parents=True)
        output.parent.mkdir(parents=True)
        source.write_bytes(b"video-bytes")
        output.write_bytes(b"restored-video")
        config.state_path.write_text(json.dumps({
            "done": {"clip.mp4": {"size": source.stat().st_size, "output": "clip_restored.mp4",
                                  "uploaded": False, "upload_attempts": 0}},
            "failed": {},
        }), encoding="utf-8")
        fake = FakeRclone({"clip.mp4": b"video-bytes"})
        fake.fail_uploads = 1
        fake.upload_error = (
            'ERROR : clip_restored.mp4: Failed to copy: uploaded file name mismatch: '
            'expected "clip_restored.mp4", got "clip_restored(1).mp4"'
        )
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(fake.uploads, [])
        self.assertIn("pikpak:done/clip_restored(1).mp4", fake.deleted)
        self.assertFalse(output.exists())
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])

    def test_name_mismatch_without_a_complete_file_keeps_the_attempt(self):
        config = self.config(max_cycles=1)
        config.role = "transfer"
        output = config.local_output / "clip_restored.mp4"
        output.parent.mkdir(parents=True)
        output.write_bytes(b"restored-video")
        config.state_path.write_text(json.dumps({
            "done": {"clip.mp4": {"size": 11, "output": "clip_restored.mp4",
                                  "uploaded": False, "upload_attempts": 0}},
            "failed": {},
        }), encoding="utf-8")
        fake = FakeRclone({})
        fake.fail_uploads = 3
        fake.mismatch_lands = False
        fake.upload_error = (
            'ERROR : clip_restored.mp4: Failed to copy: uploaded file name mismatch: '
            'expected "clip_restored.mp4", got "clip_restored(1).mp4"'
        )
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(fake.uploads, [])
        self.assertTrue(output.is_file())
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertFalse(state["done"]["clip.mp4"]["uploaded"])
        self.assertEqual(state["done"]["clip.mp4"]["upload_attempts"], 0)
        self.assertEqual(self.sleeps, [worker.UPLOAD_NAME_BACKOFF_S])

    def test_transfer_upload_failure_backs_off_and_counts_the_attempt(self):
        config = self.config(max_cycles=1)
        config.role = "transfer"
        output = config.local_output / "clip_restored.mp4"
        output.parent.mkdir(parents=True)
        output.write_bytes(b"restored-video")
        config.state_path.write_text(json.dumps({
            "done": {"clip.mp4": {"size": 11, "output": "clip_restored.mp4",
                                  "uploaded": False, "upload_attempts": 0}},
            "failed": {},
        }), encoding="utf-8")
        fake = FakeRclone({})
        fake.fail_uploads = 1
        fake.upload_error = "rclone copyto failed"
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertEqual(state["done"]["clip.mp4"]["upload_attempts"], 1)
        self.assertEqual(self.sleeps, [worker.UPLOAD_FAIL_BACKOFF_S])
        self.assertTrue(output.is_file())

    def test_upload_failure_retries_without_another_restore(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes"}, fail_uploads=1)
        config = self.config()
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(len(fake.restore_calls), 1)
        self.assertEqual(len(fake.uploads), 1)
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])
        self.assertFalse((config.local_input / "clip.mp4").exists())

    def test_reclaims_uploaded_copies_left_on_disk(self):
        config = self.config()
        config.local_input.mkdir(parents=True)
        config.local_output.mkdir(parents=True)
        source = config.local_input / "clip.mp4"
        output = config.local_output / "clip_restored.mp4"
        source.write_bytes(b"video-bytes")
        output.write_bytes(b"restored-video")
        job = Path(str(output) + ".kukkiri-job")
        job.mkdir()
        (job / "part000.h264").write_bytes(b"part")
        worker.save_state(config.state_path, {
            "done": {
                "clip.mp4": {
                    "size": len(b"video-bytes"),
                    "output": "clip_restored.mp4",
                    "uploaded": True,
                    "upload_attempts": 0,
                }
            },
            "failed": {},
        })
        fake = FakeRclone({"clip.mp4": b"video-bytes"})
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(fake.restore_calls, [])
        self.assertEqual(fake.uploads, [])
        self.assertFalse(source.exists())
        self.assertFalse(output.exists())
        self.assertFalse(job.exists())

    def test_history_skips_redownload_and_accepts_a_new_file(self):
        remote = {"clip.mp4": b"video-bytes", "weird[name].mp4": b"weird-bytes"}
        config = self.config()
        self.assertEqual(worker.run(config, FakeRclone(remote), self.sleeps.append), 0)
        self.assertFalse((config.local_input / "clip.mp4").exists())
        remote["new.mp4"] = b"new-bytes"
        again = FakeRclone(remote)
        self.assertEqual(worker.run(config, again, self.sleeps.append), 0)
        self.assertEqual(len(again.restore_calls), 1)
        self.assertTrue(str(again.restore_calls[0][2]).endswith("new.mp4"))
        self.assertFalse((config.local_input / "clip.mp4").exists())
        self.assertFalse((config.local_input / "new.mp4").exists())
        copy = next(cmd for cmd in again.commands if cmd[1] == "copy")
        rules = Path(copy[copy.index("--filter-from") + 1]).read_text(encoding="utf-8")
        self.assertIn("- /clip.mp4", rules)
        self.assertIn("- /weird\\[name\\].mp4", rules)
        self.assertLess(rules.index("- /clip.mp4"), rules.index("+ /new.mp4"))
        self.assertTrue(rules.endswith("- *\n"))
        self.assertNotIn("--include", copy)

    def test_restore_role_does_not_download_or_upload(self):
        config = self.config(max_cycles=1)
        config.role = "restore"
        source = config.local_input / "clip.mp4"
        source.parent.mkdir(parents=True)
        source.write_bytes(b"video-bytes")
        fake = FakeRclone({"clip.mp4": b"video-bytes"})
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(len(fake.restore_calls), 1)
        self.assertEqual(fake.uploads, [])
        self.assertFalse(any(cmd[1] == "copy" for cmd in fake.commands))
        output = config.local_output / "clip_restored.mp4"
        self.assertTrue(output.is_file())
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertFalse(state["done"]["clip.mp4"]["uploaded"])
        self.assertEqual(state.get("inflight"), "")

    def test_transfer_role_uploads_without_restore(self):
        config = self.config(max_cycles=1)
        config.role = "transfer"
        output = config.local_output / "clip_restored.mp4"
        output.parent.mkdir(parents=True)
        output.write_bytes(b"restored-video")
        config.state_path.write_text(json.dumps({
            "done": {"clip.mp4": {"size": 11, "output": "clip_restored.mp4", "uploaded": False, "upload_attempts": 0}},
            "failed": {},
        }), encoding="utf-8")
        fake = FakeRclone({"clip.mp4": b"video-bytes"})
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(fake.restore_calls, [])
        self.assertEqual(len(fake.uploads), 1)
        self.assertFalse(output.exists())
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])

    def test_restore_pauses_while_two_uploads_wait(self):
        config = self.config(max_cycles=1)
        config.role = "restore"
        source = config.local_input / "clip.mp4"
        source.parent.mkdir(parents=True)
        source.write_bytes(b"video-bytes")
        done = {}
        for name in ("a.mp4", "b.mp4"):
            out = config.local_output / f"{name[:-4]}_restored.mp4"
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(b"restored-video")
            done[name] = {"size": 3, "output": out.name, "uploaded": False, "upload_attempts": 0}
        config.state_path.write_text(json.dumps({"done": done, "failed": {}}), encoding="utf-8")
        fake = FakeRclone({})
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(fake.restore_calls, [])

    def test_restore_pauses_when_failed_uploads_still_occupy_disk(self):
        config = self.config(max_cycles=1, max_attempts=2)
        config.role = "restore"
        source = config.local_input / "clip.mp4"
        source.parent.mkdir(parents=True)
        source.write_bytes(b"video-bytes")
        done = {}
        for name in ("a.mp4", "b.mp4"):
            out = config.local_output / f"{name[:-4]}_restored.mp4"
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(b"restored-video")
            done[name] = {"size": 3, "output": out.name, "uploaded": False, "upload_attempts": 2}
        config.state_path.write_text(json.dumps({"done": done, "failed": {}}), encoding="utf-8")
        fake = FakeRclone({})
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(fake.restore_calls, [])

    def test_inflight_file_is_kept_when_the_queue_is_trimmed(self):
        config = self.config()
        config.local_input.mkdir(parents=True)
        state = {"done": {}, "failed": {}, "inflight": "clip4.mp4"}
        manifest = {}
        for index in range(5):
            rel = f"clip{index}.mp4"
            path = config.local_input / rel
            path.write_bytes(b"12345")
            manifest[rel] = 5
        keep = worker.choose_local_pending(config, manifest, state)
        self.assertIn("clip4.mp4", keep)
        self.assertEqual(len(keep), 3)
        worker.release_extra_local_videos(config, set(keep))
        self.assertTrue((config.local_input / "clip4.mp4").is_file())

    def test_local_queue_stops_at_three_pending_files(self):
        remote = {f"clip{i}.mp4": f"video-{i}".encode() for i in range(5)}
        config = self.config(max_cycles=1)
        for rel in ("clip3.mp4", "clip4.mp4"):
            (config.local_input).mkdir(parents=True, exist_ok=True)
            (config.local_input / rel).write_bytes(remote[rel])
        fake = FakeRclone(remote)
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        left = sorted(path.name for path in config.local_input.glob("*.mp4"))
        self.assertEqual(left, [])
        copied = [cmd for cmd in fake.commands if cmd[1] == "copy"]
        self.assertEqual(len(copied), 1)
        rules = Path(copied[0][copied[0].index("--filter-from") + 1]).read_text(encoding="utf-8")
        self.assertIn("+ /clip0.mp4", rules)
        self.assertIn("+ /clip2.mp4", rules)
        self.assertNotIn("+ /clip3.mp4", rules)
        self.assertEqual(len(fake.restore_calls), 3)

    def test_rclone_copy_failure_continues_and_restores_local_files(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes", "new.mp4": b"new-bytes"}, fail_copy=1)
        config = self.config(max_cycles=1)
        config.local_input.mkdir(parents=True)
        (config.local_input / "clip.mp4").write_bytes(b"video-bytes")
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(len(fake.restore_calls), 1)
        self.assertTrue(str(fake.restore_calls[0][2]).endswith("clip.mp4"))
        copy = next(cmd for cmd in fake.commands if cmd[1] == "copy")
        self.assertIn("--timeout", copy)
        self.assertEqual(copy[copy.index("--retries") + 1], "1")
        self.assertEqual(self.sleeps, [])

    def test_stalled_rclone_is_killed(self):
        script = self.root / "rclone"
        script.write_text("#!/bin/sh\nsleep 5\n", encoding="utf-8")
        script.chmod(0o755)
        result = worker.subprocess_runner([str(script), "lsjson", "pikpak:queue"], stall_s=0.3)
        self.assertEqual(result.returncode, 124)
        self.assertIn("stalled", result.stderr)

    def test_nothing_to_restore_is_forgotten_and_deleted(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes"}, skip_restore=True)
        config = self.config(max_cycles=1)
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["skipped"])
        self.assertNotIn("clip.mp4", state["failed"])
        self.assertFalse((config.local_input / "clip.mp4").exists())
        again = FakeRclone({"clip.mp4": b"video-bytes"}, skip_restore=True)
        self.assertEqual(worker.run(config, again, self.sleeps.append), 0)
        self.assertEqual(again.restore_calls, [])
        self.assertFalse((config.local_input / "clip.mp4").exists())

    def test_idle_poll_sleeps_only_when_empty(self):
        fake = FakeRclone({})
        config = self.config(max_cycles=2)
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(self.sleeps, [10])

    def test_local_only_when_dest_empty(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes"})
        config = self.config(dest="")
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(len(fake.restore_calls), 1)
        self.assertEqual(fake.uploads, [])
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])

    def test_remote_spec_and_safe_rel(self):
        self.assertEqual(worker.remote_spec("pikpak", "incoming"), "pikpak:incoming")
        self.assertEqual(worker.remote_file("pikpak", "done", "a/b_restored.mp4"), "pikpak:done/a/b_restored.mp4")
        self.assertIsNone(worker.safe_rel("../x.mp4"))
        self.assertIsNone(worker.safe_rel("/tmp/x.mp4"))
        with self.assertRaises(ValueError):
            worker.remote_spec("pikpak:incoming", "folder")

    def test_resolve_executable_uses_fallback_when_requested_is_missing(self):
        missing = self.root / "missing" / "kukkiri"
        fallback = self.root / "venv" / "bin" / "kukkiri"
        fallback.parent.mkdir(parents=True)
        fallback.write_text("#!/bin/sh\n", encoding="utf-8")
        fallback.chmod(0o755)
        self.assertEqual(worker.resolve_executable(str(missing), [fallback]), str(fallback))
        self.assertFalse(worker.is_runnable(str(missing)))
        self.assertTrue(worker.is_runnable(str(fallback)))
        self.assertEqual(worker.resolve_executable(str(fallback), [self.root / "other"]), str(fallback))

    def test_progress_lines_follow_carriage_returns(self):
        clock = {"now": 0.0}
        printed = []
        echo = worker._ProgressEcho(printed.append, clock=lambda: clock["now"], min_interval=10)
        echo.feed("UserWarning: ignore this\n")
        echo.feed("check: mosaic on 74.6% of keyframes\n")
        echo.feed("\rpreparing:   0.0%   \rpreparing:   0.4%   \r")
        clock["now"] = 10
        echo.feed("\rpreparing:   0.6%   \r")
        echo.feed("\rremaster:  12.0%, 8.0 min left, 6 fps   \r")
        echo.finish()
        self.assertEqual(
            printed,
            [
                "check: mosaic on 74.6% of keyframes",
                "preparing: 0.0%",
                "preparing: 0.6%",
                "remaster: 12.0%, 8.0 min left, 6 fps",
            ],
        )

    def test_download_progress_is_throttled(self):
        clock = {"now": 0.0}
        printed = []
        echo = worker._ProgressEcho(printed.append, clock=lambda: clock["now"], min_interval=10)
        echo.feed("\rdownload:   0.4%   \rdownload:   1.0%   \r")
        echo.finish()
        self.assertEqual(printed, ["download: 0.4%", "download: 1.0%"])

    def test_rclone_stats_become_download_lines(self):
        printed = []
        stats = worker._RcloneStats(worker._ProgressEcho(printed.append, min_interval=0))
        stats.feed(
            "2026/12/21 15:09:16 NOTICE: 8 MiB / 20 MiB, 40%, 4 MiB/s, ETA 3s\r"
            "NOTICE: file.mp4: Copied (new)\n"
            "ERROR: pikpak: listing failed\n"
        )
        stats.finish()
        self.assertEqual(
            printed,
            ["download: 40.0%, 8 MiB / 20 MiB, 4 MiB/s, ETA 3s", "ERROR: pikpak: listing failed"],
        )
        sample = "2026/12/21 15:09:16 NOTICE:         8 MiB / 8 MiB, 100%, 0 B/s, ETA -"
        self.assertEqual(
            worker.normalize_rclone_line(sample),
            "download: 100.0%, 8 MiB / 8 MiB, 0 B/s",
        )

    def test_rclone_copy_streams_stats(self):
        import contextlib
        import io

        script = self.root / "rclone"
        script.write_text(
            "#!/bin/sh\n"
            "printf '%b' 'NOTICE: 1 MiB / 4 MiB, 25%, 1 MiB/s, ETA 3s\\rNOTICE: 4 MiB / 4 MiB, 100%, 1 MiB/s, ETA -\\n' >&2\n"
            "exit 0\n",
            encoding="utf-8",
        )
        script.chmod(0o755)
        shown = io.StringIO()
        with contextlib.redirect_stdout(shown):
            result = worker.subprocess_runner([str(script), "copy", "remote:", "local"])
        self.assertEqual(result.returncode, 0)
        text = shown.getvalue()
        self.assertIn("download: 25.0%, 1 MiB / 4 MiB, 1 MiB/s, ETA 3s", text)
        self.assertIn("download: 100.0%, 4 MiB / 4 MiB, 1 MiB/s", text)

    def test_restore_streams_progress(self):
        import contextlib
        import io

        script = self.root / "fake-kukkiri"
        script.write_text(
            "#!/bin/sh\n"
            "printf '%b' 'check: ready\\n\\rpreparing:   0.0%   \\rremaster:   3.0%, 1.0 min left   \\n' >&2\n"
            "exit 0\n",
            encoding="utf-8",
        )
        script.chmod(0o755)
        hidden = io.StringIO()
        with contextlib.redirect_stdout(hidden):
            quiet = worker.subprocess_runner([str(script), "check"])
        self.assertEqual(quiet.returncode, 0)
        self.assertNotIn("remaster:", hidden.getvalue())
        shown = io.StringIO()
        with contextlib.redirect_stdout(shown):
            result = worker.subprocess_runner([str(script), "restore"])
        self.assertEqual(result.returncode, 0)
        text = shown.getvalue()
        self.assertIn("check: ready", text)
        self.assertIn("preparing: 0.0%", text)
        self.assertIn("remaster: 3.0%, 1.0 min left", text)

    def test_missing_command_is_a_result_not_a_crash(self):
        result = worker.subprocess_runner([str(self.root / "no-such-kukkiri"), "restore"])
        self.assertEqual(result.returncode, 127)
        self.assertIn("command not found", result.stderr)

    def test_parse_args_requires_source(self):
        with self.assertRaises(SystemExit):
            worker.parse_args([])
        config = worker.parse_args(["--source", "incoming", "--poll", "10", "--max-cycles", "1"])
        self.assertEqual(config.source, "incoming")
        self.assertEqual(config.model, "kiyo-v4")
        self.assertEqual(config.kukkiri, "kukkiri")
        self.assertEqual(config.poll_seconds, 10)


if __name__ == "__main__":
    unittest.main()
