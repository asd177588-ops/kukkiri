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
    def __init__(self, remote, fail_jasna=0, fail_uploads=0, truncate=None):
        self.remote = dict(remote)
        self.fail_jasna = fail_jasna
        self.fail_uploads = fail_uploads
        self.truncate = set(truncate or ())
        self.jasna_calls = []
        self.uploads = []
        self.envs = []

    def __call__(self, cmd, env=None, cwd=None):
        self.envs.append(env)
        if Path(cmd[0]).name == "rclone":
            return self._rclone(cmd)
        return self._jasna(cmd)

    def _rclone(self, cmd):
        op = cmd[1]
        if op == "copy":
            dest = Path(cmd[3])
            dest.mkdir(parents=True, exist_ok=True)
            for rel, data in self.remote.items():
                if worker.safe_rel(rel) is None or not worker.is_video(rel):
                    continue
                target = dest / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                payload = data[:1] if rel in self.truncate else data
                if not target.exists() or target.stat().st_size != len(payload):
                    target.write_bytes(payload)
            return worker.CmdResult(0)
        if op == "lsjson":
            items = [
                {"Path": rel, "Name": Path(rel).name, "Size": len(data), "IsDir": False}
                for rel, data in sorted(self.remote.items())
            ]
            return worker.CmdResult(0, json.dumps(items))
        if op == "copyto":
            if self.fail_uploads > 0:
                self.fail_uploads -= 1
                return worker.CmdResult(1, "", "upload failed")
            self.uploads.append((cmd[2], cmd[3]))
            return worker.CmdResult(0)
        return worker.CmdResult(1, "", f"unknown rclone op {op}")

    def _jasna(self, cmd):
        self.jasna_calls.append(cmd)
        flag = "--output" if "--output" in cmd else "-o"
        out = Path(cmd[cmd.index(flag) + 1])
        out.parent.mkdir(parents=True, exist_ok=True)
        if self.fail_jasna > 0:
            self.fail_jasna -= 1
            out.write_bytes(b"partial")
            return worker.CmdResult(1, "", "jasna failed")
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
        )
        values.update(overrides)
        return worker.Config(**values)

    def test_restores_uploads_and_skips_on_second_run(self):
        remote = {"clip.mp4": b"video-bytes", "nested/clip.mkv": b"nested-bytes", "notes.txt": b"skip"}
        fake = FakeRclone(remote)
        config = self.config(weights="/root/kukkiri-weights")
        self.assertEqual(worker.run(config, fake, self.sleeps.append), 0)
        self.assertEqual(len(fake.jasna_calls), 2)
        for call in fake.jasna_calls:
            joined = " ".join(call)
            self.assertNotIn("JASNA_LICENSE_CODE", joined)
            self.assertEqual(call[1], "restore")
            self.assertIn("-o", call)
            self.assertEqual(call[call.index("--model") + 1], "kiyo-v4")
            self.assertEqual(call[call.index("--weights") + 1], "/root/kukkiri-weights")
        self.assertEqual(
            sorted(remote_path for _local, remote_path in fake.uploads),
            ["pikpak:done/clip_restored.mp4", "pikpak:done/nested/clip_restored.mp4"],
        )
        self.assertTrue((self.root / "output" / "clip_restored.mp4").is_file())
        self.assertFalse(self.sleeps)
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])
        again = FakeRclone(remote)
        self.assertEqual(worker.run(config, again, self.sleeps.append), 0)
        self.assertEqual(again.jasna_calls, [])
        self.assertEqual(again.uploads, [])

    def test_skips_partial_download_and_unsafe_path(self):
        remote = {"partial.mp4": b"0123456789", "../escape.mp4": b"nope"}
        fake = FakeRclone(remote, truncate={"partial.mp4"})
        config = self.config()
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(fake.jasna_calls, [])
        self.assertEqual(fake.uploads, [])
        self.assertFalse((self.root.parent / "escape.mp4").exists())

    def test_retries_restore_then_stops(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes"}, fail_jasna=5)
        config = self.config()
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(len(fake.jasna_calls), 2)
        self.assertEqual(fake.uploads, [])
        self.assertFalse((self.root / "output" / "clip_restored.mp4").exists())
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertEqual(state["failed"]["clip.mp4"]["attempts"], 2)
        self.assertNotIn("clip.mp4", state["done"])

    def test_upload_failure_retries_without_another_restore(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes"}, fail_uploads=1)
        config = self.config()
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(len(fake.jasna_calls), 1)
        self.assertEqual(len(fake.uploads), 1)
        state = json.loads(config.state_path.read_text(encoding="utf-8"))
        self.assertTrue(state["done"]["clip.mp4"]["uploaded"])

    def test_idle_poll_sleeps_only_when_empty(self):
        fake = FakeRclone({})
        config = self.config(max_cycles=2)
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(self.sleeps, [10])

    def test_local_only_when_dest_empty(self):
        fake = FakeRclone({"clip.mp4": b"video-bytes"})
        config = self.config(dest="")
        worker.run(config, fake, self.sleeps.append)
        self.assertEqual(len(fake.jasna_calls), 1)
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
