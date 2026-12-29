# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise checkpoint collection while the controller rotates manifests."""
import json
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from observe import Observer


class CheckpointInventory(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name)
        cluster = SimpleNamespace(shared=self.output / "shared", directory=self.output / "case")
        self.root = cluster.shared / "ckpt" / "job"
        self.manifests = self.root / "manifests"
        self.manifests.mkdir(parents=True)
        self.observer = Observer(cluster, self.output)

    def publish(self, step):
        shards = []
        for rank in range(4):
            path = self.root / f"shards/{step:08d}/a1/stage-{rank}"
            path.mkdir(parents=True)
            for name in ("extra.json", "model.safetensors", "optim.safetensors"):
                (path / name).write_text(f"{step}-{rank}")
            shards.append({"dir": str(path.relative_to(self.root))})
        manifest = self.manifests / f"{step:08d}.json"
        manifest.write_text(json.dumps({"step": step, "attempt_id": "a1", "shards": shards}))
        return manifest

    def test_retention_between_listing_and_open(self):
        old = self.publish(1)
        self.publish(3)
        self.publish(5)
        self.observer.checkpoint_inventory("job")
        read = Path.read_text

        def rotate(path):
            if path == old:
                self.publish(7)
                old.unlink()
                shutil.rmtree(self.root / "shards/00000001")
            return read(path)

        with patch.object(Path, "read_text", rotate), patch("observe.time.monotonic_ns", side_effect=[100, 200]):
            snap = self.observer.checkpoint_inventory("job")
        self.assertEqual(snap["at_ns"], 200)
        self.assertEqual(snap["manifests"], ["00000003.json", "00000005.json", "00000007.json"])
        self.assertEqual([row["step"] for row in self.observer.commits], [1, 3, 5, 7])
        self.assertEqual(self.observer.commits[-1]["first_inventory_ns"], 200)
        saved = self.output / self.observer.commits[0]["shards_copy"]
        self.assertEqual((saved / "shards/00000001/a1/stage-3/optim.safetensors").read_text(), "1-3")

    def test_unseen_manifest_must_not_be_skipped(self):
        self.publish(1)
        with patch.object(Path, "read_text", side_effect=FileNotFoundError), self.assertRaises(FileNotFoundError):
            self.observer.checkpoint_inventory("job")
        self.assertFalse(self.observer.commit_keys)

    def test_retry_is_bounded_for_reappearing_path(self):
        self.publish(1)
        self.observer.checkpoint_inventory("job")
        with patch.object(Path, "read_text", side_effect=FileNotFoundError) as read:
            with self.assertRaises(FileNotFoundError):
                self.observer.checkpoint_inventory("job")
            self.assertEqual(read.call_count, 2)

    def test_incomplete_shard_is_not_recorded(self):
        self.publish(1)
        (self.root / "shards/00000001/a1/stage-3/optim.safetensors").unlink()
        with self.assertRaisesRegex(ValueError, "not regular"):
            self.observer.checkpoint_inventory("job")
        self.assertFalse(self.observer.commits)
        self.assertFalse(self.observer.commit_keys)

    def local_shard(self, step=1, attempt="a1"):
        self.observer.processes[1] = {"role": "stage", "env": {"HERON_ATTEMPT_ID": "a1"}}
        path = self.root / f"shards/{step:08d}/{attempt}/stage-0"
        path.mkdir(parents=True)
        return path

    def extras(self):
        return self.observer.shared_extra_bytes("job", {"checkpoint": {"interval_steps": 2}, "max_steps": 5})

    def test_safetensors_rename_during_inventory(self):
        shard = self.local_shard()
        other = self.local_shard(step=4)
        model, optim = shard / ".tmpA2bC3d", other / ".tmpqWe456"
        model.write_bytes(b"a" * (1 << 21))
        optim.write_bytes(b"b" * (1 << 22))
        (self.root / "metadata").write_bytes(b"keep")

        def publish(_):
            model.rename(shard / "model.safetensors")
            optim.rename(other / "optim.safetensors")

        with patch("observe.time.sleep", side_effect=publish) as wait:
            self.assertEqual(self.extras(), 4)
        wait.assert_called_once()
        self.assertEqual(self.extras(), 4)

    def test_orphan_temp_and_same_size_replacement_are_counted(self):
        shard = self.local_shard()
        old, orphan = shard / ".tmp123abc", shard / ".tmpdef123"
        old.write_bytes(b"x" * (1 << 21))
        orphan.write_bytes(b"abc")

        def replace(_):
            old.unlink()
            (shard / "optim.safetensors").write_bytes(b"y" * (1 << 21))

        with patch("observe.time.monotonic", side_effect=[1, 1.01, 1.25]), \
                patch("observe.time.sleep", side_effect=replace) as wait:
            self.assertEqual(self.extras(), (1 << 21) + 3)
        wait.assert_called_once()

    def test_unrelated_files_and_links_never_receive_an_exemption(self):
        shard = self.local_shard()
        files = [self.local_shard(step=0) / ".tmp111111", self.local_shard(attempt="other") / ".tmp222222",
                 shard / "not-a-shard", self.root / ".tmp333333"]
        for path in files:
            path.write_bytes(b"abc")
        tensor = shard / "model.safetensors"
        tensor.write_bytes(b"xy")
        (shard / ".tmp444444").hardlink_to(tensor)
        link = shard / ".tmp555555"
        link.symlink_to(tensor.name)
        with patch("observe.time.sleep") as wait:
            self.assertEqual(self.extras(), 4 * 3 + 2 + link.lstat().st_size)
        wait.assert_not_called()

    def test_extra_metadata_and_renames_to_other_destinations_remain_charged(self):
        shard = self.local_shard()
        tmp = shard / ".tmp123abc"
        tmp.write_bytes(b"x" * 1024)
        (self.root / "metadata").write_bytes(b"m" * (1 << 20))
        with patch("observe.time.monotonic", side_effect=[1, 1.01, 1.25]), \
                patch("observe.time.sleep", side_effect=lambda _: tmp.rename(shard / "extra.json")):
            self.assertEqual(self.extras(), (1 << 20) + 1024)

    def test_shrinking_a_temp_file_cannot_hide_its_sampled_size(self):
        shard = self.local_shard()
        tmp = shard / ".tmp123abc"
        tmp.write_bytes(b"x" * (1 << 21))

        def truncate(_):
            tmp.write_bytes(b"small")
            tmp.rename(shard / "optim.safetensors")

        with patch("observe.time.monotonic", side_effect=[1, 1.01, 1.25]), \
                patch("observe.time.sleep", side_effect=truncate):
            self.assertEqual(self.extras(), 1 << 21)
