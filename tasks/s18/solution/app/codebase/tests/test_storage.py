# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deletion and validation on the shared volume, with simulated crashes and storage errors."""
import errno
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from checkpoints import MAX_STEPS, MODEL, SEED, flipped, write_checkpoint
from coordinator import storage
from osprey_format.common import Invalid


class StorageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.job = storage.JobDirectory(tmp.name, "j-000000000001")
        self.job.create()

    def checkpoint(self, step, *names):
        """A directory with files that only look like a checkpoint."""
        directory = self.job.step(step)
        directory.mkdir()
        for name in names or ("manifest.json", "a.osd", "b.osd"):
            (directory / name).write_bytes(b"{}")
        return directory

    def names(self):
        return sorted(str(path.relative_to(self.job.path)) for path in self.job.path.rglob("*"))

    def test_a_crash_while_deleting_leaves_no_checkpoint_with_missing_files(self):
        directory = self.checkpoint(1)
        synced = []
        with (mock.patch.object(storage, "sync_directory", side_effect=lambda path: synced.append(os.listdir(path))),
              mock.patch.object(storage.shutil, "rmtree", side_effect=KeyboardInterrupt),
              self.assertRaises(KeyboardInterrupt)):
            self.job.remove(directory)
        self.assertEqual([sorted(names) for names in synced], [["a.osd", "b.osd"]])
        self.assertEqual(self.job.published(), [])
        self.job.remove(directory)
        self.assertEqual(self.names(), [])

    def test_quarantine_frees_the_step_for_another_save(self):
        self.checkpoint(1)
        self.checkpoint(2)
        self.job.quarantine(2)
        self.assertEqual(self.job.published(), [1])
        self.assertFalse(self.job.step(2).exists())
        self.assertFalse(list(self.job.path.glob(".quarantine-*")))

    def test_sweep_leaves_nothing_but_the_checkpoints_to_keep(self):
        for step in (1, 2, 12):
            self.checkpoint(step)
        self.checkpoint(3, ".tmp-manifest.x.json", "a.osd")
        (self.job.path / ".quarantine-00000009-x").mkdir()
        (self.job.path / "stray").write_bytes(b"")
        self.assertEqual(self.job.published(), [1, 2, 12])
        self.job.sweep([2, 12])
        self.assertEqual([name for name in self.names() if "/" not in name], ["step-00000002", "step-00000012"])

    def test_storage_errors_are_retried_but_damage_is_not(self):
        attempts = []

        def unsteady(directory, manifest, detailed):
            attempts.append(directory)
            if len(attempts) < 3:
                raise OSError(errno.EIO, "I/O error")
            raise Invalid("block_checksum_mismatch", "damaged")

        self.checkpoint(1)
        with (mock.patch.object(storage.time, "sleep"), mock.patch.object(storage.shards, "inspect", unsteady),
              self.assertRaises(Invalid)):
            self.job.validate(1)
        self.assertEqual(attempts, [self.job.step(1)] * 3)

    def test_the_import_has_to_match_the_job(self):
        directory = self.job.path / "step-00000009"
        manifest = write_checkpoint(directory)
        spec = dict(seed=SEED, max_steps=MAX_STEPS, model=MODEL,
                    init_from=dict(format="osprey-ckpt-v2", path=str(directory)))
        self.assertEqual(storage.validate_import(spec), 9)
        source = dict(spec["init_from"], format="osprey-ckpt-v1")
        for change, code in ((dict(seed=SEED + 1), "job_state_invalid"), (dict(max_steps=10), "job_state_invalid"),
                             (dict(init_from=source), "invalid_manifest")):
            with self.assertRaises(Invalid) as raised:
                storage.validate_import({**spec, **change})
            self.assertEqual(raised.exception.code, code, change)
        with flipped(directory / manifest["shards"][2]["file"], 1 << 20), self.assertRaises(Invalid) as raised:
            storage.validate_import(spec)
        self.assertEqual(raised.exception.code, "shard_checksum_mismatch")
