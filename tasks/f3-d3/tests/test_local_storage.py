"""File-backed tests for both node-local power cuts, without FUSE or privileges."""
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
try:
    from multinode.multinode_storage import restore_contents
finally:
    sys.path.pop(0)


class LocalStorageTests(unittest.TestCase):
    def setUp(self):
        storage = tempfile.TemporaryDirectory()
        self.addCleanup(storage.cleanup)
        self.backing = Path(storage.name) / "data"
        self.flushed = self.backing.parent / "flushed"
        self.backing.mkdir()
        self.flushed.mkdir()

    def flush(self, path):
        shutil.copyfile(path, self.flushed / str(path.stat().st_ino))

    def test_missing_mount_or_image_directory_cannot_prove_a_power_cut(self):
        missing = self.backing.parent / "missing"
        with self.assertRaises(OSError):
            restore_contents(missing, self.flushed, self.backing)
        with self.assertRaises(RuntimeError):
            restore_contents(self.backing, missing, self.backing)

    def test_renamed_linked_truncated_and_new_files(self):
        state = self.backing / "pending"
        state.write_bytes(b"durable")
        self.flush(state)
        renamed = state.rename(self.backing / "state")
        os.link(renamed, self.backing / "alias")
        new = self.backing / "new"
        new.write_bytes(b"never flushed")
        renamed.write_bytes(b"x")
        stable = self.backing / "kept"
        stable.write_bytes(b"confirmed")
        self.flush(stable)
        cut = restore_contents(self.backing, self.flushed, self.backing)
        self.assertEqual((cut["files"], cut["flushed"], len(cut["restored"])), (3, 2, 2))
        self.assertEqual(renamed.read_bytes(), b"durable")
        self.assertEqual((self.backing / "alias").read_bytes(), b"durable")
        self.assertEqual(new.read_bytes(), b"")
        self.assertEqual(stable.read_bytes(), b"confirmed")
        self.assertTrue(all(row["after_sha256"] == row["flushed_sha256"] != row["before_sha256"]
                            for row in cut["restored"]))

    def test_two_cuts_restore_only_the_flushed_sqlite_transactions(self):
        path = self.backing / "jobs.db"

        def update(query):
            db = sqlite3.connect(path)
            try:
                db.execute("PRAGMA synchronous=OFF")
                db.execute(query)
                db.commit()
                return db.execute("SELECT job_id FROM jobs ORDER BY job_id").fetchall()
            finally:
                db.close()

        update("CREATE TABLE jobs(job_id text)")
        for job in ("a", "b"):
            committed = update(f"INSERT INTO jobs VALUES ('{job}')")
            self.flush(path)
            self.assertNotEqual(update("INSERT INTO jobs VALUES ('lost')"), committed)
            cut = restore_contents(self.backing, self.flushed, self.backing)
            self.assertEqual(len(cut["restored"]), 1)
            self.assertEqual(update("SELECT 1"), committed)
