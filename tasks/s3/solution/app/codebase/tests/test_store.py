# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Transactions of juniper_store.py with real files and an in-memory BlobStore."""
from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import juniper_store
from juniper_store import Blob, Fenced, Store, intact, inventory, measure, pins

SIZES = {"model.safetensors": 300, "optim.safetensors": 200, "extra.json": 100, "padding.bin": 1024}


class MemoryBlob(Blob):
    """BlobStore v2 without a network. HEAD keeps the digest of the upload if stored bytes change."""

    def __init__(self):
        self.objects, self.grants = {}, []

    def request(self, method, key="", body=None, size=None, *, prefix=None, epoch=None, sink=None):
        if method == "POST":
            attempt = json.loads(body)["attempt_id"]
            if attempt not in self.grants:
                self.grants.append(attempt)
            if attempt != self.grants[-1]:
                raise Fenced("retired attempt")
            return len(self.grants)
        if prefix is not None:
            return [{"key": name} for name in sorted(self.objects) if name.startswith(prefix)]
        if method in ("PUT", "DELETE") and epoch != len(self.grants):
            raise Fenced("retired epoch")
        if method == "PUT":
            data = body.read() if hasattr(body, "read") else b"".join(body)
            self.objects[key] = data, hashlib.sha256(data).hexdigest()
        elif method == "DELETE":
            self.objects.pop(key, None)
        elif key in self.objects:
            data, uploaded = self.objects[key]
            return (len(data), uploaded) if method == "HEAD" else measure(io.BytesIO(data), sink)
        return None


class StoreTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        limits = patch.multiple(juniper_store, PAD_BYTES=4096, RANK_BYTES=1024)
        limits.start()
        self.addCleanup(limits.stop)
        self.pool = ThreadPoolExecutor(max_workers=4)
        self.addCleanup(self.pool.shutdown)
        self.root, self.blob = Path(directory.name), MemoryBlob()
        self.store = Store(self.root / "ckpt", self.root / "data", self.blob)
        # Include the fixed allowances and room for three small generations with their journal.
        budget = (1 << 20) + (128 << 10) + 65_000
        self.spec = {"max_steps": 100, "ckpt_quota_gb": budget / 1e9, "checkpoint": {"keep_last": 2}}
        self.store.switch("job", "a", self.spec)

    def declare(self, step):
        calls = [self.pool.submit(self.store.declare, "job", "a", step, rank, SIZES) for rank in range(4)]
        return [call.result()["ready"] for call in calls]

    def save(self, step):
        self.assertEqual(self.declare(step), [True] * 4)
        for rank in range(4):
            for name, size in SIZES.items():
                self.store.put("job", "a", step, rank, name, size, io.BytesIO(bytes([step]) * size))
        self.assertEqual(self.store.publish("job", "a", step), {"committed": True})

    def directory(self, step):
        return self.root / "ckpt/job" / str(step)

    def damage_local(self, step, rel):
        path = self.directory(step) / rel
        path.write_bytes(bytes(path.stat().st_size))
        # The clock of file times may not have moved since the file was written.
        os.utime(path, ns=(0, 0))

    def damage_remote(self, step, rel):
        key = f"job/{step}/{rel}"
        data, uploaded = self.blob.objects[key]
        self.blob.objects[key] = bytes(len(data)), uploaded

    def test_a_reader_delays_only_the_generation_that_needs_its_space(self):
        self.save(1)
        self.save(2)
        with pins(self.directory(2), fcntl.LOCK_SH):
            with pins(self.directory(1), fcntl.LOCK_SH):
                self.save(3)
                self.assertTrue(self.store.collect("job"))
                self.assertEqual(self.declare(4), [False] * 4)
                self.assertEqual(self.store.catalog("job"), [1, 2, 3])
            self.store.collect("job")
            self.assertFalse(self.directory(1).exists())
            self.save(4)
        self.assertFalse(self.store.collect("job"))
        self.assertEqual(self.store.catalog("job"), [3, 4])
        self.assertEqual({key.split("/")[1] for key in self.blob.objects}, {"3", "4"})

    def test_each_damaged_copy_is_rebuilt_from_the_other_tier(self):
        self.save(1)
        directory = self.directory(1)
        expected = inventory(self.store.state("job")["commits"]["1"]["manifest"])
        inodes = {rel: (directory / rel).stat().st_ino for rel in expected}
        objects = dict(self.blob.objects)
        self.damage_local(1, "rank-1/optim.safetensors")
        self.damage_remote(1, "rank-2/padding.bin")
        self.assertEqual(self.store.switch("job", "b", self.spec), {"resume_step": 1, "rejected": []})
        for rel, content in expected.items():
            self.assertTrue(intact(directory / rel, content), rel)
            self.assertEqual(self.blob.fetch("job/1/" + rel), content)
            if rel != "rank-1/optim.safetensors":
                self.assertEqual((directory / rel).stat().st_ino, inodes[rel])
            if rel != "rank-2/padding.bin":
                self.assertIs(self.blob.objects["job/1/" + rel], objects["job/1/" + rel])

    def test_a_file_without_an_intact_copy_rejects_its_generation(self):
        self.save(1)
        self.save(2)
        self.damage_local(2, "rank-0/extra.json")
        self.damage_remote(2, "rank-0/extra.json")
        self.assertEqual(self.store.catalog("job"), [1])
        selection = self.store.switch("job", "b", self.spec)
        self.assertEqual(selection["resume_step"], 1)
        self.assertEqual([row["step"] for row in selection["rejected"]], [2])
        self.store.collect("job")
        self.assertFalse(self.directory(2).exists())
        self.assertEqual({key.split("/")[1] for key in self.blob.objects}, {"1"})

    def test_the_next_service_finishes_an_interrupted_erasure(self):
        for step in (1, 2, 3):
            self.save(step)
        with patch.object(self.blob, "remove_prefix", side_effect=OSError("BlobStore is down")):
            with self.assertRaises(OSError):
                self.store.collect("job")
        self.assertEqual(self.store.catalog("job"), [2, 3])
        self.assertTrue(self.directory(1).exists())
        restarted = Store(self.root / "ckpt", self.root / "data", self.blob)
        self.assertEqual(restarted.sweep, {"job"})
        restarted.collect("job")
        self.assertFalse(self.directory(1).exists())
        self.assertEqual(restarted.state("job")["removing"], {})

    def test_an_ended_job_takes_no_write_from_its_last_cohort(self):
        self.save(1)
        manifest, epoch = self.directory(1) / "manifest.json", self.store.state("job")["epoch"]
        self.store.end("job")
        with self.assertRaises(Fenced):
            self.store.declare("job", "a", 2, 0, SIZES)
        with self.assertRaises(Fenced):
            self.blob.upload("job/1/manifest.json", manifest, epoch)
        self.assertEqual(self.store.catalog("job"), [1])
        # A controller that died before it recorded the end goes on with another cohort.
        self.assertEqual(self.store.switch("job", "b", self.spec)["resume_step"], 1)
        self.store.end("job")
        self.assertEqual(self.store.state("job")["epoch"], 4)


if __name__ == "__main__":
    unittest.main()
