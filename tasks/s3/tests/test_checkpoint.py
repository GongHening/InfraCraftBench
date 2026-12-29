"""Regression tests for the reference transport's reservation and commit waits."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import importlib.util
import io
import json
from pathlib import Path
from queue import Queue
import select
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

from blobstore import BlobStore
import phase


source = Path(__file__).resolve().parents[1] / "solution/app/codebase/juniper_store.py"
spec = importlib.util.spec_from_file_location("juniper_store", source)
storage = importlib.util.module_from_spec(spec)
spec.loader.exec_module(storage)


class DeviceClientTest(unittest.TestCase):
    def test_pending_device_reply_blocks_the_next_connection(self):
        def receive(peer):
            peer.settimeout(3)
            with peer.makefile("rb") as stream:
                return json.loads(stream.readline(16384))

        started = threading.Event()

        def second_shard():
            started.set()
            phase.observe("shard_fsync", rank=1)

        # A socket path has at most 107 bytes, so it cannot depend on TMPDIR.
        with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp, patch.object(phase, "DEVICE_SOCKET", tmp + "/device.sock"):
            with ThreadPoolExecutor(max_workers=2) as pool, socket.socket(socket.AF_UNIX) as listener:
                listener.bind(phase.DEVICE_SOCKET)
                listener.listen()
                listener.settimeout(3)
                first = pool.submit(phase.observe, "padding_write_25_percent", rank=0)
                with listener.accept()[0] as peer:
                    self.assertEqual(receive(peer), {"phase": "padding_write_25_percent", "rank": 0})
                    second = pool.submit(second_shard)
                    self.assertTrue(started.wait(3))
                    # The observer could kill the process here. There must be
                    # no queued connection from the other shard at this point.
                    self.assertFalse(select.select([listener], [], [], .1)[0])
                    peer.sendall(b"ENOSPC")
                with self.assertRaises(OSError) as failed:
                    first.result(timeout=3)
                self.assertEqual(failed.exception.errno, 28)
                with listener.accept()[0] as peer:
                    self.assertEqual(receive(peer), {"phase": "shard_fsync", "rank": 1})
                    peer.sendall(b"OK")
                second.result(timeout=3)


class ObservedStore(storage.Store):
    def wait_step(self, job, attempt, key, ready):
        # Entry is under cv. The next mutation has to wait until the waiter
        # has checked the current journal and released that same lock.
        self.waiters.put(key)
        return super().wait_step(job, attempt, key, ready)


class CheckpointTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        server = BlobStore(root, ("127.0.0.1", 0), "token", "job")
        server.start()
        self.addCleanup(server.close)
        endpoint = "http://%s:%d" % server.server.server_address
        self.store = ObservedStore(root / "local", root / "data", storage.Blob(endpoint, "token"))
        self.store.waiters = Queue()
        # Exercise the actual two-tier transaction with small opaque shards.
        contexts = ExitStack()
        self.addCleanup(contexts.close)
        contexts.enter_context(patch.multiple(storage, PAD_BYTES=4096, RANK_BYTES=1024))
        self.pool = contexts.enter_context(ThreadPoolExecutor(max_workers=4))
        self.job = {"max_steps": 4, "ckpt_quota_gb": 1, "checkpoint": {"keep_last": 2}}
        self.store.switch("job", "a", self.job)
        self.args = ("job", "a", 1)
        self.sizes = {name: len(name) for name in storage.ROLES}
        self.sizes["padding.bin"] = storage.RANK_BYTES

    def reserve(self):
        pending = [self.pool.submit(self.store.declare, *self.args, rank, self.sizes) for rank in range(3)]
        for _ in pending:
            self.assertEqual(self.store.waiters.get(timeout=5), "1")
        last = self.store.declare(*self.args, 3, self.sizes)
        self.assertEqual(last, {"ready": True, "committed": False, "files": []})
        for task in pending:
            self.assertEqual(task.result(timeout=5), last)

    def wait_for_commit(self):
        tasks = [self.pool.submit(operation, *self.args)
                 for operation in (self.store.publish, self.store.progress)]
        for _ in tasks:
            self.assertEqual(self.store.waiters.get(timeout=5), "1")
        return tasks

    def test_last_synced_shard_releases_publisher_then_readers(self):
        self.reserve()
        shards = [(rank, name) for rank in range(4) for name in self.sizes]

        def put(rank, name):
            size = self.sizes[name]
            self.store.put(*self.args, rank, name, size, io.BytesIO(bytes([rank]) * size))

        for shard in shards[:-1]:
            put(*shard)
        retry = self.store.declare(*self.args, 0, self.sizes)
        self.assertEqual(retry["files"], sorted(f"rank-{r}/{n}" for r, n in shards[:-1]))
        tasks = self.wait_for_commit()
        self.assertEqual(self.store.catalog("job"), [])
        put(*shards[-1])
        for task in tasks:
            self.assertTrue(task.result(timeout=5)["committed"])
        self.assertEqual(self.store.catalog("job"), [1])
        self.assertEqual(self.store.switch("job", "b", self.job)["resume_step"], 1)

    def test_switch_fences_waiting_publisher_and_drains_lease(self):
        self.reserve()
        pending = self.wait_for_commit()
        replacement = self.pool.submit(self.store.switch, "job", "b", self.job)
        self.assertIsNone(replacement.result(timeout=5)["resume_step"])
        for task in pending:
            with self.assertRaises(storage.Fenced):
                task.result(timeout=5)
        self.assertEqual(self.store.inflight["job"], 0)
        self.assertEqual(self.store.catalog("job"), [])


if __name__ == "__main__":
    unittest.main()
