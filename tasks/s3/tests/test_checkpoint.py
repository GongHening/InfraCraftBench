"""Regression tests for the reference transport against the grader's own BlobStore."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import fcntl
import io
import json
from pathlib import Path
from queue import Queue
import select
import socket
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from blobstore import BlobStore
import phase

sys.path.append(str(Path(__file__).resolve().parents[1] / "solution/app/codebase"))
import device
import juniper_store as storage


class DeviceClientTest(unittest.TestCase):
    """The grader's client in the workload and the reference's client in the I/O node."""

    def test_pending_device_reply_blocks_the_next_connection(self):
        for client in (phase, device):
            with self.subTest(client=client.__name__):
                self.exchange(client)

    def exchange(self, client):
        def receive(peer):
            peer.settimeout(3)
            with peer.makefile("rb") as stream:
                return json.loads(stream.readline(16384))

        started = threading.Event()

        def second_shard():
            started.set()
            client.observe("shard_fsync", rank=1)

        # A socket path has at most 107 bytes, so it cannot depend on TMPDIR.
        with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp, \
                patch.object(client, "DEVICE_SOCKET", tmp + "/device.sock"):
            with ThreadPoolExecutor(max_workers=2) as pool, socket.socket(socket.AF_UNIX) as listener:
                listener.bind(client.DEVICE_SOCKET)
                listener.listen()
                listener.settimeout(3)
                first = pool.submit(client.observe, "padding_write_25_percent", rank=0)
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
        self.server = BlobStore(root, ("127.0.0.1", 0), "token", "job")
        self.server.start()
        self.addCleanup(self.server.close)
        endpoint = "http://%s:%d" % self.server.server.server_address
        self.store = ObservedStore(root / "local", root / "data", storage.Blob(endpoint, "token"))
        self.store.waiters = Queue()
        # Exercise the actual two-tier transaction with small opaque shards.
        contexts = ExitStack()
        self.addCleanup(contexts.close)
        contexts.enter_context(patch.multiple(storage, PAD_BYTES=4096, RANK_BYTES=1024, MANIFEST_BYTES=0,
                                              JOURNAL_BYTES=0))
        self.pool = contexts.enter_context(ThreadPoolExecutor(max_workers=4))
        # A generation takes about 14 kB in both tiers, so three of them fit and a fourth does not.
        self.job = {"max_steps": 10, "ckpt_quota_gb": .000045, "checkpoint": {"keep_last": 2}}
        self.store.switch("job", "a", self.job)
        self.args = ("job", "a", 1)
        self.sizes = {name: len(name) for name in storage.ROLES}
        self.sizes["padding.bin"] = storage.RANK_BYTES

    def reserve(self):
        pending = [self.pool.submit(self.store.declare, *self.args, rank, self.sizes) for rank in range(3)]
        for _ in pending:
            self.assertEqual(self.store.waiters.get(timeout=5), "1")
        last = self.store.declare(*self.args, 3, self.sizes)
        self.assertEqual(self.store.waiters.get(timeout=5), "1")
        self.assertEqual(last, {"ready": True, "committed": False, "files": []})
        for task in pending:
            self.assertEqual(task.result(timeout=5), last)

    def wait_for_commit(self):
        tasks = [self.pool.submit(operation, *self.args)
                 for operation in (self.store.publish, self.store.progress)]
        for _ in tasks:
            self.assertEqual(self.store.waiters.get(timeout=5), "1")
        return tasks

    def declare(self, step):
        """Whether each rank was told that the space of the generation is reserved."""
        calls = [self.pool.submit(self.store.declare, "job", "a", step, rank, self.sizes) for rank in range(4)]
        return [call.result(timeout=5)["ready"] for call in calls]

    def commit(self, step):
        self.assertEqual(self.declare(step), [True] * 4)
        for rank in range(4):
            for name, size in self.sizes.items():
                self.store.put("job", "a", step, rank, name, size, io.BytesIO(bytes([step]) * size))
        self.assertEqual(self.store.publish("job", "a", step), {"committed": True})

    def test_last_synced_shard_releases_publisher_then_readers(self):
        self.reserve()
        shards = [(rank, name) for rank in range(4) for name in self.sizes]

        def put(rank, name):
            size = self.sizes[name]
            self.store.put(*self.args, rank, name, size, io.BytesIO(bytes([rank]) * size))

        for shard in shards[:-1]:
            put(*shard)
        retry = self.store.declare(*self.args, 0, self.sizes)
        self.assertEqual(self.store.waiters.get(timeout=5), "1")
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

    def test_a_closed_reader_lets_the_waiting_generation_in(self):
        threading.Thread(target=self.store.janitor, daemon=True).start()
        directory = self.store.root / "job"
        self.commit(1)
        self.commit(2)
        with storage.pins(directory / "2", fcntl.LOCK_SH):
            with storage.pins(directory / "1", fcntl.LOCK_SH):
                self.commit(3)
                self.assertEqual(self.declare(4), [False] * 4)
                self.assertEqual(self.store.catalog("job"), [1, 2, 3])
            # The reader left without notice. The next request of the producers finds the space.
            self.commit(4)
            self.assertEqual(self.store.catalog("job"), [2, 3, 4])

        def erased():
            state = self.store.state("job")
            return set(state["commits"]) == {"3", "4"} and not state["removing"]

        with self.store.cv:
            self.assertTrue(self.store.cv.wait_for(erased, timeout=5))
        self.assertEqual({path.name for path in directory.iterdir()}, {"3", "4"})
        self.assertEqual({key.split("/")[1] for key in self.server.index}, {"3", "4"})

    def test_a_damaged_copy_in_each_tier_is_rebuilt_from_the_other(self):
        self.commit(1)
        expected = storage.inventory(self.store.state("job")["commits"]["1"]["manifest"])
        local, remote = self.store.root / "job/1", self.server.objects / "job/1"

        def identities():
            return {rel: ((local / rel).stat().st_ino, self.server.index["job/1/" + rel]["version"])
                    for rel in expected}

        before = identities()
        for path in (local / "rank-1/extra.json", remote / "manifest.json"):
            content = path.read_bytes()
            path.write_bytes(bytes([content[0] ^ 1]) + content[1:])
        self.assertEqual(self.store.switch("job", "b", self.job), {"resume_step": 1, "rejected": []})
        for tier in (local, remote):
            self.assertEqual({rel: storage.measure_file(tier / rel) for rel in expected}, expected)
        after = identities()
        self.assertEqual({rel for rel in expected if after[rel][0] != before[rel][0]}, {"rank-1/extra.json"})
        self.assertEqual({rel for rel in expected if after[rel][1] != before[rel][1]}, {"manifest.json"})

    def test_the_end_of_a_job_rejects_the_writes_of_its_last_cohort(self):
        self.commit(1)
        epoch = self.store.state("job")["epoch"]
        self.assertEqual(self.store.end("job"), {"ended": True})
        for method in ("PUT", "DELETE"):
            with self.assertRaises(storage.Fenced):
                self.store.blob.request(method, "job/1/manifest.json", body=b"", size=0, epoch=epoch)
        with self.assertRaises(storage.Fenced):
            self.store.declare("job", "a", 2, 0, self.sizes)
        self.assertEqual(self.store.catalog("job"), [1])

    def test_a_job_can_end_again_after_another_cohort(self):
        # The controller died after the first end and before it recorded the terminal state.
        self.commit(1)
        self.store.end("job")
        self.assertEqual(self.store.switch("job", "b", self.job), {"resume_step": 1, "rejected": []})
        self.store.end("job")
        self.assertEqual(self.store.switch("job"), {"resume_step": None, "rejected": []})
        self.assertEqual(len(self.server.epochs["job"]), 4)
        self.assertEqual(self.store.state("job")["epoch"], 4)


if __name__ == "__main__":
    unittest.main()
