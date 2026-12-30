# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The commit log, the journal and the state derived from them, on a bucket in memory."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import time
import unittest
from urllib.parse import parse_qsl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "platform"))
from quarry import continued, Error, shard_for  # noqa: E402
from state import State  # noqa: E402
from storage import Bucket, Journal, Log  # noqa: E402

CONFIG = {"tenants": {"alpha": {}}, "index": {"shards": 1}, "idempotency": {"retention_s": 3600},
          "embedding": {"model": "hng-128-v1"}}


class MemoryBucket(Bucket):
    """The real client over a dictionary. Each of the faults is raised by one write, after it was carried out."""

    def __init__(self, *faults):
        self.objects, self.faults = {}, list(faults)

    def send(self, method, target, expected, body=None, headers=None, timeout=10):
        if method == "PUT":
            if headers and target[1:] in self.objects:
                return 412, b""
            self.objects[target[1:]] = body
            if self.faults:
                raise self.faults.pop(0)
            return 200, b""
        if target.startswith("?"):
            query = dict(parse_qsl(target[1:], keep_blank_values=True))
            keys = sorted(key for key in list(self.objects) if key.startswith(query["prefix"]) and key > query["after"])
            rows = [{"key": key, "etag": str(len(self.objects[key])), "size": len(self.objects[key])} for key in keys]
            return 200, json.dumps({"objects": rows, "next": None}).encode()
        data = self.objects.get(target[1:])
        return (404, b"") if data is None else (200, data)


def write(serial, doc_id, text, key=None):
    """The log record of an ingest."""
    version = str(serial << 16)
    return dict(serial=serial, tenant="alpha", shard=0, collection="kb", doc_id=doc_id, version=version, text=text,
                labels={}, bytes=len(text), receipt=query(f"w{serial}", key, response={"version": version}))


def query(ident, key=None, **fields):
    return dict(dict(id=ident, tenant="alpha", op="retrieve", idempotency_key=key, request_id=ident, fingerprint="",
                     at=time.time_ns() // 1_000_000, units={"embed_queries": "1"}), **fields)


class LogTests(unittest.TestCase):
    def append(self, bucket, record):
        return Log(bucket, "alpha", 0).append(record["serial"], record, time.monotonic() + 5)

    def test_a_lost_reply_is_resolved(self):
        bucket = MemoryBucket(ConnectionResetError())
        self.assertTrue(self.append(bucket, write(1, "a", "text")))
        self.assertEqual(len(bucket.objects), 1)

    def test_a_serial_is_committed_once(self):
        bucket = MemoryBucket()
        self.assertTrue(self.append(bucket, write(1, "a", "first")))
        other = write(1, "b", "second")
        other["receipt"]["id"] = "other"
        self.assertFalse(self.append(bucket, other))
        self.assertTrue(Log(bucket, "alpha", 0).seal(2))
        self.assertFalse(self.append(bucket, write(2, "c", "after the seal")))

    def test_emptied_records_are_left_out(self):
        bucket = MemoryBucket()
        for serial in (1, 2, 3):
            self.append(bucket, write(serial, "a", "text"))
        log = Log(bucket, "alpha", 0)
        log.empty(2)
        with ThreadPoolExecutor(max_workers=2) as pool:
            records, position = log.read(0, pool)
        self.assertEqual(([record["serial"] for record in records], position), ([1, 3], 3))


class StateTests(unittest.TestCase):
    def state(self, bucket):
        return State({"config": CONFIG}, bucket)

    def test_a_new_leader_knows_everything_and_fences_the_old_one(self):
        bucket = MemoryBucket()
        log = Log(bucket, "alpha", 0)
        for record in (write(1, "a", "old", "k1"), write(2, "a", "newer", "k2")):
            log.append(record["serial"], record, time.monotonic() + 5)
        journal = Journal(bucket, "leader")
        journal.append(query("q1", "k3"))
        journal.wait()
        state = self.state(bucket)
        state.refresh(seal=True)
        self.assertEqual(state.usage["alpha"], [1, 5])
        self.assertEqual(state.document("alpha", "kb", "a")[0].serial, 2)
        self.assertEqual({row["idempotency_key"] for row in state.charged()}, {"k1", "k2", "k3"})
        self.assertEqual(state.replaced.get_nowait()[1].serial, 1)
        self.assertEqual(state.heads("alpha"), [3])
        self.assertFalse(log.append(3, write(3, "a", "too late"), time.monotonic() + 5))

    def test_a_key_is_charged_once(self):
        state = self.state(MemoryBucket())
        self.assertTrue(state.remember(query("first", "k")))
        self.assertFalse(state.remember(query("second", "k")))
        self.assertEqual([row["request_id"] for row in state.charged()], ["first"])

    def test_documents_of_one_name_share_a_shard(self):
        self.assertEqual(shard_for("alpha", "kb", "a", 4), shard_for("alpha", "kb", "a", 4))
        self.assertEqual({shard_for("alpha", "kb", str(n), 4) for n in range(200)}, {0, 1, 2, 3})


class JournalTests(unittest.TestCase):
    def test_receipts_survive_a_write_without_a_reply(self):
        bucket = MemoryBucket(ConnectionResetError())
        journal = Journal(bucket, "leader")
        for number in range(40):
            journal.append(query(f"q{number}"))
        journal.wait()
        stored = {row["id"] for data in bucket.objects.values() for row in json.loads(data)}
        self.assertEqual(stored, {f"q{number}" for number in range(40)})


class ContinuedTests(unittest.TestCase):
    EVENTS = [["meta", {}], ["token", {"index": 0, "text": "a"}], ["token", {"index": 1, "text": "b"}], ["done", {}]]

    @staticmethod
    def broken(events):
        yield from events
        raise ConnectionResetError

    def test_a_broken_stream_goes_on_where_it_stopped(self):
        streams = iter([self.broken(self.EVENTS[:2]), iter(self.EVENTS)])
        self.assertEqual(list(continued(streams, "done", set())), self.EVENTS)

    def test_another_answer_is_not_spliced(self):
        other = [self.EVENTS[0], ["token", {"index": 0, "text": "x"}]]
        with self.assertRaises(Error) as caught:
            list(continued(iter([self.broken(self.EVENTS[:2]), iter(other)]), "done", set()))
        self.assertEqual((caught.exception.code, caught.exception.definite), ("UNAVAILABLE", False))


if __name__ == "__main__":
    unittest.main()
