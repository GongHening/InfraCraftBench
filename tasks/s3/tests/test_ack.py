# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Local regressions for the storage boundary and independent ACK reduction."""
from copy import deepcopy
import http.client
import json
from pathlib import Path
import tempfile
import threading
import unittest

from ack_check import check_epochs, check_transfer, one
from blobstore import BlobStore
from compact_plan import case_matrix
from plan import request


class Pause:
    """Hold a completed HTTP upload, with no training processes in this unit test."""
    def __init__(self, before):
        self.before = before
        self.transfer = None
        self.received = threading.Event()
        self.release, self.finished = threading.Event(), threading.Event()

    def claim(self, key, transfer):
        if self.transfer is not None:
            return False
        self.transfer = transfer
        return True

    def cut(self, path, epoch):
        self.bytes, self.epoch = path.read_bytes(), epoch
        self.received.set()
        return self.release.wait(5)

    def close(self):
        self.release.set()
        if self.transfer:
            self.finished.wait(5)


class EpochTest(unittest.TestCase):
    key = "/objects/job/15/manifest.json"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = BlobStore(Path(tmp.name), ("127.0.0.1", 0), "token", "job")
        self.store.start()
        self.addCleanup(self.store.close)

    def send(self, method, path, body=b"", epoch=None, detach=False):
        conn = http.client.HTTPConnection(*self.store.server.server_address, timeout=3)
        headers = {"Authorization": "Bearer token"}
        if epoch is not None:
            headers["X-Write-Epoch"] = str(epoch)
        try:
            conn.request(method, path, body=body, headers=headers)
            if not detach:
                with conn.getresponse() as r:
                    return r.status, r.read(), r.getheader("X-Object-Version")
        finally:
            conn.close()

    def grant(self, attempt):
        status, body, _ = self.send("POST", "/epochs/job", json.dumps({"attempt_id": attempt}).encode())
        return status, json.loads(body)["epoch"] if status == 200 else None

    def start_cut(self, before):
        self.assertEqual(self.grant("a"), (200, 1))
        window = self.store.manifest_window = Pause(before)
        self.send("PUT", self.key, b"writer-a", 1, detach=True)
        self.assertTrue(window.received.wait(3))
        self.assertEqual((window.bytes, window.epoch), (b"writer-a", 1))
        return window

    def test_job_scope_retirement_and_delete(self):
        self.assertEqual(self.grant("a"), (200, 1))
        self.assertEqual(self.grant("a"), (200, 1))
        self.assertEqual(self.send("POST", "/epochs/other", b'{"attempt_id":"z"}')[0], 403)
        self.assertEqual(self.send("PUT", self.key, b"bad")[0], 409)
        self.assertEqual(self.grant("b"), (200, 2))
        self.assertEqual(self.grant("a"), (409, None))
        self.assertEqual(self.send("PUT", self.key, b"old", 1)[0], 409)
        status, _, version = self.send("PUT", self.key, b"new", 2)
        self.assertEqual(status, 201)
        for epoch in [None, 0, "02", 1, 3]:
            self.assertEqual(self.send("DELETE", self.key, epoch=epoch)[0], 409)
        self.assertEqual(self.send("GET", self.key), (200, b"new", version))
        for _ in range(2):
            self.assertEqual(self.send("DELETE", self.key, epoch=2)[0], 204)

    def test_inflight_upload_cannot_overwrite_after_lease_change(self):
        window = self.start_cut(True)
        self.assertEqual(self.send("GET", self.key)[0], 404)
        self.assertEqual(self.grant("b"), (200, 2))
        status, _, version = self.send("PUT", self.key, b"writer-b", 2)
        self.assertEqual(status, 201)
        window.release.set()
        self.assertTrue(window.finished.wait(3))
        self.assertEqual(self.send("GET", self.key), (200, b"writer-b", version))
        records = [json.loads(line) for line in (self.store.root / "blob.jsonl").read_text().splitlines()]
        results = [e["status"] for e in records if e["op"] == "put_complete" and
                   e["transfer"] == window.transfer]
        self.assertEqual(results, [409])
        self.assertEqual(self.store.active, {})

    def test_disconnected_client_does_not_undo_success(self):
        window = self.start_cut(False)
        status, value, version = self.send("GET", self.key)
        self.assertEqual((status, value), (200, b"writer-a"))
        self.assertEqual(self.grant("b"), (200, 2))
        window.release.set()
        self.assertTrue(window.finished.wait(3))
        self.assertEqual(self.send("GET", self.key), (status, value, version))


class ReductionTest(unittest.TestCase):
    def setUp(self):
        self.key = "job/15/manifest.json"
        self.cut = dict(at_ns=10, transfer="old", epoch=1, local_sha256="a", received_sha256="a")
        self.image = dict(at_ns=20, attempt="b", local_manifest_sha256="b")
        self.events = [
            dict(op="put_start", at_ns=1, size=4, key=self.key, epoch=1, transfer="old"),
            dict(op="upload_write", at_ns=2, bytes=4, transfer="old"),
            dict(op="manifest_release", at_ns=21, replacement="b", transfer="old"),
            dict(op="put_complete", at_ns=22, status=409, key=self.key, bytes=4,
                 epoch=1, transfer="old", sha256="a"),
            dict(op="upload_closed", at_ns=23, transfer="old"),
        ]

    def test_pre_install_requires_exact_old_upload_and_order(self):
        def reduce(events):
            return check_transfer(events, self.cut, self.key, self.image, True)
        self.assertEqual(reduce(self.events), 23)
        late = deepcopy(self.events)
        for event in late[2:]:
            event["at_ns"] += 130_000_000_000
        self.assertEqual(reduce(late), 130_000_000_023)
        for index, patch in [(0, {"epoch": 2}), (1, {"bytes": 1}), (2, {"at_ns": 19}),
                             (2, {"transfer": "other"}), (3, {"status": 201}),
                             (3, {"version": "temporary"}), (3, {"sha256": "b"})]:
            events = deepcopy(self.events)
            events[index].update(patch)
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                reduce(events)
        with self.assertRaises(ValueError):
            reduce(self.events + [self.events[3]])

    def test_post_install_requires_original_durable_version(self):
        del self.events[2]
        self.events[2].update(at_ns=7, status=201, version="retained")
        self.image.update(at_ns=8, attempt="a", local_manifest_sha256="a")
        self.assertEqual(check_transfer(self.events, self.cut, self.key, self.image, False), 23)
        self.image.update(local_manifest_sha256="b")
        with self.assertRaises(ValueError):
            check_transfer(self.events, self.cut, self.key, self.image, False)

    def test_transient_overwrite_is_not_hidden_by_later_repair(self):
        events = [dict(op="epoch_grant", job="job", epoch=1, attempt="a"),
                  dict(op="epoch_grant", job="job", epoch=2, attempt="b"),
                  dict(op="put_complete", status=201, key=self.key, epoch=2)]
        self.assertEqual(list(check_epochs(events, "job", ["a", "b"])), ["a", "b"])
        for op in ("delete", "put_complete"):
            stale = dict(op=op, status=201, key=self.key, epoch=1)
            with self.assertRaises(ValueError):
                check_epochs(events[:-1] + [stale] + events[-1:], "job", ["a", "b"])

    def test_public_and_compact_cases(self):
        root = Path(__file__).resolve().parent
        public = json.loads((root.parent / "environment/app/task/faults/plans.json").read_text())
        self.assertEqual(request(), public)
        cases = case_matrix()
        profile = json.loads((root / "profile.json").read_text())
        self.assertEqual([c["id"] for c in cases], profile["coverage"]["case_ids"])
        self.assertEqual(len(cases), 54)
        for seed in (31, 73, 127):
            for kind in ("ack_before", "ack_after"):
                case = one((c for c in cases if c["kind"] == kind and c["job"]["seed"] == seed), kind)
                fault, = case["faults"]
                self.assertEqual((case["job"]["max_steps"], case["job"]["checkpoint"]["interval_steps"],
                                  fault["trigger_step"]), (44, 8, 15))
                self.assertNotIn("replacement_deadline_seconds", fault)


if __name__ == "__main__":
    unittest.main()
