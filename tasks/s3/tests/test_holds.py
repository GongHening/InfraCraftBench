# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise the actual fault handler against temporary files and open descriptors."""
import fcntl
import json
import os
from pathlib import Path
import socket
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from cluster import ClockTrace
from compact_plan import case_matrix
from evaluate import read_lines
from observe import PhaseObserver
from score import Record, Unobserved


class HoldTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.trace = ClockTrace(root / "host.jsonl")
        self.addCleanup(self.trace.out.close)
        self.store = SimpleNamespace(epochs={"job": {"a": 1}}, lock=threading.RLock(),
                                     manifest_window=None, objects=root / "objects")
        self.observer = observer = PhaseObserver.__new__(PhaseObserver)
        observer.cluster = SimpleNamespace(job="job", steps=44, shared=root, blob=self.store, trace=self.trace)
        observer.cv = threading.Condition()
        observer.fired = []
        observer.captured = {(7, "a")}
        observer.peer = Mock(return_value="io")
        self.writer, self.kill, self.reader = next(
            c["faults"] for c in case_matrix() if c["id"] == "sut-cleanup_race-31")
        self.stage = root / "ckpt/job/.stage/padding.bin"
        self.stage.parent.mkdir(parents=True)
        self.fd = self.stage.open("wb")
        self.addCleanup(self.fd.close)
        self.fd.truncate(4 << 20)
        self.row = dict(job="job", attempt="a", rank=3, phase="before_fsync",
                        path="/shared/ckpt/job/.stage/padding.bin", step=15, bytes=4 << 20)

    def hold(self, change, *, reader=False):
        plan = self.reader if reader else self.writer
        self.observer.faults = [plan]
        with patch("observe.time.sleep", side_effect=lambda _: change()) as sleep:
            self.assertEqual(self.observer.observe(os.getpid(), 65534, self.row), b"OK")
        sleep.assert_called_once_with(plan["duration_seconds"])
        record = Record.__new__(Record)
        record.case = {"faults": [plan]}
        record.observed = {"observed_faults": self.observer.fired}
        record.host = read_lines(self.trace.path)
        record.blob = [dict(op="epoch_grant", job="job", attempt=attempt, epoch=epoch, at_ns=epoch)
                       for attempt, epoch in self.store.epochs["job"].items()]
        self.assertEqual(record.host[-1]["op"], "fault_release")
        record.validate_holds()
        return record

    def test_normal_release_and_missing_evidence(self):
        record = self.hold(lambda: None)
        self.assertFalse(record.faults())
        record.host.pop()
        with self.assertRaisesRegex(Unobserved, "incomplete hold"):
            record.validate_holds()

    def test_fenced_writer_still_owns_unlinked_inode(self):
        def retire():
            self.store.epochs["job"]["b"] = 2
            self.stage.unlink()

        record = self.hold(retire)
        self.assertFalse(record.faults())
        self.assertEqual(record.host[-1]["writer_fd"], self.fd.fileno())
        record.blob.pop()
        with self.assertRaisesRegex(Unobserved, "unconfirmed"):
            record.validate_holds()

    def test_unlink_before_fencing_fails(self):
        record = self.hold(self.stage.unlink)
        self.assertIsNone(record.host[-1]["pinned_after"])
        self.assertTrue(record.faults())

    def test_fence_alone_does_not_prove_writer_identity(self):
        def lose():
            self.store.epochs["job"]["b"] = 2
            self.stage.unlink()
            self.fd.close()

        self.assertTrue(self.hold(lose).faults())

    def test_replacement_at_same_path_is_not_the_original(self):
        def replace():
            self.stage.unlink()
            with self.stage.open("wb") as stream:
                stream.truncate(4 << 20)

        self.assertTrue(self.hold(replace).faults())

    def test_initial_absence_is_an_observation_error(self):
        self.stage.unlink()
        with self.assertRaises(FileNotFoundError):
            self.hold(lambda: None)

    def test_reader_manifest_deleted_during_hold(self):
        self.observer.peer.return_value = "worker-3"
        self.observer.fired.append(self.kill)
        self.row = dict(job="job", attempt="b", rank=3, phase="after_first_state_read", step=7)
        local = self.observer.cluster.shared / "ckpt/job/7"
        remote = self.store.objects / "job/7"
        for path in (local, remote):
            path.mkdir(parents=True)
            (path / "manifest.json").write_text('{"attempt_id": "a"}')
        lock = os.open(local, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, lock)
        fcntl.flock(lock, fcntl.LOCK_SH)
        record = self.hold((remote / "manifest.json").unlink, reader=True)
        self.assertTrue(record.faults())
        self.assertIn("missing_manifest", record.host[-1])

    def test_generation_adopted_without_a_report_is_captured_once(self):
        key = "job/7/manifest.json"
        path = self.observer.cluster.shared / "ckpt" / key
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"attempt_id": "lost"}))
        self.observer.capture = Mock()
        self.store.installed = {key: 5}
        row = dict(job="job", attempt="b", rank=0, step=7)
        for _ in range(4):
            self.observer.capture_adopted(row)
        self.observer.capture.assert_called_once_with({**row, "attempt": "lost"}, observed_ns=5)
        path.write_text(json.dumps({"attempt_id": "partial"}))
        self.store.installed = {}
        with self.assertRaisesRegex(ValueError, "no installed remote"):
            self.observer.capture_adopted(row)


class PeerTest(unittest.TestCase):
    """The device socket with real connections. The scratch directory keeps its path short."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir="/dev/shm")
        self.addCleanup(tmp.cleanup)
        self.trace = Mock()
        self.observer = PhaseObserver(SimpleNamespace(runidd=Path(tmp.name), trace=self.trace), [], 31)
        self.addCleanup(self.observer.close)

    def exchange(self, message):
        with socket.socket(socket.AF_UNIX) as peer:
            peer.connect(str(self.observer.cluster.runidd / "device.sock"))
            peer.sendall(message)
            peer.shutdown(socket.SHUT_WR)
            peer.settimeout(5)
            return peer.recv(128)

    def test_killed_client_is_no_error_and_a_bad_report_names_its_phase(self):
        self.assertEqual(self.exchange(b""), b"")
        self.assertEqual(self.observer.errors, [])
        self.observer.observe = Mock(side_effect=ValueError("short file"))
        self.assertEqual(self.exchange(b'{"phase":"before_fsync"}\n'), b"ERROR")
        self.assertEqual(self.trace.record.call_args.kwargs["phase"], "before_fsync")


if __name__ == "__main__":
    unittest.main()
