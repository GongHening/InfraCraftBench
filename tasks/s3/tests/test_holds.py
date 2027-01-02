# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise the actual fault handler against temporary files and open descriptors."""
import fcntl
import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from cluster import ClockTrace
from compact_plan import case_matrix
from evaluate import read_lines
from observe import SHARDS, PhaseObserver
from prepare import sha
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

    def test_interrupted_manifest_capture_uses_the_writers_staging_path(self):
        row = dict(job="job", attempt="a", step=15, path="/shared/ckpt/job/.stage")
        observer = self.observer
        observer.capture = Mock()
        observer.manifest_sources = {("a", 15): row}
        observer.capture_installation("job/15/manifest.json", 1, 12)
        observer.capture.assert_called_once_with(row, store=self.stage.parent, observed_ns=12, installation=True)
        observer.capture_installation("job/15/manifest.json", 2, 13)
        observer.capture.assert_called_once()
        self.assertEqual(read_lines(self.trace.path)[-1]["op"], "installation_error")


class GenerationTest(unittest.TestCase):
    """The driver's readers and the damage it does, with real files and locks in both tiers."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.trace = ClockTrace(root / "host.jsonl")
        self.addCleanup(self.trace.out.close)
        self.blob = SimpleNamespace(objects=root / "objects", lock=threading.RLock(), index={}, manifest_window=None)
        self.observer = observer = PhaseObserver.__new__(PhaseObserver)
        observer.cluster = SimpleNamespace(job="job", steps=44, shared=root, blob=self.blob, trace=self.trace,
                                           audit=SimpleNamespace(rows=[]))
        observer.cv, observer.ended = threading.Condition(), threading.Event()
        observer.fired, observer.errors, observer.readers, observer.inspected = [], [], {}, set()
        observer.commits = [{"step": 15}]
        observer.peer, observer.capture, observer.capture_adopted = Mock(return_value="worker-3"), Mock(), Mock()

    def plan(self, identity, step):
        """Arm the faults of a case and return the one that concerns the generation."""
        self.observer.faults = next(case for case in case_matrix() if case["id"] == identity)["faults"]
        return next(fault for fault in self.observer.faults
                    if step == fault.get("checkpoint_step", fault["trigger_step"]))

    def write(self, step):
        """A generation of 17 files whose content does not matter here. Return its local directory."""
        for index, rel in enumerate(("manifest.json", *SHARDS)):
            for tier in (self.observer.cluster.shared / "ckpt", self.blob.objects):
                path = tier / "job" / str(step) / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(bytes([index]) * 2048)
            self.blob.index[f"job/{step}/{rel}"] = {"version": f"v{index}"}
        return self.observer.cluster.shared / "ckpt/job" / str(step)

    def report(self, phase, step, **fields):
        row = {"job": "job", "attempt": "a", "rank": 3, "phase": phase, "step": step, **fields}
        with patch("observe.occupancy", return_value=0):
            self.assertEqual(self.observer.observe(os.getpid(), 65534, row), b"OK")

    def open_reader(self, fault):
        for _ in range(2):
            self.report("manifest_durable", fault["trigger_step"], path="/shared/ckpt/job")
        deadline = time.monotonic() + 5
        while not self.observer.fired and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertEqual(self.observer.fired, [fault])

    def erasable(self, directory):
        """Whether nobody holds a lock on the generation."""
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            return False
        finally:
            os.close(fd)

    def rows(self, op):
        return [row for row in read_lines(self.trace.path) if row["op"] == op]

    def test_a_reader_holds_its_lock_until_the_planned_commit(self):
        fault, directory = self.plan("sut-reader-31", 15), self.write(15)
        self.open_reader(fault)
        self.assertFalse(self.erasable(directory))
        (self.blob.objects / "job/15" / SHARDS[0]).unlink()
        self.observer.commits.append({"step": fault["release_step"]})
        self.observer.readers[15].join(5)
        self.assertTrue(self.erasable(directory))
        release, = self.rows("reader_release")
        self.assertEqual((release["requested"], release["reached"]), (fault, True))
        intact, lost = directory / "manifest.json", directory / SHARDS[0]
        self.assertEqual(release["files"]["manifest.json"], [intact.stat().st_ino, sha(intact), "v0", sha(intact)])
        self.assertEqual(release["files"][SHARDS[0]], [lost.stat().st_ino, sha(lost), None, None])
        self.assertEqual(len(release["files"]), 17)

    def test_the_last_reader_closes_only_after_the_terminal_state(self):
        fault, directory = self.plan("sut-reader-31", 31), self.write(31)
        self.open_reader(fault)
        self.assertFalse(self.erasable(directory))
        self.observer.settle()
        self.assertTrue(self.erasable(directory))
        self.assertTrue(self.rows("reader_release")[0]["reached"])
        self.assertEqual(self.observer.errors, [])

    def test_a_release_step_counts_once_all_four_ranks_have_completed_it(self):
        fault = self.plan("sut-reader-31", 7)
        self.observer.ended.set()
        for rank in range(4):
            self.assertFalse(self.observer.await_release(fault))
            self.observer.cluster.audit.rows.append(("worker", 1, {"event": "step_end", "step": 33, "rank": rank}))
        self.assertTrue(self.observer.await_release(fault))

    def test_a_generation_that_stays_locked_exclusively_is_reported(self):
        fault, directory = self.plan("sut-reader-31", 15), self.write(15)
        lock = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, lock)
        fcntl.flock(lock, fcntl.LOCK_EX)
        with patch("observe.time.monotonic", side_effect=[0, 0, 11]):
            self.observer.read_generation({"job": "job", "step": 15}, fault)
        self.assertEqual([row["op"] for row in read_lines(self.trace.path)], ["reader_blocked"])
        self.assertEqual((self.observer.fired, self.observer.errors), ([], []))

    def test_damage_changes_one_byte_of_one_copy_of_two_files(self):
        fault, _ = self.plan("sut-repair-127", 15), self.write(15)
        before = self.observer.identities("job/15")
        self.report("after_step_end", fault["trigger_step"])
        damage, = self.rows("damage_one_copy")
        changed = {(rel, column) for rel, row in damage["files"].items() for column in range(4)
                   if row[column] != before[rel][column]}
        self.assertEqual(changed, {(fault["local_file"], 1), (fault["remote_file"], 3)})

    def test_the_first_read_of_a_cohort_is_inspected(self):
        _, directory = self.plan("sut-repair-31", 15), self.write(15)
        with self.assertRaisesRegex(ValueError, "no shared generation pin"):
            self.report("after_first_state_read", 15, attempt="b")
        lock = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, lock)
        fcntl.flock(lock, fcntl.LOCK_SH)
        for attempt, rank in (("b", 3), ("b", 0), ("c", 0)):
            self.report("after_first_state_read", 15, attempt=attempt, rank=rank)
        self.assertEqual([(row["attempt"], row["step"]) for row in self.rows("repair_read")], [("b", 15), ("c", 15)])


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
