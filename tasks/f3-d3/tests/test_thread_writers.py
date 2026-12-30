"""Regression cases for threaded checkpoint writers and their native evidence."""
import os
from pathlib import Path
import sys
import threading
import time
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
try:
    from multinode.multinode_audit_timing import metadata_publications
    from multinode.multinode_faults import Fault, Site
    from multinode.multinode_observe import identity
    from multinode.multinode_trace import TRACE_ROW
finally:
    sys.path.pop(0)


class LiveWriterTests(unittest.TestCase):
    def test_native_thread_requires_same_live_worker(self):
        pid = os.getpid()
        actor = dict(pid=pid, rank=0, node="worker-0", attempt_id="a", job_id="j",
                     start_time_ticks=identity(pid))
        audit = SimpleNamespace(lock=threading.Lock(), attempts={pid: actor})
        members = {pid}
        site = Site(None, {"worker-0": SimpleNamespace(pids=lambda: members)}, audit, None, Path("."), "")
        fault = Fault({"job": {"world_size": 1}}, [], "j", site, "unused", 1)
        stop = threading.Event()
        peer = threading.Thread(target=stop.wait)
        peer.start()
        try:
            gate = {"pid": peer.native_id}
            self.assertIs(fault.gated_writer(gate, "a"), actor)
            self.assertEqual((gate["pid"], gate["process_pid"]), (peer.native_id, pid))
            self.assertEqual(gate["thread_start_time_ticks"], identity(peer.native_id))
            self.assertIs(fault.gated_writer({"pid": pid}, "a"), actor)
            with self.assertRaises(RuntimeError):
                fault.gated_writer({"pid": os.getppid()}, "a")
            with self.assertRaises(ValueError):
                fault.gated_writer({"pid": peer.native_id}, "other")
            members.clear()
            with self.assertRaises(RuntimeError):
                fault.gated_writer({"pid": peer.native_id}, "a")
            members.add(pid)
            actor["start_time_ticks"] += 1
            with self.assertRaises(RuntimeError):
                fault.gated_writer({"pid": peer.native_id}, "a")
            actor["start_time_ticks"] -= 1
        finally:
            stop.set()
            peer.join()
        # Python can release join() before Linux removes the native task.
        task = Path(f"/proc/{pid}/task/{peer.native_id}")
        deadline = time.monotonic() + 2
        while task.is_dir() and time.monotonic() < deadline:
            time.sleep(0.001)
        self.assertFalse(task.is_dir(), "native writer thread did not exit")
        with self.assertRaises(RuntimeError):
            fault.gated_writer({"pid": peer.native_id}, "a")


class MetadataTests(unittest.TestCase):
    def setUp(self):
        self.actor = dict(pid=11, node="worker-0", rank=0, attempt_id="a", start_ns=100, end_ns=500)
        self.event = dict(op="metadata_write", pid=12, node="worker-0", enter_ns=200, at_ns=300,
                          path="/shared/ckpt/job-j/24/manifest.json", trace_ref={"request_line": 1})
        self.fork = (10, "task_newtask", 11, 120, "pid=12 comm=python clone_flags=3d0f00 oom_score_adj=0")
        self.exit = (18, "sched_process_exit", 12, 400, "comm=python pid=12 prio=120")

    def bind(self, tasks, **overrides):
        row, = metadata_publications([self.actor], [dict(self.event, **overrides)], tasks, "audit-send.trace")
        return row

    def test_trace_and_thread_ownership(self):
        for line, event, tid, _, fields in (self.fork, self.exit):
            matched = TRACE_ROW.search(f"python-{tid} [001] .... 120.000001: {event}: {fields}")
            self.assertEqual((matched["event"], matched["fields"]), (event, fields))
        row = self.bind([self.fork, self.exit])
        self.assertEqual((row["pid"], row["tid"], row["step"]), (11, 12, 24))
        self.assertEqual(row["trace_ref"]["thread"],
                         dict(file="audit-send.trace", creation_lines=[10], exit_line=18))
        self.assertEqual(self.bind([], pid=11)["writer_rank"], 0)
        self.actor["rank"] = 1
        self.assertEqual(self.bind([self.fork, self.exit])["writer_rank"], 1)

    def test_unrelated_or_incomplete_lifetime(self):
        fork, end = self.fork, self.exit
        child = (*fork[:-1], fork[-1].replace("3d0f00", "11"))
        for tasks in ([], [fork], [child, end], [fork, fork, end], [end, fork]):
            with self.assertRaises(RuntimeError):
                self.bind(tasks)
        for override in (dict(at_ns=402), dict(enter_ns=119), dict(node="worker-1"), dict(pid=99)):
            with self.assertRaises(RuntimeError):
                self.bind([fork, end], **override)


if __name__ == "__main__":
    unittest.main()
