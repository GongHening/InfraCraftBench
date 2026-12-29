"""Exercise the retention proxy protocol with real socket pairs and checkpoint files."""
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "python"))
try:
    from multinode.multinode_checkpoints import SHARDS, file_digest, publication_trace
    from multinode.multinode_faults import proxy_gates
    from multinode.multinode_observe import identity
    from multinode.multinode_retention import RetentionScans, verify_publication
    from multinode.multinode_storage import PhaseGate
finally:
    sys.path.pop(0)


class RetentionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.generation = self.root / "ckpt/job-x/24"
        self.generation.mkdir(parents=True)
        files = []
        for name in SHARDS:
            path = self.generation / name
            path.write_bytes(b"data")
            files.append({"path": name, "bytes": 4, "sha256": file_digest(path)})
        manifest = {"job_id": "x", "attempt_id": "cohort", "format": "f3-checkpoint-v2",
                    "world_size": 4, "step": 24, "files": files}
        (self.generation / "manifest.json").write_text(json.dumps(manifest))
        self.links = {}
        trace = {"kind": "kill", "faults": [{"trigger_step": 24, "kind": "SIGKILL", "phase": "retention"}]}
        specs = proxy_gates(trace)
        self.assertEqual(set(specs), {"controller", "worker-0"})
        gates = {}
        for role, spec in specs.items():
            self.assertEqual((spec["commit"], spec["op"]), (24, "readdir"))
            left, right = socket.socketpair()
            self.addCleanup(left.close)
            self.addCleanup(right.close)
            right.settimeout(2)
            gates[role] = PhaseGate(left)
            self.links[role] = right
        inventory = SimpleNamespace(pids=lambda: {os.getpid()})
        self.nodes = {role: inventory for role in gates}
        status = json.dumps({"runner_pid": os.getpid()})
        baseline = {"controller": {"status_command": {"stdout": status}}}
        storage = SimpleNamespace(gates=gates, data=self.root, location=self.root)
        self.trace = self.root / "worker-0-fuse.log"
        self.trace.write_text(f"""1 rx 1: LOOKUP n1  "ckpt"  p42
2 tx 1: OK, {{n2 g1 tE=0s {{M040755 i0:13 A 1}}}}
3 rx 2: LOOKUP n2  "job-x"  p42
4 tx 2: OK, {{n4 g1 tE=0s {{M040755 i0:14 A 1}}}}
5 rx 3: MKDIR n4 {{0755}} ".staging-24-cohort" p42
6 tx 3: OK, {{n61 g1 tE=0s {{M040755 i0:{self.generation.stat().st_ino} A 1}}}}
7 rx 4: RENAME n4 {{i4 0}} ".staging-24-cohort" "24" p42
8 tx 4: OK
9 rx 5: OPENDIR n4 {{LARGEFILE,DIRECTORY}} p42
10 tx 5: OK, {{Fh 1}}
11 rx 6: FSYNCDIR n4 {{Fh 1 Flags 0}} p42
12 tx 6: OK
""")
        self.scans = RetentionScans(storage, self.nodes, baseline, self.root)
        self.addCleanup(self.scans.close)
        self.writer = {"pid": os.getpid(), "start_time_ticks": identity(os.getpid()),
                       "world_size": 4, "attempt_id": "cohort"}

    def send(self, role, **fields):
        frame = {"op": "readdir", "entry": "24", "pid": os.getpid(), "commit": 24, "path": "ckpt/job-x",
                 "commit_inode": self.generation.stat().st_ino, "at_ns": time.monotonic_ns(), **fields}
        self.links[role].sendall((json.dumps(frame) + "\n").encode())

    def wait(self):
        return self.scans.wait("x", "cohort", 24, self.writer, threading.Event(), timeout=1)

    def test_controller_rearms_after_observer_requests_and_unrelated_actors(self):
        with self.scans.polling("status"):
            status_at = time.monotonic_ns()
        with self.scans.polling("checkpoints"):
            list_at = time.monotonic_ns()
        replies = []

        def controller():
            for fields in ({"at_ns": status_at}, {"at_ns": list_at}, {"pid": -1},
                           {"path": "ckpt/job-other"}, {"pid": threading.get_native_id()}):
                self.send("controller", **fields)
                replies.append(self.links["controller"].recv(1))

        peer = threading.Thread(target=controller)
        peer.start()
        gate, actual = self.wait()
        self.assertEqual(actual["node"], "controller")
        self.assertEqual(actual["process_pid"], os.getpid())
        self.assertEqual(self.links["worker-0"].recv(1), b"\1")
        gate.release()
        peer.join(timeout=3)
        self.assertFalse(peer.is_alive())
        self.assertEqual(replies, [b"\3"] * 4 + [b"\1"])
        self.scans.close()
        saved = json.loads((self.root / "retention-scans.json").read_text())
        self.assertEqual(len(saved["skipped"]), 4)
        self.assertEqual([row["kind"] for row in saved["observer_requests"]], ["status", "checkpoints"])

    def test_scan_before_parent_flush_is_rearmed_even_if_trace_has_advanced(self):
        replies = []

        def controller():
            for at_ns in (9, 11, 13):
                self.send("controller", at_ns=at_ns)
                replies.append(self.links["controller"].recv(1))

        peer = threading.Thread(target=controller)
        peer.start()
        gate, actual = self.wait()
        gate.release()
        peer.join(timeout=3)
        self.assertEqual(replies, [b"\3", b"\3", b"\1"])
        self.assertEqual((actual["publish_ns"], actual["durable_ns"], actual["at_ns"]), (8, 12, 13))
        self.assertEqual(len(self.scans.skipped), 2)

    def test_only_flush_of_current_inode_publication_by_same_process_counts(self):
        path = "/shared/ckpt/job-x/24"
        rename = dict(op="rename", at_ns=10, pid=1, node="worker-0", inode=20, result=0, destination=path)
        flush = dict(op="fsync_dir", enter_ns=11, at_ns=12, pid=1, node="worker-0",
                     result=0, path="/shared/ckpt/job-x")
        for changed in (dict(flush, result=-5), dict(flush, pid=2), dict(flush, enter_ns=9),
                        dict(flush, node="controller"), dict(flush, path="/shared/ckpt/job-y")):
            self.assertIsNone(publication_trace([rename, changed], path, 20, through=15))
        retried = [rename, flush, dict(rename, at_ns=13, inode=31), dict(flush, enter_ns=14, at_ns=15)]
        self.assertIsNone(publication_trace(retried, path, 20, through=16))
        self.assertIsNone(publication_trace(retried, path, 31, through=14))
        self.assertEqual(publication_trace(retried, path, 31, through=16), tuple(retried[-2:]))
        self.assertEqual(publication_trace(retried, path, 20, through=12), (rename, flush))

    def test_directory_open_without_target_entry_is_not_a_scan(self):
        self.send("worker-0", entry=None)
        with self.assertRaisesRegex(RuntimeError, "unexpected retention"):
            self.wait()

    def test_worker_still_eligible_during_controller_query(self):
        with self.scans.polling("checkpoints"):
            self.send("worker-0")
            gate, actual = self.wait()
            self.assertTrue(gate.pending)
            self.assertEqual(actual["node"], "worker-0")
        self.assertEqual(self.links["controller"].recv(1), b"\1")
        gate.release()
        self.assertEqual(self.links["worker-0"].recv(1), b"\1")

    def test_generation_or_actor_mismatch_cannot_trigger_signal(self):
        self.send("controller", commit_inode=0)
        with self.assertRaisesRegex(RuntimeError, "generation"):
            self.wait()
        self.scans.disarm()
        for link in self.links.values():
            self.assertEqual(link.recv(1), b"\1")

    def test_invalid_checkpoint_and_stale_pid_rejected(self):
        self.scans.ticks -= 1
        self.send("controller")
        with self.assertRaisesRegex(RuntimeError, "scanner changed"):
            self.wait()
        self.scans.storage.gates["controller"].rearm_scan()
        (self.generation / SHARDS[0]).write_bytes(b"evil")
        self.send("worker-0")
        with self.assertRaisesRegex(ValueError, "validation"):
            self.wait()

    def test_scan_must_follow_flush_and_match_published_inode(self):
        scan = {"path": "ckpt/job-x", "at_ns": 10, "commit_inode": 72}
        fault = {"phase_witness": {"filesystem": scan}, "observed_trigger_step": 24,
                 "attempt_id": "cohort", "at_ns": 11}
        commit = {"step": 24, "attempt_id": "cohort", "sut_path": "/shared/ckpt/job-x/24",
                  "publish_ns": 7, "durable_ns": 8}
        rename = {"op": "rename", "result": 0, "inode": 72, "at_ns": 7, "destination": commit["sut_path"]}
        verify_publication(fault, [commit], [rename])
        with self.assertRaises(RuntimeError):
            verify_publication(fault, [dict(commit, durable_ns=12)], [rename])
        with self.assertRaises(RuntimeError):
            verify_publication(fault, [commit], [dict(rename, inode=77)])

    def test_no_scan_never_injects_and_releases_both_proxies(self):
        stopped = threading.Event()
        stopped.set()
        with self.assertRaises(TimeoutError):
            self.scans.wait("x", "cohort", 24, self.writer, stopped)
        self.scans.disarm()
        for link in self.links.values():
            self.assertEqual(link.recv(1), b"\1")


if __name__ == "__main__":
    unittest.main()
