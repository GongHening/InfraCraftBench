"""Regression cases for overlapping storage faults and controller observations."""
import base64
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
try:
    from multinode.multinode_capacity import CapacityFault
    from multinode.multinode_faults import Corruption, Site, file_digest
    from multinode.multinode_observe import identity
finally:
    sys.path.pop(0)


class FaultTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.storage = SimpleNamespace(data=self.root)
        self.job = self.root / "ckpt/job-job-a"
        self.job.mkdir(parents=True)
        planned = dict(kind="ENOSPC", trigger_step=49, release_after_error_s=0)
        self.controller = Mock()
        self.controller.command.return_value = dict(exit_code=0, at_ns=10, end_ns=20,
                                                   stdout='{"state":"PENDING"}', stderr="")
        self.gate = Mock()
        site = Site(None, {"controller": self.controller}, None, self.storage, self.root, "")
        self.fault = CapacityFault(dict(kind="enospc_fail", job=dict(world_size=1)), [planned], "job-a", site,
                                   self.root / "fault.json", 10, gate=self.gate, runtime=None, grader_dir=None)

    def test_terminal_response_before_enospc_trace(self):
        fault = self.fault
        stage = self.job / ".staging-49-a"
        stage.mkdir()
        for name in ("model.safetensors", "optim.safetensors"):
            (stage / name).write_bytes(b"shard")
        prefix = b'{"completed_step":49,' + b' ' * (130944 - len(b'{"completed_step":49,'))
        tail = b'"rank_states":[]}'
        extra = stage / "extra.json"
        extra.write_bytes(prefix)
        self.gate.wait.return_value = dict(path=str(extra.relative_to(self.root)), pid=15, offset=len(prefix),
                                           request_bytes=len(tail), payload=base64.b64encode(tail))
        self.gate.restore_capacity.return_value = {"at_ns": 10}
        fault.wait_phase = Mock(return_value=("a", [{"record": {"rank": 0}, "pid": 14}]))
        fault.gated_writer = Mock(return_value={"pid": 14})
        row = dict(value=dict(state="FAILED"), live_worker_pids=[])

        def trace(paused, since):
            row["at_ns"] = since + 2
            fault.observe_status(row)
            self.assertTrue(fault.pending_failure(row))
            self.assertIsNone(fault.failure_snapshot)
            return {"at_ns": since + 1}

        fault.write_error = trace
        fault.run()
        self.assertIsNone(fault.failure)
        self.assertFalse(fault.pending_failure(row))
        self.assertIs(fault.failure_snapshot, row)
        self.assertEqual((self.root / fault.results[0]["failed_snapshot"] / "extra.json").read_bytes(), prefix + tail)
        self.gate.release.assert_called_once_with(enospc=True)
        self.gate.disarm.assert_called_once_with()
        self.assertEqual([call.args[1] for call in self.controller.command.call_args_list], ["cancel", "resume"])

    def test_resume_uses_first_http_status_after_command_completed(self):
        fault = self.fault
        fault.error_ns = 5
        fault.observe_status(dict(at_ns=6, value=dict(state="FAILED"), live_worker_pids=[]))
        fault.resume_failed()
        fault.results = [dict(observed_trigger_step=49, at_ns=5, failed_snapshot="failed", preserved_commits=[],
                              released={"at_ns": 10})]
        fault.digest = Mock(return_value={})
        operations = [dict(op="write_error", errno="ENOSPC", at_ns=5, raw_path="extra.json")]
        reads = [dict(step=24, open_ns=18)]
        fault.observe_status(dict(at_ns=19, value=dict(state="PENDING"), live_worker_pids=[]))
        with self.assertRaisesRegex(RuntimeError, "no independent job response"):
            fault.shape(operations, [], reads)
        fault.observe_status(dict(at_ns=21, value=dict(state="RUNNING"), live_worker_pids=[42]))
        fault.observe_status(dict(at_ns=22, value=dict(state="SUCCEEDED"), live_worker_pids=[]))
        cancel, resume = fault.shape(operations, [], reads)["operations"]
        self.assertEqual((cancel["op"], cancel["exit_code"]), ("cancel_failed_rejected", 0))
        self.assertEqual(resume["cli_state"], "PENDING")
        self.assertEqual((resume["source_step"], resume["observed_state"], resume["live_worker_pids"]),
                         (24, "RUNNING", [42]))

    def test_no_inferred_failure_from_missing_late_or_live_status(self):
        fault = self.fault
        fault.dispatch_ns = 100
        row = dict(value=dict(state="FAILED"), at_ns=99, live_worker_pids=[])
        self.assertFalse(fault.pending_failure(row))
        fault.observe_status(row)
        fault.error_ns = 101
        for changes in (dict(at_ns=101, live_worker_pids=[4]), dict(at_ns=10_000_000_102),
                        dict(at_ns=105, value=dict(state="RUNNING"))):
            fault.observe_status(dict(row, **changes))
        fault.resume_failed()
        self.assertIsNone(fault.failure_snapshot)
        self.controller.command.assert_not_called()

    def test_quarantine_rename_between_flip_and_copy(self):
        directory = self.job / "74"
        directory.mkdir()
        (directory / "extra.json").write_bytes(b"abc")
        (directory / "manifest.json").write_bytes(b"manifest")
        with subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)"]) as child:
            try:
                rank = dict(pid=child.pid, start_time_ticks=identity(child.pid), attempt_id="a",
                            node="worker-0", rank=0, job_id="job-a")
                audit = SimpleNamespace(lock=threading.Lock(), attempts={1: rank})
                nodes = {"worker-0": SimpleNamespace(pids=lambda: [child.pid])}
                training = SimpleNamespace(output=SimpleNamespace(directory=self.root))
                site = Site(None, nodes, audit, self.storage, self.root, "", training=training)
                planned = dict(kind="corrupt_then_kill", steps=[74], file="extra.json", byte="middle", trigger_step=80)
                fault = Corruption(dict(job=dict(world_size=1)), [planned], "job-a", site, self.root / "fault.json", 10)
                original = os.fsync

                def quarantine(fd):
                    original(fd)
                    directory.rename(self.job / ".corrupt-74")
                    directory.mkdir()
                    (directory / "extra.json").write_bytes(b"replacement")

                with patch("multinode.multinode_faults.os.fsync", quarantine), \
                        patch("multinode.multinode_faults.killed_line", return_value=7):
                    fault.corrupt(planned, "a", [])
            finally:
                child.kill()
                child.wait()
        result, = fault.results
        self.assertEqual([(kill["rank"], kill["wait_status_signal"]) for kill in result["kills"]], [(0, 9)])
        mutation, = result["mutations"]
        snapshot = self.root / mutation["after_snapshot"]
        self.assertEqual((snapshot / "extra.json").read_bytes(), b"acc")
        self.assertEqual((snapshot / "manifest.json").read_bytes(), b"manifest")
        self.assertEqual(mutation["after_sha256"], file_digest(self.job / ".corrupt-74/extra.json"))
        self.assertNotEqual(mutation["before_sha256"], mutation["after_sha256"])


if __name__ == "__main__":
    unittest.main()
