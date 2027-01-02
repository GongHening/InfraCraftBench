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
    from multinode.multinode_files import scan_proxy_trace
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
        self.gate.wait.return_value = dict(path=str(extra.relative_to(self.root)), pid=15, offset=len(prefix), inode=extra.stat().st_ino,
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

    def test_capacity_snapshot_with_one_request_or_one_final_byte(self):
        for prefix in (b"", b'{"completed_step":49'):
            with self.subTest(prefix=prefix):
                fault = self.fault
                stage = self.job / ".staging-49-a"
                stage.mkdir(exist_ok=True)
                for name in ("model.safetensors", "optim.safetensors"):
                    (stage / name).write_bytes(b"shard")
                extra = stage / "extra.json"
                extra.write_bytes(prefix + b" " * 60)  # preallocation
                payload = b'{"completed_step":49}'
                tail = payload[len(prefix):]
                self.gate.wait.return_value = dict(path=str(extra.relative_to(self.root)), pid=15,
                                                   offset=len(prefix), inode=extra.stat().st_ino,
                                                   request_bytes=len(tail), payload=base64.b64encode(tail))
                self.gate.restore_capacity.return_value = {"at_ns": 10}
                fault.plan["kind"] = "enospc_retry"
                fault.output = self.root / f"test-{len(prefix)}.json"
                fault.wait_phase = Mock(return_value=("a", [{"record": {"rank": 0}, "pid": 14}]))
                fault.gated_writer = Mock(return_value={"pid": 14})
                fault.write_error = Mock(return_value={"at_ns": 5})
                fault.deliver()
                self.assertEqual((self.root / fault.results[-1]["failed_snapshot"] / "extra.json").read_bytes(),
                                 payload)

    def test_retry_clock_is_the_first_write_to_the_failed_transaction(self):
        self.fault.plan["kind"] = "enospc_retry"
        self.fault.results = [dict(observed_trigger_step=49, at_ns=12, failed_snapshot="failed",
                                   preserved_commits=[], released={"at_ns": 15})]
        self.fault.digest = Mock(return_value={"model": "same"})
        commit = dict(step=49, durable_ns=90, sut_path="/shared/ckpt/job-job-a/49", snapshot="success")
        for filename in ("extra.json", "model.safetensors", ".tmp-xyz"):
            with self.subTest(filename=filename):
                steps = [
                    '1 rx 1: MKDIR n1 "ckpt" p15', '2 tx 1: OK, {n2 g1 i1:2 ',
                    '3 rx 2: MKDIR n2 "job-job-a" p15', '4 tx 2: OK, {n3 g1 i1:3 ',
                    '5 rx 3: MKDIR n3 ".staging-49-a" p15', '6 tx 3: OK, {n4 g1 i1:4 ',
                    '7 rx 4: CREATE n4 "extra.json" p15', '8 tx 4: OK, {n5 g1 i1:5 ',
                    '9 rx 5: WRITE n5 p15', '10 tx 5: OK',
                    '11 rx 6: WRITE n5 p15', '12 tx 6: 28=no space',
                    '13 rx 7: WRITE n5 p15', '14 tx 7: 28=no space',
                    '16 rx 8: WRITE n2 p15', '19 tx 8: OK',
                    f'60 rx 9: CREATE n4 "{filename}" p15', '61 tx 9: OK, {n6 g1 i1:6 ',
                    '73 rx 10: WRITE n6 p15', '80 tx 10: OK',
                    '81 rx 11: WRITE n6 p15', '85 tx 11: OK',
                ]
                path = self.root / "trace"
                path.write_text("\n".join(steps) + "\n")
                events = scan_proxy_trace(path, "worker-0", 1, include_metadata=True)
                retry, = self.fault.shape(events, [commit], [])["checkpoint_retries"]
                self.assertEqual(retry["at_ns"], 73)
                self.assertEqual(retry["snapshot_digest"], {"model": "same"})
                self.assertEqual(len([row for row in events if row["op"] == "write_error"]), 1)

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
