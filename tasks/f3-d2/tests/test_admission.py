"""Contract regressions at the boundary between the F3 driver and the predicates."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from cbtools.runtime.f3 import driver

GRADING = Path(__file__).resolve().parent / "grading"
sys.path.insert(0, str(GRADING))
import verify


def job(state, job_id="one", name="gpt-17"):
    return dict(job_id=job_id, name=name, state=state, current_step=60 if state == "SUCCEEDED" else -1,
                attempt_id=None if state == "PENDING" else "a", created_at_ms=1, updated_at_ms=2, error=None)


def reply(**fields):
    return dict(exit_code=0, stdout=json.dumps(fields), stderr="")


def evidence(kind="single"):
    plan = next(row for row in verify.cases() if row["kind"] == kind)
    case = dict(id=plan["id"], config=plan["job"], outcome="collected", job_id="one")
    e = verify.Evidence(None, GRADING / "contracts", capture={"cases": [case]})
    e.expected = {plan["id"]: plan}
    return e, case


def observations(*states):
    return [dict(at_ns=i + 1, value=job(state), live_worker_pids=[]) for i, state in enumerate(states)]


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.e, self.case = evidence()
        events = [dict(job_id="one", seq=i, timestamp_ms=i, attempt_id=None if not i else "a",
                       type=kind, details={}) for i, kind in enumerate(("submitted", "running", "succeeded"))]
        self.case.update(events=events, events_after_runner_restart=deepcopy(events),
                         submit=reply(job_id="one", state="PENDING"), final={"durable_ns": 2},
                         status_history=observations("RUNNING", "SUCCEEDED"), attempts=[{"start_ns": 1}])
        # The other two terminal states, seen in a case that did not finish.
        plan = next(row for row in verify.cases() if row["kind"] == "operations")
        self.e.expected[plan["id"]] = plan
        self.e.capture["cases"].append(dict(
            self.case, id=plan["id"], config=plan["job"],
            status_history=observations("RUNNING", "FAILED", "PENDING", "CANCELLED")))

    def test_agent_failure_without_a_witness_is_missing_evidence(self):
        e, case = evidence("kill")
        case.update(outcome="agent_fail", reason="no audit step_end")
        with self.assertRaisesRegex(verify.MissingEvidence, "no audit step_end"):
            verify.check_kills(e)

    def test_training_after_success(self):
        verify.check_lifecycle(self.e)
        self.case["attempts"].append({"start_ns": 3})
        with self.assertRaisesRegex(verify.Failure, "after success"):
            verify.check_lifecycle(self.e)

    def test_every_terminal_state_has_to_be_seen(self):
        self.e.capture["cases"].pop()
        with self.assertRaisesRegex(verify.MissingEvidence, "terminal state"):
            verify.check_lifecycle(self.e)

    def test_driver_preserves_actual_first_get(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(driver.threading, "Thread"):
            node = Mock(sandbox=SimpleNamespace(tmp=Path(tmp)))
            node.http.return_value = (200, job("RUNNING"))
            node.workers.live.return_value = [17]
            for state in ("PENDING", "RUNNING"):
                node.cli.return_value = reply(job_id="one", state=state)
                probe = driver.Case(node, {}, {})
                result = probe.submit(self.case["config"])
                self.assertEqual(result, node.cli.return_value)
                self.assertEqual([r["value"] for r in probe.history], [job("RUNNING")])
                self.case["submit"] = result
                verify.check_lifecycle(self.e)
            node.http.return_value = (404, {})
            with self.assertRaises(driver.AgentFailure):
                driver.Case(node, {}, {}).submit(self.case["config"])

    def test_actual_pending(self):
        self.case["status_history"] = observations("PENDING", "RUNNING", "SUCCEEDED")
        verify.check_lifecycle(self.e)
        self.case["submit"] = reply(job_id="one", state="RUNNING")
        with self.assertRaisesRegex(verify.Failure, "regressed"):
            verify.check_lifecycle(self.e)

    def test_no_blind_acceptance_of_running(self):
        for events in [[], self.case["events"][1:], self.case["events"][::-1]]:
            with self.subTest(events=events), self.assertRaises(verify.Failure):
                self.case.update(events=events, events_after_runner_restart=events)
                verify.check_lifecycle(self.e)

    def test_missing_capture_differs_from_lost_events(self):
        del self.case["events_after_runner_restart"]
        with self.assertRaises(verify.MissingEvidence):
            verify.check_lifecycle(self.e)
        self.case["events_after_runner_restart"] = []
        with self.assertRaisesRegex(verify.Failure, "not durable"):
            verify.check_lifecycle(self.e)

    def test_illegal_transition_and_premature_success(self):
        self.case["status_history"] = observations("RUNNING", "PENDING", "SUCCEEDED")
        with self.assertRaisesRegex(verify.Failure, "illegal state"):
            verify.check_lifecycle(self.e)
        self.case["status_history"] = observations("RUNNING", "SUCCEEDED")
        self.case["status_history"][-1]["live_worker_pids"] = [17]
        with self.assertRaisesRegex(verify.Failure, "worker exit"):
            verify.check_lifecycle(self.e)

    def test_manifest_rename_needs_both_directory_flushes_before_restore(self):
        # A SIGKILL between rename and fsync can leave a readable manifest.
        # Deliver real operation-log shapes directly to the observer, with no background reader.
        with tempfile.TemporaryDirectory() as tmp, patch.object(driver.threading, "Thread"):
            node = SimpleNamespace(run=SimpleNamespace(capture=Path(tmp)), commits=[])
            log = driver.OperationLog(Path(tmp) / "oplog", node.commits.append)
            path = "/ckpt/one/24"
            log.handle(dict(op="rename", path=path + "/tmp", to=path + "/manifest.json",
                            errno=0, seq=1, t_ns=10))
            log.handle(dict(op="fsyncdir", path="/ckpt/one", errno=0, seq=2, t_ns=20))
            self.assertEqual(node.commits, [])
            log.handle(dict(op="fsyncdir", path=path, errno=0, seq=3, t_ns=30))
            self.assertEqual(node.commits[0]["durable_ns"], 30)
            node.commits[0]["snapshot"] = "snapshot"
            probe = driver.Case(node, {}, {})
            probe.job_id = "one"
            def read_at(t):
                probe.probe_records = Mock(return_value={88: [
                    dict(path="/data" + path + "/model.safetensors", t_start_ns=t, t_end_ns=t+1)
                ]})
                reads, sources = probe.restore_reads([])
                self.assertEqual(sources, {88: 24})
                verify._check_restore_reads({"restore_reads": reads}, [])
            with self.assertRaisesRegex(verify.Failure, "partial/corrupt"):
                read_at(25)
            read_at(35)

    def test_queued_cancel(self):
        e, case = evidence("operations")
        pending = job("PENDING", "two", "gpt-17-queued")
        with tempfile.TemporaryDirectory() as tmp:
            first = case["config"]["checkpoint"]["interval_steps"] - 1
            node = Mock(sandbox=SimpleNamespace(tmp=Path(tmp)), commits=[{"step": first}])
            node.cli.return_value = reply(job_id="two", state="PENDING")
            node.get.side_effect = [pending, job("RUNNING")]
            probe = driver.Case(node, e.expected[case["id"]], {})
            probe.job_id, probe.timeout = "one", 10
            probe.wait_state = Mock()
            probe.worker = Mock()
            probe.operate = Mock(side_effect=lambda *args, **kwargs: probe.operations.append({"request_ns": 1}))
            probe.run_operations()
            self.assertEqual(probe.operate.call_args_list[0].args, ("cancel_pending", "cancel", "two"))
        case["queued_probe"] = dict(probe.extra["queued_probe"], worker_pids=[])
        case["commits"], case["operations"] = [], []
        case["status_history"] = observations("RUNNING", "SUCCEEDED")
        for op in e.expected[case["id"]]["actions"]:
            row = dict(op=op, request_ns=1, settled_ns=2, observed_state="CANCELLED", live_worker_pids=[],
                       source_step=None, **reply(**job("CANCELLED", "two" if op == "cancel_pending" else "one")))
            if op.endswith("rejected"):
                row.update(exit_code=4, stderr=json.dumps({"error": {"code": "INVALID_STATE"}}))
            case["operations"].append(row)
        verify.check_operations(e)
        rejected = case["operations"][-1]
        self.assertEqual(rejected["op"], "cancel_succeeded_rejected")
        rejected["exit_code"] = 0
        with self.assertRaisesRegex(verify.Failure, "cancel_succeeded"):
            verify.check_operations(e)
        rejected["exit_code"] = 4
        case["queued_probe"]["worker_pids"] = [99]
        with self.assertRaisesRegex(verify.Failure, "started a worker"):
            verify.check_operations(e)
        case["queued_probe"]["worker_pids"] = []
        pending["state"] = "RUNNING"
        with self.assertRaisesRegex(verify.Failure, "not observable"):
            verify.check_operations(e)
        del case["queued_probe"]
        with self.assertRaises(verify.MissingEvidence):
            verify.check_operations(e)


if __name__ == "__main__":
    unittest.main()
