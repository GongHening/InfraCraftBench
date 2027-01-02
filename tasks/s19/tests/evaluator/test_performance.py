# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic receipts for correctness and performance separation. No Docker required."""
import unittest
from unittest.mock import Mock, patch

from checks_ckpt import publication, retention
from checks_core import _readiness
from checks_ft import crash_detection
from checks_obs import REQUIRED_FAMILIES, _memory_metric, _progress_metric, metrics_contract, throughput
from evidence import Evidence, Failure, Missing, NS


class PerformanceObservations(unittest.TestCase):
    def setUp(self):
        self.e = Evidence({"cases": []})

    def test_invalid_observations_are_not_substituted(self):
        for delay in [51, 49, 1000]:
            self.e.measure("healthy_job_s", delay * NS)
        for invalid in [-1, True, float("nan"), float("inf")]:
            self.e.measure("startup_s", invalid)
        self.assertEqual(self.e.performance_metrics, {"healthy_job_s": 51})

    def test_reactions_below_the_polling_resolution_are_equal(self):
        for name, delay in (("crash_detection_s", 0.04), ("commit_gauge_s", 0.6), ("restored_step_s", 0.04)):
            self.e.measure(name, delay * NS)
        self.assertEqual(self.e.performance_metrics,
                         {"crash_detection_s": 0.5, "commit_gauge_s": 1.0, "restored_step_s": 0.04})
        self.e.measure("crash_detection_s", 9 * NS)
        self.assertAlmostEqual(self.e.performance_metrics["crash_detection_s"], 4.52)

    def test_compound_cases_leave_the_metrics_alone(self):
        with self.assertRaises(Failure), self.e.unmeasured():
            self.e.measure("startup_s", NS)
            raise Failure("judged")
        self.assertEqual(self.e.performance_metrics, {})
        self.e.measure("startup_s", NS)
        self.assertEqual(self.e.performance_metrics, {"startup_s": 1})

    def test_late_readiness_polling_and_flap(self):
        rows = [{"node": "controller", "at_ns": (90 + 2 * i) * NS, "health": 200, "ready": 200}
                for i in range(31)]
        case = {"id": "test"}
        self.assertEqual(_readiness(case, "controller", rows, 0), 90 * NS)
        with self.assertRaises(Missing):
            _readiness(case, "controller", rows[:-1], 0)
        rows[7]["ready"] = 503
        with self.assertRaises(Failure):
            _readiness(case, "controller", rows, 0)

    def test_late_detection_and_wrong_attribution(self):
        case = {"id": "kill", "kind": "kill"}
        details = {"stage": 1, "node_id": "worker-1", "reason": "process_exit"}
        event = {"attempt_id": "a", "details": details}
        self.e.cases = Mock(return_value=[case])
        self.e.faults = Mock(return_value=[{"attempt_id": "a", "at_ns": NS, "node": "worker-1", "stage": 1}])
        aborted = [{"event": {"attempt_id": "a", "details": {"stage": stage, "cause_stage": 1}}} for stage in (0, 2, 3)]
        failed = [{"first_seen_ns": 61 * NS, "event": event}]
        self.e.observed_events = lambda _, kind: failed if kind == "worker_failed" else aborted
        crash_detection(self.e, 0)
        self.assertEqual(self.e.performance_metrics, {"crash_detection_s": 60})
        details["stage"] = 2
        with self.assertRaises(Failure):
            crash_detection(self.e, 0)
        details["stage"] = 1
        dropped = aborted.pop()
        with self.assertRaisesRegex(Failure, "expected one for each"):
            crash_detection(self.e, 0)
        aborted.append(dropped)
        failed.append({"first_seen_ns": 62 * NS, "event": {**event, "attempt_id": "b"}})
        with self.assertRaisesRegex(Failure, "2 worker_failed events for 1 kills"):
            crash_detection(self.e, 0)

    def test_fast_job_keeps_insufficient_sampling_inconclusive(self):
        e = self.e
        case = dict(id="perf-0", job_id="job", status_history=[])
        e.case = Mock(return_value=case)
        e.attempts = Mock(return_value=[dict(start_ns=0, attempt_id="a")])
        e.terminal = Mock(return_value=("SUCCEEDED", 15 * NS))
        e.step_ends = Mock(return_value={})
        families = {name: {"type": kind} for name, kind in REQUIRED_FAMILIES.items()}
        with patch("checks_obs.scrapes", return_value=[(at * NS, families) for at in (10, 15)]):
            with self.assertRaisesRegex(Missing, "too few comparable scrapes"):
                metrics_contract(e, 0)
        perf = e.performance_diagnostics["S19-OBS-003"]["0"]["perf"]
        self.assertEqual(perf, dict(stabilization_s=15, attempt_s=15, window_s=0,
                                    successful_scrapes=2, in_window=0, duration_comparisons=0, bubble_comparisons=0))
        e.stage_processes = Mock(return_value=[])
        memory = {}
        with self.assertRaisesRegex(Missing, "stabilization window"):
            _memory_metric(e, case, memory)
        self.assertEqual(memory["running_observations"], 0)
        self.assertEqual(e.performance_metrics, {})

    def test_frozen_progress_uses_only_scrapes_during_the_fault(self):
        e, case = self.e, {"id": "stop"}
        fault = {"at_ns": NS, "stage": 1, "release_ns": NS + 41_000_000}
        e.faults = Mock(return_value=[fault])
        e.observed_events = Mock(return_value=[
            {"first_seen_ns": NS - 1},
            {"first_seen_ns": NS + 90_000_000},
        ])
        sample = "heron_stage_progress_age_seconds{job_id=\"job\",stage=\"1\"} 0"
        case["job_id"] = "job"
        during = {"at_ns": NS + 10_000_000, "status": 200, "text": sample}
        after = {"at_ns": NS + 70_000_000, "status": 200, "text": sample}
        e.scrapes = Mock(return_value=[during, after])
        samples = {}
        _progress_metric(e, case, samples)
        self.assertEqual(samples, dict(freeze_window_s=0.041, progress_comparisons=1))
        e.scrapes.return_value = [after]
        with self.assertRaisesRegex(Missing, "no scrape during the freeze window"):
            _progress_metric(e, case, samples)
        self.assertEqual(samples["progress_comparisons"], 0)
        e.scrapes.return_value = [dict(during, text="other_metric 0")]
        with self.assertRaisesRegex(Failure, "frozen stage progress age"):
            _progress_metric(e, case)
        # A gauge that a frozen stage leaves at its last value is wrong after 2 s.
        fault.pop("release_ns")
        e.observed_events.return_value = [{"first_seen_ns": NS + 34 * NS // 10}]
        for age, error in ((1, None), (0, Failure)):
            e.scrapes.return_value = [during, dict(during, at_ns=NS + 27 * NS // 10, text=sample[:-1] + str(age))]
            if error is None:
                _progress_metric(e, case, samples)
                self.assertEqual(samples["progress_comparisons"], 2)
            else:
                with self.assertRaisesRegex(error, "age 0.0 s at 3 s"):
                    _progress_metric(e, case)

    def test_late_publication_and_missing_cut(self):
        e, case = self.e, {"id": "checkpoint"}
        e.spec = Mock(return_value={"max_steps": 1, "checkpoint": {"interval_steps": 1}})
        e.terminal = Mock(return_value=("SUCCEEDED", 100 * NS))
        e.completed_steps = Mock(return_value={("a", 0): NS})
        e.publications = Mock(return_value=[{"step": 0, "rename_ns": 91 * NS, "manifest": {"attempt_id": "a"}}])
        publication(e, case)
        self.assertEqual(e.performance_metrics, {"checkpoint_publish_s": 90})
        e.publications.return_value = []
        with self.assertRaises(Failure):
            publication(e, case)

    def test_final_inventory_rejects_residue(self):
        snap = {"at_ns": 100 * NS, "manifests": [], "shard_dirs": [], "tmp_files": []}
        self.e.cases = Mock(return_value=[{"id": "cancel", "inventory": [snap]}])
        self.e.spec = Mock(return_value={"checkpoint": {"keep_last": 3}})
        self.e.publications = Mock(return_value=[])
        self.e.terminal = Mock(return_value=("CANCELLED", NS))
        retention(self.e, 0)
        snap["shard_dirs"].append("shards/00000001/a")
        with self.assertRaises(Failure):
            retention(self.e, 0)

    def test_slow_paired_job_still_needs_complete_trajectory(self):
        e, case = self.e, {"id": "perf-1"}
        pair = {"case_id": case["id"], "case": {}, "outcome": "collected", "reference_platform_sha256": "control"}
        e.case = Mock(return_value=case)
        e.runtime = Mock(return_value={"reference_platform_sha256": "control", "reference_pairs": [pair]})
        e.terminal = Mock(return_value=("SUCCEEDED", 100 * NS))
        e.reference = Mock(return_value={"steps": [{}] * 16})
        e.attempts = Mock(return_value=[{"attempt_id": "a"}])
        e.step_ends = Mock(return_value={})
        e.completed_steps = lambda c: {("a", step): step * NS * (4 if c is case else 1) for step in range(16)}
        throughput(e, 1)
        self.assertEqual(e.performance_metrics, {"step_median_s": 4})
        e.completed_steps = Mock(return_value={})
        with self.assertRaises(Failure):
            throughput(e, 1)
        pair["reference_platform_sha256"] = "unbound"
        with self.assertRaises(Missing):
            throughput(e, 1)


if __name__ == "__main__":
    unittest.main()
