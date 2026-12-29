# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Conditional performance comparisons derived from observed Zipf and Reset events."""
from types import SimpleNamespace
import unittest

from evidence import DEVICES, View, WORKLOAD
from grader import judge_check
from predicates import mixed_batching, reset_continuity, ttft_classes
from trial import finish_result


class ConditionalPerformance(unittest.TestCase):
    def reduce(self, checks, *, reference=True, seeds=(529177,), build="PASS"):
        result = dict(status="INCONCLUSIVE", seeds=list(seeds), evidence=[],
                      checks=[dict(id="S12-BLD-001", gate=True, status=build),
                              *(dict(id=key, gate=True) for key in checks)])
        profiles = [dict(seeds=list(seeds)) for _ in result["checks"]]
        finish_result(result, profiles, checks, None, reference=reference)
        return result

    def volume(self, count, stale=False):
        view = View.__new__(View)
        view.snapshots = [dict(node=node, at_ms=-1 if stale and node == "d4" else 0,
                               files=[dict(path="juniper/adapters/disk/MANIFEST.json")] if node == "d1" else [])
                          for node in DEVICES]
        calls = [dict(adapter_ref=release, body={"stream": True})
                 for release in ["slot"] * 500 + ["cold"] * 20 + ["disk"] * count]
        view.phase = lambda phase: calls
        view.case = lambda case: calls[:64]
        view.success = lambda c: True
        view.first_send = lambda c: 30000
        view.final = lambda c: SimpleNamespace(first_content_ms=30000)
        view.bound_release = lambda c: (c["adapter_ref"], False)
        view.intervals = SimpleNamespace(where=lambda release, at: release == "slot")
        view.fault_window = lambda at: False
        view.problems = []
        return view

    def batching(self, streams, interval=1):
        call = dict(body={"stream": True}, tenant="owner", adapter_ref="guide")
        response = SimpleNamespace(events=[("a", i * interval) for i in range(301)])
        view = SimpleNamespace(phase=lambda phase: [call] * streams, success=lambda c: True,
                               first_send=lambda c: WORKLOAD.WINDOWS["zipf_batching"][0], final=lambda c: response)
        return mixed_batching(view)

    def reset(self, last_at):
        calls = [dict(id=i, request_id=i) for i in range(8)]
        times = {i: [("a", 1)] for i in range(8)}
        times[0] = [] if last_at is None else [("a", last_at)]
        view = SimpleNamespace(faults_of=lambda kind: [dict(target="d1", started_ms=10)],
                               sequences={i: [("d1", 1, 1, "release", 0, 15, "closed")] for i in times},
                               case=lambda case: calls, success=lambda c: True, load_events=[],
                               intervals=SimpleNamespace(on_device=lambda node, at: set()),
                               final=lambda c: SimpleNamespace(events=times[c["id"]]))
        return reset_continuity(view)

    def test_no_events_requires_a_passing_reference_and_positive_evidence(self):
        checks = {"S12-LOD-002": {529177: ("PASS", ttft_classes(self.volume(29)))},
                  "S12-BAT-001": {529177: ("PASS", self.batching(19))},
                  "S12-REC-003": {529177: ("PASS", self.reset(9))}}
        report = self.reduce(checks)
        exempt = report["performance_exemptions"]
        self.assertEqual(set(exempt), {"volume_warm_ttft_p95_ms", "adapter_gap_ratio", "reset_resume_max_ms"})
        self.assertTrue(all(reason.strip() for reason in exempt.values()))
        self.assertTrue(set(exempt).isdisjoint(report["performance_metrics"]))
        self.assertEqual(set(report["performance_diagnostics"]), set(checks))
        self.assertNotIn("performance_exemptions", self.reduce(checks, reference=False))
        self.assertNotIn("performance_exemptions", self.reduce(checks, build="FAIL"))
        self.assertNotIn("performance_exemptions", self.reduce(checks, seeds=(529177, 1)))
        for detail in ({}, {"adapter_gap_ratio": None, "reset_resume_max_ms": None}):
            empty = {key: {529177: ("PASS", detail)} for key in checks}
            self.assertNotIn("performance_exemptions", self.reduce(empty))

    def test_measured_values_take_precedence_including_zero(self):
        checks = {"S12-LOD-002": {529177: ("PASS", ttft_classes(self.volume(30)))},
                  "S12-BAT-001": {529177: ("PASS", self.batching(20))},
                  "S12-REC-003": {529177: ("PASS", self.reset(10))}}
        report = self.reduce(checks)
        metrics = report["performance_metrics"]
        self.assertEqual(metrics["volume_warm_ttft_p95_ms"], 0)
        self.assertEqual(metrics["adapter_gap_ratio"], 1)
        self.assertEqual(metrics["reset_resume_max_ms"], 0)
        self.assertNotIn("performance_exemptions", report)

    def test_unobserved_or_undefined_does_not_prove_absence(self):
        checks = {"S12-LOD-002": {529177: ("PASS", ttft_classes(self.volume(0, stale=True)))},
                  "S12-BAT-001": {529177: ("PASS", self.batching(20, interval=0))},
                  "S12-REC-003": {529177: ("PASS", self.reset(None))}}
        self.assertNotIn("performance_exemptions", self.reduce(checks))
        view = self.volume(0)
        complete = self.reduce({"S12-LOD-002": {529177: judge_check("S12-LOD-002", view)}})
        self.assertIn("volume_warm_ttft_p95_ms", complete["performance_exemptions"])
        view.problems = [("volumes", "missing snapshots")]
        observed = judge_check("S12-LOD-002", view)
        self.assertEqual(observed[0], "INCONCLUSIVE")
        self.assertNotIn("performance_exemptions", self.reduce({"S12-LOD-002": {529177: observed}}))

    def test_eligible_seed_prevents_exemption(self):
        report = self.reduce({"S12-REC-003": {1: ("PASS", self.reset(9)), 2: ("PASS", self.reset(17))}}, seeds=(1, 2))
        self.assertEqual(report["performance_metrics"]["reset_resume_max_ms"], 7)
        self.assertNotIn("performance_exemptions", report)


if __name__ == "__main__":
    unittest.main()
