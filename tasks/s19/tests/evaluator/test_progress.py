# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Independent progress receipts for short, interrupted and recomputed jobs."""
import unittest
from unittest.mock import Mock, patch

import checks_obs
import checks_pipeline
from checks_ft import controller_restart, hang_detection
from evidence import Evidence, Failure, Missing, NS
from oracle_workload.heron_workload.sampling import dropout_seed


class Monitoring(unittest.TestCase):
    def measure(self, fast, *, skew=None, stale=False):
        e = Evidence({"cases": []})
        cases = {"perf-1": (16, 0.8 if fast else 2), "long-1": (3, 3 if fast else 7),
                 "pp-m6-1": (41, 1)}
        observations = {}
        for name, (steps, seconds) in cases.items():
            stride = int(NS * seconds)
            end = steps * stride
            times = range(1, end, NS // 2)
            case = {"id": name, "job_id": "job", "stride": stride, "samples": [],
                    "status_history": [{"at_ns": t, "status": 200, "body": {"state": "RUNNING"}} for t in times]
                    + [{"at_ns": end, "status": 200, "body": {"state": "SUCCEEDED"}}]}
            for t in times:
                families = {k: {"type": v, "samples": []} for k, v in checks_obs.REQUIRED_FAMILIES.items()}

                def metric(metric_name, value, **labels):
                    if name == "pp-m6-1" and metric_name == skew:
                        value += 50
                    families[metric_name]["samples"].append((metric_name, dict(job_id="job", **labels), value))

                for stage in range(4):
                    metric("heron_last_step", 0 if stale and name == "perf-1" else t // stride - 1, stage=str(stage))
                    metric("heron_step_duration_seconds", seconds, stage=str(stage))
                    metric("heron_stage_memory_peak_bytes", 100, stage=str(stage))
                metric("heron_pipeline_bubble_ratio", 0.5)
                case["samples"].append((t, families))
            case["processes"] = [dict(stage=s, start_ns=0, end_ns=end,
                                      vmhwm_samples=[{"at_ns": t, "bytes": 100} for t in times]) for s in range(4)]
            case["ends"] = {("a", s, i): {"at_ns": stride * (i + 1)} for i in range(steps) for s in range(4)}
            observations[name] = case
        e.case = lambda name: observations.get(name)
        e.cases = lambda *_: []
        e.attempts = lambda _: [{"attempt_id": "a", "start_ns": 0}]
        e.step_ends = lambda c: c["ends"]
        e.compute_ops = lambda c: {key: [dict(begin_ns=0, end_ns=c["stride"] // 2)] for key in c["ends"]}
        e.stage_processes = lambda c: c["processes"]
        with patch.object(checks_obs, "scrapes", lambda _, c: c["samples"]), \
                patch.object(checks_obs, "_progress_metric"), patch.object(checks_obs, "final_metrics"):
            checks_obs.metrics_contract(e, 1)
        return e.diagnostic("S19-OBS-003", 1)

    def test_fast_and_slow_keep_the_same_tolerances(self):
        normal, fast = self.measure(False), self.measure(True)
        self.assertGreaterEqual(normal["perf"]["bubble_comparisons"], 5)
        self.assertGreaterEqual(normal["long"]["memory_comparisons"], 4)
        self.assertEqual(fast["perf"]["in_window"], 0)
        self.assertGreaterEqual(fast["pipeline"]["duration_comparisons"], 20)
        self.assertGreaterEqual(fast["pipeline"]["bubble_comparisons"], 5)
        self.assertGreaterEqual(fast["pipeline_memory"]["memory_comparisons"], 4)

    def test_bad_supplementary_samples_fail(self):
        for name in ("heron_pipeline_bubble_ratio", "heron_step_duration_seconds", "heron_stage_memory_peak_bytes"):
            with self.subTest(name=name), self.assertRaises(Failure):
                self.measure(True, skew=name)
        with self.assertRaises(Missing):
            self.measure(False, stale=True)


class RecoveryProgress(unittest.TestCase):
    def partition(self, reports, transfer=False):
        e = Evidence({"cases": []})
        case = {"id": "partition", "event_observations": []}

        def event(at, owner, reason, targets):
            details = dict(reason=reason, stages=targets, link=targets if len(targets) == 2 else None)
            return {"first_seen_ns": at * NS, "event": dict(type="hang_detected", attempt_id=owner, details=details)}

        frozen = event(4, "a", "process_frozen", [1])
        case["event_observations"] = [event(6, "a", "link_stall", [1, 2]),
                                      *[event(41, "b", "link_stall", pair) for pair in reports]]
        e.case = lambda name: case if "partition" in name else {"id": "stop", "event_observations": [frozen]}
        e.faults = lambda *_: [{"at_ns": NS, "attempt_id": "a", "link": [1, 2], "stage": 1, "release_ns": 76 * NS}]
        e.attempts = lambda _: [dict(attempt_id="a", start_ns=0, end_ns=7 * NS),
                                dict(attempt_id="b", start_ns=11 * NS, end_ns=42 * NS),
                                dict(attempt_id="c", start_ns=75 * NS, end_ns=130 * NS)]
        hooks = [dict(kind="group_begin", clock_ns=12 * NS, attempt_id="b", stage=1),
                 dict(kind="group_begin", clock_ns=75 * NS, attempt_id="c", stage=1)]
        if transfer:
            hooks.extend([dict(kind="group", clock_ns=13 * NS, attempt_id="b", stage=1),
                          dict(kind="recv_begin", clock_ns=14 * NS, attempt_id="b", stage=1, peer=2)])
        e.jsonl = lambda *_: hooks
        hang_detection(e, 0)
        return e.performance_metrics["link_detection_s"]

    def test_short_fenced_retry_and_uninterrupted_overlap(self):
        for transfer in (False, True):
            with self.subTest(transfer=transfer):
                self.assertEqual(self.partition([[1, 2]], transfer), 17.5)
                for reports in ([], [[0, 1]], [[1, 2], [1, 2]]):
                    with self.subTest(reports=reports), self.assertRaises(Failure):
                        self.partition(reports, transfer)

    def controller(self, *, audit=(), hooks=(), long=False):
        e = Evidence({"cases": []})
        case = {"id": "controller", "operations": [{"op": "controller_start", "ready": True, "at_ns": 9 * NS,
                                                  "settled_ns": 10 * NS}],
                "events_before_controller_kill": [1], "events_after_controller_restart": [1, 2], "events_final": [1, 2],
                "status_history": [dict(status=200, at_ns=21 * NS, body={"state": "SUCCEEDED"})],
                "checkpoint_views": [dict(at_ns=22 * NS, status=200, body={"checkpoints": [{"step": 11}]})]}
        e.case = lambda _: case
        e.faults = lambda *_: [{"at_ns": 4 * NS}]
        e.spec = lambda _: {"max_steps": 12, "checkpoint": {"keep_last": 3}}
        e.attempts = lambda _: [{"processes": [{"pid": s, "end_ns": 20 * NS} for s in range(4)]}]
        e.audit = lambda _: audit
        e.jsonl = lambda *_: hooks
        e.commits = lambda _: {11: {"rename_ns": 20 * NS}}
        e.completed_steps = lambda _: {("a", 0): NS, ("a", 1): 2 * NS, ("a", 10): 12 * NS,
                                      ("a", 11): (19 if long else 13) * NS}
        controller_restart(e, 0)

    def test_outage_needs_work_before_deploy(self):
        self.controller(audit=[{"event": "checkpoint_ready", "at_ns": 8 * NS}])
        self.controller(hooks=[{"kind": "recv", "bytes": 655360, "clock_ns": 6 * NS}])
        with self.assertRaises(Failure):
            self.controller(audit=[{"event": "step_end", "at_ns": 9 * NS + 1}],
                            hooks=[{"kind": "recv", "bytes": 4, "clock_ns": 6 * NS}])

    def test_operation_spanning_outage(self):
        span = dict(kind="compute_span", started_ns=3 * NS, clock_ns=10 * NS, cpu_ns=6 * NS)
        self.controller(hooks=[span], long=True)
        with self.assertRaises(Missing):
            self.controller(hooks=[{**span, "cpu_ns": 2 * NS}], long=True)


class Recompute(unittest.TestCase):
    def setUp(self):
        self.e = e = Evidence({"cases": []})
        e.case = lambda name: {"id": name, "memory": [dict(node=str(s), peak_bytes=10, oom_kills=0) for s in range(4)]}
        e.require_terminal = Mock()
        e.stage_processes = lambda _: [dict(node=str(s)) for s in range(4)]
        e.reference = lambda _: {"steps": [{"microbatches": [{"loss_hex": "0"}]}]}
        e.compute_ops = lambda _: {("a", s, 0): [dict(kind="B", recompute=True, end_ns=2, mb=0, mb_loss_hex="0")]
                                   for s in range(4)}
        self.enterContext(patch.object(checks_pipeline, "compare_trajectory"))
        self.audit, self.hooks = [], []
        e.audit = lambda _: self.audit
        e.jsonl = lambda *_: self.hooks
        e.spec = lambda _: dict(seed=42, activation_recompute=True, max_steps=1, micro_batches=1)
        for s in range(4):
            ident = dict(node=str(s), stage=s, pid=s + 1, attempt_id="a", step=0, mb=0)
            for event, seq in (("fwd_begin", 1), ("bwd_begin", 3)):
                self.audit.append(dict(**ident, seq=seq, event=event, rows=32, recompute=True))
                self.hooks.append(dict(**ident, seq=seq, event=event, rank=s, kind="model_forward",
                                       grad_enabled=seq == 3, rows=32, seed=dropout_seed(42, 0, 0, s)))
            self.hooks.append(dict(**ident, seq=3, event="bwd_begin", rank=s, kind="model_backward"))

    def test_flag_without_actual_recomputation(self):
        for check in (checks_pipeline.recompute_equivalence, checks_pipeline.memory_budget):
            check(self.e, 0)
        self.hooks.pop(1)
        for check in (checks_pipeline.recompute_equivalence, checks_pipeline.memory_budget):
            with self.subTest(check=check), self.assertRaises(Failure):
                check(self.e, 0)

    def test_actual_gradient_order_and_seed(self):
        for key, value in (("seed", 0), ("grad_enabled", False), ("rank", 1), ("rows", 1)):
            with self.subTest(key=key), patch.dict(self.hooks[1], {key: value}), self.assertRaises(Failure):
                checks_pipeline.recompute_equivalence(self.e, 0)
        self.hooks[1:3] = reversed(self.hooks[1:3])
        with self.assertRaises(Failure):
            checks_pipeline.recompute_equivalence(self.e, 0)

    def test_disabled_recomputation_uses_the_first_graph(self):
        self.e.spec = lambda _: dict(seed=42, activation_recompute=False, max_steps=1, micro_batches=1)
        self.hooks[:] = [row for row in self.hooks if row["kind"] != "model_forward" or row["event"] == "fwd_begin"]
        for row in self.audit:
            row["recompute"] = False
        for row in self.hooks:
            row["grad_enabled"] = True
        checks_pipeline.model_execution(self.e, {"id": "ordinary"})
        self.hooks[0]["grad_enabled"] = False
        with self.assertRaises(Failure):
            checks_pipeline.model_execution(self.e, {"id": "ordinary"})


if __name__ == "__main__":
    unittest.main()
