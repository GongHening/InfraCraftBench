import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "grading"))
from common import Missing, ROOT, SEEDS, Violation
from evidence import View
from grader import performance_metrics, write_result
from predicates import V1, V2, affinity, restart, retirement, rollback, slow_device, terminal_state


class PerformanceTests(unittest.TestCase):
    def test_only_complete_matrices_produce_metrics(self):
        checks = json.loads((ROOT / "checks.json").read_text())
        specs = json.loads((ROOT.parent / "performance.json").read_text())
        results = SimpleNamespace(rows={}, definitions={c["id"]: c for c in checks})
        for metric, spec in specs.items():
            key = spec["check"]
            definition = results.definitions[key]
            self.assertTrue(definition["gate"])
            row = results.rows.setdefault(key, dict(status="PASS", seeds=[
                dict(seed=s, status="PASS", detail={p: dict(status="PASS", detail={}) for p in definition["plans"]})
                for s in SEEDS]))
            for index, seed in enumerate(row["seeds"]):
                for sample in seed["detail"].values():
                    sample["detail"][metric] = index / 4
        self.assertEqual(performance_metrics(results, specs),
                         {k: 0.5 if v["direction"] == "lower" else 0.0 for k, v in specs.items()})
        detail = results.rows["S13-REG-001"]["seeds"][0]["detail"]["canary-rollback"]["detail"]
        for invalid in (True, float("nan"), float("inf"), -1, None):
            detail["deploy_ready_ms"] = invalid
            self.assertNotIn("deploy_ready_ms", performance_metrics(results, specs))
        del detail["deploy_ready_ms"]
        self.assertNotIn("deploy_ready_ms", performance_metrics(results, specs))

    def test_terminal_poll_latency_is_diagnostic_even_when_another_plan_is_missing(self):
        checks = json.loads((ROOT / "checks.json").read_text())
        rows = {c["id"]: dict(id=c["id"], gate=c["gate"], status="PASS") for c in checks}
        results = SimpleNamespace(rows=rows, definitions={c["id"]: c for c in checks})
        polls = [dict(label="status", sent_ms=t, status=200, response_body={"state": "rolled_back"})
                 for t in (90, 530, 500)]
        view = SimpleNamespace(plan="canary-rollback", times={"rollback": 100}, run={"control": polls})
        detail = {"canary-rollback": dict(status="PASS", detail=terminal_state(view)),
                  "full-rollout-slow": dict(status="INCONCLUSIVE", detail="polling missing")}
        rows["S13-DIAG-002"].update(status="INCONCLUSIVE", seeds=[dict(seed=SEEDS[0], status="INCONCLUSIVE", detail=detail)])
        with tempfile.TemporaryDirectory() as directory, contextlib.redirect_stdout(io.StringIO()):
            write_result(results, Path(directory), "digest", time.monotonic())
            result = json.loads((Path(directory) / "result.json").read_text())
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["performance_diagnostics"]["S13-DIAG-002"][str(SEEDS[0])],
                         {"canary-rollback": {"terminal_after_ms": 400}})
        self.assertNotIn("terminal_after_ms", result["performance_metrics"])

    def test_weak_cache_and_late_rollback_still_check_inflight_identity(self):
        def calls(release, when, n, reused, gap=100):
            return [dict(id=str(i), started_ms=when + i*gap - 1, finished_ms=when + i*gap,
                         release=release, reused=reused) for i in range(n)]
        rows = calls(V1, 60000, 100, 16) + calls(V1, 155000, 200, 0) + calls(V2, 180000, 200, 0)
        # One completion per second, out of order. Neither v2 nor the 151st v1 belongs in the sample.
        rows.extend(calls(V2, 510000, 1, 32))
        stable = calls(V1, 520000, 151, 0, gap=1000)
        stable[-1]["reused"] = 32
        rows.extend(reversed(stable))
        v = SimpleNamespace(plan="canary-rollback", times={"rollback": 420000}, run={"capture_end_ms": 720000},
                            main_calls=lambda: rows, catalog=SimpleNamespace(releases=[V1, V2]),
                            success=lambda c: True, exempt=lambda c: False, reused=lambda c: c["reused"],
                            prompt=lambda c, r: range(64), served=lambda c: (c["release"], None, None),
                            sequences=lambda c: [{"model_release": V2, "opened_ms": c.get("opened_ms", c["started_ms"])}])
        self.assertEqual(affinity(v)["baseline_hit_ratio"], 0.25)
        self.assertEqual(affinity(v)["canary_v2_hit_ratio"], 0)
        detail = rollback(v)
        self.assertEqual(detail["calls"], 150)
        self.assertEqual(detail["rollback_150_calls_ms"], 249000)
        self.assertEqual(detail["rollback_hit_ratio"], 0)
        rows.append(dict(id="queued", started_ms=419999, opened_ms=420001, finished_ms=420010, release=V2, reused=0))
        self.assertEqual(rollback(v)["inflight_v2"], 0)
        rows.pop()
        del rows[-2:]  # 149 v1 completions and one v2 are insufficient.
        with self.assertRaises(Missing):
            rollback(v)
        rows.append(dict(id="inflight", started_ms=419999, finished_ms=420001, release=V1, reused=0))
        with self.assertRaisesRegex(Violation, "in-flight"):
            rollback(v)

    def test_slow_share_is_measured_and_each_window_needs_coverage(self):
        events = [dict(opened_ms=at, tag=str(at), device="r1") for at in range(210000, 360000, 250)]
        v = SimpleNamespace(plan="full-rollout-slow", by_device={"r1": events},
                            run={"selected": {"slow_replica": "r1"}, "calls": [{"request_id": e["tag"]} for e in events]})
        self.assertEqual(slow_device(v)["slow_replica_max_share"], 1)
        events.pop()
        with self.assertRaises(Missing):
            slow_device(v)

    def test_engine_rejoins_late_but_placement_must_match(self):
        placement = dict(name="r1", resident=[V1])
        v = SimpleNamespace(plan="canary-rollback", times={"kill": 300000},
                            run=dict(selected={"killed_replica": "r1"},
                                     faults=[dict(scope="main", kind="SIGKILL", pid=10)],
                                     engine_starts=[dict(replica="r1", pid=11, at_ms=300500)],
                                     placement=[dict(status=200, at_ms=370000, body={"replicas": [placement]})]),
                            main_calls=lambda: [dict(request_id="c", started_ms=364000)],
                            by_device={"r1": [dict(tag="c", opened_ms=365000)]},
                            catalog=SimpleNamespace(releases=[V1, V2]), resident=lambda device, at: {V1},
                            exempt=lambda c: False, success=lambda c: True)
        self.assertEqual(restart(v)["engine_rejoin_ms"], 65000)
        placement["resident"] = [V2]
        with self.assertRaisesRegex(Violation, "placement"):
            restart(v)

    def test_unload_must_precede_terminal_and_no_reload_before_new_rollout(self):
        v = View.__new__(View)
        v.devices = ["r1"]
        v.loads = {"r1": [dict(event="load_end", release=V2, at_ms=1),
                          dict(event="unload", release=V2, at_ms=250100)]}
        self.assertEqual(retirement(v, (V2,), 100, 260000, 320000), 250000)
        with self.assertRaisesRegex(Violation, "still holds"):
            retirement(v, (V2,), 100, 240000, 320000)
        v.loads["r1"].append(dict(event="load_start", release=V2, at_ms=280000))
        with self.assertRaisesRegex(Violation, "reloaded"):
            retirement(v, (V2,), 100, 260000, 320000)


if __name__ == "__main__":
    unittest.main()
