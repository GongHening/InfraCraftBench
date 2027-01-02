# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic S14 timing and correctness controls. Does not require Docker."""
import json
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "grading"), str(HERE.parents[2] / "infrastructure/simaccel/oracle")]

import driver
import evaluator
import sdk_matrix


class PerformanceTests(unittest.TestCase):
    def setUp(self):
        self.ev = evaluator.Evaluation.__new__(evaluator.Evaluation)
        self.ev.checks = {}
        self.ev.dispatch = {}
        self.response = dict(status=200, raw='{"choices":[]}', chunks=[])
        self.pressure = dict(allocation={}, primed=dict(self.response, request_id="prime"), quota_updates=[
            dict(status=200, raw=json.dumps(dict(tenant_id=driver.TENANTS[2], cache_quota_blocks=quota)))
            for quota in (evaluator.PRESSURE_QUOTA, driver.QUOTA)])

    def test_slow_first_tokens_preserve_real_hits(self):
        def stream(rid, ms):
            event = 'data: {"choices":[{"delta":{"content":"ok"}}]}'
            return dict(request_id=rid, status=200, started_ns=-100_000_000, sent_ns=0, chunks=[(ms * 1_000_000, event)],
                        oracle=dict(prompt_ids=list(range(33))))

        pairs = [(stream(f"cold{i}", 1000), stream(f"warm{i}", 900)) for i in range(9)]
        observed = {r["request_id"]: dict(p0=j * 32) for pair in pairs for j, r in enumerate(pair)}
        self.ev.performance(pairs, observed)
        result = self.ev.checks["S14-HIT-002"]
        self.assertTrue(result["ok"])
        self.assertEqual((result["median_ratio"], result["p95_ms"]), (0.9, 1000))
        for _, warm in pairs:
            observed[warm["request_id"]]["p0"] = 0
        self.ev.performance(pairs, observed)
        self.assertFalse(self.ev.checks["S14-HIT-001"]["ok"])
        self.assertFalse(self.ev.checks["S14-HIT-002"]["ok"])

    def test_pressure_latency_and_dispatch_identity(self):
        burst = [dict(self.response, request_id=str(i), started_ns=0, ended_ns=65_000_000_000)
                 for i in range(24)]
        observed = {"prime": dict(p0=0, device="d1"), "protected": dict(p0=16, device="d1")}
        for row in burst:
            rid = row["request_id"]
            self.ev.dispatch[rid] = [dict(tag=rid, start_ns=1_000_000_000)]
            observed[rid] = dict(tag=rid, device="d1", accept_ns=36_000_000_000)
        records = dict(observed=observed, mismatched={}, executed=set())
        phase = dict(self.pressure, burst=burst, sweep=[], swept_blocks=0,
                     after=dict(self.response, request_id="protected", oracle=dict(prompt_ids=list(range(17)))))
        self.ev.pressure(records, phase)
        result = self.ev.checks["S14-EVC-002"]
        self.assertTrue(result["ok"])
        self.assertEqual((result["pressure_admission_s"], result["pressure_completion_s"]), (35, 65))
        for rid in ("prime", "protected", "0"):
            self.ev.pressure(dict(records, mismatched={rid: ["wrong result"]}), phase)
            self.assertFalse(self.ev.checks["S14-EVC-002"]["ok"])
        self.ev.dispatch["0"][0]["tag"] = "other"
        self.ev.pressure(records, phase)
        self.assertFalse(self.ev.checks["S14-EVC-002"]["ok"])

    def test_refused_burst_request_did_no_work(self):
        burst = [dict(self.response, request_id=str(i), started_ns=0, ended_ns=1) for i in range(23)]
        burst.append(dict(request_id="refused", status=503, raw='{"error": {"code": "overloaded"}}', started_ns=0,
                          ended_ns=1, headers={"x-lf-definite": "true", "retry-after": "1"}))
        observed = {"prime": dict(p0=0, device="d1"), "protected": dict(p0=16, device="d1"), "sweep": dict(device="d1")}
        for row in burst[:-1]:
            rid = row["request_id"]
            self.ev.dispatch[rid] = [dict(tag=rid, start_ns=0)]
            observed[rid] = dict(tag=rid, device="d2", accept_ns=1)
        records = dict(observed=observed, mismatched={}, executed=set())
        phase = dict(self.pressure, burst=burst, sweep=[dict(self.response, request_id="sweep")], swept_blocks=1344,
                     after=dict(self.response, request_id="protected", oracle=dict(prompt_ids=list(range(17)))))
        self.ev.pressure(records, phase)
        self.assertTrue(self.ev.checks["S14-EVC-002"]["ok"])
        check = "S14-EVC-002"
        rows = [dict(seed=seed, **self.ev.checks[check]) for seed in driver.PROFILE["seeds"]]
        counts = driver.performance_diagnostics({check: rows})[check]
        self.assertEqual(counts, {str(s): dict(total=24, successful=23, rejected=1, invalid=0, completion_rate_per_s=23e9)
                                  for s in driver.PROFILE["seeds"]})
        self.assertEqual(driver.performance_diagnostics({}), {})
        for headers in (dict(burst[-1]["headers"], **{"retry-after": "0"}), {"retry-after": "1"}):
            self.ev.pressure(records, dict(phase, burst=[*burst[:-1], dict(burst[-1], headers=headers)]))
            self.assertFalse(self.ev.checks["S14-EVC-002"]["ok"])
            self.assertEqual(self.ev.checks[check]["pressure_counts"],
                             dict(total=24, successful=23, rejected=0, invalid=1))
        self.ev.pressure(dict(records, executed={"refused"}), phase)
        self.assertFalse(self.ev.checks["S14-EVC-002"]["ok"])
        self.assertEqual(self.ev.checks[check]["pressure_counts"]["rejected"], 0)
        # At least 12 requests must succeed. Only the accepted requests are measured.
        for count in (12, 11):
            requests = burst[:count] + [dict(burst[-1], request_id=f"busy{i}", ended_ns=5_000_000_000)
                                        for i in range(24 - count)]
            self.ev.pressure(records, dict(phase, burst=requests))
            row = self.ev.checks[check]
            self.assertEqual(row["ok"], count == 12)
            self.assertEqual(row["pressure_counts"], dict(total=24, successful=count, rejected=24-count, invalid=0))
            self.assertEqual(row["pressure_completion_s"], 1e-9)

    def test_disconnected_replica_must_answer(self):
        def row(status, code="", **headers):
            return dict(request_id="r", status=status, raw='{"error": {"code": "%s"}}' % code, headers=headers)
        unavailable = row(503, "auth_unavailable", **{"x-lf-definite": "true", "retry-after": "1"})
        idle, busy = dict(executed=set()), dict(executed={"r"})
        self.assertTrue(self.ev.denied(idle, unavailable, unreachable=True))
        self.assertTrue(self.ev.denied(idle, row(401, "key_revoked"), unreachable=True))
        self.assertFalse(self.ev.denied(idle, unavailable))
        self.assertFalse(self.ev.denied(busy, unavailable, unreachable=True))
        for answer in (row(0), row(503, "auth_unavailable"), row(200)):
            self.assertFalse(self.ev.denied(idle, answer, unreachable=True))

    def test_retry_after_minimum_survives_late_scheduling(self):
        def sends(a, b, result="ok", **fields):
            records = [dict(at=t, response_end=t, headers={}, body="{}") for t in (0, 5)]
            return dict(a=records[:a], b=records[a:a + b], error=None,
                        results=[dict(result=result, **fields)], script_a=[dict(headers={"Retry-After": "1"})])

        cases = {"definite-503": sends(1, 1), "auth-unavailable": sends(1, 1),
                 "definite-429": sends(2, 0), "refused": sends(0, 1),
                 "ambiguous-503": sends(1, 0, "error", code="overloaded", retryable=False),
                 "ambiguous-500": sends(1, 0, "error", code="internal", retryable=False),
                 "reset": sends(1, 0, "error", code="connection", retryable=False),
                 "twice-503": sends(1, 1, "error", code="overloaded", retryable=True),
                 "response-timeout": sends(1, 0, "error", code="timeout", retryable=False, attempts=1),
                 "staged-response": sends(1, 0, attempts=1)}
        data = {lang: cases for lang in sdk_matrix.LANGUAGES}
        status, detail = sdk_matrix.retry_rules(data)
        self.assertEqual(status, "PASS")
        self.assertEqual(detail["retry_wait_ms"], 5000)
        for case, result in (("response-timeout", sends(1, 0, attempts=1)),
                             ("response-timeout", sends(1, 1, "error", code="timeout", retryable=False, attempts=2)),
                             ("staged-response", sends(1, 0, "error", code="timeout", retryable=False, attempts=1))):
            self.assertEqual(sdk_matrix.retry_rules({"python": dict(cases, **{case: result})})[0], "FAIL")
        for change in (dict(body="{ }"), dict(headers={"x-lf-request-id": "other"})):
            first, second = cases["definite-429"]["a"]
            changed = dict(cases, **{"definite-429": dict(cases["definite-429"], a=[first, dict(second, **change)])})
            self.assertEqual(sdk_matrix.retry_rules({"python": changed})[0], "FAIL")
        cases["definite-503"]["b"][0]["at"] = 0.1
        self.assertEqual(sdk_matrix.retry_rules(data)[0], "FAIL")

    def test_metrics_require_all_seeds_and_real_numbers(self):
        results = {}
        gates = {c["id"] for c in driver.PROFILE["checks"] if c["gate"]}
        for name, spec in driver.PERFORMANCE.items():
            self.assertIn(spec["check"], gates)
            rows = results.setdefault(spec["check"], [dict(seed=s) for s in driver.PROFILE["seeds"]])
            for i, row in enumerate(rows):
                row[name] = i + 1
        reduced = driver.performance_metrics(results)
        self.assertEqual(set(reduced), set(driver.PERFORMANCE))
        self.assertEqual(driver.PROFILE["seeds"], [140011, 140041])
        self.assertEqual(reduced["deploy_seconds"], 2)
        rows = results["S14-DEP-001"]
        for value in (None, True, float("nan"), float("inf"), -1):
            rows[0]["deploy_seconds"] = value
            self.assertNotIn("deploy_seconds", driver.performance_metrics(results))
        rows.pop(0)
        self.assertNotIn("deploy_seconds", driver.performance_metrics(results))


if __name__ == "__main__":
    unittest.main()
