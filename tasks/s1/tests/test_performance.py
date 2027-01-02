# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression cases for separating S1 functional checks from measured performance."""
from pathlib import Path
import runpy
import unittest
from unittest.mock import Mock, patch


DRIVER = runpy.run_path(str(Path(__file__).with_name("driver.py")))
PROFILE = DRIVER["PROFILE"]
score = DRIVER["score"]
relay = DRIVER["relay"]


class PerformanceTests(unittest.TestCase):
    def test_slow_complete_window_and_invalid_responses(self):
        rows = [{"scheduled":i*5_000_000, "return":i*5_000_000+2_000_000_000, "status":"ok"}
                for i in range(200) if i % 20 != 19]
        rows[-1].update(status="info", code="TIMEOUT")
        measured = score.service(rows, 0, 1)
        self.assertEqual(measured["get_p99_ms"], 2000)
        self.assertAlmostEqual(measured["success_fraction"], 189/190)
        self.assertAlmostEqual(measured["goodput_per_s"], 189/2.99)
        with self.assertRaises(score.InfrastructureInvalid):
            score.service(rows[:-1], 0, 1)
        rows[-1].update(code="PROTOCOL")
        with self.assertRaises(AssertionError):
            score.service(rows, 0, 1)

    def test_each_recovery_window_requires_success_even_after_earlier_progress(self):
        # An earlier success makes the full period live. Neither terminal window
        # may borrow that success or the successful calls in the other window.
        rows = [{"scheduled":i*5_000_000, "return":i*5_000_000+2_000_000_000,
                 "status":"ok", "code":None}
                for i in range(37*200) if i % 20 != 19]
        for start_s, seconds in ((1, 6), (7, 30)):
            with self.subTest(seconds=seconds):
                start_ns = start_s*1_000_000_000
                window = rows[start_s*190:(start_s+seconds)*190]
                for row in window:
                    row.update(status="error", code="UNAVAILABLE")
                self.assertGreater(score.service(rows, 0, 37)["successes"], 0)
                with self.assertRaisesRegex(AssertionError, "no successful GET"):
                    score.service(window, start_ns, seconds)
                window[-1].update(status="ok", code=None)
                measured = score.service(window, start_ns, seconds)
                self.assertEqual(measured["successes"], 1)
                self.assertEqual(measured["get_p99_ms"], 2000)
                for row in window:
                    row.update(status="info", code="TIMEOUT")
                with self.assertRaisesRegex(AssertionError, "no successful GET"):
                    score.service(window, start_ns, seconds)
                for row in window:
                    row.update(status="ok", code=None)

    def test_alert_order_and_identity_survive_slow_delivery(self):
        payload = dict(node="d1", device="virtual-d1", event="node_slow", event_id="id",
                       schema="s1-alert-v1", cluster_id="trial", reason="disk_latency",
                       observed_p99_seconds=.25, state="firing")
        alerts = [dict(payload=payload, status=503, ns=25_000_000_000, wire="one"),
                  dict(payload=payload, status=204, ns=32_000_000_000, wire="one"),
                  dict(payload=dict(payload, state="resolved"), status=204, ns=101_000_000_000)]
        def measure(last_off=75):
            return score.alert_evidence(alerts, "d1", "trial", 0, 4_000_000_000, last_off*10**9, 101_000_000_000)
        self.assertEqual(measure()["retry_s"], 7)
        self.assertEqual(measure()["resolve_s"], 26)
        self.assertEqual(measure(last_off=69)["resolve_s"], 32)
        alerts[2]["ns"] += 1
        for last_off in (69, 75):
            with self.assertRaises(AssertionError):
                measure(last_off)
        alerts[2]["ns"] = 72_000_000_000
        self.assertEqual(measure(last_off=69)["resolve_s"], 3)
        with self.assertRaises(AssertionError):
            measure()
        alerts[2]["ns"] = 100_000_000_000
        alerts[1]["wire"] = "different"
        with self.assertRaises(AssertionError):
            measure()
        alerts[1]["wire"] = "one"
        alerts[2]["ns"] = 2
        with self.assertRaises(AssertionError):
            measure()

    def test_relay_slow_success_bad_version_and_watchdog(self):
        events = []
        with patch.object(relay, "http", return_value=(200, relay.ok(1))), \
             patch.object(relay.time, "monotonic_ns", side_effect=[0, 7_000_000_000]):
            relay.issue(Mock(), events, {}, relay.ok(1))
        self.assertEqual(events[0]["end_ns"], 7_000_000_000)
        with patch.object(relay, "http", return_value=(200, relay.ok(2))), self.assertRaises(relay.Violation):
            relay.issue(Mock(), [], {}, relay.ok(1))
        with patch.object(relay, "http", side_effect=TimeoutError), self.assertRaises(score.InfrastructureInvalid):
            relay.issue(Mock(), [], {}, relay.ok(1))
        evidence = {}
        with patch.object(relay, "admin", return_value={"status":"ok"}) as admin, \
             patch.object(relay, "converged_view", return_value={}), \
             patch.object(relay.time, "monotonic", side_effect=[2, 140]):
            relay.recover(Mock(), ("d1","d2","d3"), 0, "d2", evidence)
        self.assertEqual(admin.call_count, 2)
        self.assertEqual(evidence["duration_s"], 138)

    def test_schedule_identity_and_lag(self):
        rows = [dict(id=i, op="get", scheduled=i*5_000_000, invoke=i*5_000_000+9_000_000)
                for i in range(200)]
        DRIVER["verify_schedule"](rows, 0, 1)
        rows[-1]["id"] = 0
        with self.assertRaises(score.InfrastructureInvalid):
            DRIVER["verify_schedule"](rows, 0, 1)

    def test_medians_need_all_seeds_and_do_not_hide_functional_failures(self):
        basic = {row["id"][3:]:{"pass":True} for row in PROFILE["checks"]}
        basic["REG-001"]["ready_seconds"] = 48
        trials = {name:{code:{"pass":True, "observation":{}} for code in basic}
                  for name in PROFILE["coverage"]["case_ids"]}
        for name, decl in DRIVER["PERFORMANCE"].items():
            code = decl["check"][3:]
            if code == "REG-001":
                continue
            plan, field = name.split("_", 1)
            if code == "SLO-001":
                field = field.removeprefix("baseline_")
            for seed, value in zip(PROFILE["seeds"], [300, 700, 500]):
                trials[f"{plan}-{seed}"][code]["observation"][field] = value

        def result():
            return DRIVER["verdict"](basic, trials, None)

        self.assertEqual(result()["status"], "PASS")
        metrics = result()["performance_metrics"]
        self.assertEqual(set(metrics), set(DRIVER["PERFORMANCE"]))
        self.assertEqual(metrics["ready_seconds"], 48)
        self.assertEqual(metrics["sustained_baseline_get_p99_ms"], 500)
        self.assertEqual(metrics["relay_request_p99_ms"], 500)
        single = trials[f"sustained-{PROFILE['seeds'][0]}"]
        for invalid in (None, True, -1, float("inf"), float("nan")):
            single["SLO-001"]["observation"]["get_p99_ms"] = invalid
            self.assertNotIn("sustained_baseline_get_p99_ms", result()["performance_metrics"])
            self.assertEqual(result()["status"], "PASS")
        for code in ("SLO-001", "HDG-001", "SAF-001"):
            single[code]["pass"] = False
            self.assertEqual(result()["status"], "FAIL")
            single[code]["pass"] = True
        single["HDG-001"] = {"invalid":"missing server evidence"}
        self.assertEqual(result()["status"], "INCONCLUSIVE")


if __name__ == "__main__":
    unittest.main()
