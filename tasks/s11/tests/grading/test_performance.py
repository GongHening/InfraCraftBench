# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic checks of correctness, evidence coverage and measurement extraction."""
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import evidence
import grader
import predicates


class PerformanceChecks(unittest.TestCase):
    def test_worst_observation_and_no_fabricated_samples(self):
        declarations = {"sdk_close_ms": {"check": "S11-SDK-002", "direction": "lower"}}
        seeds = [{"seed": seed, "detail": {"python": {"sdk_close_ms": 2}, "typescript": {"sdk_close_ms": 7}}}
                 for seed in evidence.SEEDS]
        row = {"id": "S11-SDK-002", "gate": True, "seeds": seeds}
        self.assertEqual(grader.performance_metrics([row], declarations), {"sdk_close_ms": 7})
        self.assertEqual(grader.performance_metrics([dict(row, seeds=seeds[:-1])], declarations), {})
        for invalid in (None, float("inf"), float("nan"), -1, False):
            seeds[-1]["detail"]["python"]["sdk_close_ms"] = invalid
            self.assertEqual(grader.performance_metrics([row], declarations), {})

    def test_engine_kill_requires_observed_signal_and_model_unload(self):
        row = dict(kind="ENGINE_KILL", target="n2", pid=42, start_ms=10, first_effect_ms=11, effects=1, follows=None)
        self.assertEqual(predicates._faults(SimpleNamespace(faults=[row]), "ENGINE_KILL", 1), [row])
        for invalid in ({"pid": None}, {"pid": 0}, {"first_effect_ms": None}, {"first_effect_ms": 9}, {"effects": 0}):
            view = SimpleNamespace(faults=[dict(row, **invalid)])
            with self.assertRaises(evidence.Missing):
                predicates._faults(view, "ENGINE_KILL", 1)

    def test_native_performance_uses_only_observed_timings(self):
        measured = dict(ttft_p50=120, ttft_p90=450, tpot_p90=15, gap_p99=80)
        with patch.object(predicates, "_measured_latencies", return_value=measured):
            self.assertEqual(predicates.tpot_improvement(None), {"tpot_p90_ms": 15, "gap_p99_ms": 80})
            self.assertEqual(predicates.ttft_not_worse(None), {"ttft_p50_ms": 120, "ttft_p90_ms": 450})

    def test_population_mismatch_is_still_a_violation(self):
        call = {"id": "x", "oracle": {}}
        with patch.object(predicates, "mismatch", return_value="wrong token"):
            with self.assertRaises(evidence.Violation):
                predicates._latencies([call], {"x": None})

    def test_slow_flush_and_resource_leak_are_distinct(self):
        stats = dict(kv_blocks_allocated=0, seqs_open=0, exports_open=0, imports_in_flight=0)
        devices = [dict(node=n, stats=dict(stats), exports=[]) for n in evidence.ENGINE_NODES]
        point = dict(label="end", devices=devices, flush=dict(status=200, sent_ms=5, ended_ms=15005))
        view = SimpleNamespace(run={"quiesce": [point]})
        self.assertEqual(predicates.quiescent_leaks(view)["flush_max_ms"], 15000)
        devices[0]["stats"]["seqs_open"] = 1
        with self.assertRaises(evidence.Violation):
            predicates.quiescent_leaks(view)

    def test_fast_plan_still_supplies_the_required_observations(self):
        workload = evidence.WORKLOAD
        seed, = evidence.SEEDS
        profile = json.loads((Path(__file__).resolve().parents[1] / "profile.json").read_text())
        self.assertEqual(list(workload.PLANS), list(evidence.PLANS))
        self.assertEqual(profile["coverage"]["case_ids"], [f"{plan}/{seed}" for plan in evidence.PLANS])
        schedules = {plan: workload.plan_calls(plan, seed) for plan in evidence.PLANS}
        for plan, calls in schedules.items():
            self.assertEqual(len({call["id"] for call in calls}), len(calls))
            self.assertEqual({call["phase"] for call in calls}, {p["name"] for p in workload.PLANS[plan]["phases"]})
            self.assertGreaterEqual(len(calls), 78)

        mixed = schedules["mixed"]
        timed = [dict(call, scheduled_ms=call["offset_ms"]) for call in mixed]
        population = predicates._population(timed, "disagg", 0)
        self.assertGreaterEqual(len(population), 300)
        self.assertGreaterEqual(sum(call["body"]["max_tokens"] >= 16 for call in population), 100)
        self.assertEqual(sum(call["kind"] == "burst" for call in mixed), 30)
        self.assertEqual(sum(call["kind"] == "probe" for call in mixed), 40)

        ratio = workload.PLANS["ratio"]
        self.assertIn("selftest", ratio)
        self.assertEqual(ratio["phases"][0]["config"]["mode"], "colocated")
        self.assertEqual(ratio["phases"][1]["config"], ratio["phases"][2]["config"])
        self.assertEqual(sum(call["kind"] == "existing" for call in schedules["ratio"]), 76)
        self.assertLess(ratio["faults"][0]["end_ms"], ratio["config_changes_ms"][0]["at"])
        self.assertEqual(len(ratio["config_changes_ms"]), 3)
        for start, end in ((0, ratio["faults"][0]["start_ms"]),
                           (ratio["faults"][0]["start_ms"], ratio["faults"][0]["end_ms"])):
            self.assertGreaterEqual(sum(call["phase"] == "ratio" and call["body"].get("stream")
                                        and start <= call["offset_ms"] < end for call in schedules["ratio"]), 30)

        link, devices = workload.PLANS["fault-recovery"]["phases"]
        self.assertEqual([fault["kind"] for fault in link["faults"]], ["LINK_DOWN", "LINK_DOWN"])
        self.assertEqual([(fault["kind"], fault["target"].split("-")[0]) for fault in devices["faults"]],
                         [("DEVICE_ERROR", "prefill"), ("ENGINE_KILL", "prefill"),
                          ("DEVICE_ERROR", "busiest"), ("ENGINE_KILL", "busiest")])
        self.assertEqual([fault.get("then") for fault in devices["faults"]],
                         [None, None, {"kind": "DEVICE_ERROR", "target": "relief-device"}, None])
        for fault in devices["faults"][2:]:
            # Placement binds long requests only. 12 of them still decoding on 3 devices put 4 on one of them.
            before = [call for call in schedules["fault-recovery"] if call["phase"] == devices["name"]
                      and call["kind"] == "fault-probe" and 0 < fault["start_ms"] - call["offset_ms"] < 5000]
            self.assertEqual(len(before), 12)
            for call in before:
                text = "".join(message["content"] for message in call["body"]["messages"])
                # The payload alone is one token per byte, and a decoded token takes at least 8.68 ms.
                self.assertGreaterEqual(len(text.rsplit("\n", 1)[1]), 1024)
                self.assertTrue(call["body"]["stream"])
                # A second failure can wait 3000 ms for streams that have not resumed yet.
                still_open = fault["start_ms"] - call["offset_ms"] + (3000 if "then" in fault else 0)
                self.assertGreater(call["body"]["max_tokens"] * 8.68, still_open)
            drawn = [call["body"] for call in before if "seed" not in call["body"] and call["body"]["temperature"] > 0]
            self.assertEqual(len(drawn), 6)
        for index, fault in enumerate(link["faults"]):
            start = fault["start_ms"]
            end = fault["end_ms"]
            next_fault = link["faults"][index + 1]["start_ms"] if index + 1 < len(link["faults"]) else link["duration_ms"]
            calls = [call for call in schedules["fault-recovery"] if call["phase"] == "link"]
            self.assertGreaterEqual(sum(start <= call["offset_ms"] < end for call in calls), 20)
            self.assertGreaterEqual(sum(end + 30000 <= call["offset_ms"] < next_fault and call["kind"] == "recovery-probe"
                                        for call in calls), 10)
        cancels = [call for call in schedules["cancel"] if call["kind"] == "cancel"]
        self.assertGreaterEqual(len(cancels), 200)
        self.assertGreaterEqual(sum(call["cancel"]["mode"] == "transfer" for call in cancels), 40)
        migrate = schedules["decode-migrate"]
        leading, second = [call for call in migrate if call["kind"] == "migration"]
        self.assertEqual((len(migrate), migrate[0], migrate[-1]), (82, leading, second))
        self.assertEqual((leading["cancel"], second["cancel"]["mode"]), (None, "migration"))
        self.assertNotEqual(leading["body"]["messages"], second["body"]["messages"])
        slowdowns = [fault["stream"] for fault in workload.PLANS["decode-migrate"]["faults"] if fault["kind"] == "SLOW"]
        self.assertEqual(slowdowns, ["leading", "second"])

    def test_late_send_keeps_the_original_schedule(self):
        generated = dict(id="x", phase="p", kind="trace", body={"stream": True}, tenant="x",
                         offset_ms=10, cancel=None)
        call = dict(generated, scheduled_ms=110, sent_ms=900, ended_ms=1100)
        run = dict(plan="mixed", seed=evidence.SEEDS[0], phases=[dict(name="p", start_ms=100)], calls=[call])
        with patch.object(evidence.WORKLOAD, "plan_calls", return_value=[generated]):
            evidence._check_workload(run)
            call["scheduled_ms"] = call["sent_ms"]
            with self.assertRaisesRegex(evidence.Missing, "schedule changed"):
                evidence._check_workload(run)


if __name__ == "__main__":
    unittest.main()
