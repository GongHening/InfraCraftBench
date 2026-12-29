"""The operator-only comparison must leave the formal matrix alone."""
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import scaling_trial as trial
import plan
from model import Incomplete


class ScalingTrialTests(unittest.TestCase):
    def test_two_plans_differ_only_in_rollout_workers_and_derived_probes(self):
        for seeds in ((29,), (13, 29, 71)):
            with patch.object(plan, "SEEDS", seeds):
                formal = plan.plan_bytes()
                one, four = (json.loads(plan.plan_bytes(scaling_workers=n)) for n in (1, 4))
                self.assertEqual(len(one["cases"]), len(seeds))
                self.assertEqual(one["seeds"], list(seeds))
                for single, parallel in zip(one["cases"], four["cases"], strict=True):
                    self.assertEqual(parallel, plan.case_plan("clean", parallel["seed"]))
                    self.assertEqual(len(single["generate_probes"]), 4)
                    for case, n in ((single, 1), (parallel, 4)):
                        spec = case["jobs"][0]["spec"]
                        self.assertEqual((spec["rollout_workers"], spec["total_updates"]), (n, 16))
                        self.assertEqual(json.loads(case["job_probes"]["running"][0]["body_text"]), spec)
                        self.assertEqual(json.loads(case["validation_probes"][-2]["body_text"]), spec)
                    single["jobs"][0]["spec"]["rollout_workers"] = 4
                    for name in ("validation_probes", "job_probes"):
                        single.pop(name)
                        parallel.pop(name)
                self.assertEqual(one, four)
                self.assertEqual(formal, plan.plan_bytes())
                self.assertEqual(len(json.loads(formal)["cases"]), 4 * len(seeds))

    def test_trial_is_limited_to_clean_one_or_four(self):
        for n in (2, True, 4.0):
            with self.assertRaises(ValueError):
                plan.request_plan(scaling_workers=n)
        with self.assertRaises(ValueError):
            plan.case_plan("scale1", 29, scaling_workers=1)

    def test_a_single_process_cannot_supply_the_parallel_measurement(self):
        case = plan.case_plan("clean", 29, scaling_workers=4)
        view = SimpleNamespace(total=16, generations=[SimpleNamespace(node="host", pid=42, done={})] * 4)
        record = Mock()
        record.get.return_value, record.jsonl.return_value = "completed", []
        observation = (record, case["jobs"][0], view, 1, 1, {})
        with patch.object(trial.checks_platform, "immutability"), \
                patch.object(trial.checks_rl, "_work_rate", return_value=observation), \
                self.assertRaisesRegex(Incomplete, "process count"):
            trial.measure(None, case)

    def test_comparison_pairs_by_seed_and_detects_different_plans(self):
        arms = {}
        for role, n, rate in (("reference", 4, 6), ("reference", 1, 2), ("candidate", 4, 4), ("candidate", 1, 1)):
            arms[f"{role}-{n}"] = {"plan_sha256": str(n), "seeds": {
                str(s): {"positions_s": rate, "efficiency": rate / n} for s in plan.SEEDS}}
        result = trial.compare(arms)
        self.assertEqual(set(result), set(map(str, plan.SEEDS)))
        self.assertEqual(result["29"]["speedup_ratio"], 4 / 3)
        self.assertEqual(result["29"]["efficiency_ratio_4"], 2 / 3)
        arms["candidate-1"]["plan_sha256"] = "different"
        with self.assertRaises(Incomplete):
            trial.compare(arms)
