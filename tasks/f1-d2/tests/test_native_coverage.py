"""Offline regression tests for the F1-D2/D3 adapter and native seed loop."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import yaml

from cbtools.grader.context import Inconclusive
from cbtools.grader.run import Grader
from native_coverage import ObserveNativeChecks
from supervisor.single_host_coverage import verify_coverage

with patch.dict(os.environ, CB_F1_KIT=".", CB_F1_TASK="F1-D2", CB_F1_TRIAL=".",
                CB_F1_NETWORK="offline", CB_SINGLE_HOST_RUN="test"):
    from evaluate import SingleHostGrader


TASKS = Path(__file__).resolve().parents[2]


class LocalGrader(Grader):
    """Use the native case scheduler and TestContext without a Docker deployment."""

    def __init__(self, root, outcomes):
        self.out = root / "native"
        self.a = SimpleNamespace(quick=False)
        self.family = "F1"
        self.pkg = self.tools_bin = root
        self.hidden = {"params": {}, "calibration": {}}
        self.constants = self.endpoints = {}
        self.schema = self.grader_cpus = None
        self.outcomes = outcomes
        self.visited = []

    def deploy(self, *args, **kwargs):
        pass

    def _canary(self):
        return None

    def load_entry(self, entry):
        def probe(ctx):
            self.visited.append(ctx.seed)
            outcome = self.outcomes[ctx.run_index]
            if outcome == "INCONCLUSIVE":
                raise Inconclusive("ambiguous exit time")
            ctx.check(outcome == "PASS", "partial (EOF inside response)")
        return probe


class ObservedGrader(ObserveNativeChecks, LocalGrader):
    pass


class FastGrader(SingleHostGrader, LocalGrader):
    pass


class NativeCoverageTest(unittest.TestCase):
    def test_fast_scheduler_matches_profile_and_observes_one_run(self):
        grader = FastGrader.__new__(FastGrader)
        grader.a = SimpleNamespace(quick=False)
        for task in ("f1-d2", "f1-d3"):
            with self.subTest(task=task):
                directory = TASKS / task / "tests"
                tests = yaml.safe_load((directory / "package/tests/tests.yaml").read_text())
                profile = json.loads((directory / "profile.json").read_text())
                plan = {f"{test['id']}/run-{index + 1}": seed
                        for test in tests for index, seed in grader.case_seeds(test)}
                self.assertEqual(len(plan), len(tests))
                self.assertEqual(set(plan), set(profile["coverage"]["case_ids"]))
                self.assertEqual(set(plan.values()), set(profile["seeds"]))
                test = next(row for row in tests if row["method"] == "statistical")
                with TemporaryDirectory() as tmp:
                    instance = FastGrader(Path(tmp), ["FAIL"])
                    record = instance.run_test(test)
                self.assertEqual((record["status"], record["runs"], record["need"]), ("FAIL", 1, 1))
                self.assertEqual(record["observed_runs"][0]["status"], "FAIL")
    def run_check(self, identity, outcomes):
        directory = TASKS / identity[:5].lower() / "tests"
        tests = yaml.safe_load((directory / "package/tests/tests.yaml").read_text())
        test = next(row for row in tests if row["id"] == identity)
        test["seeds"] = 3
        profile = json.loads((directory / "profile.json").read_text())
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            grader = ObservedGrader(root, outcomes)
            record = grader.run_test(test)
            rows = [json.loads(line) for line in (root / "native-check-observations.jsonl").read_text().splitlines()]
            seeds = [seed for _, seed in grader.case_seeds(test)]
            self.assertEqual(grader.visited, seeds[:len(outcomes)])
            completed = [seed for seed, status in zip(seeds, outcomes) if status != "INCONCLUSIVE"]
            self.assertEqual(completed, [row["seed"] for row in rows])
            self.assertEqual(record["observed_runs"], [
                {key: row[key] for key in ("case", "seed", "status")} for row in rows])
            # Exercise the published selectors with a synthetic three-run plan.
            coverage = profile["coverage"]
            coverage["case_ids"] = [f"{identity}/run-{index + 1}" for index in range(3)]
            lifecycle = {"unit": {"role": "evaluator", "name": "unit", "image_id": "fixture",
                                  "events": {"start": 1, "destroy": 2}}}
            receipt, _ = verify_coverage({"coverage": coverage, "roles": ["evaluator"], "seeds": seeds},
                                         root, lifecycle)
            return record, receipt

    def test_partial_response_does_not_skip_other_seeds(self):
        record, receipt = self.run_check("F1-D3-B-OPS-002", ["FAIL", "PASS", "PASS"])
        self.assertEqual(record["status"], "FAIL")
        self.assertEqual(record["passes"], 2)
        self.assertIn("EOF inside response", record["messages"][0])
        self.assertEqual(record["missing_seeds"], [])
        self.assertEqual(receipt["seeds"], [1824, 2824, 3824])
        self.assertTrue(receipt["attested"], receipt["issues"])

    def test_binary_and_statistical_thresholds(self):
        for identity, outcomes, status in (
            ("F1-D2-B-OPS-002", ["PASS"] * 3, "PASS"),
            ("F1-D2-B-SLO-001", ["FAIL", "FAIL", "PASS"], "FAIL"),
            ("F1-D3-B-SLO-001", ["FAIL", "PASS", "PASS"], "PASS"),
        ):
            with self.subTest(identity=identity):
                record, receipt = self.run_check(identity, outcomes)
                self.assertEqual(record["status"], status)
                self.assertEqual([row["status"] for row in record["observed_runs"]], outcomes)
                self.assertTrue(receipt["attested"], receipt["issues"])

    def test_inconclusive_run_cannot_supply_missing_observations(self):
        record, receipt = self.run_check("F1-D3-B-OPS-002", ["FAIL", "INCONCLUSIVE"])
        self.assertEqual(record["status"], "INCONCLUSIVE")
        self.assertEqual(record["missing_seeds"], [2824, 3824])
        self.assertEqual(receipt["cases"], ["F1-D3-B-OPS-002/run-1"])
        self.assertFalse(receipt["attested"])
        self.assertTrue(any("seed coverage mismatch" in msg for msg in receipt["issues"]))
