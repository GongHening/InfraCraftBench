"""Both grader profiles must identify exactly the cases and checks they actually run."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import matrix_config as matrix
import plan

TESTS = Path(__file__).resolve().parents[1]


def config(tests):
    raw = (tests / "profile.json").read_bytes()
    profile = json.loads(raw)
    release = json.loads((tests / "release.json").read_bytes())
    checks = json.loads((tests / "grading/checks.json").read_bytes())
    assert "profile" not in release
    matrix.validate(profile, checks)
    return profile, checks


class ProfileTest(unittest.TestCase):
    def test_expansion_checks_the_matrix_independently_of_formatting(self):
        profile, checks = config(TESTS)
        release = json.loads((TESTS / "release.json").read_bytes())
        if profile["profile"] == matrix.DEFAULT:
            full, _, images = matrix.full_config(json.dumps(profile).encode(), checks, release)
            self.assertEqual(images, release)
            self.assertEqual(json.loads(full)["profile"], matrix.FULL)
        profile["seeds"] = [999]
        with self.assertRaisesRegex(ValueError, "case matrix disagree"):
            matrix.full_config(json.dumps(profile).encode(), checks, release)

    def test_measurement_coverage_and_worst_seed(self):
        sys.path.insert(0, str(TESTS))
        try:
            from grading.performance import performance_metrics
        finally:
            sys.path.pop(0)
        definitions = json.loads((TESTS / "performance.json").read_text())
        profile, _ = config(TESTS)
        for name, seeds in matrix.MODES.items():
            profile.update(profile=name, seeds=list(seeds), coverage={"case_ids": matrix.case_ids(seeds)})
            rows = []
            expected = {}
            for check in profile["checks"]:
                check_id = check["id"]
                real_seeds = [0] if check_id in matrix.STATIC else list(seeds)
                observations = {}
                for key, spec in definitions.items():
                    if spec["check"] == check_id:
                        self.assertTrue(check["gate"])
                        observations[key] = None
                        worst = max if spec["direction"] == "lower" else min
                        expected[key] = worst(real_seeds)
                rows.append(dict(check, status="PASS", seeds=[
                    dict(seed=s, status="PASS", observation=dict.fromkeys(observations, s))
                    for s in real_seeds]))
            self.assertEqual(set(expected), set(definitions))
            self.assertEqual(performance_metrics(profile, rows), expected)
            item = next(r for r in rows if r["id"] == "X3-PRF-001")["seeds"]
            for bad in (False, -1, None, float("nan"), float("inf")):
                item[0]["observation"]["rollout_efficiency"] = bad
                self.assertNotIn("rollout_efficiency", performance_metrics(profile, rows))
            item[0]["observation"]["rollout_efficiency"] = 0.01
            item[0]["status"] = "FAIL"
            self.assertNotIn("rollout_efficiency", performance_metrics(profile, rows))
            item.pop(0)
            self.assertNotIn("rollout_efficiency", performance_metrics(profile, rows))

    def test_preserve_boundary_and_direction(self):
        for seed, target, first in [(13, 5, 0), (29, 6, 1), (71, 7, 0)]:
            for family, expected in zip(plan.ADAPTIVE, (first, 1 - first)):
                decision = next(f for f in plan.faults(family, seed) if f["id"] == "decision")
                self.assertEqual((decision["effective_update"], decision["versions"]), (target, expected))

    def test_full_layer_preserves_every_shared_case(self):
        profile, checks = config(TESTS)
        current = plan.request_plan()
        if profile["profile"] == matrix.FULL:
            self.assertEqual(len(current["cases"]), 12)
            return
        self.assertEqual(current["seeds"], [29])
        self.assertEqual(len(current["cases"]), 4)
        with tempfile.TemporaryDirectory() as tmp:
            tests = Path(tmp) / "tests"
            for name in ("profile.json", "release.json", "grading/checks.json", "grading/plan.py",
                         "grading/matrix_config.py", "grading/contracts/gen_jobs.py"):
                (tests / name).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(TESTS / name, tests / name)
            shutil.copyfile(TESTS.parent / "task.toml", tests.parent / "task.toml")
            matrix.install_full(tests)
            full, expanded = config(tests)
            self.assertEqual(full["seeds"], [13, 29, 71])
            self.assertIn('profile = "single-host-v7-full"', (tests.parent / "task.toml").read_text())
            self.assertEqual(profile["checks"], full["checks"])
            for a, b in zip(checks, expanded):
                self.assertEqual(a | {"seeds": b["seeds"]}, b)
            data = subprocess.check_output(
                [sys.executable, "-B", "-c", "import plan; print(plan.plan_bytes().decode())"],
                cwd=tests / "grading")
            cases = json.loads(data)["cases"]
            self.assertEqual(len(cases), 12)
            self.assertEqual([c for c in cases if c["seed"] == 29], current["cases"])
            self.assertEqual(config(TESTS)[0], profile)

    def test_hotswap_issues_short_plan_with_training_headroom(self):
        sys.path.insert(0, str(TESTS))
        try:
            from driver import probes
        finally:
            sys.path.pop(0)
        for seed in matrix.ALL_SEEDS:
            case = plan.case_plan("hotswap", seed)
            observed = []

            def collect_script(client, script):
                observed.extend(script)

            with patch.object(probes.Probes, "run", collect_script):
                probes.hotswap(None, case, {"job_id": "job", "tenant": "orchid"}, 0)

            self.assertCountEqual([probe["id"] for probe in observed],
                                  [probe["id"] for probe in case["probes"]])
            self.assertEqual(len(observed), 56)
            first = case["jobs"][0]["spec"]["initial_version"]
            versions = [probe["when"]["published_at_least"]["H"] - first for probe in observed]
            self.assertEqual((min(versions), max(versions)), (0, 11))
            self.assertEqual(sum(probe["expect"]["generate"] == "latest" for probe in observed), 28)

    def test_hotswap_stops_after_success_without_sending_skipped_probes(self):
        sys.path.insert(0, str(TESTS))
        try:
            from driver import probes
        finally:
            sys.path.pop(0)
        case = plan.case_plan("hotswap", 29)
        http = Mock()
        http.request.return_value = (200, {"state": "SUCCEEDED"})
        probes.hotswap(http, case, {"job_id": "job", "tenant": "orchid"}, time.monotonic() + 1)
        self.assertEqual(http.request.call_count, 4)
        self.assertTrue(all(call.args[1] == "GET" for call in http.request.call_args_list))

        http.request.return_value = (200, {"state": "FAILED"})
        with self.assertRaisesRegex(RuntimeError, "job exited"):
            probes.hotswap(http, case, {"job_id": "job", "tenant": "orchid"}, time.monotonic() + 1)

    def test_active_checks_have_planned_evidence(self):
        profile, checks = config(TESTS)
        cases = {(item["family"], item["seed"]): item for item in plan.request_plan()["cases"]}
        for check in checks:
            for family in set(check["families"]) & set(matrix.FAMILIES):
                self.assertTrue(all((family, seed) in cases for seed in check["seeds"]))
        for seed in profile["seeds"]:
            clean = cases["clean", seed]
            validation = clean["validation_probes"]
            self.assertEqual(validation[0]["id"], "val.list.before")
            self.assertEqual(validation[-1]["expect"]["same_as"], "val.list.before")
            self.assertTrue(all(probe["expect"]["status"] == 400 for probe in validation[1:-1]))
            self.assertEqual(clean["jobs"][0]["spec"]["total_updates"], 16)
            self.assertEqual(len(clean["generate_probes"]), 4)

    def test_rows_cover_the_planned_seeds_and_stay_independent(self):
        for name, seeds in matrix.MODES.items():
            profile, _ = config(TESTS)
            profile.update(profile=name, seeds=list(seeds), coverage={"case_ids": matrix.case_ids(seeds)})
            scheduled = {"cases": [{"family": f, "seed": s} for f in matrix.FAMILIES for s in seeds]}
            rows = [dict(c, status="PASS", seeds=[{"seed": s, "status": "PASS"}
                                                  for s in ([0] if c["id"] in matrix.STATIC else seeds)])
                    for c in profile["checks"]]

            def states(rows, plan=scheduled):
                return [row["status"] for row in matrix.check_rows(profile, plan, rows)]
            count = len(rows)
            self.assertEqual(states(rows), ["PASS"] * count)
            self.assertEqual(set(states(rows, {})), {"INCONCLUSIVE"})
            # A missing, duplicate, unfinished or wrongly seeded row costs only its own check.
            for changed in (rows[:1] + rows[2:], [*rows, rows[1]], rows[:1] + [rows[1] | {"status": "ERROR_INFRA"}] + rows[2:],
                            rows[:1] + [rows[1] | {"seeds": [{"seed": 1, "status": "PASS"}]}] + rows[2:]):
                self.assertEqual(states(changed), ["PASS", "INCONCLUSIVE"] + ["PASS"] * (count - 2))
            failed = rows[:1] + [rows[1] | {"status": "FAIL"}] + rows[2:]
            self.assertEqual(states(failed), ["PASS", "FAIL"] + ["PASS"] * (count - 2))


if __name__ == "__main__":
    unittest.main()
