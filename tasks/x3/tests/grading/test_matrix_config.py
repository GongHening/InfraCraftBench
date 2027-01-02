"""Both grader profiles must identify exactly the cases and checks they actually run."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import matrix_config as matrix
import plan

TESTS = Path(__file__).resolve().parents[1]


def config(tests):
    raw = (tests / "profile.json").read_bytes()
    profile = json.loads(raw)
    checks = json.loads((tests / "grading/checks.json").read_bytes())
    matrix.validate(profile, checks)
    return profile, checks


class ProfileTest(unittest.TestCase):
    def test_expansion_checks_the_matrix_independently_of_formatting(self):
        profile, checks = config(TESTS)
        if profile["profile"] == matrix.DEFAULT:
            full, _ = matrix.full_config(json.dumps(profile).encode(), checks)
            self.assertEqual(json.loads(full)["profile"], matrix.FULL)
        profile["seeds"] = [999]
        with self.assertRaisesRegex(ValueError, "case matrix disagree"):
            matrix.full_config(json.dumps(profile).encode(), checks)

    def test_measurement_coverage_and_worst_seed(self):
        sys.path.insert(0, str(TESTS))
        try:
            from grading.performance import FLOORS, performance_metrics
        finally:
            sys.path.pop(0)
        definitions = json.loads((TESTS / "performance.json").read_text())
        self.assertTrue(all(definitions[name]["direction"] == "lower" for name in FLOORS))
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
            short = [dict(row, seeds=[dict(run, observation=dict.fromkeys(run["observation"], 0.001)) for run in row["seeds"]])
                     for row in rows]
            self.assertEqual(performance_metrics(profile, short), dict.fromkeys(definitions, 0.001) | FLOORS)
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
            for name in ("profile.json", "grading/checks.json", "grading/plan.py",
                         "grading/matrix_config.py", "grading/contracts/gen_jobs.py"):
                (tests / name).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(TESTS / name, tests / name)
            shutil.copyfile(TESTS.parent / "task.toml", tests.parent / "task.toml")
            matrix.install_full(tests)
            full, expanded = config(tests)
            self.assertEqual(full["seeds"], [13, 29, 71])
            self.assertIn('profile = "single-host-v9-full"', (tests.parent / "task.toml").read_text())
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

    def test_tenancy_faults_fit_the_order_of_the_probes(self):
        for seed in matrix.ALL_SEEDS:
            case, specs = plan.case_plan("tenancy", seed), plan.tenancy_specs(seed)
            order = {probe["id"]: index for index, probe in enumerate(case["probes"])}
            faults = {fault["id"]: fault for fault in case["faults"]}
            bound = {probe["bind"]: order[probe["id"]] for probe in case["probes"] if probe["bind"]}
            self.assertEqual((len(order), len(faults)), (len(case["probes"]), len(case["faults"])))
            self.assertEqual((tuple(specs), tuple(bound)), (plan.TENANCY_JOBS, plan.TENANCY_JOBS))
            self.assertEqual(len({spec["seed"] for spec in specs.values()}), len(specs))
            for fault in case["faults"]:
                self.assertIn(fault["after"], order)
                if "until" in fault:
                    self.assertLess(order[fault["after"]], order[fault["until"]])
                    # A stop or kill in this update discards at least one update since the last checkpoint.
                    spec = specs[fault["job"]]
                    self.assertEqual(fault["position"] // 4, fault["update"])
                    self.assertIn(fault["update"], range(1, spec["total_updates"]))
                    self.assertNotEqual(fault["update"] % spec["checkpoint"]["interval_updates"], 0)
            # A condition can only wait for what has happened by then.
            for probe in case["probes"]:
                when = probe["when"] or {}
                for symbol in {*when.get("running", []), *when.get("terminal", []), *when.get("published_at_least", {})}:
                    self.assertLess(bound[symbol], order[probe["id"]])
                if "after_probe" in when:
                    self.assertLess(order[when["after_probe"]], order[probe["id"]])
                if "held" in when:
                    self.assertEqual(when["running"], [faults[when["held"]]["job"]])
                for name in {when.get("after_fault"), when.get("held")} - {None}:
                    self.assertLess(order[faults[name]["after"]], order[probe["id"]])
                    self.assertLessEqual(order[probe["id"]], order[faults[name].get("until", probe["id"])])
            self.assertGreaterEqual(faults["hold-crash"]["sample_index"], 4)
            same = ("job", "update", "position", "sample_index")
            self.assertEqual([faults["hold-failure"][name] for name in same], [faults["reward-fatal"][name] for name in same])
            self.assertLess(list(faults).index("hold-failure"), list(faults).index("reward-fatal"))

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
