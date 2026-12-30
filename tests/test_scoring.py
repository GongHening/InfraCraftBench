"""Check the published weights and the supervisor -> receipt -> summary path."""
from __future__ import annotations

import json
import math
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, Mock, patch

from infracraftbench.runner import performance, single_host
from infracraftbench.paths import checkout_root
from infracraftbench.scoring import checks as scoring, comparison, rubric

ROOT = checkout_root()


def config(task):
    directory = ROOT / "tasks" / task.lower() / "tests"
    profile = single_host._profile(directory, task)
    policy = performance.policy_for(directory, profile)
    return profile, policy


def rubric_file(task):
    return ROOT / "tasks" / task.lower() / "tests/rubric.json"


def groups_for(task):
    return rubric.rubric_for(*config(task), rubric_file(task).read_bytes())


def observation(profile, failed):
    # A failing diagnostic must never lower the score.
    return dict(profile, complete=True, score_valid=True, success=not failed,
                status="FAIL" if failed else "PASS", partial_score=42, group_scores=["untrusted"],
                evidence=["proof"], checks=[
                    dict(row, status="FAIL" if row["id"] in failed or not row["gate"] else "PASS",
                         detail="fixture") for row in profile["checks"]])


def observations_for_pair(task, policy):
    native = {"performance_metrics": dict.fromkeys(policy, 100)}
    if comparison.strategy(task) == "inline":
        native["performance_workloads"] = {v["check"]: "a" * 64 for v in policy.values()}
    if task == "F1-D5":
        native["performance_windows"] = [dict(errors=0, w_put_ops_s=100, w_put_p99_ms=100) for _ in range(3)]
    return native


def scored(groups, profile, policy, failed):
    native = observation(profile, failed)
    task = profile["task"]
    values = observations_for_pair(task, policy)
    report = comparison.compare(task, policy, native["checks"], values, values) if policy else None
    return scoring.score_submission(groups, native["checks"], policy, report)


class RubricTests(unittest.TestCase):
    def test_all_weights_and_every_single_gate_failure(self):
        totals = [0] * 5
        for task in sorted(rubric.TASKS):
            with self.subTest(task=task):
                profile, policy = config(task)
                groups = groups_for(task)
                gates = [check for group in groups for check in group.checks]
                counts = (len(profile["checks"]), len(gates), len(policy),
                          len({r["check"] for r in policy.values()}), sum(r.get("optional", False) for r in policy.values()))
                totals = [x + y for x, y in zip(totals, counts)]
                for group in groups:
                    for check in group.checks:
                        score = scored(groups, profile, policy, {check})
                        maximum = 80 if comparison.strategy(task) == "separate" else 100
                        self.assertAlmostEqual(score["partial_score"], (maximum - group.points / len(group.checks)) / 100)
                        self.assertIsNone(score["performance_score"])
                        self.assertEqual(score["performance_points"], 0)
                        self.assertEqual([c for g in score["group_scores"] for c in g["failed_checks"]], [check])
                self.assertEqual(scored(groups, profile, policy, gates)["partial_score"], 0)
        self.assertEqual(len(rubric.TASKS), 25)
        self.assertEqual(totals, [1063, 1012, 433, 196, 8])
        modes = [comparison.strategy(t) for t in rubric.TASKS]
        self.assertEqual({m: modes.count(m) for m in set(modes)}, {"inline": 7, "none": 2, "separate": 16})

    def test_each_metric_can_only_deny_its_one_declared_test(self):
        audited = {"inline": 0, "separate": 0}
        for task in sorted(rubric.TASKS):
            profile, policy = config(task)
            groups = groups_for(task)
            checks = observation(profile, ())["checks"]
            reference = observations_for_pair(task, policy)
            mode = comparison.strategy(task)
            for metric, rule in policy.items():
                with self.subTest(task=task, metric=metric):
                    candidate = observations_for_pair(task, policy)
                    slower = 90 if rule["direction"] == "higher" else 110
                    candidate["performance_metrics"][metric] = slower
                    if task == "F1-D5" and metric in ("w_put_ops_s", "w_put_p99_ms"):
                        for window in candidate["performance_windows"]:
                            window[metric] = slower
                    report = comparison.compare(task, policy, checks, candidate, reference)
                    result = scoring.score_submission(groups, checks, policy, report)
                    failed = [r for r in result["tests"] if r["status"] == "FAIL"]
                    prefix = "perf:" if mode == "separate" else ""
                    self.assertEqual([r["id"] for r in failed], [prefix + rule["check"]])
                    self.assertAlmostEqual(result["score"], 100 - failed[0]["weight"])
                    self.assertEqual(report["status"], "FAIL")
                    self.assertTrue(all(r["status"] == "PASS" for r in checks if r["gate"]))
                    audited[mode] += 1
        self.assertEqual(audited, {"inline": 47, "separate": 386})

    def test_optional_performance_tests_redistribute_weight(self):
        omitted = 0
        for task in sorted(rubric.TASKS):
            profile, policy = config(task)
            required = {key: rule for key, rule in policy.items() if not rule.get("optional")}
            if len(required) == len(policy):
                continue
            owners = {rule["check"] for rule in required.values()}
            omitted += len({rule["check"] for rule in policy.values()} - owners)
            values = dict.fromkeys(required, 100)
            groups = groups_for(task)
            candidate = dict(values)
            name = next(iter(required))
            candidate[name] = 90 if required[name]["direction"] == "higher" else 110
            checks = observation(profile, ())["checks"]
            exemptions = {key: "event absent" for key in policy.keys() - required.keys()}
            report = comparison.compare(task, policy, checks, dict(performance_metrics=candidate),
                                    dict(performance_metrics=values, performance_exemptions=exemptions))
            result = scoring.score_submission(groups, checks, policy, report)
            self.assertEqual(set(result["performance_by_check"]), owners)
            self.assertAlmostEqual(result["score"], 100 - 20 / len(owners))
            self.assertAlmostEqual(math.fsum(row["weight"] for row in result["tests"]), 100)
        self.assertGreater(omitted, 0)

    def test_reject_drift(self):
        profile, policy = config("S2")
        raw = rubric_file("S2").read_bytes()
        rubric.rubric_for(profile, policy, raw)
        diagnostic = next(row["id"] for row in config("F1-D2")[0]["checks"] if not row["gate"])

        def edit(change, task="S2"):
            data = json.loads(rubric_file(task).read_bytes())
            change(data["groups"])
            return json.dumps(data).encode()

        for changed in (
            edit(lambda g: g.pop()), edit(lambda g: g.append(g[0])), edit(lambda g: g[0]["checks"].pop()),
            edit(lambda g: g[0]["checks"].append(g[1]["checks"][0])), edit(lambda g: g[0]["checks"].append("S2-UNKNOWN")),
            edit(lambda g: g[0].update(points=g[0]["points"] + 1)), edit(lambda g: g[0].update(points=0)),
            edit(lambda g: g[0].update(points=True)), edit(lambda g: g[0].update(points=float(g[0]["points"]))),
            edit(lambda g: g[1].update(name=g[0]["name"])), edit(lambda g: g[0].update(name=" ")),
            edit(lambda g: g[0].update(weight=1)), raw.replace(b'"groups"', b'"group"'),
            raw.replace(b'"points"', b'"points": 1, "points"', 1), b"[]", b"",
        ):
            with self.subTest(changed=changed[:80]), self.assertRaises(ValueError):
                rubric.rubric_for(profile, policy, changed)
        with self.assertRaises(ValueError):
            rubric.rubric_for(*config("F1-D2"), edit(lambda g: g[0]["checks"].append(diagnostic), "F1-D2"))
        with self.assertRaises(ValueError):
            rubric.rubric_for(profile, {}, raw)

    def test_inherited_and_new_checks(self):
        profile, policy = config("F1-D4")
        groups = groups_for("F1-D4")
        new = [check for g in groups if g.name.startswith("New: ") for check in g.checks]
        self.assertEqual(len(new), 32)
        for failed, expected in [(new, .35), (["F1-D4-FLT-015"], 1 - .30 / 14), (["F1-D4-SLO-005"], .95)]:
            score = scored(groups, profile, policy, failed)
            self.assertAlmostEqual(score["partial_score"], expected)


class SupervisorTests(unittest.TestCase):
    """Use real profiles, policies, rubric, output files and CLI, without running task workloads."""

    def grade(self, task="S2", *, failed=(), slow=None, reference=False, invalid=None, near=False, seen=None):
        area = TemporaryDirectory()
        self.addCleanup(area.cleanup)
        root = Path(area.name)
        candidate = root / "submission"
        candidate.mkdir()
        out = root / "out"
        profile, policy = config(task)
        calls = []

        def driver(command, *_):
            submission = "--submission" in command
            calls.append(submission)
            dest = Path(command[command.index("--out") + 1])
            if invalid == "crash" and submission:
                return 2
            if invalid == "out_of_time" and submission:
                return None
            if invalid in ("unfit_host", "late_unfit_host") and submission:
                next(dest.parent.glob(f".{dest.name}.bench-*")).joinpath("driver.log").write_text("needs 18 CPUs\n")
                return 3
            (dest / "proof").write_text("evidence")
            data = observation(profile, failed if submission else ())
            if invalid == "flaky_pair" and calls == [True, False]:
                return 2
            if invalid == "lost_evidence" and submission:
                data["evidence"].append("absent")
            if invalid == "no_evidence" and submission:
                data["evidence"] = ["absent"]
            if invalid == "incomplete" and submission:
                data["complete"] = False
            if invalid in ("one_gap", "all_gap", "broken_evidence", "stopped") and submission:
                data.update(complete=False, status="INCONCLUSIVE", score_valid=False, success=None)
                for row in data["checks"]:
                    if row["gate"] and (invalid == "all_gap" or row["id"] == "S2-BIL-001"):
                        row["status"] = "INCONCLUSIVE"
            if invalid == "infra" and submission:
                data["infrastructure_error"] = "collector unavailable"
            if invalid == "native" and submission:
                data.update(status="INCONCLUSIVE", score_valid=False, success=None)
            data.update(observations_for_pair(task, policy))
            metrics = data["performance_metrics"]
            for metric, rule in policy.items():
                miss = submission and (slow == "*" or metric == slow)
                if rule["direction"] == "higher":
                    metrics[metric] = 76 if miss else 100
                else:
                    metrics[metric] = 125 if miss else 95
                if near and metric == "interactive_rps":
                    metrics[metric] = 95 * 10**24 - 1 if submission else 100 * 10**24
            if task == "F1-D5":
                for row in data["performance_windows"]:
                    row.update({k: metrics[k] for k in ("w_put_ops_s", "w_put_p99_ms")})
            if invalid == "pair" and not submission:
                metrics.pop(next(iter(metrics)))
            if invalid == "missing_workload" and submission:
                data["performance_workloads"].clear()
            if invalid == "mismatch" and not submission:
                data["performance_workloads"] = dict.fromkeys(data["performance_workloads"], "c" * 64)
            if invalid == "optional" and not submission:
                metrics.pop("rejected_p99_ms")
            (dest / "result.json").write_text(json.dumps(data))
            return None if invalid == "stopped" and submission else single_host.VERDICTS[data["status"]]

        # The faults concern the submission's run, not the reference's.
        first = lambda bad, good: Mock(side_effect=lambda *_: bad if calls == [True] else good)
        monitor = MagicMock(errors=[], foreign_changes=[])
        monitor.summarize.return_value = {} if invalid in ("nothing_ran", "unfit_host") else {
            "job": {"events": {"start": 1, "destroy": 1}, "image_id": "sha256:" + "0"*64, "role": "worker"}}
        if invalid == "monitor":
            job = monitor.summarize.return_value
            def summarize():
                if calls == [True]:
                    raise ValueError("unbound event")
                return job
            monitor.summarize.side_effect = summarize
        inventory = Mock(return_value={"sha256": "a"*64})
        if invalid == "changed":
            inventory.side_effect = [{"sha256": digest * 64} for digest in "aabc"]
        if invalid in ("bad_submission", "bad_grader"):
            def unreadable(paths, *_):
                if invalid == "bad_grader" or candidate in paths:
                    raise ValueError("source symlink escapes its declared input")
                return {"sha256": "a"*64}
            inventory.side_effect = unreadable
        engine = Mock(env={}, command=["docker"])
        empty = Mock(return_value={})
        leftovers = first({"containers": ["left"], "networks": []}, {}) if invalid == "leftovers" else empty
        covered = {"observations_valid": True, "attested": invalid != "coverage", "issues": ["missing"] if invalid == "coverage" else [],
                   "cases": profile["coverage"]["case_ids"] if seen is None else seen}
        complete = dict(covered, attested=True, issues=[], cases=profile["coverage"]["case_ids"])
        if invalid in ("one_gap", "all_gap", "broken_evidence") or seen is not None:
            covered.update(attested=False, issues=["missing case"], observations_valid=invalid != "broken_evidence")
        with patch.multiple(single_host, _driver=driver, _Events=Mock(return_value=monitor),
                            _inventory=inventory, _cleanup=Mock(return_value=[]),
                            _local_engine=Mock(return_value=(engine, {"endpoint": "test"})),
                            _foreign_state=empty, _settled_state=leftovers, _resource_state=empty,
                            verify_coverage=first((covered, set()), (complete, set()))):
            rc = single_host.run_reference(ROOT, task, out, submission=None if reference else candidate)
        self.calls = calls
        if not (out / "result.json").exists():
            self.assertEqual(rc, 2)
            return out, None
        result = json.loads((out / "result.json").read_text())
        receipt = json.loads((out / result["receipt"]).read_text())
        self.assertEqual(single_host.VERDICTS[result["status"]], rc)
        self.assertEqual(result["receipt_sha256"], single_host._digest(out / result["receipt"]))
        self.assertEqual(result["status"], receipt["strict_status"])
        for key in (*scoring.unscored(""), "rubric_version", "rubric_sha256", "performance_policy_sha256"):
            self.assertEqual(result[key], receipt[key])
        self.assertEqual(result["rubric_sha256"], single_host._digest(rubric_file(task)))
        return out, result

    def test_all_tasks_and_summary(self):
        outputs = []
        for task in sorted(rubric.TASKS):
            with self.subTest(task=task):
                out, result = self.grade(task)
                self.assertTrue(result["success"], result.get("errors"))
                self.assertEqual(result["partial_score"], 1)
                mode = comparison.strategy(task)
                self.assertEqual(result["base_points"], 80 if mode == "separate" else 100)
                self.assertEqual(result["performance_points"], 20 if mode == "separate" else 0)
                self.assertEqual(self.calls, [True, False] if mode != "none" else [True])
                outputs.append(out)
        run = subprocess.run([ROOT / "icb", "summarize", *outputs],
                             capture_output=True, text=True, timeout=15)
        self.assertEqual(run.returncode, 0, run.stderr)
        report = json.loads(run.stdout)
        self.assertTrue(report["ranking_eligible"])
        self.assertEqual(report["pass_count"], 25)
        self.assertEqual(report["mean_partial_score"], 1)

    def test_mixed_checks_keep_functional_points(self):
        for slow, expected in [("*", .80), ("interactive_rps", .98)]:
            out, result = self.grade(slow=slow)
            self.assertFalse(result["success"])
            self.assertEqual(result["partial_score"], expected)
            self.assertEqual(result["base_points"], 80)
            self.assertEqual(result["performance_score_status"], "SCORED")
            self.assertEqual(result["performance_by_check"]["S2-GP-001"], 0)
            self.assertEqual(len(result["performance_by_check"]), 10)
            self.assertTrue(all(not g["failed_checks"] for g in result["group_scores"]))
            self.assertIsNone(json.loads((out / ".bench/reference/result.json").read_text())["partial_score"])
        _, result = self.grade(near=True)
        self.assertEqual(result["partial_score"], .98)
        self.assertLess(result["performance_score"], 1)
        self.assertLess(result["performance_points"], 20)

    def test_valid_functional_failure(self):
        for check, score in (("S2-BIL-001", .68), ("S2-SDK-001", .776)):
            _, result = self.grade(failed=[check])
            self.assertFalse(result["success"])
            self.assertEqual(result["partial_score"], score)
            self.assertEqual(result["performance_score_status"], "NOT_RUN")
            self.assertIsNone(result["performance_score"])
            self.assertEqual(self.calls, [True])

    def test_binary_gaps_and_independent_credit(self):
        for problem, score in [("one_gap", 68), ("all_gap", 0)]:
            with self.subTest(problem=problem):
                out, result = self.grade(invalid=problem)
                self.assertEqual(result["status"], "FAIL", result.get("errors"))
                self.assertEqual(result["score"], score)
                self.assertEqual(result["partial_score"], score / 100)
                self.assertFalse(result["coverage_attested"])
                self.assertTrue(result["score_valid"])
                self.assertTrue(all(c["status"] in ("PASS", "FAIL") for c in result["checks"]))
                rows = result["tests"]
                self.assertEqual(len(rows), len({r["id"] for r in rows}))
                self.assertAlmostEqual(math.fsum(r["weight"] for r in rows), 100)
                self.assertAlmostEqual(math.fsum(r["weight"] for r in rows if r["status"] == "PASS"), score)
                self.assertEqual(self.calls, [True])
                raw = json.loads((out / ".bench/native-result.json").read_bytes())
                self.assertEqual(raw["status"], "INCONCLUSIVE")
                receipt = json.loads((out / ".bench/receipt.json").read_bytes())
                self.assertEqual(rows, receipt["tests"])
                self.assertEqual(receipt["score"], score)

    def summary(self, out):
        run = subprocess.run([ROOT / "icb", "summarize", out], capture_output=True, text=True, timeout=15)
        self.assertEqual(run.returncode, 0, run.stderr)
        return json.loads(run.stdout)

    def test_submission_errors_and_successful_reference_retry(self):
        gate = "S2-BIL-001"
        for invalid, failed, score, calls in [
                # Nothing that was reported can be relied on.
                ("crash", (), 0, 1), ("no_evidence", (), 0, 1), ("nothing_ran", (), 0, 1),
                ("changed", (), 0, 1), ("bad_submission", (), 0, 0), ("out_of_time", (), 0, 1),
                # The checks stand on their own evidence, whatever else went wrong.
                ("incomplete", [gate], 68, 1), ("infra", [gate], 68, 1), ("infra", (), 100, 2), ("stopped", (), 68, 1),
                ("native", (), 100, 2), ("coverage", (), 100, 2), ("broken_evidence", (), 68, 1),
                ("lost_evidence", (), 100, 2), ("monitor", (), 100, 2), ("leftovers", (), 100, 2),
                ("flaky_pair", (), 100, 3)]:
            with self.subTest(invalid=invalid, failed=failed):
                out, result = self.grade(invalid=invalid, failed=failed)
                self.assertEqual(result["score"], score, result.get("errors"))
                self.assertEqual(result["status"], "PASS" if score == 100 else "FAIL")
                self.assertTrue(result["score_valid"])
                self.assertEqual(len(self.calls), calls)
                self.assertEqual(bool(result.get("errors")), score == 0)
                self.assertAlmostEqual(math.fsum(r["weight"] for r in result["tests"]), 100)
                self.assertEqual(self.summary(out)["tasks"]["S2"]["partial_score"], score / 100)

    def test_no_native_output_scores_zero_without_trying_to_read_pair_evidence(self):
        outputs = []
        for task in ("F1-D4", "F2-D3", "F3-D2", "S2", "X5"):
            with self.subTest(task=task):
                out, result = self.grade(task, invalid="crash")
                self.assertFalse((out / ".bench/native-result.json").exists())
                self.assertFalse((out / ".bench/reference").exists())
                self.assertEqual(self.calls, [True])
                self.assertEqual(result["status"], "FAIL")
                self.assertEqual(result["score"], 0)
                outputs.append(out)
        raw = subprocess.check_output([ROOT / "icb", "summarize", "--ranking", "weighted-v2", *outputs])
        summary = json.loads(raw)
        self.assertEqual(summary["valid_count"], len(outputs))
        self.assertEqual(summary["provisional"]["ranking_score"], 0)
        self.assertEqual(summary["provisional"]["mean_partial_score"], 0)

    def test_unusable_reference_retries_once_and_withholds_the_result(self):
        for task, invalid in (("S2", "pair"), ("S2", "optional"), ("F1-D2", "mismatch")):
            with self.subTest(task=task, invalid=invalid):
                out, result = self.grade(task, invalid=invalid)
                self.assertIsNone(result)
                self.assertEqual(self.calls, [True, False, False])
                receipt = json.loads((out / ".bench/receipt.json").read_text())
                self.assertIsNone(receipt["score"])
                self.assertEqual([row["status"] for row in receipt["performance"]["attempts"]], ["FAIL", "FAIL"])
                for name in ("reference-first", "reference"):
                    self.assertTrue((out / ".bench" / name / "result.json").is_file())

    def test_inline_performance_only_changes_the_qualified_tests(self):
        _, policy = config("F1-D2")
        owner, other = sorted({r["check"] for r in policy.values()})
        metric = next(k for k, r in policy.items() if r["check"] == owner)
        out, result = self.grade("F1-D2", failed=[other], slow=metric)
        self.assertEqual(self.calls, [True, False])
        self.assertEqual(result["performance"]["eligible"], [owner])
        self.assertEqual(result["performance_by_check"], {owner: 0})
        self.assertEqual(result["performance_score_status"], "INLINE")
        self.assertIsNone(result["performance_score"])
        self.assertEqual(result["performance_points"], 0)
        self.assertEqual(result["base_points"], 90)
        self.assertEqual({c["id"] for c in result["checks"] if c["gate"] and c["status"] == "FAIL"}, {other})
        self.assertEqual({c["id"] for c in result["tests"] if c["status"] == "FAIL"}, {owner, other})
        self.assertFalse(any(t["id"].startswith("perf:") for t in result["tests"]))
        self.assertEqual(self.summary(out)["tasks"]["F1-D2"]["partial_score"], .9)
        _, unqualified = self.grade("F1-D2", failed=[owner, other])
        self.assertEqual(self.calls, [True])
        self.assertEqual(unqualified["performance"]["status"], "NOT_RUN")
        out, missing = self.grade("F1-D2", invalid="missing_workload")
        self.assertEqual(self.calls, [True, False])
        self.assertEqual(self.summary(out)["tasks"]["F1-D2"]["partial_score"], .9)
        self.assertEqual(missing["performance_by_check"], {owner: 0, other: 0})

    def test_a_check_without_its_own_case_is_not_observed(self):
        profile, _ = config("F1-D2")
        cases = profile["coverage"]["case_ids"]
        gate = next(row["id"] for row in profile["checks"] if row["gate"])
        out, result = self.grade("F1-D2", seen=[case for case in cases if case.split("/")[0] != gate])
        self.assertEqual([row["id"] for row in result["tests"] if row["status"] == "FAIL"], [gate])
        self.assertEqual(next(r for r in result["checks"] if r["id"] == gate)["observation_status"], "INCONCLUSIVE")
        self.assertLess(self.summary(out)["tasks"]["F1-D2"]["partial_score"], 1)

    def test_no_result_when_grading_did_not_start(self):
        for invalid, calls in (("bad_grader", []), ("unfit_host", [True])):
            with self.subTest(invalid=invalid):
                out, result = self.grade(invalid=invalid)
                self.assertIsNone(result)
                self.assertEqual(self.calls, calls)
                self.assertTrue(json.loads((out / ".bench/receipt.json").read_text())["errors"])
        # The exit status alone is no way out once a container of the task has run.
        _, result = self.grade(invalid="late_unfit_host")
        self.assertEqual(result["score"], 0)

    def test_reference_alone_has_no_score(self):
        for task in ("F1-D2", "S2"):
            _, result = self.grade(task, reference=True)
            self.assertTrue(result["success"])
            self.assertIsNone(result["partial_score"])
            self.assertEqual(result["performance_score_status"], "REFERENCE_ONLY")
            self.assertEqual(self.calls, [False])
