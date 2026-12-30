"""Exercise the real supervisor with a synthetic driver and mocked Docker observations."""
from fractions import Fraction
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch, Mock

from infracraftbench.runner import performance, single_host


RULES = {"seconds": {"check": "a", "direction": "lower"},
         "rate": {"check": "a", "direction": "higher"}}
PROFILE = {"task": "test", "seeds": [1], "profile": "test", "roles": ["worker"],
           "checks": [{"id": "a", "gate": True}, {"id": "b", "gate": False}]}


class ComparisonTests(unittest.TestCase):
    def test_inclusive_boundaries_and_one_sided_failure(self):
        baseline = dict(seconds=0.19, rate=0.2)
        def verdict(seconds, rate):
            rows = performance.compare(RULES, dict(seconds=seconds, rate=rate), baseline)
            return (rows["seconds"]["status"], rows["rate"]["status"])
        self.assertEqual(verdict(0.2, 0.19), ("PASS", "PASS"))
        self.assertEqual(verdict(0.200001, 1), ("FAIL", "PASS"))
        self.assertEqual(verdict(0, 0.189999), ("PASS", "FAIL"))

    def test_owner_uses_the_weakest_metric_and_skips_inapplicable_checks(self):
        rules = {**RULES, "other": {"check": "c", "direction": "higher"},
                 "retry": {"check": "a", "direction": "lower", "optional": True},
                 "restart": {"check": "d", "direction": "lower", "optional": True}}
        rows = performance.compare(rules, dict(seconds=25, rate=57, other=120),
                                   dict(seconds=19, rate=100, other=100))
        self.assertEqual(rows["seconds"]["attainment"], 0.8)
        self.assertEqual(rows["rate"]["attainment"], 0.6)
        self.assertEqual(rows["other"]["attainment"], 1.0)
        self.assertIsNone(rows["retry"]["attainment"])
        self.assertEqual(performance.owner_scores(rows), {"a": Fraction(3, 5), "c": Fraction(1)})

    def test_near_miss_remains_below_one_after_json_round_trip(self):
        unit = 10**24
        candidate = dict(seconds=20 * unit + 1, rate=95 * unit - 1)
        baseline = dict(seconds=19 * unit, rate=100 * unit)
        rows = json.loads(json.dumps(performance.compare(RULES, candidate, baseline)))
        for row in rows.values():
            self.assertEqual(row["status"], "FAIL")
            self.assertLess(row["attainment"], 1.0)
        score = performance.owner_scores(rows)["a"]
        self.assertIsInstance(score, Fraction)
        self.assertEqual(score, Fraction(20 * unit, 20 * unit + 1))

    def test_zero_targets_and_zero_progress(self):
        zeros = dict(seconds=0, rate=0)
        positive = dict(seconds=1, rate=1)
        self.assertEqual(performance.owner_scores(performance.compare(RULES, zeros, zeros)),
                         {"a": Fraction(1)})
        rows = performance.compare(RULES, positive, zeros)
        self.assertEqual(rows["seconds"]["attainment"], 0.0)
        self.assertEqual(rows["rate"]["attainment"], 1.0)
        rows = performance.compare(RULES, zeros, positive)
        self.assertEqual(rows["seconds"]["attainment"], 1.0)
        self.assertEqual(rows["rate"]["attainment"], 0.0)

    def test_zero_and_missing(self):
        baseline = dict(seconds=0, rate=0)
        self.assertEqual(performance.compare(RULES, baseline, baseline)["seconds"]["status"], "PASS")
        self.assertEqual(performance.compare(RULES, dict(seconds=1, rate=0), baseline)
                         ["seconds"]["status"], "FAIL")
        for bad in (None, {}, dict(rate=1), *(dict(seconds=x, rate=1)
                    for x in (True, False, "2", -1, float("inf"), float("nan")))):
            for pair, source in (((bad, baseline), "submission"), ((baseline, bad), "reference")):
                row = performance.compare(RULES, *pair)["seconds"]
                self.assertEqual((row["status"], row["attainment"]), ("FAIL", 0.0))
                self.assertIn(source, row["reason"])
                self.assertEqual(performance.owner_scores({"seconds": row}), {"a": 0})

    def test_optional_metric_applies_when_the_reference_has_it(self):
        rules = {"seconds": {**RULES["seconds"], "optional": True}}
        for candidate in ({}, {"seconds": 1}):
            rows = performance.compare(rules, candidate, {})
            self.assertEqual(rows["seconds"]["status"], "NOT_APPLICABLE")
            self.assertIsNone(rows["seconds"]["attainment"])
            with self.assertRaisesRegex(ValueError, "no applicable"):
                performance.owner_scores(rows)
        self.assertEqual(performance.compare(rules, {}, {"seconds": 1})["seconds"]["status"], "FAIL")
        self.assertEqual(performance.compare(rules, {"seconds": 1}, None)["seconds"]["status"], "FAIL")

    def test_all_s_and_x_profiles_declare_mandatory_performance_owners(self):
        tasks = Path(__file__).resolve().parents[1] / "tasks"
        profiles = sorted(tasks.glob("[sx][0-9]*/tests/profile.json"))
        self.assertTrue(profiles)
        for path in profiles:
            with self.subTest(task=path.parents[1].name):
                policy = performance.policy_for(path.parent, json.loads(path.read_text()))
                self.assertTrue(policy)

    def test_only_mandatory_checks_can_own_metrics(self):
        with TemporaryDirectory() as folder:
            parent = Path(folder)
            self.assertEqual(performance.policy_for(parent, PROFILE), {})
            for rule in [dict(check="b", direction="higher"), dict(check="a", direction="low"),
                         dict(check="a", direction="lower", optional=1)]:
                (parent / "performance.json").write_text(json.dumps(dict(rate=rule)))
                with self.assertRaises(ValueError):
                    performance.policy_for(parent, PROFILE)


class PairingTests(unittest.TestCase):
    def grade(self, *, reference=False, fail=None, metrics=True, seconds=20, change_engine=False,
              task="test", other_gate=False, bad_first=False):
        area = TemporaryDirectory()
        self.addCleanup(area.cleanup)
        root = Path(area.name).resolve()
        tests = root / "tasks" / task.lower() / "tests"
        profile, rules = PROFILE, RULES
        if task != "test":
            source = Path(__file__).resolve().parents[1] / "tasks" / task.lower() / "tests"
            profile = json.loads((source / "profile.json").read_text())
            profile.pop("inputs", None)
            profile.pop("coverage", None)
            rules = performance.policy_for(source, profile)
        owners = {v["check"] for v in rules.values()}
        unrelated = next((r["id"] for r in profile["checks"] if r["gate"] and r["id"] not in owners), None)
        self.pair_env = []
        tests.mkdir(parents=True)
        for name in ("images", "assets"):
            (root / name).mkdir()
            (root / name / "catalog.toml").touch()
        (tests / "profile.json").write_text(json.dumps(profile))
        (tests / "performance.json").write_text(json.dumps(rules))
        if task != "test":
            (tests / "rubric.json").write_bytes((source / "rubric.json").read_bytes())
        (tests / "test.sh").touch(mode=0o755)
        candidate = root / "candidate"
        candidate.write_text("submission")
        out = root / "out"
        self.calls = []

        def driver(command, root, env, *_):
            self.pair_env.append(dict(env))
            is_submission = "--submission" in command
            name = "submission" if is_submission else "reference"
            self.calls.append(name)
            dest = Path(command[command.index("--out") + 1])
            (dest / "proof").write_text(name)
            unrelated_fail = is_submission and other_gate
            status = "FAIL" if fail == name or unrelated_fail else "PASS"
            data = dict(profile, status=status, success=status == "PASS", complete=True,
                        score_valid=True, evidence=["proof"],
                        checks=[dict(row, status="FAIL" if not row["gate"] or fail == name
                                     or (unrelated_fail and row["id"] == unrelated) else "PASS", detail=name)
                                for row in profile["checks"]])
            if task != "test":
                data["performance_workloads"] = {key: "f" * 64 for key in owners}
                if is_submission or (metrics and not (bad_first and len(self.calls) == 2)):
                    data["performance_metrics"] = dict.fromkeys(rules, 42)
            elif metrics or is_submission:
                data["performance_metrics"] = (dict(seconds=seconds, rate=95) if is_submission
                                               else dict(seconds=19, rate=100))
            (dest / "result.json").write_text(json.dumps(data))
            return int(status == "FAIL")

        monitor = Mock(errors=[], foreign_changes=[])
        monitor.summarize.return_value = {"job": {"events": {"start": 1, "destroy": 1},
                                                  "image_id": "sha256:" + "0"*64, "role": "worker"}}
        engine = Mock(env={}, command=["docker"])
        def local_engine(*_):
            return engine, {"endpoint": "test", "ID": int(change_engine and bool(self.calls))}
        event = unittest.mock.MagicMock(return_value=monitor)
        monitor.__enter__ = Mock(return_value=monitor)
        monitor.__exit__ = Mock(return_value=False)
        empty = Mock(return_value={})
        with patch.multiple(single_host, _driver=driver, _Events=event, _local_engine=local_engine,
                            _foreign_state=empty, _settled_state=empty, _resource_state=empty,
                            verify_coverage=Mock(return_value=({"attested": True, "issues": []}, set()))):
            rc = single_host.run_reference(root, task, out, submission=None if reference else candidate)
        self.out = out
        if rc == 2 and task != "test":
            self.assertFalse((out / "result.json").exists())
            return json.loads((out / ".bench/receipt.json").read_text())
        result = json.loads((out / "result.json").read_text())
        self.assertEqual(single_host.VERDICTS[result["status"]], rc)
        return result

    def test_reference_correctness_only(self):
        result = self.grade(reference=True, metrics=False)
        self.assertEqual(result["status"], "PASS", result)
        self.assertEqual(self.calls, ["reference"])
        self.assertEqual(result["performance"]["mode"], "reference-correctness")

    def test_pass_and_receipt(self):
        result = self.grade()
        self.assertEqual(result["status"], "PASS", result)
        self.assertEqual(self.calls, ["submission", "reference"])
        for row in result["performance"]["metrics"].values():
            self.assertEqual(row["attainment"], 1.0)
        reference = self.out / ".bench/reference/result.json"
        self.assertEqual(result["performance"]["reference_result_sha256"], single_host._digest(reference))

    def test_speed_cannot_compensate_for_correctness(self):
        result = self.grade(fail="submission", seconds=0)
        self.assertEqual(result["status"], "FAIL", result)
        self.assertEqual(self.calls, ["submission"])
        self.assertEqual(result["performance"]["status"], "NOT_RUN")

    def test_missed_metric_fails_gate_and_preserves_native_evidence(self):
        result = self.grade(seconds=21)
        self.assertEqual(result["status"], "FAIL", result)
        self.assertFalse(result["success"])
        self.assertTrue(result["score_valid"])
        self.assertEqual(result["checks"][0]["failed_metrics"], ["seconds"])
        self.assertEqual(performance.owner_scores(result["performance"]["metrics"]), {"a": Fraction(20, 21)})
        native = json.loads((self.out / ".bench/native-result.json").read_text())
        self.assertEqual(native["checks"][0]["status"], "PASS")

    def test_without_a_usable_reference_the_metrics_fail(self):
        for kwargs in (dict(fail="reference"), dict(metrics=False), dict(change_engine=True)):
            result = self.grade(**kwargs)
            self.assertEqual(result["status"], "FAIL", result)
            self.assertTrue(result["score_valid"])
            self.assertNotIn("errors", result)
            self.assertEqual(len(result["warnings"]), 2)
            self.assertEqual(self.calls, ["submission", "reference", "reference"])
            for row in result["performance"]["metrics"].values():
                self.assertEqual(row["status"], "FAIL")
                self.assertIn("reference", row["reason"])
            self.assertTrue((self.out / ".bench/reference-first").is_dir())

    def test_inline_and_separate_admission(self):
        result = self.grade(task="F1-D2", other_gate=True)
        self.assertEqual(self.calls, ["submission", "reference"])
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["performance"]["strategy"], "inline")
        self.assertEqual(result["performance"]["status"], "PASS")
        self.assertGreater(result["score"], 0)
        self.assertEqual(result["performance_points"], 0.0)
        result = self.grade(task="S1", other_gate=True)
        self.assertEqual(self.calls, ["submission"])
        self.assertEqual(result["performance"]["status"], "NOT_RUN")
        self.assertEqual(result["performance"]["strategy"], "separate")

    def test_reference_retry_preserves_every_attempt(self):
        result = self.grade(task="F1-D2", bad_first=True)
        self.assertEqual(self.calls, ["submission", "reference", "reference"])
        self.assertEqual(result["status"], "PASS")
        report = result["performance"]
        self.assertEqual([r["status"] for r in report["attempts"]], ["FAIL", "PASS"])
        for name, row in zip(("reference-first", "reference"), report["attempts"]):
            self.assertEqual(row["reference_result"], f".bench/{name}/result.json")
            self.assertEqual(row["reference_result_sha256"], single_host._digest(self.out / row["reference_result"]))
        self.assertEqual(report["reference_run_id"], report["attempts"][1]["reference_run_id"])
        self.assertEqual(report["reference_result_sha256"], report["attempts"][1]["reference_result_sha256"])

    def test_bad_paired_baseline_never_counts_against_candidate(self):
        for task in ("F1-D2", "S1"):
            for case in (dict(metrics=False), dict(change_engine=True), dict(fail="reference")):
                with self.subTest(task=task, case=case):
                    receipt = self.grade(task=task, **case)
                    self.assertEqual(self.calls, ["submission", "reference", "reference"])
                    self.assertEqual(receipt["strict_status"], "INCONCLUSIVE")
                    self.assertEqual(receipt["performance"]["status"], "INCONCLUSIVE")
                    self.assertTrue(receipt["errors"])
                    self.assertIsNone(receipt["score"])
                    self.assertFalse((self.out / "result.json").exists())
                    self.assertTrue((self.out / ".bench/native-result.json").is_file())

    def test_pair_environment_is_ephemeral_and_private(self):
        with patch.dict("os.environ", ICB_PAIR_SEED="untrusted", ICB_PAIR_DIR="/", ICB_PAIR_SIDE="x"):
            self.assertFalse(any(k.startswith("ICB_PAIR_") for k in single_host._environment()))
            self.grade(task="F1-D2")
        first, second = self.pair_env
        self.assertEqual(first["ICB_PAIR_SIDE"], "submission")
        self.assertEqual(second["ICB_PAIR_SIDE"], "reference")
        seed = first["ICB_PAIR_SEED"]
        self.assertRegex(seed, "^[a-f0-9]{64}$")
        self.assertEqual(seed, second["ICB_PAIR_SEED"])
        self.assertEqual(first["ICB_PAIR_DIR"], second["ICB_PAIR_DIR"])
        self.assertFalse(Path(first["ICB_PAIR_DIR"]).exists())
        evidence = self.out / ".bench"
        a = (evidence / "receipt.json").read_text()
        b = (evidence / "reference/.bench/receipt.json").read_text()
        self.assertNotIn(seed, a + b)
        self.assertEqual(json.loads(a)["pair_environment"], json.loads(b)["pair_environment"])
        self.grade(task="S1")
        self.assertNotEqual(seed, self.pair_env[0]["ICB_PAIR_SEED"])
