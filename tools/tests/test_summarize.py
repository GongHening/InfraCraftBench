"""The local summary consumes normalized results and their matching supervisor receipts."""
from hashlib import sha256
import json
import math
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from uuid import uuid4

from supervisor.config import checkout_root
from supervisor.scoring import comparison
from supervisor.scoring.checks import score_submission
from supervisor.scoring.rubric import RUBRIC_VERSION, TASKS, rubric_for


CLI = Path(__file__).resolve().parents[2] / "grader/summarize"
host = runpy.run_path(str(CLI))  # also makes the host package scoring importable
summarize = host["summarize"]
from scoring import ranking, replay, rubric as host_rubric  # noqa: E402


def rubrics():
    return {task: host_rubric.parse_rubric((checkout_root() / "tasks" / task.lower() / "tests/rubric.json").read_bytes())
            for task in TASKS}


class SummaryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)

    def test_host_rules_match_the_image(self):
        image = Path(comparison.__file__).parent
        modules = {path.name for path in image.glob("*.py")}
        self.assertEqual(modules, {"__init__.py", "checks.py", "comparison.py", "rubric.py", "verified_failure.py"})
        for name in modules:
            self.assertEqual((image / name).read_bytes(), (CLI.parent / "scoring" / name).read_bytes())

    def test_results_of_images_with_the_combined_rubric(self):
        """These images name the groups in Chinese, but award the same points to the same checks."""
        old = {"rubric_sha256": replay.COMBINED_RUBRIC_SHA256}
        for task, status in (("S2", "PASS"), ("S2", "FAIL"), ("F1-D5", "FAIL"), ("F3-D2", "ERROR")):
            with self.subTest(task=task, status=status):
                expected = summarize([self.fixture(task, status)], ranking="weighted-v2")["tasks"][task]

                def rename(data):
                    for i, row in enumerate(data["group_scores"]):
                        row["name"] = f"能力组{i}"
                run = self.fixture(task, status, result_patch=old, receipt_patch=old)
                if comparison.strategy(task) != "none" and (run / ".bench/reference").exists():
                    self.modify_reference(run, change_result=lambda r: r.update(old), change_receipt=lambda r: r.update(old))
                self.update(run, result=rename, receipt=rename)
                info = summarize([run], ranking="weighted-v2")["tasks"][task]
                self.assertEqual(info.pop("rubric_sha256"), replay.COMBINED_RUBRIC_SHA256)
                for data in (info, expected):
                    data.pop("run_id")
                expected.pop("rubric_sha256")
                self.assertEqual(info, expected)

                def inflate(data):
                    data["group_scores"][0]["points"] += 1
                self.update(run, result=inflate, receipt=inflate)
                with self.assertRaisesRegex(ValueError, "group_scores"):
                    summarize([run])
        run = self.fixture("S2")
        self.update(run, result=rename, receipt=rename)
        with self.assertRaisesRegex(ValueError, "group_scores"):
            summarize([run])

    def fixture(self, task, status="PASS", *, full=False, attested=True, slow=None,
                omitted=(), unmeasured=(), failed_gate=None, result_patch=None, receipt_patch=None):
        directory = checkout_root() / "tasks" / task.lower() / "tests"
        raw = (directory / "profile.json").read_bytes()
        if full:
            matrix = runpy.run_path(str(directory / "grading/matrix_config.py"))
            raw, _, _ = matrix["full_config"](
                raw, json.loads((directory / "grading/checks.json").read_bytes()),
                json.loads((directory / "release.json").read_bytes()))
        profile = json.loads(raw)
        # "ERROR" is a run that left no verified result: every test fails.
        valid = status != "ERROR"
        status = status if valid else "FAIL"
        passed = status == "PASS"
        attested = valid and attested
        checks = [dict(c, status="PASS") if valid else dict(c, status="FAIL", observation_status="INCONCLUSIVE")
                  for c in profile["checks"]]
        if status == "FAIL" and not slow:
            failed = next(c for c in checks if c["gate"] and (failed_gate is None or c["id"] == failed_gate))
            failed["status"] = "FAIL"
        if valid:
            for check in checks:
                if not check["gate"]:
                    check["status"] = "FAIL"
        rubric = (directory / "rubric.json").read_bytes()
        raw_policy = (directory / "performance.json").read_bytes() if comparison.strategy(task) != "none" else None
        rules = json.loads(raw_policy) if raw_policy else {}
        groups = rubric_for(profile, rules, rubric)
        run_id = f"single-host-{task.lower()}-{uuid4().hex}"
        folder = self.base / run_id
        (folder / ".bench").mkdir(parents=True)
        metadata = dict(performance_policy_sha256=sha256(raw_policy).hexdigest() if raw_policy else None,
                        profile_sha256=sha256(raw).hexdigest(), rubric_version=RUBRIC_VERSION,
                        rubric_sha256=sha256(rubric).hexdigest())
        identity = dict(task=task, profile=profile["profile"], seeds=profile["seeds"])
        coverage = dict(attested=attested, observations_valid=True, issues=[] if attested else ["missing"],
                        cases=profile["coverage"]["case_ids"])
        receipt = dict(source="submission", strict_status=status, errors=[], warnings=[])
        if valid:
            receipt["coverage"] = coverage
        else:
            receipt["errors"] = ["no result"]
        observed = {}
        report = None

        def write(path, value):
            blob = json.dumps(value).encode()
            path.write_bytes(blob)
            return sha256(blob).hexdigest()

        if rules and comparison.eligible(task, rules, checks):
            environment = dict(host={"hostname": "host"}, engine={"ID": "eng"},
                               pair_environment=dict(seed_sha256="1"*64, resources_sha256="2"*64))
            ref_id = f"single-host-{task.lower()}-{uuid4().hex}"
            ref_root = folder / ".bench/reference"
            (ref_root / ".bench").mkdir(parents=True)
            flags = dict(status="PASS", score_valid=True, complete=True, success=True)
            ref_checks = [dict(c, status="PASS") for c in profile["checks"]]
            candidate = dict(identity, status="PASS" if all(
                c["status"] == "PASS" for c in checks if c["gate"]) else "FAIL", checks=checks,
                             performance_metrics=dict.fromkeys(rules, 100))
            reference = dict(identity, **flags, checks=ref_checks,
                             performance_metrics={k: 100 for k in rules if k not in omitted},
                             performance_exemptions={k: "verified event absent" for k in omitted})
            if slow:
                candidate["performance_metrics"][slow] = 125 if rules[slow]["direction"] == "lower" else 80
            for name in unmeasured:
                candidate["performance_metrics"].pop(name)
            for native in (candidate, reference):
                if comparison.strategy(task) == "inline":
                    native["performance_workloads"] = {r["check"]: "f" * 64 for r in rules.values()}
                if task == "F1-D5":
                    native["performance_windows"] = [dict(errors=0, **{
                        k: native["performance_metrics"][k] for k in comparison.W_METRICS}) for _ in range(3)]
            report = comparison.compare(task, rules, checks, candidate, reference)
            receipt.update(environment, started="100.000000000", finished="200.000000000",
                           source_inputs_sha256="a"*64,
                           native_result_sha256=write(folder / ".bench/native-result.json", candidate))
            observed.update({k: v for k, v in candidate.items() if k.startswith("performance_")})
            observed["source_inputs_sha256"] = receipt["source_inputs_sha256"]
            ref_common = dict(metadata, performance={"mode": "reference-correctness"},
                              tests=[], score=None, partial_score=None, performance_score_status="REFERENCE_ONLY",
                              run_id=ref_id, source_inputs_sha256="b"*64)
            ref_receipt = dict(ref_common, **environment, started="140.000000000", finished="199.000000000",
                               source="bundled-reference", strict_status="PASS", errors=[], warnings=[],
                               coverage=dict(coverage, attested=True, issues=[]),
                               native_result_sha256=write(ref_root / ".bench/native-result.json", reference))
            ref_result = dict(reference, **ref_common, coverage_attested=True, receipt=".bench/receipt.json",
                              receipt_sha256=write(ref_root / ".bench/receipt.json", ref_receipt))
            chosen = dict(reference_run_id=ref_id, reference_result=".bench/reference/result.json",
                          reference_result_sha256=write(ref_root / "result.json", ref_result))
            report.update(chosen, attempts=[dict(chosen, attempt=1, status="PASS")])
        elif rules:
            report = comparison.compare(task, rules, checks, None, None)
        fields = score_submission(groups, checks, rules, report)
        common = dict(metadata, **fields, run_id=run_id)
        if report is not None:
            common["performance"] = report
        receipt.update(common)
        receipt.update(receipt_patch or {})
        result = dict(common, **identity, **observed, status=status, success=passed, score_valid=True, complete=True,
                      checks=checks, coverage_attested=attested, receipt=".bench/receipt.json",
                      receipt_sha256=write(folder / ".bench/receipt.json", receipt))
        if not valid:
            result["errors"] = ["no result"]
        result.update(result_patch or {})
        write(folder / "result.json", result)
        return folder

    def update(self, directory, *, result=None, receipt=None):
        path = directory / "result.json"
        sidecar = directory / ".bench/receipt.json"
        result_data = json.loads(path.read_bytes())
        receipt_data = json.loads(sidecar.read_bytes())
        if result:
            result(result_data)
        if receipt:
            receipt(receipt_data)
        blob = json.dumps(receipt_data).encode()
        sidecar.write_bytes(blob)
        result_data["receipt_sha256"] = sha256(blob).hexdigest()
        path.write_text(json.dumps(result_data))

    def modify_reference(self, directory, *, change_result=None, change_receipt=None, change_native=None):
        """Reseal every digest so tests also exercise the semantic checks."""
        folder = directory / ".bench/reference"
        result_path = folder / "result.json"
        receipt_path = folder / ".bench/receipt.json"
        native_path = folder / ".bench/native-result.json"
        result = json.loads(result_path.read_bytes())
        receipt = json.loads(receipt_path.read_bytes())
        if change_native:
            native = json.loads(native_path.read_bytes())
            change_native(native)
            native_path.write_text(json.dumps(native))
            receipt["native_result_sha256"] = sha256(native_path.read_bytes()).hexdigest()
        if change_receipt:
            change_receipt(receipt)
        receipt_path.write_text(json.dumps(receipt))
        result["receipt_sha256"] = sha256(receipt_path.read_bytes()).hexdigest()
        if change_result:
            change_result(result)
        result_path.write_text(json.dumps(result))

        def seal(data):
            digest = sha256(result_path.read_bytes()).hexdigest()
            data["performance"]["reference_result_sha256"] = digest
            data["performance"]["attempts"][-1]["reference_result_sha256"] = digest

        self.update(directory, result=seal, receipt=seal)

    def test_replay_requires_all_paired_files_and_canonical_paths(self):
        for path in (".bench/native-result.json", ".bench/reference/result.json",
                     ".bench/reference/.bench/native-result.json", ".bench/reference/.bench/receipt.json"):
            with self.subTest(path=path):
                run = self.fixture("F2-D2")
                evidence = run / path
                moved = evidence.with_suffix(".backup")
                evidence.rename(moved)
                with self.assertRaisesRegex(ValueError, "unsafe paired evidence"):
                    summarize([run])
                evidence.symlink_to(moved)
                with self.assertRaisesRegex(ValueError, "unsafe paired evidence"):
                    summarize([run])

    def test_replay_rejects_substituted_reference_and_environment(self):
        for patch in ({"host": {"hostname": "other"}}, {"engine": {"ID": "other"}},
                      {"pair_environment": {"seed_sha256": "f"*64, "resources_sha256": "2"*64}},
                      {"pair_environment": {"seed_sha256": "1"*64, "resources_sha256": "f"*64}},
                      {"source": "submission"}, {"errors": ["unreliable clock"]}, {"started": "0.000000000"},
                      {"strict_status": "FAIL"}, {"tests": [{"status": "PASS"}]}, {"profile_sha256": "c"*64}):
            with self.subTest(patch=patch):
                run = self.fixture("S2")
                self.modify_reference(run, change_receipt=lambda r: r.update(patch))
                with self.assertRaises(ValueError):
                    summarize([run])
        run = self.fixture("S2")
        self.modify_reference(run, change_result=lambda r: r.update(coverage_attested=False))
        with self.assertRaisesRegex(ValueError, "attested"):
            summarize([run])

    def test_replay_rejects_reference_workload_drift_and_missing_exemption_proof(self):
        run = self.fixture("F2-D2")
        def swap(data):
            data["performance_workloads"]["F2-D2-SLO-001"] = "a"*64
        self.modify_reference(run, change_result=swap, change_native=swap)
        with self.assertRaisesRegex(ValueError, "workloads differ"):
            summarize([run])
        run = self.fixture("S18", omitted=["writer_restart_ns"])
        def drop(data):
            data.pop("performance_exemptions")
        self.modify_reference(run, change_result=drop, change_native=drop)
        with self.assertRaisesRegex(ValueError, "reference measurement"):
            summarize([run])

    def test_replay_rejects_invented_attempts_and_median_only_decisions(self):
        for mutate in (lambda p: p.update(attempts=[]), lambda p: p["attempts"][0].update(status="FAIL"),
                       lambda p: p["attempts"][0].update(reference_result="../result.json"),
                       lambda p: p["windows"][0].update(status="FAIL"),
                       lambda p: p.update(eligible=[]), lambda p: p.update(minimum_percent=94)):
            run = self.fixture("F1-D5")
            self.update(run, result=lambda r: mutate(r["performance"]), receipt=lambda r: mutate(r["performance"]))
            with self.assertRaises(ValueError):
                summarize([run])

    def test_replay_binds_normalized_and_raw_observations(self):
        run = self.fixture("F1-D5")
        def forge(data):
            data["performance_windows"][0]["errors"] = 1
        self.update(run, result=forge)
        with self.assertRaisesRegex(ValueError, "performance_windows"):
            summarize([run])
        run = self.fixture("S2")
        def change(data):
            data["performance_metrics"]["baseline_rps"] = 1
        self.modify_reference(run, change_native=change, change_result=change)
        with self.assertRaisesRegex(ValueError, "metric verdict"):
            summarize([run])

    def test_inline_latency_failure_loses_the_original_item_group_and_strict_only(self):
        run = self.fixture("F1-D5", "FAIL", slow="a_get_p99_ms")
        data = json.loads((run / "result.json").read_bytes())
        owner = "F1-D5-SLO-001"
        self.assertEqual(next(c["status"] for c in data["checks"] if c["id"] == owner), "PASS")
        self.assertEqual([c["id"] for c in data["tests"] if c["status"] == "FAIL"], [owner])
        info = summarize([run], ranking="weighted-v2")["tasks"]["F1-D5"]
        self.assertEqual(info["ranking_score"], 74)
        self.assertEqual(info["ranking_components"], dict(individual=37, group=37, performance=0, strict=0))
        self.assertEqual(info["partial_score"], .95)
        with self.assertRaisesRegex(ValueError, "unknown ranking rule"):
            summarize([run], ranking="weighted-v1")

    def test_refuse_archived_profile_even_after_reference_only_change(self):
        raw = (checkout_root() / "tasks/s13/tests/profile.json").read_bytes()
        pin = json.loads(raw)["reference"]["source_sha256"].encode()
        previous = b"dbd14a82b4de9f71d4aba1daa2e0a4bc0b2ee9e5138e45cd58770dd9a052b3e9"
        self.assertNotEqual(pin, previous)
        self.assertEqual(raw.count(pin), 1)
        old = {"profile_sha256": sha256(raw.replace(pin, previous)).hexdigest()}
        run = self.fixture("S13", result_patch=old, receipt_patch=old)
        with self.assertRaisesRegex(ValueError, "profile"):
            summarize([run])
        bad = {"profile_sha256": "0" * 64}
        for task, result, receipt in (("S13", old, {}), ("S13", {}, old),
                                      ("S13", bad, bad), ("S12", old, old)):
            with self.subTest(task=task, result=result, receipt=receipt), self.assertRaises(ValueError):
                summarize([self.fixture(task, result_patch=result, receipt_patch=receipt)])

    def test_cli_weights_all_25_tasks_equally(self):
        runs = [self.fixture(t, "PASS" if i < 5 else "FAIL") for i, t in enumerate(sorted(TASKS))]
        proc = subprocess.run([sys.executable, "-I", "-B", str(CLI), runs[0] / "result.json", *runs[1:]],
                              capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads(proc.stdout)
        self.assertTrue(report["ranking_eligible"])
        self.assertEqual(report["valid_count"], 25)
        self.assertEqual(report["strict_pass_rate"], 0.2)
        values = [json.loads((run / "result.json").read_bytes())["partial_score"] for run in runs]
        self.assertAlmostEqual(report["mean_partial_score"], math.fsum(values) / 25)
        self.assertIsNone(report["provisional"])
        self.assertEqual(report["x3_mode"], "standard")
        self.assertEqual([report["groups"][g]["valid_count"] for g in "FSX"], [9, 13, 3])

    def test_weighted_cli_averages_tasks_and_preserves_binary_scores(self):
        runs = [self.fixture(t, {"F1-D2": "FAIL", "S2": "ERROR"}.get(t, "PASS"))
                for t in sorted(TASKS)]
        original = summarize(runs)
        self.assertNotIn("ranking_score", original)
        raw = subprocess.check_output([sys.executable, "-I", "-B", str(CLI),
                                       "--ranking", "weighted-v2", *runs])
        report = json.loads(raw)
        self.assertEqual(report.pop("ranking_rule"), "weighted-v2")
        weights = (CLI.parent / "ranking.json").read_bytes()
        self.assertEqual(report.pop("ranking_weights_sha256"), sha256(weights).hexdigest())
        self.assertTrue(report["ranking_eligible"])
        self.assertAlmostEqual(report.pop("ranking_score"), (2300 + 76.85) / 25)
        for family, value in {"F": (800 + 76.85) / 9, "S": 1200 / 13, "X": 100}.items():
            self.assertAlmostEqual(report["groups"][family].pop("ranking_score"), value)
        for task, info in report["tasks"].items():
            target = {"S2": 0, "F1-D2": 76.85}.get(task, 100)
            self.assertEqual(info.pop("ranking_score"), target)
            self.assertAlmostEqual(math.fsum(info.pop("ranking_components").values()), target)
            tests = info.pop("ranking_tests")
            self.assertAlmostEqual(math.fsum(t["weight"] for t in tests), 100)
            self.assertAlmostEqual(math.fsum(t["weight"] for t in tests if t["status"] == "PASS"), target)
            self.assertEqual(len(tests), len({t["id"] for t in tests}))
        self.assertEqual(report, original)

    def test_ranking_is_provisional_and_ignores_untrusted_totals(self):
        run = self.fixture("F1-D2", "FAIL", result_patch={"ranking_score": 100})
        report = summarize([run], ranking="weighted-v2")
        self.assertFalse(report["ranking_eligible"])
        self.assertIsNone(report["ranking_score"])
        self.assertIsNone(report["groups"]["X"]["provisional"]["ranking_score"])
        self.assertEqual(report["provisional"]["ranking_score"], 76.85)
        self.assertEqual(report["provisional"], report["groups"]["F"]["provisional"])
        with self.assertRaisesRegex(ValueError, "unknown ranking rule"):
            summarize([run], ranking="unknown")
        with self.assertRaisesRegex(ValueError, "duplicate task"):
            summarize([run, run], ranking="weighted-v2")
        self.update(run, result=lambda r: r.update(partial_score=1, score=100),
                    receipt=lambda r: r.update(partial_score=1, score=100))
        with self.assertRaisesRegex(ValueError, "score or verdict"):
            summarize([run], ranking="weighted-v2")

    def test_equal_raw_scores_differ_by_failed_gate(self):
        # Each gate is worth five raw points. In the new table the replication
        # group loses 10 + 10/5 points, the performance group loses 3 + 3/1.
        for gate, score in [("F1-D5-REP-001", 68), ("F1-D5-SLO-001", 74)]:
            with self.subTest(gate=gate):
                run = self.fixture("F1-D5", "FAIL", failed_gate=gate)
                info = summarize([run], ranking="weighted-v2")["tasks"]["F1-D5"]
                self.assertEqual(info["partial_score"], 0.95)
                self.assertEqual(info["status"], "FAIL")
                self.assertEqual(info["ranking_score"], score)

    def test_group_credit_is_local_and_lost_only_once(self):
        groups = ranking.load_weights((CLI.parent / "ranking.json").read_bytes(), rubrics())["F1-D2"]
        outcomes = {key: "PASS" for ids, _ in groups.values() for key in ids}
        a, b = groups["Concurrency and linearizability"][0][:2]
        c = groups["Protocol and input validation"][0][0]
        for failed, expected in [([a], 66), ([a, b], 64), ([a, c], 62.85), ([c], 76.85)]:
            states = dict(outcomes, **{key: "FAIL" for key in failed})
            score = ranking.weighted_score(groups, "F1-D2", states)
            self.assertEqual(score["ranking_score"], expected)
        for invalid in [{a: "MISSING"}, {"other": "PASS"}, {"perf:" + a: "PASS"}]:
            with self.assertRaises(ValueError):
                ranking.weighted_score(groups, "F1-D2", {**outcomes, **invalid})

    def test_performance_is_split_by_group_then_by_applicable_owner(self):
        groups = {"A": (["a", "b"], 10), "B": (["c", "d"], 20)}
        states = dict.fromkeys(["a", "b", "c", "d", "perf:a", "perf:b", "perf:c"], "PASS")
        states["perf:a"] = "FAIL"
        for missing, value in [(None, 10 / 3), ("perf:b", 20 / 3), ("perf:c", 20)]:
            if missing:
                del states[missing]
            result = ranking.weighted_score(groups, "S1", states)
            self.assertAlmostEqual(result["ranking_score"], 80 - value)
            self.assertEqual(result["ranking_components"]["group"], 30)
            self.assertEqual(result["ranking_components"]["strict"], 0)

    def test_ranking_respects_exemptions_and_unrun_performance(self):
        policy = json.loads((checkout_root() / "tasks/s18/tests/performance.json").read_bytes())
        omitted = [k for k, v in policy.items() if v["check"] == "S18-CKP-005"]
        runs = [self.fixture("S18", omitted=omitted), self.fixture("S1", "FAIL", slow="ready_seconds"),
                self.fixture("S2", "FAIL")]
        rows = summarize(runs, ranking="weighted-v2")["tasks"]
        self.assertEqual(rows["S18"]["ranking_score"], 100)
        self.assertNotIn("perf:S18-CKP-005", {t["id"] for t in rows["S18"]["ranking_tests"]})
        self.assertEqual(rows["S2"]["ranking_components"]["performance"], 0)
        self.assertEqual(rows["S1"]["ranking_components"]["individual"], 30)
        self.assertEqual(rows["S1"]["ranking_components"]["group"], 30)
        self.assertEqual(rows["S1"]["ranking_components"]["strict"], 0)
        self.assertTrue(60 < rows["S1"]["ranking_score"] < 80)

    def test_reject_incomplete_or_invalid_ranking_budgets(self):
        raw = (CLI.parent / "ranking.json").read_bytes()
        ranking.load_weights(raw, rubrics())

        def edit(change):
            data = json.loads(raw)
            change(data)
            return json.dumps(data).encode()

        group = "Protocol and input validation"
        for bad in (b"", b"[]", edit(lambda d: d.pop("X5")), edit(lambda d: d.update(S4={})),
                    edit(lambda d: d["F1-D2"].pop(group)), edit(lambda d: d["F1-D2"].update(other=3)),
                    edit(lambda d: d["F1-D2"].update({group: 4})), edit(lambda d: d["F1-D2"].update({group: 0})),
                    edit(lambda d: d["F1-D2"].update({group: 3.0})),
                    raw.replace(b'"F1-D2"', b'"F1-D2": {}, "F1-D2"', 1)):
            with self.subTest(bad=bad[:60]), self.assertRaises(ValueError):
                ranking.load_weights(bad, rubrics())

    def test_incomplete_and_empty_groups(self):
        report = summarize([self.fixture("F1-D2", "FAIL")])
        self.assertFalse(report["ranking_eligible"])
        self.assertEqual((report["valid_count"], report["total_count"]), (1, 25))
        self.assertEqual(len(report["missing_tasks"]), 24)
        self.assertIsNone(report["strict_pass_rate"])
        self.assertIsNone(report["mean_partial_score"])
        self.assertEqual(report["provisional"], {"strict_pass_rate": 0.0, "mean_partial_score": 0.9925})
        self.assertIsNone(report["groups"]["S"]["provisional"]["mean_partial_score"])
        self.assertIsNone(report["groups"]["X"]["provisional"]["strict_pass_rate"])

    def test_near_perfect_mean_does_not_round_up_to_one(self):
        near = math.nextafter(1.0, 0.0)
        totals = host["stats"](["X2", "X3"], {
            "X2": {"status": "FAIL", "partial_score": near},
            "X3": {"status": "PASS", "partial_score": 1.0},
        })
        self.assertEqual(totals["mean_partial_score"], near)

    def test_unattested_valid_failure_earns_existing_points(self):
        run = self.fixture("F1-D2", "FAIL", attested=False)
        report = summarize([run])
        self.assertEqual(report["valid_count"], 1)
        self.assertAlmostEqual(report["tasks"]["F1-D2"]["partial_score"], 0.9925)
        self.assertEqual(report["strict_only_tasks"], [])
        self.assertEqual(summarize([self.fixture("F1-D2", attested=False)])["pass_count"], 1)
        for patch in ({"attested": True}, {"issues": []}, {"cases": []}):
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, "coverage"):
                run = self.fixture("F1-D2", "FAIL", attested=False)
                self.update(run, receipt=lambda data: data["coverage"].update(patch))
                summarize([run])

    def test_performance_only_failure_keeps_functional_credit(self):
        run = self.fixture("S1", "FAIL", slow="ready_seconds")
        payload = json.loads((run / "result.json").read_bytes())
        owner = next(t for t in payload["tests"] if t["id"] == "perf:S1-REG-001")
        check = next(t for t in payload["checks"] if t["id"] == "S1-REG-001")
        self.assertEqual(owner["status"], "FAIL")
        self.assertEqual(check["status"], "PASS")
        report = summarize([run])
        self.assertEqual(report["tasks"]["S1"]["status"], "FAIL")
        self.assertAlmostEqual(report["tasks"]["S1"]["partial_score"], 1 - owner["weight"] / 100)

    def test_performance_exempts_only_confirmed_optional_reference_events(self):
        for task, owner in (("S11", "S11-FLT-002"), ("S12", "S12-REC-003"), ("S18", "S18-CKP-005")):
            policy = json.loads((checkout_root() / "tasks" / task.lower() / "tests/performance.json").read_bytes())
            omitted = [metric for metric, rule in policy.items() if rule["check"] == owner]
            run = self.fixture(task, omitted=omitted)
            report = summarize([run])
            self.assertEqual(report["tasks"][task]["partial_score"], 1.0)
            data = json.loads((run / "result.json").read_bytes())
            self.assertNotIn(f"perf:{owner}", {row["id"] for row in data["tests"]})
        with self.assertRaisesRegex(ValueError, "performance exemption"):
            self.fixture("S1", omitted=["ready_seconds"])

    def test_run_without_a_verified_result_scores_zero(self):
        for task in ("S2", "F1-D2"):
            report = summarize([self.fixture(task, "ERROR")])
            self.assertEqual((report["valid_count"], report["pass_count"]), (1, 0))
            self.assertEqual(report["tasks"][task]["partial_score"], 0)
        patch = {"errors": ["no result"]}
        with self.assertRaisesRegex(ValueError, "cannot earn credit"):
            summarize([self.fixture("S2", "FAIL", result_patch=patch, receipt_patch=patch)])
        with self.assertRaisesRegex(ValueError, "verdict or errors"):
            summarize([self.fixture("S2", "ERROR", receipt_patch={"errors": []})])
        with self.assertRaises((ValueError, KeyError)):
            summarize([self.fixture("S2", "FAIL", result_patch={"status": "INCONCLUSIVE", "success": None},
                                    receipt_patch={"strict_status": "INCONCLUSIVE"})])

    def test_missing_measurement_fails_its_performance_test(self):
        run = self.fixture("S1", "FAIL", slow="ready_seconds", unmeasured=["ready_seconds"])
        self.assertLess(summarize([run])["tasks"]["S1"]["partial_score"], 1)
        self.update(run, result=lambda data: data["performance"]["metrics"]["ready_seconds"].update(status="PASS"),
                    receipt=lambda data: data["performance"]["metrics"]["ready_seconds"].update(status="PASS"))
        with self.assertRaisesRegex(ValueError, "metric verdict"):
            summarize([run])

    def test_reject_even_matching_receipt_when_weights_or_statuses_are_false(self):
        def wrong_metric(data):
            data["performance"]["metrics"]["ready_seconds"]["submission"] = 200

        for update, expected in [
            (lambda data: data["tests"][0].update(weight=55), "misweighted"),
            (lambda data: data["tests"][0].update(status="FAIL"), "test verdict"),
            (lambda data: data["tests"].append(data["tests"][0]), "duplicate"),
            (lambda data: data["tests"].pop(), "incomplete tests"),
            (lambda data: data.update(partial_score=0.4, score=40.0), "weighted tests"),
            (lambda data: data.update(score=90.0), "weighted tests"),
            (wrong_metric, "metric verdict"),
        ]:
            with self.subTest(expected=expected), self.assertRaisesRegex(ValueError, expected):
                run = self.fixture("S1")
                self.update(run, result=update, receipt=update)
                summarize([run])

    def test_performance_policy_is_bound_to_checkout_and_receipt(self):
        absent = {"performance_policy_sha256": None}
        other = {"performance_policy_sha256": "f" * 64}
        for task, result, receipt in [
            ("S2", other, {}), ("X5", {}, other), ("X3", other, other),
            ("S2", absent, absent), ("F3-D2", other, other),
        ]:
            with self.subTest(task=task, result=result, receipt=receipt), self.assertRaisesRegex(
                    ValueError, "performance policy"):
                summarize([self.fixture(task, result_patch=result, receipt_patch=receipt)])
        with self.assertRaisesRegex(ValueError, "performance policy"):
            summarize([self.fixture("X2", "ERROR", result_patch=absent)])

    def test_x3_modes_never_mix(self):
        full = self.fixture("X3", full=True)
        report = summarize([full])
        self.assertEqual(report["x3_mode"], "full")
        self.assertEqual(report["tasks"]["X3"]["profile"], "single-host-v7-full")
        with self.assertRaisesRegex(ValueError, "duplicate task"):
            summarize([full, self.fixture("X3")])
        with self.assertRaisesRegex(ValueError, "profile"):
            summarize([self.fixture("X3", result_patch={"seeds": [13, 29, 71]})])

    def test_reject_inconsistent_or_ineligible_results(self):
        for result, receipt in [
            ({"task": "S4"}, {}), ({}, {"source": "bundled-reference"}),
            ({"receipt_sha256": "0" * 64}, {}), ({}, {"run_id": "different"}),
            ({"rubric_version": "dual-v1"}, {"rubric_version": "dual-v1"}),
            ({"rubric_version": "binary-v2"}, {"rubric_version": "binary-v2"}),
            ({"strict_only": True}, {"strict_only": True}),
            ({"tests": []}, {}), ({}, {"tests": []}),
            ({"rubric_sha256": "f" * 64}, {"rubric_sha256": "f" * 64}),
            ({"partial_score": 0.4}, {}), ({"partial_score": True}, {"partial_score": True}),
            ({"partial_score": 1.1}, {"partial_score": 1.1}), ({"checks": []}, {}),
            ({"success": False}, {}), ({}, {"strict_status": "FAIL"}),
        ]:
            with self.subTest(result=result, receipt=receipt), self.assertRaises(ValueError):
                summarize([self.fixture("S2", result_patch=result, receipt_patch=receipt)])
