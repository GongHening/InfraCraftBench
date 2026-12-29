"""Run an incomplete adapter through the real coverage, supervisor and summary code."""
from hashlib import sha256
import json
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, Mock, patch

from supervisor import single_host
from supervisor.config import checkout_root
from supervisor.single_host_coverage import verify_coverage


ROOT = checkout_root()
HOST = runpy.run_path(str(ROOT / "grader/summarize"))
GATE = "F1-D5-SEM-002"


class VerifiedFailureTests(unittest.TestCase):
    def grade(self, problem=None):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        candidate = base / "candidate"
        candidate.mkdir()
        out = base / "result"
        profile = single_host._profile(ROOT / "tasks/f1-d5/tests", "F1-D5")

        def driver(command, *_):
            dest = Path(command[command.index("--out") + 1])
            (dest / "probe").write_text("deadline exceeded")
            (dest / "empty").touch()
            (dest / "link").symlink_to("probe")
            proof = dict(check=GATE, reason="deployment deadline exceeded", evidence=["probe"])
            data = dict(profile, status="INCONCLUSIVE", success=None, complete=False, score_valid=False,
                        partial_score=1, strict_only=True, evidence=["probe", "link", "empty"],
                        verified_failure=proof, checks=[
                            dict(row, status="FAIL" if row["id"] == GATE else "INCONCLUSIVE", detail="test")
                            for row in profile["checks"]])
            if problem in ("empty", "link", "missing", "../probe", "result.json", ".bench/probe"):
                proof["evidence"] = [problem]
            elif problem == "not listed":
                data["evidence"] = ["link"]
            elif problem == "unguarded":
                proof["check"] = data["checks"][0]["id"]
                data["checks"][0]["status"] = "FAIL"
            elif problem == "unobserved":
                next(row for row in data["checks"] if row["id"] == GATE)["status"] = "INCONCLUSIVE"
            elif problem == "no proof":
                del data["verified_failure"]
            elif problem == "bad coverage":
                (dest / "coverage-observations.jsonl").write_text("{")
            elif problem == "invalid type":
                proof["evidence"] = [{}]
            elif problem == "error":
                data["errors"] = ["capture failed"]
            (dest / "result.json").write_text(json.dumps(data))
            return 2

        monitor = MagicMock(errors=[], foreign_changes=[])
        monitor.summarize.return_value = {
            role: dict(name=role, role=role, events={"start": [1], "destroy": [2]}, image_id="sha256:" + "0"*64)
            for role in profile["roles"]}
        if problem == "role":
            del monitor.summarize.return_value["n1"]
        if problem == "lifecycle":
            del monitor.summarize.return_value["c1"]["events"]["destroy"]
        if problem == "monitor":
            monitor.errors.append("lost events")
        engine = Mock(env={}, command=["docker"])
        empty = Mock(return_value={})
        with patch.multiple(single_host, _driver=driver, _Events=Mock(return_value=monitor),
                            _local_engine=Mock(return_value=(engine, {"endpoint": "test"})),
                            _foreign_state=empty, _settled_state=empty, _resource_state=empty):
            rc = single_host.run_reference(ROOT, "F1-D5", out,
                                           submission=None if problem == "reference" else candidate)
        result = json.loads((out / "result.json").read_bytes())
        receipt = json.loads((out / ".bench/receipt.json").read_bytes())
        self.assertEqual(rc, single_host.VERDICTS[result["status"]])
        self.assertEqual(result["status"], receipt["strict_status"])
        return out, result, receipt

    def test_unmet_checks_get_zero_with_or_without_legacy_proof(self):
        for problem in (None, "no proof"):
            out, result, receipt = self.grade(problem)
            self.assertEqual(result["status"], "FAIL", result.get("errors"))
            self.assertNotIn("strict_only", result)
            self.assertIs(result["success"], False)
            self.assertIs(result["coverage_attested"], False)
            self.assertIs(result["score_valid"], True)
            self.assertEqual(result["partial_score"], 0)
            self.assertEqual(result["score"], 0)
            self.assertTrue(result["tests"])
            self.assertEqual({r["status"] for r in result["tests"]}, {"FAIL"})
            if problem is None:
                self.assertEqual(receipt["verified_failure"], result["verified_failure"])
            self.assertEqual(json.loads((out / ".bench/native-result.json").read_bytes())["status"], "INCONCLUSIVE")
            report = HOST["summarize"]([out])
            self.assertEqual(report["strict_valid_count"], 1)
            self.assertEqual(report["valid_count"], 1)
            self.assertEqual(report["provisional"], dict(strict_pass_rate=0, mean_partial_score=0))

    def test_unsupported_proof_is_dropped_and_the_run_still_scores(self):
        for problem in ("role", "lifecycle", "unguarded", "unobserved", "error", "bad coverage", "empty", "link",
                        "missing", "../probe", "result.json", ".bench/probe", "not listed", "invalid type"):
            with self.subTest(problem=problem):
                out, result, receipt = self.grade(problem)
                self.assertEqual((result["status"], result["score"]), ("FAIL", 0))
                self.assertTrue(result["warnings"])
                for doc in (result, receipt):
                    self.assertNotIn("strict_only", doc)
                    self.assertNotIn("verified_failure", doc)
                self.assertEqual(HOST["summarize"]([out])["valid_count"], 1)

    def test_reference_with_a_problem_has_no_verdict(self):
        _, result, _ = self.grade("reference")
        self.assertEqual(result["status"], "INCONCLUSIVE")
        self.assertEqual(result["tests"], [])
        self.assertIsNone(result["score"])

    def test_summary_rejects_mismatched_results_and_receipts(self):
        out, result, receipt = self.grade()
        for change in ({"strict_only": True}, {"verified_failure": {}}, {"driver_exit": 1},
                       {"errors": ["error"]}, {"raw_evidence_sha256": {}}, {"containers": {}},
                       {"coverage": dict(receipt["coverage"], roles={})}):
            with self.subTest(change=change):
                raw = json.dumps(receipt | change).encode()
                (out / ".bench/receipt.json").write_bytes(raw)
                (out / "result.json").write_text(json.dumps(result | {"receipt_sha256": sha256(raw).hexdigest()}))
                with self.assertRaises(ValueError):
                    HOST["summarize"]([out])

    def test_summary_checks_retained_evidence_and_accepts_compact_exports(self):
        out, result, _ = self.grade()
        for path in (out / "probe", out / ".bench/native-result.json"):
            path.write_text("changed")
            with self.assertRaisesRegex(ValueError, "proof digest mismatch"):
                HOST["summarize"]([out])
            path.unlink()
        run = HOST["summarize"]([out])["tasks"]["F1-D5"]
        self.assertEqual(run["verified_failure"], result["verified_failure"])

    def test_unexpected_identity_is_not_a_coverage_gap(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            profile = dict(roles=["one"], seeds=[2], coverage={"seeds": [
                {"path": "log", "value": "/seed", "require": ["/seen"]}]})
            events = {"one": dict(role="one", name="one", image_id="id", events={"start": 1, "destroy": 1})}
            coverage = lambda: verify_coverage(profile, path, events)[0]
            self.assertTrue(coverage()["observations_valid"])
            (path / "log").write_text('{"seed": 3, "seen": true}')
            self.assertFalse(coverage()["observations_valid"])
            (path / "log").write_text('{"seed": 2, "seen": true}')
            self.assertTrue(coverage()["attested"])
            # A record cut off by a crash does not hide the ones before it.
            (path / "log").rename(path / "log.jsonl")
            profile["coverage"]["seeds"][0]["path"] = "log.jsonl"
            with (path / "log.jsonl").open("a") as stream:
                stream.write('\n{"seed": 2, "se')
            self.assertEqual((coverage()["seeds"], coverage()["attested"]), ([2], False))

    def test_policy_binds_only_real_mandatory_checks_and_roles(self):
        for path in (ROOT / "tasks").glob("*/tests/profile.json"):
            profile = json.loads(path.read_bytes())
            with self.subTest(task=profile["task"]):
                for gate, roles in profile.get("verified_failure_roles", {}).items():
                    self.assertIn(gate, [r["id"] for r in profile["checks"] if r["gate"]])
                    self.assertTrue(roles)
                    self.assertTrue(set(roles).issubset(profile["roles"]))
                    self.assertEqual(len(roles), len(set(roles)))
