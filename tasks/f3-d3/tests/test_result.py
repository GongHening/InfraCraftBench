"""result.json reports every declared check with its own status, whatever the native grader left behind."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
PROFILE = json.loads((HERE / "profile.json").read_text())


class ResultTests(unittest.TestCase):
    def publish(self, native, exit_code, log=""):
        with tempfile.TemporaryDirectory() as root:
            evidence = Path(root) / "f3-d3-evidence"
            evidence.mkdir()
            (evidence / "run.log").write_text("log\n")
            (evidence / "cases.jsonl").write_text(log)
            if native is not None:
                (evidence / "native-result.json").write_text(native)
            for name in ("containers-remaining.txt", "networks-remaining.txt"):
                (evidence / name).touch()
            done = subprocess.run([sys.executable, "-B", str(HERE / "result.py"), str(HERE / "profile.json"),
                                   root, "raw", str(exit_code)], capture_output=True, text=True)
            return done.returncode, json.loads((Path(root) / "result.json").read_text())

    def native(self, **changed):
        rows = [{"id": row["id"], "gate": row["gate"], "detail": "seen", "status": changed.get(row["id"][5:], "PASS")}
                for row in PROFILE["checks"]]
        return json.dumps({"checks": rows, "infrastructure": []})

    def outcome(self, native, exit_code=0):
        code, result = self.publish(native, exit_code)
        self.assertEqual([row["id"] for row in result["checks"]], [row["id"] for row in PROFILE["checks"]])
        self.assertTrue(all(row["detail"] for row in result["checks"]))
        self.assertIn("f3-d3-evidence/run.log", result["evidence"])
        return code, result["status"], result["success"], result["score_valid"], result["complete"]

    def test_status_follows_from_the_rows(self):
        self.assertEqual(self.outcome(self.native()), (0, "PASS", True, True, True))
        self.assertEqual(self.outcome(self.native(CLI="FAIL"), 1), (1, "FAIL", False, True, True))
        self.assertEqual(self.outcome(self.native(CLI="INCONCLUSIVE"), 2), (2, "INCONCLUSIVE", None, False, False))
        self.assertEqual(self.outcome(self.native(CLI="INCONCLUSIVE", GANG="FAIL"), 1),
                         (1, "FAIL", False, True, False))

    def test_absent_or_broken_native_result(self):
        for native in (None, "", "{", "[]", '{"checks": [], "infrastructure": []}'):
            with self.subTest(native=native):
                self.assertEqual(self.outcome(native, 137), (2, "INCONCLUSIVE", None, False, False))

    def test_case_count_ignores_other_driver_output(self):
        log = '{"case": "a", "outcome": "collected"}\nTraceback (most recent call last):\n{"case": "b"}\n{"x": 1}\n'
        self.assertEqual(self.publish(self.native(), 0, log)[1]["observed_cases"], 2)


class PlanTests(unittest.TestCase):
    def test_profile_plan_and_checks_agree(self):
        sys.path.insert(0, str(HERE / "grading"))
        try:
            import plan
        finally:
            sys.path.pop(0)
        self.assertEqual([row["id"] for row in plan.cases()], PROFILE["coverage"]["case_ids"])
        self.assertEqual(plan.SEEDS, PROFILE["seeds"])
        checks = json.loads((HERE / "grading/checks.json").read_text())
        self.assertEqual({row["id"]: row["gate"] for row in checks},
                         {row["id"]: row["gate"] for row in PROFILE["checks"]})
        groups = json.loads((HERE / "rubric.json").read_text())["groups"]
        self.assertEqual(sum(group["points"] for group in groups), 100)
        self.assertCountEqual([check for group in groups for check in group["checks"]],
                              [row["id"] for row in checks if row["gate"]])

    def test_every_requirement_is_checked(self):
        checks = json.loads((HERE / "grading/checks.json").read_text())
        requirements = json.loads((HERE / "grading/contracts/task/requirements.json").read_text())
        covered = {requirement: {row["id"] for row in checks if requirement in row["requirements"]}
                   for row in checks for requirement in row["requirements"]}
        self.assertEqual({row["id"]: set(row["checks"]) for row in requirements}, covered)


if __name__ == "__main__":
    unittest.main()
