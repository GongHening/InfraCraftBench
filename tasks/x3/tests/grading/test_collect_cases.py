"""Check the collection flow and its evidence without creating kind clusters."""
from contextlib import redirect_stderr, redirect_stdout
import hashlib
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import case_evidence
import collect_cases
import plan

TESTS = Path(__file__).resolve().parents[1]


class CollectionPlan(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.local = Path(tmp.name)
        for redirect in (redirect_stdout(StringIO()), redirect_stderr(StringIO())):
            redirect.__enter__()
            self.addCleanup(redirect.__exit__, None, None, None)

    def run_driver(self, exit_code, new_case):
        plan_file = self.local / "plan.json"
        content = plan.plan_bytes()
        plan_file.write_bytes(content)
        lock = self.local / "runtime-lock.json"
        lock.write_text('{"builder_image_digest": "test"}')
        self.evidence = self.local / "evidence"
        request = dict(evidence_out=str(self.evidence), runtime_lock=str(lock),
                       submission=str(TESTS.parent / "environment/app"), plan=str(plan_file),
                       evaluator_materials=str(TESTS / "grading"), nonce="testnonce1234",
                       plan_sha256=hashlib.sha256(content).hexdigest(),
                       submission_sha256="test", evaluator_materials_sha256="test")
        built = dict(exit_code=exit_code, log={"path": "log"}, tree={"path": "tree"}, trace={"path": "trace"})
        with patch.dict(collect_cases.os.environ, {"CB_X3_KIND_IMAGE": "node", "CB_SINGLE_HOST_RUN": "", "CB_X3_CASES": ""}), \
                patch.object(collect_cases, "new_case", side_effect=new_case), \
                patch.object(collect_cases, "inspect_environment", return_value={}), \
                patch.object(collect_cases, "inventory", return_value={}), \
                patch.object(collect_cases, "build", return_value=built):
            return collect_cases.collect(request)

    def saved(self):
        return json.loads((self.evidence / "evidence.json").read_bytes())

    def test_every_case_is_saved_before_the_next_one_starts(self):
        planned = [f"{c['family']}:{c['seed']}" for c in plan.request_plan()["cases"]]
        seen = []

        def new_case(request, root, app, name, case, *_):
            seen.append((name, list(self.saved()["cases"])))
            return dict(family=case["family"], seed=case["seed"], status="infra_error", ended_ns=1)
        self.assertEqual(self.run_driver(0, new_case), 0)
        self.assertEqual([before for _, before in seen], [planned[:i] for i in range(len(planned))])
        self.assertEqual(len({name for name, _ in seen}), len(planned))
        self.assertEqual(list(self.saved()["cases"]), planned)

    def test_failed_build_runs_no_cases(self):
        def unexpected(*_):
            self.fail("a case ran after a failed build")
        self.assertEqual(self.run_driver(1, unexpected), 1)
        self.assertEqual(self.saved()["cases"], {})

    def new_case(self, run_case, collected=None):
        """Run new_case with a replaced run_case; returns the result and the cluster names."""
        clusters = []

        def record(request, case_dir, app, name, *_):
            clusters.append(name)
            run_case(case_dir, name)
        with patch.object(collect_cases, "run_case", side_effect=record), \
                patch.object(collect_cases, "collect_case", return_value=collected,
                             side_effect=None if collected else FileNotFoundError("deploy-timing.json")):
            result = collect_cases.new_case({}, self.local, None, "c", {"family": "clean", "seed": 29}, {}, "node", None)
        return result, clusters

    def test_only_a_failed_setup_gets_a_second_cluster(self):
        done = {"status": "completed"}

        def setup_fails_once(case_dir, name):
            if name == "c":
                raise RuntimeError("no cluster")
        self.assertEqual(self.new_case(setup_fails_once, done), (done, ["c", "c-r"]))
        self.assertTrue((self.local / "cases/clean-29-setup-failed").is_dir())

    def test_a_deployed_submission_is_not_run_again(self):
        def fails(case_dir, name):
            (case_dir / "capture").mkdir()
            (case_dir / "capture/deploy.stdout").touch()
            raise RuntimeError("smoke.py failed")
        result, clusters = self.new_case(fails, {"status": "completed"})
        self.assertEqual((result["status"], clusters), ("partial", ["c"]))

    def test_nothing_captured_is_an_infrastructure_error_of_this_case(self):
        def fails(case_dir, name):
            raise RuntimeError("no cluster")
        result, clusters = self.new_case(fails)
        self.assertEqual((result["status"], clusters), ("infra_error", ["c", "c-r"]))
        self.assertIn("no cluster", result["reason"])


class CaseEvidence(unittest.TestCase):
    """collect_case keeps what is intact and names the reason for the rest."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.case_dir = self.root / "cases/tenancy-29"
        capture = self.capture = self.case_dir / "capture"
        (capture / "eval-artifacts/store/blobs").mkdir(parents=True)
        files = {"inventory.json": {}, "deploy-timing.json": {"up_exit_code": 0, "up_started_ns": 1, "up_ended_ns": 2},
                 "jobs.json": [{"job_id": "j-1", "tenant": "orchid"}], "capture-status.json": {"problems": {}}}
        for name, value in files.items():
            (capture / name).write_text(json.dumps(value))
        for name in ("resources.observed", "file-access.observed", "eval-artifacts/reward", "eval-artifacts/ostore",
                     "eval-artifacts/otlp", "listeners", "metrics-http", "pods.observed", "process-transitions.raw"):
            (capture / (name + ".jsonl")).write_text("")
        (capture / "http.jsonl").write_text('{"id": "a", "end_ns": 9}\n{"id": "cut')
        (capture / "participant-logs.txt").write_text("")
        for i in range(case_evidence.AUDITED_WORKERS):
            (capture / f"{i}.audit.jsonl").write_text("")
            (capture / f"{i}.audit.rejected.jsonl").write_text("")

    def collect(self):
        with patch.object(case_evidence, "faults", return_value=[]):
            return case_evidence.collect_case(self.root, self.case_dir, {"family": "tenancy", "seed": 29, "jobs": []})

    def test_complete_capture(self):
        result = self.collect()
        self.assertEqual(result["status"], "completed", result.get("reason"))
        self.assertEqual(result["ended_ns"], 9)

    def test_missing_artifact_and_reported_problem_cost_only_themselves(self):
        (self.capture / "listeners.jsonl").unlink()
        (self.capture / "0.audit.jsonl").unlink()
        (self.capture / "capture-status.json").write_text('{"problems": {"processes": "socket overrun"}}')
        result = self.collect()
        self.assertEqual(result["status"], "partial")
        self.assertEqual(set(result["omitted"]), {"listeners", "audit", "processes"})
        self.assertEqual(result["omitted"]["processes"], "socket overrun")
        self.assertIn("reward_log", result)

    def test_capture_without_its_final_status_keeps_no_observer(self):
        (self.capture / "capture-status.json").unlink()
        result = self.collect()
        self.assertFalse({"audit", "pods", "resources", "processes", "file_access", "logs", "metrics"} & set(result))
        self.assertTrue({"http", "jobs", "ostore_log"} <= set(result))

    def test_invalid_job_id_costs_only_the_jobs(self):
        (self.capture / "jobs.json").write_text('[{"job_id": "../x"}]')
        self.assertEqual(set(self.collect()["omitted"]), {"jobs"})


if __name__ == "__main__":
    unittest.main()
