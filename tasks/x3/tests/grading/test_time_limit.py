"""SIGTERM from the supervisor and a case that failed must leave every other verdict intact."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import context as context_module
from evidence import Evidence, validate_schema
import grader
from model import Incomplete, InfraError

TESTS = Path(__file__).resolve().parents[1]


class Limit(unittest.TestCase):
    def setUp(self):
        for number in (signal.SIGTERM, signal.SIGALRM):
            self.addCleanup(signal.signal, number, signal.getsignal(number))
        self.addCleanup(signal.alarm, 0)
        self.context = context_module.Context(None, None, None, None)
        self.context.evidence = object()
        grader.TimeLimit(self.context)

    def evaluate(self, function, name="checks_rl", check="X3-REP-001"):
        with patch.dict(sys.modules, {name: Mock(check=function)}):
            return grader.evaluate({"id": check, "requirements": [], "gate": True, "seeds": [29],
                                    "entrypoint": name + ":check"}, self.context, None)

    def test_a_check_on_collected_evidence_still_gets_its_verdict(self):
        calls = []

        def check(context, seed):
            calls.append(seed)
            if len(calls) == 1:
                os.kill(os.getpid(), signal.SIGTERM)
            return {}
        self.assertEqual(self.evaluate(check)["status"], "PASS")
        self.assertEqual(len(calls), 2)
        self.assertTrue(self.context.stopped)

    def test_no_replay_or_sdk_stage_starts_after_the_signal(self):
        os.kill(os.getpid(), signal.SIGTERM)
        with self.assertRaisesRegex(Incomplete, "time limit"):
            self.context.replay(Mock(key="clean:29"), Mock(job_id="j"))
        self.assertEqual(self.evaluate(self.fail, "sdk_matrix", "X3-SDK-001")["status"], "INCONCLUSIVE")

    def test_remaining_checks_are_undecided_when_the_grace_period_ends(self):
        self.context.stopped = True

        def check(context, seed):
            os.kill(os.getpid(), signal.SIGALRM)
            return {}
        self.assertEqual(self.evaluate(check)["status"], "INCONCLUSIVE")
        self.assertEqual(self.evaluate(self.fail)["status"], "INCONCLUSIVE")

    def test_a_check_that_handles_missing_evidence_cannot_swallow_the_signal(self):
        self.context.stopped = True

        def check(context, seed):
            try:
                os.kill(os.getpid(), signal.SIGALRM)
            except Exception:
                pass
            return {}
        self.assertEqual(self.evaluate(check)["status"], "INCONCLUSIVE")


class PartialEvidence(unittest.TestCase):
    def setUp(self):
        sha = "a" * 64
        ref = {"path": "x", "bytes": 0, "sha256": sha}
        self.binding = dict.fromkeys(("nonce", "submission_sha256", "plan_sha256", "evaluator_materials_sha256"), sha)
        environment = {"runtime_lock_sha256": sha, "dataset_manifest_sha256": sha, "clock": "host CLOCK_MONOTONIC",
                       "observed_wheel_sha256": dict.fromkeys(("torch", "numpy", "safetensors"), sha),
                       "runtime_image_digest": "sha256:" + sha, "kind_node_image_digest": "sha256:" + sha,
                       "driver_version": "x3-kind-v1", "nodes": [{"name": str(i), "role": "rollout"} for i in range(7)]}

        def case(family, **fields):
            return {"family": family, "seed": 29, "status": "partial", "started_ns": 1, "ended_ns": 2,
                    "deploy": {"up_exit_code": 0, "up_started_ns": 1, "up_ended_ns": 2}} | fields
        self.envelope = dict(self.binding, format="x3-evidence-v1", environment=environment, inventory=ref,
                             build={"exit_code": 0, "duration_s": 1, "egress_attempts": 0, "log": ref, "tree": ref},
                             cases={"clean:29": case("clean", jobs=[], omitted={"processes": "socket overrun"}),
                                    "tenancy:29": case("tenancy", ended_ns=-1)})

    def test_malformed_and_partial_cases_stay_separate(self):
        validate_schema(self.envelope)
        evidence = Evidence(Path("."), self.envelope, self.binding)
        clean = evidence.case("clean", 29)
        self.assertEqual(clean.jobs(), [])
        with self.assertRaisesRegex(Incomplete, "processes not collected: socket overrun"):
            clean.jsonl("processes")
        with self.assertRaisesRegex(InfraError, "ended_ns"):
            evidence.case("tenancy", 29)
        with self.assertRaisesRegex(Incomplete, "case not collected"):
            evidence.case("adaptive_a", 29)

    def test_malformed_envelope_is_rejected(self):
        self.envelope["build"].pop("log")
        with self.assertRaises(InfraError):
            validate_schema(self.envelope)


class Normalize(unittest.TestCase):
    """normalize.py scores whatever rows the native grader left."""

    def test_partial_results_without_a_final_one(self):
        profile = json.loads((TESTS / "profile.json").read_bytes())
        rows = [dict(check, status="PASS", detail="x", seeds=[{"seed": 0, "status": "PASS"}]) for check in profile["checks"][:1]]
        for state, code in (("PASS", 2), ("FAIL", 1)):
            with self.subTest(state), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp)
                (out / "native").mkdir()
                (out / "grade.log").write_text("x")
                cases = [{"family": f, "seed": s} for f, s in (c.split(":") for c in profile["coverage"]["case_ids"])]
                (out / "native/plan.json").write_text(json.dumps({"cases": cases}))
                (out / "native/partial-results.json").write_text(json.dumps([rows[0] | {"status": state}]))
                done = subprocess.run([sys.executable, "-B", TESTS / "normalize.py", TESTS / "profile.json", out])
                result = json.loads((out / "result.json").read_bytes())
                self.assertEqual(done.returncode, code)
                self.assertEqual([row["status"] for row in result["checks"][:2]], [state, "INCONCLUSIVE"])
                self.assertEqual(len(result["checks"]), len(profile["checks"]))
                self.assertTrue(result["evidence"])


if __name__ == "__main__":
    unittest.main()
