# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The result document, the host check and the stages of the evaluator that touch the submission."""
import contextlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "grading"), str(HERE / "evaluator/driver")]

import evaluate  # noqa: E402
import grader  # noqa: E402
import preflight  # noqa: E402
import terminal  # noqa: E402

PROFILE = json.loads((HERE / "profile.json").read_text())
CHECKS = json.loads((HERE / "grading/checks.json").read_text())
GATES = [check["id"] for check in PROFILE["checks"] if check["gate"]]
REPORTS = [check["id"] for check in PROFILE["checks"] if not check["gate"]]


class Scratch(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)


class Terminal(Scratch):
    def rows(self, **status):
        return [{"id": check["id"], "gate": check["gate"], "status": status.get(check["id"][4:].replace("-", "_"), "PASS"),
                 "detail": "observed"} for check in PROFILE["checks"]]

    def reduce(self, state="clean", **status):
        return terminal.reduce(PROFILE, {"checks": self.rows(**status)}, state)

    def test_required_checks_alone_decide(self):
        for state in ("clean", "dirty", "unknown"):
            result = self.reduce(state, FLT_005="INCONCLUSIVE", STS_001="FAIL")
            self.assertEqual((result["status"], result["success"], result["complete"], result["score_valid"]),
                             ("PASS", True, True, True))
        result = self.reduce(CAN_001="FAIL", KV_001="INCONCLUSIVE")
        self.assertEqual((result["status"], result["success"], result["score_valid"]), ("FAIL", False, False))
        result = self.reduce(KV_001="BLOCKED")
        self.assertEqual((result["status"], result["success"], result["score_valid"]), ("INCONCLUSIVE", None, False))
        row = next(check for check in result["checks"] if check["id"] == "S11-KV-001")
        self.assertEqual((row["status"], row["native_status"]), ("INCONCLUSIVE", "BLOCKED"))
        self.assertEqual(sum(check["status"] == "PASS" for check in result["checks"]), len(PROFILE["checks"]) - 1)

    def write(self, **files):
        for name, content in files.items():
            (self.root / (name.replace("_", "-") + ".json")).write_text(content)
        with contextlib.redirect_stdout(io.StringIO()):
            code = terminal.main(HERE / "profile.json", self.root, "clean", "143")
        return code, json.loads((self.root / "result.json").read_text())

    def test_interrupted_evaluation_keeps_the_finished_checks(self):
        finished = [row for row in self.rows() if row["id"] in ("S11-BLD-001", "S11-SDK-001")]
        code, result = self.write(partial_results=json.dumps(finished), native='{"checks": [')
        self.assertEqual((code, result["status"]), (2, "INCONCLUSIVE"))
        self.assertEqual([row["id"] for row in result["checks"] if row["status"] == "PASS"], ["S11-BLD-001", "S11-SDK-001"])
        self.assertTrue(all(row["detail"] for row in result["checks"]))
        self.assertEqual(result["evidence"], ["native.json", "partial-results.json"])

    def test_nothing_saved_still_gives_a_result(self):
        (self.root / "runner.log").write_text("")
        code, result = self.write()
        self.assertEqual((code, len(result["checks"]), result["evidence"]), (2, len(PROFILE["checks"]), []))


class FaultEvidence(Scratch):
    metric = "decode_resume_max_ms"

    def decode(self, last_at):
        faults = [dict(id=kind, kind=kind, target="n1", start_ms=at, first_effect_ms=at, effects=1, pid=42, follows=None)
                  for kind, at in (("DEVICE_ERROR", 10), ("ENGINE_KILL", 20))]
        oracle = dict(token_ids=[1, 2], token_events=["a", "b"], finish_reason="length")
        calls = {i: dict(id=i, body={"stream": True}, sent_ms=0, client_close_ms=None, oracle=oracle) for i in range(3)}
        parsed = {i: SimpleNamespace(stream=True, complete=True, finish_reason="length",
                                     contents=[("a", 1), ("b", last_at if i == 0 else 2)]) for i in calls}
        device = SimpleNamespace(sequences={i: [dict(seq=i, opened_ms=0, closed_ms=30)] for i in calls}, imports=[],
                                 tokens={})
        view = SimpleNamespace(faults=faults, devices={"n1": device}, roles_at=lambda at: (None, None, {"n1": "decode"}),
                               by_id=calls, parsed=parsed, valid_calls=lambda: list(calls.values()), end_of=lambda call: 30)
        return evaluate.predicates.decode_failure(view)

    def run_fixture(self, detail, submission=False, failed=False):
        def collect(args, recorder, checks, infra):
            def record(identifier, observed):
                seeds = [dict(seed=s, status="PASS", detail={"fault-recovery": observed}) for s in PROFILE["seeds"]]
                recorder.finish(identifier, "PASS", "observed", seeds)
            record("S11-FLT-002", detail)
            record("S11-FLT-003", {"faults": [{"kind": "DEVICE_ERROR", "ready_after_ms": 250}]})
            if failed:
                recorder.finish("S11-BLD-001", "FAIL", "build failed")
            recorder.finish_all("PASS", "fixture")

        argv = ["evaluate", "--out", str(self.root), "--scratch", str(self.root), "--build-image", "b", "--node-image", "n",
                "--uid", "1", "--gid", "1"]
        if submission:
            argv += ["--submission", str(self.root)]
        with patch.object(evaluate, "evaluate", collect), patch.object(sys, "argv", argv):
            self.assertEqual(evaluate.main(), int(failed))
        with contextlib.redirect_stdout(io.StringIO()):
            terminal.main(HERE / "profile.json", self.root, "clean", "0")
        return json.loads((self.root / "result.json").read_text())

    def test_only_fully_observed_reference_can_exempt_decode(self):
        detail = self.decode(9)
        result = self.run_fixture(detail)
        self.assertTrue(result["performance_exemptions"][self.metric].strip())
        self.assertNotIn(self.metric, result["performance_metrics"])
        self.assertNotIn("performance_exemptions", terminal.reduce(PROFILE, terminal.saved_run(self.root), "dirty"))
        prefill = result["performance_diagnostics"]["S11-FLT-003"][str(PROFILE["seeds"][0])]
        self.assertEqual(prefill["fault-recovery"]["faults"][0]["ready_after_ms"], 250)
        self.assertNotIn("ready_after_ms", result["performance_metrics"])
        self.assertNotIn("performance_exemptions", self.run_fixture(detail, submission=True))
        self.assertNotIn("performance_exemptions", self.run_fixture(detail, failed=True))
        for unproven in ({}, {"faults": detail["faults"]}, dict(detail, faults=detail["faults"][:1])):
            self.assertNotIn("performance_exemptions", self.run_fixture(unproven))
        del detail["faults"][1]["complete_before_fault"]
        self.assertNotIn("performance_exemptions", self.run_fixture(detail))

    def test_decode_content_at_fault_is_a_measurement_even_if_only_one_stream_continues(self):
        for at in (10, 14):
            detail = self.decode(at)
            self.assertEqual(detail["faults"][0]["complete_before_fault"], 2)
            result = self.run_fixture(detail)
            self.assertEqual(result["performance_metrics"][self.metric], at - 10)
            self.assertNotIn("performance_exemptions", result)


class Preflight(unittest.TestCase):
    FLAGS = "flags : fpu " + " ".join(sorted(preflight.X86_64_V3)) + "\n"

    def test_each_requirement(self):
        self.assertEqual(preflight.problems(20, self.FLAGS, True), [])
        self.assertIn("20 distinct physical CPU cores are required, 19", preflight.problems(19, self.FLAGS, True)[0])
        self.assertIn("avx2", preflight.problems(20, self.FLAGS.replace(" avx2", ""), True)[0])
        self.assertIn("cgroup v2", preflight.problems(20, self.FLAGS, False)[0])


class Submission(Scratch):
    def test_links_inside_the_tree_are_followed(self):
        tree = self.root / "tree"
        (tree / "real").mkdir(parents=True)
        (tree / "real/file").write_text("x")
        (tree / "link").symlink_to("real")
        (tree / ".git").symlink_to("missing")
        evaluate.copy_submission(tree, self.root / "copy")
        self.assertEqual((self.root / "copy/link/file").read_text(), "x")
        grader.source_digest(self.root / "copy")

    def test_tree_that_cannot_be_copied_fails_the_build_check(self):
        tree = self.root / "tree"
        tree.mkdir()
        (tree / "dangling").symlink_to("missing")
        args = SimpleNamespace(out=self.root / "out", scratch=self.root / "scratch", submission=tree)
        args.out.mkdir()
        args.scratch.mkdir()
        recorder, infra = grader.Recorder(CHECKS, args.out), []
        evaluate.evaluate(args, recorder, CHECKS, infra)
        rows = {row["id"]: row for row in recorder.ordered()}
        self.assertEqual(rows["S11-BLD-001"]["status"], "FAIL")
        self.assertEqual({row["status"] for name, row in rows.items() if name != "S11-BLD-001"}, {"BLOCKED"})

    def test_build_that_does_not_finish_fails(self):
        calls = []

        def docker(*args, **options):
            calls.append(args[0])
            if args[0] == "run":
                raise subprocess.TimeoutExpired("docker", options["timeout"])

        args = SimpleNamespace(out=self.root, uid=1, gid=1, build_image="image")
        with patch.object(evaluate, "docker", docker), patch.object(evaluate, "runtime_mounts", lambda sim: []), \
                patch.object(evaluate, "labels", lambda role=None: ()):
            status, detail = evaluate.build_application(args, "participant", self.root, None)
        self.assertEqual((status, calls), ("FAIL", ["run", "rm"]))
        self.assertIn("did not finish", detail["problem"])


class Stages(Scratch):
    def test_collectors_share_private_per_plan_salts_only_within_a_pair(self):
        (self.root / "grading").mkdir()
        private = self.root / "grading/pair-seed"
        args = SimpleNamespace(scratch=self.root, out=self.root)
        paced = SimpleNamespace(measure=object())

        def collect(pair):
            salts = {}
            if pair is not None:
                private.write_bytes(pair)

            def capture(measure, arm, *_):
                self.assertFalse(private.exists())
                self.assertIs(measure, paced.measure if arm.plan == "mixed" else evaluate.observe.measure)
                self.assertEqual(len(arm.salt), 16)
                salts[arm.plan, arm.seed] = arm.salt

            with patch.dict(sys.modules, paced_observe=paced), patch.object(evaluate, "native_arm", capture), \
                    patch.object(evaluate, "pacing_receipts", return_value=[]), \
                    patch.object(evaluate, "performance_floor", return_value={}):
                evaluate.collect_plans(args, self.root, {"client_cpus": [0, 1]}, self.root, [])
            self.assertEqual(len(set(salts.values())), len(PROFILE["coverage"]["case_ids"]))
            return salts

        first = collect(b"one pair")
        self.assertEqual(first, collect(b"one pair"))
        self.assertFalse(set(first.values()) & set(collect(b"another pair").values()))
        self.assertNotEqual(collect(None), collect(None))

    def test_a_stage_that_fails_is_recorded_and_the_document_is_written(self):
        def broken(args, recorder, checks, infra):
            recorder.finish("S11-BLD-001", "PASS", "built")
            raise RuntimeError("evaluator defect")

        argv = ["evaluate", "--out", str(self.root), "--scratch", str(self.root), "--build-image", "b", "--node-image", "n",
                "--uid", "1", "--gid", "1"]
        with patch.object(evaluate, "evaluate", broken), patch.object(sys, "argv", argv), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(evaluate.main(), 2)
        document = json.loads((self.root / "native.json").read_text())
        self.assertEqual([row["status"] for row in document["checks"] if row["id"] == "S11-BLD-001"], ["PASS"])
        self.assertEqual(document["infrastructure"], [{"stage": "evaluation", "problem": "RuntimeError: evaluator defect"}])

    def test_send_clock_concerns_only_the_paced_plan(self):
        row = {"placement_valid": True}
        self.assertIsNone(evaluate.pacing_problem([row]))
        self.assertIn("own CPU", evaluate.pacing_problem([{"placement_valid": False}]))
        self.assertIn("not observed", evaluate.pacing_problem([]))


if __name__ == "__main__":
    unittest.main()
