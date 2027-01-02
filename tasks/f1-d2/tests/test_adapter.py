"""Offline tests of what the adapter does with failing builds, deployments and checks. No containers."""
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from native_grader.context import InfraError
from native_grader.run import DeployFailed, Grader
import result

with patch.dict(os.environ, CB_F1_KIT=".", CB_F1_TRIAL=".",
                CB_F1_NETWORK="offline", CB_SINGLE_HOST_RUN="test"):
    import evaluate

PROFILE = json.loads((Path(__file__).with_name("profile.json")).read_text())
GATE = evaluate.READINESS_GATE


class ResultTest(unittest.TestCase):
    def grade(self, statuses, drop=(), profile=PROFILE):
        rows = [{"id": row["id"], "status": statuses.get(row["id"], "PASS")} for row in profile["checks"]
                if row["id"] not in drop]
        doc = result.result(profile, rows)
        self.assertEqual([row["id"] for row in doc["checks"]], [row["id"] for row in profile["checks"]])
        self.assertTrue(all(row["detail"] for row in doc["checks"]))
        return doc

    def test_status_follows_the_gates_only(self):
        gate, other = [row["id"] for row in PROFILE["checks"] if row["gate"]][:2]
        self.assertTrue(all(row["gate"] for row in PROFILE["checks"]))
        diagnostic = "F1-D2-EXAMPLE"
        with_diagnostic = dict(PROFILE, checks=[*PROFILE["checks"], dict(id=diagnostic, gate=False)])
        for statuses, drop, expected in (
            ({}, (), ("PASS", True, True, True)),
            ({diagnostic: "FAIL"}, (), ("PASS", True, True, True)),
            ({}, (diagnostic,), ("PASS", True, True, True)),
            ({gate: "FAIL"}, (), ("FAIL", True, True, False)),
            ({gate: "BLOCKED"}, (), ("FAIL", True, True, False)),
            ({gate: "VERIFIER_BUG"}, (), ("INCONCLUSIVE", False, False, None)),
            ({}, (gate,), ("INCONCLUSIVE", False, False, None)),
            ({gate: "FAIL"}, (other,), ("FAIL", False, True, False)),
        ):
            with self.subTest(statuses=statuses, drop=drop):
                doc = self.grade(statuses, drop, with_diagnostic if diagnostic in statuses or diagnostic in drop else PROFILE)
                self.assertEqual((doc["status"], doc["complete"], doc["score_valid"], doc["success"]), expected)

    def test_a_dead_evaluator_keeps_its_verdicts(self):
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / "native").mkdir()
            (out / "native/tests.json").write_text(json.dumps([{"id": PROFILE["checks"][0]["id"], "status": "PASS"}]))
            (out / "driver.log").write_text("")
            self.assertEqual(result.main(Path(__file__).with_name("profile.json"), out), 2)
            doc = json.loads((out / "result.json").read_text())
            self.assertEqual([row["status"] for row in doc["checks"][:2]], ["PASS", "INCONCLUSIVE"])
            self.assertEqual(doc["evidence"], ["native/tests.json"])


class Native(Grader):
    """The native runner over scripted deployments and checks instead of containers."""

    def __init__(self, root, deployments, checks):
        self.a = SimpleNamespace(quick=False, tests=None, suites=None, canary="record")
        self.sub, self.out, self.pkg, self.tools_bin = root / "submission", root / "native", root, root
        self.sub.mkdir()
        self.out.mkdir()
        self.logf = open(os.devnull, "w")
        self.family = "F1"
        self.hidden = {"hidden_canary": "canary x-unused", "variant": "p000", "params": {}, "calibration": {}}
        self.task, self.reqs, self.constants = {"id": "F1-D2", "depth": 2}, [], {}
        self.schema = self.cluster = self.inventory_path = self.endpoints = self.deadline = self.rss_reason = None
        self.abort, self.rss_limit, self.finished, self.shared = None, 1 << 50, threading.Event(), False
        self.grader_cpus = ",".join(map(str, os.sched_getaffinity(0)))
        self.deployments, self.checks, self.deploys, self.deployment_prefix = iter(deployments), checks, 0, "unit"
        self.tests = [{"id": f"T{i}", "suite": "leaf", "reqs": [], "layer": 1, "gate": True, "method": "binary",
                       "reset": reset, "seeds": 1, "timeout_s": 1, "entry": entry}
                      for i, (entry, reset) in enumerate(checks)]

    def host_requirements(self):
        pass

    def build(self):
        return True

    def deploy(self, config, stability_s):
        self.deploys += 1
        self.cluster = SimpleNamespace(stop=lambda: None, discard_data=lambda: None)
        self.endpoints = {"services": {}}
        outcome = next(self.deployments, None)
        if outcome:
            raise outcome
        return self.endpoints

    def load_entry(self, entry):
        def check(ctx):
            if entry == "bug":
                raise KeyError("malformed data")
            if entry == "abort":
                self.abort = "the grader's RSS"
            ctx.check(entry != "bad", "a violation")
        return check


class Scripted(evaluate.SingleHostGrader, Native):
    host_requirements = Native.host_requirements
    build = Native.build


class RunTest(unittest.TestCase):
    def run_checks(self, deployments, checks, cls=Scripted):
        with TemporaryDirectory() as tmp:
            (Path(tmp) / "trial").mkdir()
            grader = cls(Path(tmp) / "trial", deployments, checks)
            grader.run()
            rows = json.loads((grader.out / "tests.json").read_text())
            grader.logf.close()
            return [row["status"] for row in rows], grader

    def test_first_deployment_failure_costs_the_readiness_gate_only(self):
        checks = [("good", "none"), (GATE, "redeploy"), ("bad", "none"), ("good", "none")]
        for problem in (DeployFailed("not ready"), ValueError("port out of range")):
            statuses, grader = self.run_checks([problem], checks)
            self.assertEqual(statuses, ["PASS", "FAIL", "FAIL", "PASS"])
            self.assertEqual(grader.deploys, 3)    # the first one, one shared, one after the failed check

    def test_node_start_is_retried_with_the_full_gate(self):
        checks = [(GATE, "none"), ("good", "none")]
        self.assertEqual(self.run_checks([InfraError("docker")], checks)[0], ["PASS", "PASS"])
        self.assertEqual(self.run_checks([InfraError("docker")] * 3, checks)[0], ["INCONCLUSIVE", "PASS"])

    def test_undeployable_submission_ends_and_fails(self):
        checks = [("good", "none")] * 3 + [("good", "redeploy")] * 3
        statuses, grader = self.run_checks([DeployFailed("exit 1")] * 100, checks)
        self.assertEqual(statuses, ["FAIL"] * 6)
        self.assertEqual(grader.deploys, 7)

    def test_deployment_failures_after_a_success_do_not_spread(self):
        checks = [("good", "redeploy")] * 6
        statuses, _ = self.run_checks([None] + [DeployFailed("small capacity")] * 4, checks)
        self.assertEqual(statuses, ["FAIL"] * 4 + ["PASS"] * 2)

    def test_one_broken_check_does_not_stop_the_others(self):
        statuses, _ = self.run_checks([], [("good", "none"), ("bug", "none"), ("abort", "none"), ("good", "none")])
        self.assertEqual(statuses, ["PASS", "VERIFIER_BUG", "PASS", "PASS"])

    def test_cleanup_and_canary_failures_are_only_logged(self):
        with patch.object(Grader, "teardown", side_effect=RuntimeError("volume still mounted")), \
                patch.object(Grader, "_canary", side_effect=ValueError("ping")):
            statuses, grader = self.run_checks([], [("good", "none")])
            self.assertEqual(statuses, ["PASS"])
            grader.logf = open(os.devnull, "w")
            self.assertIsNone(grader._canary())
            grader.logf.close()


class BuildTest(unittest.TestCase):
    def build(self, wait, starts=(None,), submission=True):
        calls, starts = [], iter(starts)

        def docker(*args, **kwargs):
            calls.append(args[0])
            outcome = next(starts) if args[0] == "run" else wait if args[0] == "wait" else b""
            if isinstance(outcome, Exception):
                raise outcome
            return SimpleNamespace(stdout=outcome or b"id\n")

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            grader = Scripted.__new__(Scripted)
            grader.sub, grader.out, grader.app, grader.deployment_prefix = root / "s", root, root / "app", "unit"
            if submission:
                grader.sub.mkdir()
            with patch.object(evaluate, "docker", docker), patch.object(evaluate, "ROOT", root), \
                    patch.object(evaluate.subprocess, "run"), patch.object(evaluate.os, "chown"):
                built = evaluate.SingleHostGrader.build(grader)
            return built, calls, (root / "build.log").read_text()

    def test_entry_point_interpreter(self):
        # Run the builder's actual command in a temporary app, then the native deployer.
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            grader = Scripted.__new__(Scripted)
            grader.app = grader.out = root
            grader.backend = "namespace"
            script = root / "deploy.sh"
            for source, mode in (("#!/usr/bin/env python3\nimport sys\nprint(*sys.argv[1:])", 0o755),
                                 ("#!/usr/bin/env bash\necho \"$@\"", 0o755),
                                 ("echo \"$@\"", 0o644)):
                with self.subTest(source=source), patch.object(evaluate, "container") as launch:
                    script.write_text(source + "\n")
                    script.chmod(mode)
                    grader._start_builder("unit")
                    args = launch.call_args.args
                    built = subprocess.run(args[args.index(evaluate.BUILD) + 1:], cwd=root, env=dict(os.environ, HOME=tmp),
                                           capture_output=True)
                    self.assertEqual((built.returncode, built.stdout), (0, b"build\n"), built.stderr)
                    for sub in ("up", "status", "down"):
                        run = grader.deployer([sub, "--inventory", "file name"], 10)
                        self.assertEqual((run.returncode, run.stdout), (0, f"{sub} --inventory file name\n".encode()),
                                         run.stderr)

    def test_exit_code_and_time_limit(self):
        self.assertEqual(self.build(b"0\n")[:2], (True, ["run", "wait", "rm"]))
        self.assertFalse(self.build(b"1\n")[0])
        self.assertEqual(self.build(subprocess.TimeoutExpired("docker", 900))[:2], (False, ["run", "wait", "kill", "rm"]))

    def test_uncopyable_submission_is_a_failed_build(self):
        built, calls, output = self.build(b"0\n", submission=False)
        self.assertEqual((built, calls), (False, []))
        self.assertIn("cannot copy the submission", output)

    def test_builder_start_is_retried_once(self):
        error = subprocess.CalledProcessError(125, "docker")
        self.assertTrue(self.build(b"0\n", starts=(error, None))[0])
        with self.assertRaises(InfraError):
            self.build(b"0\n", starts=(error, error))


if __name__ == "__main__":
    unittest.main()
