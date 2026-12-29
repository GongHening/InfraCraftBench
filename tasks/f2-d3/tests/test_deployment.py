"""Exercise the staged readiness loop and the way to a result without Docker or a live simulator."""
import argparse
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import yaml

from cbtools.grader import run
from cbtools.grader.context import InfraError, TestFailure

with patch.dict(os.environ, CB_F2_TRIAL=".", CB_F2_KIT=".", CB_SINGLE_HOST_RUN="test", CB_F2_NETWORK="test"):
    import evaluate


HERE = Path(__file__).resolve().parent
LOADED = [{"release": "sim-7b-v1", "state": "LOADED_LOADED"}]


def staged(directory, name):
    """A module of the shared grading library with this task's changes, which tests/run applies to its own copy."""
    path = directory / Path(name).name
    shutil.copyfile(Path(run.__file__).parent / name, path)
    marker = f"diff --git a/shared/cbtools/grader/{name} "
    hunk = (HERE / "native.patch").read_text().split(marker, 1)[1].split("diff --git", 1)[0]
    subprocess.run(["patch", "--fuzz=0", "-s", str(path)], input=marker + hunk, text=True, check=True)
    spec = importlib.util.spec_from_file_location("patched_" + path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module     # dataclasses look their module up
    spec.loader.exec_module(module)
    return module


class DeploymentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.runner = staged(Path(temp.name), "run.py")

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "native").mkdir()
        self.enter_patch(patch.object(evaluate, "ROOT", self.root))
        self.now = 0
        clock = SimpleNamespace(monotonic=lambda: self.now, time=lambda: self.now, sleep=self.sleep)
        self.enter_patch(patch.object(self.runner, "time", clock))
        self.enter_patch(patch.object(evaluate, "time", clock))
        self.http_status = self.enter_patch(patch.object(self.runner, "http_status", return_value=200))
        self.loads_at = 0
        device = Mock()
        device.rpc.side_effect = lambda method: {"ListLoaded": {"item": LOADED if self.now >= self.loads_at else []}}[method]
        node = SimpleNamespace(name="n1", address="10.0.0.1")
        cluster = Mock(nodes=[node], devices=[device], deploy_dir=self.root, premature_readiness=None)
        cluster.inventory.return_value = {"nodes": [vars(node)]}
        cluster.events.return_value = []
        self.grader = object.__new__(evaluate.SingleHostGrader)
        self.grader.teardown = self.grader.provision = Mock()
        self.grader.cluster = cluster
        self.grader.backend = "containers"
        self.grader.task = {"id": evaluate.PROFILE["task"]}
        self.grader.family = "F2"
        self.grader.topology = {}
        self.grader.hidden = {"variant": "p000", "params": {"model": {"id": "sim-7b-v1"}}}
        self.grader.pkg = self.root
        interfaces = self.root / "task" / "interfaces"
        interfaces.mkdir(parents=True)
        for schema in ("endpoints.schema.json", "status-output.schema.json"):
            shutil.copyfile(HERE.parent / "environment" / "task" / "interfaces" / schema, interfaces / schema)
        (interfaces / "inventory.schema.json").write_text("{}")
        self.reply = (0, b'{"ready":true}\n')
        self.grader.endpoints = None
        cluster.deployer = self.deploy_command
        self.ledger = [dict(check, status="PASS") for check in evaluate.PROFILE["checks"]]

    def enter_patch(self, context):
        self.addCleanup(context.stop)
        return context.start()

    def sleep(self, seconds):
        self.now += seconds

    def deploy_command(self, command, timeout):
        if command[0] == "up":
            services = dict.fromkeys(("admin", "llm", "metrics"), ["10.0.0.1:8080"])
            (self.root / "endpoints.json").write_text(json.dumps({"services": services}))
            return subprocess.CompletedProcess(command, 0, b"", b"")
        self.assertEqual(command[0], "status")
        return subprocess.CompletedProcess(command, *self.reply, stderr=b"")

    def deploy(self):
        return self.runner.Grader.deploy(self.grader, {}, stability_s=30)

    def test_healthy_deployment(self):
        self.deploy()
        self.assertIsNone(self.grader.cluster.premature_readiness)
        self.assertEqual(self.now, 30)

    def test_a_deployment_that_never_becomes_ready(self):
        self.reply = (1, b'{"ready":false,"detail":"still loading"}\n')
        with self.assertRaisesRegex(self.runner.DeployFailed, "never reported ready"):
            self.deploy()
        self.reply = (0, b'{"ready":true}\n')
        self.http_status.return_value = 503
        with self.assertRaisesRegex(self.runner.DeployFailed, "stability window"):
            self.deploy()

    def test_premature_readiness_waits_for_the_load_and_is_kept(self):
        self.loads_at = 5
        self.deploy()
        self.assertIn("0 of 1", self.grader.cluster.premature_readiness)
        self.assertGreaterEqual(self.now, 35)

    def test_a_model_that_is_never_loaded(self):
        self.loads_at = float("inf")
        with self.assertRaisesRegex(self.runner.DeployFailed, "before the required"):
            self.deploy()
        self.assertGreater(self.now, evaluate.LIMITS["up"])

    def test_slo_evidence_requires_both_metrics_and_hard_pass_on_each_trace(self):
        cases = [check for check in self.ledger if check["id"].startswith("F2-D3-SLO-")]
        self.assertEqual(len(cases), 3)
        for i, row in enumerate(cases, start=1):
            values = {f"slo_{i:03d}_{field}_max": float(i) for field in ("ttft", "tpot")}
            row["notes"] = [{"performance_metrics": values, "performance_workload": str(i) * 64}]
        result = evaluate.adapter_result(self.ledger)
        self.assertEqual(set(result["performance_metrics"]), set(evaluate.POLICY))
        self.assertEqual(len(result["performance_workloads"]), 3)
        cases[0]["status"] = "FAIL"
        del cases[1]["notes"][0]["performance_metrics"]["slo_002_tpot_max"]
        result = evaluate.adapter_result(self.ledger)
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["performance_metrics"], {"slo_003_ttft_max": 3., "slo_003_tpot_max": 3.})
        self.assertEqual(result["performance_workloads"], {"F2-D3-SLO-003": "3" * 64})
        cases[2]["notes"] *= 2
        self.assertEqual(evaluate.adapter_result(self.ledger)["performance_metrics"], {})

    def test_overload_median_is_still_hard_and_deploy_receives_planned_seed(self):
        task = next(t for t in yaml.safe_load((HERE / "package/tests/tests.yaml").read_text())
                    if t["id"] == "F2-D3-OPS-003")
        grader = self.grader
        grader.hidden = json.loads((HERE / "package/tests/params.json").read_text())
        grader.a = argparse.Namespace(quick=False, all_seeds=True)
        grader.schema, grader.constants, grader.tools_bin, grader.grader_cpus = {}, {}, None, "0"
        grader.out, grader.logf = self.root / "native", io.StringIO()
        grader.case_seeds = lambda test: self.runner.Grader.case_seeds(grader, test)
        planned = [f"{task['id']}:{seed}" for _, seed in grader.case_seeds(task)]
        self.assertEqual(len(planned), 1)  # native profile, median of a single run
        for rate, status in ((2, "PASS"), (1.99, "FAIL")):
            cases = []
            def check(ctx):
                ctx.notes["overload_goodput"] = {"requests_per_s": rate}
            grader.deploy = lambda *a, **k: cases.append(os.environ.get("ICB_PAIR_CASE"))
            grader.load_entry = lambda entry: check
            with patch("cbtools.grader.f2.context.InferenceContext", side_effect=lambda **kw: SimpleNamespace(notes={})), \
                    patch.dict(os.environ, ICB_PAIR_SEED="e" * 64, ICB_PAIR_CASE="F2-D3-SETUP:0"):
                record = self.runner.Grader.run_test(grader, task)
            self.assertEqual(cases, planned)
            self.assertEqual(record["status"], status, record["messages"])

    def test_each_check_keeps_its_own_outcome(self):
        ledger = [dict(row, status="PASS") for row in self.ledger]
        diagnostic = next(row for row in ledger if not row["gate"])
        diagnostic["status"] = "VERIFIER_BUG"
        self.assertEqual(evaluate.adapter_result(ledger)["status"], "PASS")
        ledger[0]["status"] = "ERROR_INFRA"
        result = evaluate.adapter_result(ledger)
        self.assertEqual((result["status"], result["score_valid"], result["success"]), ("INCONCLUSIVE", False, None))
        self.assertEqual([c["status"] for c in result["checks"]].count("PASS"), len(ledger) - 2)
        ledger[1]["status"] = "FAIL"
        result = evaluate.adapter_result(ledger[:3])
        self.assertEqual((result["status"], result["success"]), ("FAIL", False))
        self.assertEqual([c["status"] for c in result["checks"][:4]], ["INCONCLUSIVE", "FAIL", "PASS", "INCONCLUSIVE"])
        self.assertTrue(all(c["detail"] for c in result["checks"]))


class ResultTests(unittest.TestCase):
    """From any point after the submission was first touched there is a result with every check."""
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for name in ("native", "submission"):
            (self.root / name).mkdir()
        for context in (patch.object(evaluate, "ROOT", self.root), patch.object(evaluate, "log"),
                        patch.dict(os.environ, CB_GRADE_TIMEOUT_S="43200"),
                        patch.object(evaluate.os, "sched_setaffinity"), patch.object(evaluate.signal, "signal")):
            context.start()
            self.addCleanup(context.stop)
        self.grader = grader = object.__new__(evaluate.SingleHostGrader)
        grader.a = argparse.Namespace(tests=None, suites=None, quick=False)
        grader.tests = yaml.safe_load((HERE / "package/tests/tests.yaml").read_text())
        grader.hidden = json.loads((HERE / "package/tests/params.json").read_text())
        grader.reqs, grader.family, grader.task = [], "F2", {"id": "F2-D3", "depth": 3}
        grader.pkg = grader.sub = self.root / "submission"
        grader.out, grader.app = self.root / "native", self.root / "native/app"
        grader.grader_cpus, grader.deployment_prefix = "0-1", "test"
        grader.logf, grader.cluster, grader.inventory_path = io.StringIO(), None, None
        grader.finished, grader._watchdog = Mock(), lambda: None
        grader.deadline = grader.abort = grader.rss_reason = None
        grader.build = lambda: True
        grader.deploy = self.deploy
        grader.run_test = self.run_test
        self.ran = []

    def deploy(self, config, stability_s):
        self.grader.deployed = True

    def run_test(self, test, status="PASS"):
        self.ran.append(test["id"])
        return {**self.grader._unrun(test, status, ""), "seconds": 1}

    def report(self):
        self.grader.run()
        return evaluate.report()

    def grade(self):
        code = self.report()
        result = json.loads((self.root / "result.json").read_text())
        self.assertEqual([c["id"] for c in result["checks"]], [c["id"] for c in evaluate.PROFILE["checks"]])
        self.assertTrue(all(c["detail"] for c in result["checks"]))
        self.assertEqual(code, {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]])
        self.assertTrue(any((self.root / name).stat().st_size for name in result["evidence"]))
        return code, {c["id"]: c["status"] for c in result["checks"]}

    def test_all_checks_pass(self):
        self.assertEqual(self.grade()[0], 0)
        self.assertEqual(len(self.ran), 50)

    def test_failed_build_and_forbidden_tree_fail_every_check(self):
        self.grader.build = lambda: False
        code, statuses = self.grade()
        self.assertEqual((code, set(statuses.values())), (1, {"FAIL"}))
        self.grader.build = lambda: self.fail("a forbidden tree is not built")
        (self.root / "submission/link").symlink_to("/etc/passwd")
        code, statuses = self.grade()
        self.assertEqual((code, set(statuses.values()), self.ran), (1, {"FAIL"}, []))

    def test_an_interruption_keeps_the_recorded_checks(self):
        def run_test(test):
            if len(self.ran) == 2:
                raise SystemExit(143)
            return self.run_test(test)
        self.grader.run_test = run_test
        code, statuses = self.grade()
        self.assertEqual(code, 2)
        self.assertEqual([statuses[name] for name in self.ran], ["PASS", "PASS"])
        self.assertEqual(sorted(statuses.values()), ["INCONCLUSIVE"] * 48 + ["PASS"] * 2)

    def test_one_failed_deployment_costs_only_its_check(self):
        def fail(*args, **kwargs):
            raise run.DeployFailed("/readyz returned 503 during the stability window")
        def run_test(test):
            self.grader.deployed = len(self.ran) > 0
            return self.run_test(test, "PASS" if self.ran else "FAIL")
        self.grader.deploy, self.grader.run_test = fail, run_test
        code, statuses = self.grade()
        self.assertEqual((code, list(statuses.values()).count("FAIL")), (1, 1))

    def test_deployments_that_never_become_ready_stop_after_three_checks(self):
        def fail(*args, **kwargs):
            raise run.DeployFailed("deploy.sh up exited 1")
        self.grader.deploy = fail
        self.grader.run_test = lambda test: self.run_test(test, "FAIL")
        code, statuses = self.grade()
        self.assertEqual((code, len(self.ran), set(statuses.values())), (1, 3, {"FAIL"}))

    def test_a_failed_first_deployment_is_judged_by_the_deployment_contract(self):
        def fail(*args, **kwargs):
            raise run.DeployFailed("deploy.sh status never reported ready")
        self.grader.deploy = fail
        def run_test(test):
            self.grader.deployed = True
            self.assertIn("never reported ready", self.grader.first_deploy_error)
            return self.run_test(test)
        self.grader.run_test = run_test
        self.assertEqual((self.grade()[0], len(self.ran)), (0, 50))

    def test_an_overrun_ends_with_its_check(self):
        def run_test(test):
            self.assertIsNone(self.grader.abort)
            self.grader.abort = self.grader.rss_reason = "ran past its limit"
            return self.run_test(test, "PASS" if self.ran else "ERROR_INFRA")
        self.grader.run_test = run_test
        code, statuses = self.grade()
        self.assertEqual((code, list(statuses.values()).count("PASS")), (2, 49))

    def test_the_grading_time_ends_with_a_result(self):
        with patch.dict(os.environ, CB_GRADE_TIMEOUT_S="60"):
            code, statuses = self.grade()
        self.assertEqual((code, self.ran, set(statuses.values())), (1, [], {"FAIL"}))

    def test_a_cleanup_that_fails_is_not_charged(self):
        cluster = self.grader.cluster = Mock()
        cluster.stop.side_effect = subprocess.TimeoutExpired("docker", 60)
        self.grader.teardown()
        cluster.discard.assert_called_once()
        self.assertIsNone(self.grader.cluster)

    def test_a_killed_grading_process_leaves_a_result(self):
        self.assertEqual(evaluate.report(), 2)
        rows = [self.run_test(test, "FAIL") for test in self.grader.tests[:2]]
        (self.root / "native/tests.json").write_text(json.dumps(rows))
        self.assertEqual(evaluate.report(), 1)

    def test_engine_and_agent_errors_are_not_failures_of_the_submission(self):
        del self.grader.deploy
        for error in (subprocess.TimeoutExpired("docker", 60), ConnectionResetError(), evaluate.AgentError("503")):
            with patch.object(run.Grader, "deploy", side_effect=error), self.assertRaises(InfraError):
                self.grader.deploy({}, stability_s=3)
        with patch.object(run.Grader, "_deploy_cli", side_effect=subprocess.TimeoutExpired("docker", 10)):
            with self.assertRaisesRegex(TestFailure, "deploy.sh down"):
                self.grader._deploy_cli(["down"])

    def test_build_container(self):
        del self.grader.build
        done = lambda out: subprocess.CompletedProcess([], 0, out, b"")
        for wait, passed in ((done(b"0\n"), True), (done(b"1\n"), False),
                             (subprocess.TimeoutExpired("docker", 900), False)):
            shutil.rmtree(self.grader.app, ignore_errors=True)
            docker = Mock(side_effect=lambda *args, **kwargs: self.reply(args, wait, done))
            start = Mock(side_effect=[subprocess.CalledProcessError(125, "docker"), None])
            with patch.multiple(evaluate, docker=docker, container=start), patch.object(evaluate.os, "chown"), \
                    patch.object(evaluate.subprocess, "run"):
                self.assertEqual(self.grader.build(), passed)
            self.assertEqual(start.call_count, 2)

    @staticmethod
    def reply(args, wait, done):
        if args[0] == "wait":
            if isinstance(wait, Exception):
                raise wait
            return wait
        return done(b"")

    def test_the_last_step_of_the_adapter_agrees_with_its_exit_status(self):
        program = (HERE / "run").read_text().rsplit("<<'PYTHON'\n", 1)[1].split("\nPYTHON\n")[0]
        def finish(clean):
            code = subprocess.run([sys.executable, "-B", "-", HERE / "profile.json", self.root / "result.json", clean],
                                  input=program, text=True).returncode
            return code, json.loads((self.root / "result.json").read_text())
        code, result = finish("true")
        self.assertEqual((code, result["status"], len(result["checks"])), (2, "INCONCLUSIVE", 50))
        self.assertTrue(all(c["detail"] for c in result["checks"]))
        self.grade()
        code, result = finish("false")
        self.assertEqual((code, result["status"], result["cleanup_verified"]), (0, "PASS", False))
