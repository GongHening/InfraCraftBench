"""What a grading run records when the submission, a check or the grader itself goes wrong."""
import http.client
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import cluster
import evaluate
from native_grader import grade
from infracraftbench.runner.single_host import _verify_native


class ReportTests(unittest.TestCase):
    def report(self, statuses, drop_note=()):
        """Status and row statuses for the given native records; checks without an entry left no record."""
        records = [{"id": row["id"], "status": statuses[row["id"]], "messages": ["seen"],
                    "notes": [] if row["id"] in drop_note else
                    [{"case_identity": case} for case in evaluate.PROFILE["coverage"]["case_ids"]
                     if case.startswith(row["id"] + ":")]}
                   for row in evaluate.PROFILE["checks"] if row["id"] in statuses]
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / "native").mkdir()
            (out / "resolved-profile.json").write_text("{}")
            if records:
                (out / "native/tests.json").write_text(json.dumps(records))
            code = evaluate.report(out)
            result = json.loads((out / "result.json").read_text())
            _verify_native(result, evaluate.PROFILE, code)      # raises on a result the supervisor rejects
            self.assertTrue(result["evidence"])
        return code, {row["id"]: row["status"] for row in result["checks"]}

    def test_every_outcome_is_a_valid_result(self):
        passed = {row["id"]: "PASS" for row in evaluate.PROFILE["checks"]}
        self.assertEqual(self.report(passed)[0], 0)
        code, rows = self.report({**passed, "F2-D4-FLT-003": "FAIL", "F2-D4-FLT-004": "VERIFIER_BUG"})
        self.assertEqual((code, rows["F2-D4-FLT-003"], rows["F2-D4-FLT-004"], rows["F2-D4-SLO-001"]),
                         (1, "FAIL", "INCONCLUSIVE", "PASS"))
        code, rows = self.report({**passed, "F2-D4-FLT-004": "ERROR_INFRA"})
        self.assertEqual((code, list(rows.values()).count("PASS")), (2, len(passed) - 1))
        code, rows = self.report({})
        self.assertEqual((code, set(rows.values())), (2, {"INCONCLUSIVE"}))

    def test_diagnostic_check_does_not_touch_the_outcome(self):
        passed = {row["id"]: "PASS" for row in evaluate.PROFILE["checks"]}
        for status in ("FAIL", "ERROR_INFRA"):
            self.assertEqual(self.report({**passed, "F2-D4-LEAF-008": status})[0], 0)

    def test_pass_needs_the_record_of_its_case(self):
        passed = {row["id"]: "PASS" for row in evaluate.PROFILE["checks"]}
        code, rows = self.report(passed, drop_note=("F2-D4-LEAF-001",))
        self.assertEqual((code, rows["F2-D4-LEAF-001"], rows["F2-D4-LEAF-002"]), (2, "INCONCLUSIVE", "PASS"))


class HostTests(unittest.TestCase):
    def test_unfit_host_ends_before_the_submission(self):
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(sys, "argv", ["evaluate.py", "--out", tmp + "/out", "--work", tmp, "--submission", tmp]), \
                patch.object(evaluate, "Grader") as grader, patch("sys.stderr", io.StringIO()) as stderr, \
                patch("os.sched_getaffinity", return_value={0, 1}):
            self.assertEqual(evaluate.main(), 3)
            self.assertFalse((Path(tmp) / "out/result.json").exists())
        grader.assert_not_called()
        self.assertIn("14 available logical CPUs", stderr.getvalue().splitlines()[-1])


class RunTests(unittest.TestCase):
    """Grader.run with the build, the deployments and the checks replaced."""
    def run_checks(self, outcomes, *, build=True, fatal=False, deployed=True, elapsed=0):
        with tempfile.TemporaryDirectory() as tmp:
            grader = object.__new__(grade.Grader)
            grader.a = SimpleNamespace(quick=False, tests=None, suites=None)
            grader.out = grader.sub = grader.pkg = Path(tmp)
            grader.tests = [{"id": f"c{index}", "suite": "leaf", "reqs": [], "layer": 1, "gate": True,
                             "method": "binary", "timeout_s": 60} for index in range(len(outcomes))]
            grader.reqs, grader.task = [], {"id": "F2-D4", "depth": 4}
            grader.hidden = {"variant": "p000", "hidden_canary": "x y"}
            grader.topology, grader.family = {"devices": []}, "F2"
            grader.grader_cpus = ",".join(map(str, os.sched_getaffinity(0)))
            grader.deployment_prefix, grader.runtime_manifest, grader.sources = "run", {}, {}
            grader.logf, grader.cluster, grader.abort, grader.rss_reason = io.StringIO(), None, None, None
            grader.finished, grader._watchdog = Mock(), Mock()
            grader.build = Mock(side_effect=[build])
            grader.teardown = Mock()

            def run_test(test):
                outcome = outcomes[int(test["id"][1:])]
                if isinstance(outcome, BaseException):
                    raise outcome
                self.assertIsNone(grader.abort)
                grader.deployed = grader.deployed or deployed
                if outcome == "ERROR_INFRA":
                    grader.abort = "cleanup did not end"
                return {**test, "status": outcome, "weight": 1, "seconds": 1, "messages": [], "notes": []}

            grader.run_test = Mock(side_effect=run_test)
            clock = iter([0, *([elapsed] * 100)])
            with patch.object(grade.static, "scan", return_value={
                    "fatal": fatal, "violations": ["symlink"] * fatal, "flags": []}), \
                    patch.object(grade.time, "monotonic", lambda: next(clock)), \
                    patch.object(grade, "log"), patch.object(grade.signal, "signal"), \
                    patch.object(grade.os, "sched_setaffinity"):
                grader.run()
            records = json.loads((Path(tmp) / "tests.json").read_text())
            self.assertTrue(all(row.get("messages") is not None for row in records))
            return [row["status"] for row in records], grader.run_test.call_count

    def test_a_check_that_goes_wrong_leaves_the_others(self):
        outcomes = ["PASS", "ERROR_INFRA", "VERIFIER_BUG", "FAIL", "PASS"]
        self.assertEqual(self.run_checks(outcomes), (outcomes, 5))

    def test_violation_and_failed_build_fail_every_check(self):
        for reason in ({"fatal": True}, {"build": False}, {"build": subprocess.TimeoutExpired("docker", 60)}):
            statuses, calls = self.run_checks(["PASS"] * 4, **reason)
            self.assertEqual((statuses, calls),
                             (["INCONCLUSIVE" if isinstance(reason.get("build"), Exception) else "FAIL"] * 4, 0))

    def test_cluster_that_never_starts_ends_after_three_deployments(self):
        self.assertEqual(self.run_checks(["FAIL"] * 9, deployed=False), (["FAIL"] * 9, 3))

    def test_time_of_the_run_and_interruption_keep_what_was_recorded(self):
        self.assertEqual(self.run_checks(["PASS"] * 3, elapsed=grade.GRADE_TIMEOUT_S - 1801), (["FAIL"] * 3, 0))
        self.assertEqual(self.run_checks(["PASS", SystemExit(143), "PASS"]),
                         (["PASS", "INCONCLUSIVE", "INCONCLUSIVE"], 2))

    def test_a_ready_status_waits_for_the_model_and_is_kept(self):
        now, loads_at = 0, 5

        def sleep(seconds):
            nonlocal now
            now += seconds

        def rpc(method):
            return {"item": [{"release": "sim-7b-v1", "state": "LOADED_LOADED"}] if now >= loads_at else []}

        grader = object.__new__(grade.Grader)
        grader.backend, grader.endpoints = "containers", None
        grader.hidden = {"params": {"model": {"id": "sim-7b-v1"}}}
        grader.cluster = Mock(devices=[SimpleNamespace(rpc=rpc)] * 3, premature_readiness=None)
        grader.cluster.deployer.return_value = SimpleNamespace(returncode=0)
        with patch.object(grade, "time", SimpleNamespace(monotonic=lambda: now, sleep=sleep)):
            for command in ("up", "status"):
                grader.deployer([command], 10)
            self.assertIn("0 of 3", grader.cluster.premature_readiness)
            self.assertTrue(5 <= now < 6)
            loads_at = float("inf")
            grader.deployer(["status"], 10)
            self.assertTrue(600 < now < 602)
            grader.endpoints = {}               # a later status belongs to the check that asked for it
            grader.deployer(["status"], 10)
            self.assertTrue(now < 602)

    def test_failed_cleanup_is_logged_and_forced(self):
        grader = object.__new__(grade.Grader)
        grader.logf, grader.inventory_path = io.StringIO(), None
        grader.cluster = broken = Mock()
        broken.stop.side_effect = RuntimeError("docker network rm: exit 1")
        with patch.object(grade, "log"):
            grader.teardown()
        broken.discard.assert_called_once_with()
        self.assertIsNone(grader.cluster)


class ClusterTests(unittest.TestCase):
    def test_memory_sampling_outlives_a_redeployment_and_a_cut_answer(self):
        node = SimpleNamespace(name="n1")
        answers = iter([http.client.IncompleteRead(b""), {"total_rss_bytes": 5}])

        def agent(*unused, **options):
            answer = next(answers, {"total_rss_bytes": 7})
            if isinstance(answer, Exception):
                raise answer
            return answer

        live = SimpleNamespace(nodes=[node], agent=agent)
        with tempfile.TemporaryDirectory() as tmp:
            notes = {}
            ctx = SimpleNamespace(cal={"node_rss_budget_bytes": 10}, out=Path(tmp), cluster=live,
                                  note=notes.__setitem__, check=self.assertTrue)
            with patch.object(cluster.threading.Event, "wait", lambda *unused, **options: None), \
                    cluster.sample_rss(ctx):
                ctx.cluster = None
                cluster.time.sleep(.05)
                ctx.cluster = live
                cluster.time.sleep(.05)
                ctx.cluster = None
        self.assertEqual(notes["rss_peak_bytes"], {"n1": 7})

    def test_unobserved_node_is_not_reported_as_zero_rss(self):
        def agent(node, *args, **kwargs):
            if node.name == "n2":
                raise OSError("procstat unavailable")
            return {"total_rss_bytes": 0}

        nodes = [SimpleNamespace(name=name) for name in ("n1", "n2")]
        with tempfile.TemporaryDirectory() as tmp:
            notes = {}
            ctx = SimpleNamespace(cal={"node_rss_budget_bytes": 10}, out=Path(tmp),
                                  cluster=SimpleNamespace(nodes=nodes, agent=agent),
                                  note=notes.__setitem__, check=self.assertTrue)
            with self.assertRaisesRegex(cluster.InfraError, "n2"), cluster.sample_rss(ctx):
                pass
        self.assertEqual(notes["rss_peak_bytes"], {"n1": 0, "n2": None})

    def test_second_up_that_fails_is_a_failure_of_the_submission(self):
        node = SimpleNamespace(name="n1", container="c", down=True)
        target = object.__new__(cluster.Cluster)
        target.node, target.launch, target.await_agent = Mock(return_value=node), Mock(), Mock()
        target.commands, target.root = {"n1": []}, Path("/nowhere")
        with patch.object(cluster, "docker"):
            for outcome in (subprocess.TimeoutExpired("up", 30), [SimpleNamespace(returncode=1, stderr=b"no")]):
                target.inert, target.started = {"n1": "i"}, {"i"}
                target.deploy_exec = Mock(side_effect=outcome)
                with self.assertRaises(cluster.TestFailure):
                    target.node_up("n1")


if __name__ == "__main__":
    unittest.main()
