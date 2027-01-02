"""Offline regression tests. Run with infrastructure/ on PYTHONPATH."""
from contextlib import suppress
import hashlib
import io
import json
import os
from pathlib import Path
import queue
import random
import socket
import threading
from threading import Barrier, Event
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch
from urllib.error import HTTPError

import yaml

from cbtools import kvp
from native_grader import results, run
from native_grader.context import Inconclusive, InfraError, TestContext, TestFailure
from cbtools.runtime.namespace import AgentError, LocalCluster, SignalTargetGone

HERE = Path(__file__).resolve().parent
with patch.object(sys, "path", [str(HERE), str(HERE / "package/tests/suites"), *sys.path]), \
        patch.dict(os.environ, CB_F1_D4_NETWORK="offline", CB_SINGLE_HOST_RUN="test",
                   CB_F1_D4_RECEIPT=os.devnull):
    import _d4_helpers
    import _d4_idload_load
    import _d4_named_load
    import b2_faults
    import b_operations
    import d4_ops
    import _d4_record
    import _space_error
    import b_faults
    import contract
    import crash
    import d4_slo
    import d4_transitions
    import native
    import normalize
    from _d4_idload_load import IdloadLoad

SCHEMA = kvp.Schema.load(HERE / "package/tests/kvp.json")


class CrashTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.node = SimpleNamespace(name="n2", tmp_dir=Path(tmp.name), fault_volume=True,
                                    agent_url="http://localhost", grader_token="dummy")
        self.cluster = Mock(nodes=[self.node])
        self.ctx = TestContext.__new__(TestContext)
        self.ctx._get_cluster = lambda: self.cluster
        self.ctx.seed = 1337
        self.service = dict(name="kv", state="running", pid=123, started_at_ms=1)

    def test_only_signal_esrch_is_recoverable(self):
        cluster = LocalCluster.__new__(LocalCluster)
        for status, body, expected in [(409, b"no such process\n", SignalTargetGone),
                                       (409, b"operation not permitted\n", AgentError),
                                       (404, b"no such process\n", AgentError)]:
            error = HTTPError("", status, "", {}, io.BytesIO(body))
            with patch("urllib.request.urlopen", side_effect=error), self.assertRaises(AgentError) as caught:
                cluster.signal("kv", "KILL", node=self.node, group=True)
            self.assertIs(type(caught.exception), expected)

    def test_exit_between_snapshot_and_kill_still_crashes_volume_twice(self):
        self.cluster.signal.side_effect = SignalTargetGone()
        ended = dict(self.service, state="failed", exit_code=4)
        self.cluster.agent.side_effect = [[self.service], [self.service], [ended], [ended]]
        self.cluster.fs.side_effect = [{"dropped_bytes": 17}, {"dropped_bytes": 9}]
        result = self.ctx.power_loss()
        self.cluster.signal.assert_called_once_with("kv", "KILL", node=self.node, group=True)
        self.assertEqual(result["n2"]["dropped_bytes"], 17)
        self.assertEqual(result["late_dropped_bytes"], 9)

    def test_abandon_held_write_after_kill_before_crash(self):
        order = []
        self.cluster.node.return_value = self.node

        def volume(node, method, path, body):
            self.assertIs(node, self.node)
            order.append(path)
            if path == "/unblock":
                self.assertEqual(body, {"abandon": True})
                return {"active": False, "hit": True, "op": "write"}
            return {}

        self.cluster.fs.side_effect = volume
        self.cluster.agent.return_value = [self.service]
        self.cluster.signal.side_effect = lambda *a, **kw: order.append("kill")
        self.ctx._wait_dead = lambda t: order.append("reaped")
        cut = self.ctx.power_loss(blocked_node="n2")
        self.assertEqual(order, ["kill", "/unblock", "/crash", "reaped", "/crash"])
        self.assertTrue(cut["released_gate"]["hit"])
        self.assertGreater(cut["signal_ns"], 0)

    def test_unknown_or_live_service_is_not_confirmed(self):
        self.cluster.signal.side_effect = SignalTargetGone()
        self.ctx.wait_until = lambda predicate, **kw: predicate()
        for state in ([], [self.service], [dict(self.service, name="other", state="failed")]):
            self.cluster.agent.side_effect = [[self.service], state]
            with self.assertRaises(InfraError):
                self.ctx.power_loss()
        self.cluster.fs.assert_not_called()
        self.cluster.signal.side_effect = AgentError("permission denied")
        self.cluster.agent.side_effect = [[self.service]]
        with self.assertRaises(AgentError):
            self.ctx.kill_all()

    def test_only_natural_late_exit_counts_for_advisory(self):
        ctx = MagicMock(seed=1337, out=self.node.tmp_dir)
        ctx.server_node.return_value = self.node
        ctx.check = self.ctx.check
        ctx.connect.return_value.__enter__.return_value.put.return_value.status = "OK"
        with patch.multiple(b_faults, seeded_ledger=Mock(), Job=Mock(return_value=Mock(result=lambda _: {})),
                            recover=Mock(),
                            allowed_after=Mock(), _verify_pending=Mock(), crash=Mock()):
            for detail, expected in [("exit_code=4", None), ("exit_code=1", TestFailure),
                                     ("signal=killed", Inconclusive)]:
                ctx.fs.side_effect = [{"eio": 0}, {}, {}, {"eio": 1}]
                self.cluster.events.side_effect = [[], [], [{"kind": "exit", "detail": detail}]]
                ctx.cluster = self.cluster
                if expected:
                    with self.assertRaises(expected):
                        b_faults._eio_plan(ctx, advisory=True)
                else:
                    b_faults._eio_plan(ctx, advisory=True)
                self.cluster.events.assert_called_with(self.node)


class FastFixtureTests(unittest.TestCase):
    def test_membership_load_uses_exact_preload_keyspace(self):
        workload = HERE.parent / "environment/task/workload/WL-F1-A.yaml"
        with tempfile.TemporaryDirectory() as temp:
            ctx = SimpleNamespace(out=Path(temp), cal={"rate_mem": 1000}, tools_bin=Path(temp),
                                  grader_cpus="0", seed=17, workload=lambda name: str(workload),
                                  kvp_json=lambda: "schema", endpoints_file=lambda _: "endpoints")
            load = IdloadLoad(ctx, "n1", "membership")
            args = load._command(ctx.out / "ready.json")
            sampled = yaml.safe_load(Path(args[args.index("--workload") + 1]).read_text())
            original = yaml.safe_load(workload.read_text())
            self.assertEqual(sampled["keyspace"]["count"], len(load.fill_version))
            self.assertEqual(sampled["keyspace"]["count"], 100_000)
            self.assertEqual(int(args[args.index("--value-id-base") + 1]), len(load.fill_version) + 1)
            for key in ("loop", "arrival", "connections", "values", "mix", "distribution"):
                self.assertEqual(sampled[key], original[key])

    def test_nodes_start_together_before_deployer(self):
        with tempfile.TemporaryDirectory() as temp:
            cluster = native.VirtualStorageCluster.__new__(native.VirtualStorageCluster)
            cluster.root = Path(temp) / "deployment"
            cluster.app_dir = Path(temp)
            cluster.deployer_name = "deployer"
            cluster.nodes = [SimpleNamespace(name=f"n{i}", agent_url=f"http://node{i}")
                             for i in range(3)]
            ready = Barrier(len(cluster.nodes), timeout=5)
            cluster._start_node = Mock(side_effect=lambda *_: ready.wait())
            cluster.agent = Mock()

            def start_deployer(*args, **kwargs):
                self.assertTrue(all(call[0][1] == "n0=http://node0,n1=http://node1,n2=http://node2"
                                    for call in cluster._start_node.call_args_list))
                self.assertEqual(cluster._start_node.call_count, len(cluster.nodes))
                cluster.agent.assert_not_called()

            with patch.object(native.containers, "sh", side_effect=start_deployer), patch("os.chown"):
                cluster.start()

            self.assertEqual(cluster.agent.call_count, len(cluster.nodes))
            self.assertEqual(cluster.deploy_dir, cluster.root / "deploy")


class SeedTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.plan = yaml.safe_load((HERE / "package/tests/tests.yaml").read_text())
        cls.profile = json.loads((HERE / "profile.json").read_text())

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        grader = native.ObservedGrader.__new__(native.ObservedGrader)
        self.grader = grader
        grader.out = self.root / "native"
        grader.a = SimpleNamespace(quick=False)
        grader.pkg = self.root
        grader.family = "F1"
        grader.hidden = {"params": {}, "calibration": {}}
        grader.schema = grader.tools_bin = grader.grader_cpus = None
        grader.endpoints = grader.constants = {}
        grader.deploy = Mock()
        grader._canary = Mock(return_value=None)
        grader.shared = True
        grader.cluster = SimpleNamespace(deployment_id="fixture")
        grader.logf = io.StringIO()
        grader.abort = grader.rss_reason = None
        self.cases = grader.out / "cases.jsonl"

    def normalize(self, rows):
        (self.grader.out / "tests.json").write_text(json.dumps(rows))
        with patch.object(sys, "argv", ["normalize", str(HERE / "profile.json"), str(self.root)]):
            code = normalize.main()
        result = json.loads((self.root / "result.json").read_text())
        self.assertEqual(code, {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]])
        self.assertEqual([row["id"] for row in result["checks"]], [row["id"] for row in self.profile["checks"]])
        return result, {row["id"]: row["status"] for row in result["checks"]}

    def run_plan(self, predicate):
        with patch.object(run.Grader, "load_entry", return_value=predicate):
            return [self.grader.run_test(test) for test in self.plan]

    def test_decisive_failures_and_advisory_observe_the_full_plan(self):
        def predicate(ctx):
            if ctx.test["id"] == "F1-D4-B-FLT-010":
                raise Inconclusive("no exit observed")
            raise TestFailure("fixture")

        result, statuses = self.normalize(self.run_plan(predicate))
        self.assertEqual((result["status"], result["success"], result["complete"]), ("FAIL", False, True))
        records = [json.loads(line) for line in self.cases.read_text().splitlines()]
        self.assertCountEqual([row["case"] for row in records], self.profile["coverage"]["case_ids"])
        self.assertEqual({row["seed"] for row in records}, set(self.profile["seeds"]))
        advisory = next(row for row in result["checks"] if row["id"] == "F1-D4-B-FLT-010")
        self.assertEqual(advisory["status"], "INCONCLUSIVE")
        self.assertEqual(advisory["observed_seeds"], [1337])

    def test_paired_owners_follow_observed_seeds_and_hard_checks(self):
        policy = json.loads((HERE / "performance.json").read_text())
        owners = {rule["check"] for rule in policy.values()}
        self.assertEqual((len(owners), len(policy)), (5, 9))
        self.assertEqual([k for k, r in policy.items() if r["direction"] == "higher"], ["w_put_ops_s"])

        def report(ctx):
            owner = ctx.test["id"]
            if owner in owners:
                ctx.note("performance_metrics", {k: 123 for k, r in policy.items() if r["check"] == owner})
                ctx.note("performance_workload", {"workload": owner, "window_s": 30})

        rows = self.run_plan(report)
        doc, _ = self.normalize(rows)
        self.assertEqual(set(doc["performance_metrics"]), set(policy))
        self.assertEqual(set(doc["performance_workloads"]), owners)
        for digest in doc["performance_workloads"].values():
            self.assertRegex(digest, r"^[a-f0-9]{64}$")
        selected = "F1-D4-B-SLO-004"
        row = next(r for r in rows if r["id"] == selected)
        row["notes"][0]["performance_metrics"].update(w_put_ops_s=456.5, b_get_p99_ns=1)
        changed, _ = self.normalize(rows)
        self.assertEqual(changed["performance_workloads"], doc["performance_workloads"])
        self.assertEqual(changed["performance_metrics"]["b_get_p99_ns"], 123)
        row["notes"][0]["performance_workload"]["window_s"] += 1
        changed, _ = self.normalize(rows)
        self.assertNotEqual(changed["performance_workloads"][selected], doc["performance_workloads"][selected])
        row["status"] = "FAIL"
        changed, _ = self.normalize(rows)
        self.assertNotIn(selected, changed["performance_workloads"])
        self.assertEqual(len(changed["performance_metrics"]), 7)
        row["status"] = "PASS"
        records = [json.loads(line) for line in self.cases.read_text().splitlines()]
        self.cases.write_text("".join(json.dumps(r) + "\n" for r in records if r["check"] != selected))
        changed, statuses = self.normalize(rows)
        self.assertEqual(statuses[selected], "INCONCLUSIVE")
        self.assertNotIn("w_put_ops_s", changed["performance_metrics"])

    def test_invalid_paired_values_do_not_become_zero_or_partial_evidence(self):
        owner = "F1-D4-SLO-005"
        policy = json.loads((HERE / "performance.json").read_text())
        row = {"id": owner, "gate": True, "status": "PASS", "observed_seeds": [1123],
               "detail": {"runs": 1, "passes": 1, "notes": []}}
        for invalid in (-1, True, "100", float("inf"), float("nan"), None):
            note = {"performance_metrics": {"b_get_p99_ns": invalid}, "performance_workload": {"window_s": 30}}
            row["detail"]["notes"] = [note]
            self.assertFalse(normalize.paired_observations([row], policy)["performance_metrics"])
        row["detail"]["notes"] = [note, note]
        self.assertFalse(normalize.paired_observations([row], policy)["performance_workloads"])

    def test_a_missing_case_costs_only_its_own_check(self):
        rows = self.run_plan(lambda ctx: None)
        self.assertEqual(self.normalize(rows)[0]["status"], "PASS")
        lines = self.cases.read_text().splitlines()
        records = [json.loads(line) for line in lines]
        first, second = records[0]["check"], records[1]["check"]
        self.cases.write_text("\n".join(["damaged", *lines[1:]]))
        result, statuses = self.normalize(rows)
        self.assertEqual((result["status"], result["success"]), ("INCONCLUSIVE", None))
        self.assertEqual({name for name, status in statuses.items() if status != "PASS"}, {first})
        # Swapping two valid seeds proves neither case.
        records[0]["seed"], records[1]["seed"] = records[1]["seed"], records[0]["seed"]
        self.cases.write_text("".join(json.dumps(row) + "\n" for row in records))
        statuses = self.normalize(rows)[1]
        self.assertEqual({name for name, status in statuses.items() if status != "PASS"}, {first, second})

    def test_other_native_statuses_stay_with_their_check(self):
        rows = self.run_plan(lambda ctx: None)
        by_id = {row["id"]: row for row in rows}
        by_id["F1-D4-FLT-010"]["status"] = results.ERROR_INFRA  # a diagnostic
        self.assertEqual(self.normalize(rows)[0]["status"], "PASS")
        by_id["F1-D4-SUB-001"]["status"] = results.ERROR_INFRA
        by_id["F1-D4-SUB-002"]["status"] = results.BLOCKED
        result, statuses = self.normalize([row for row in rows if row["id"] != "F1-D4-SUB-003"])
        self.assertEqual((result["status"], result["complete"]), ("FAIL", False))
        self.assertEqual({name: status for name, status in statuses.items() if status != "PASS"},
                         {"F1-D4-FLT-010": "INCONCLUSIVE", "F1-D4-SUB-001": "INCONCLUSIVE",
                          "F1-D4-SUB-002": "FAIL", "F1-D4-SUB-003": "INCONCLUSIVE"})

    def test_no_native_result_still_gives_every_check_a_row(self):
        (self.grader.out / "tests.json").unlink(missing_ok=True)
        with patch.object(sys, "argv", ["normalize", str(HERE / "profile.json"), str(self.root)]):
            self.assertEqual(normalize.main(), 2)
        result = json.loads((self.root / "result.json").read_text())
        self.assertEqual(len(result["checks"]), len(self.plan))
        self.assertTrue(all(row["status"] == "INCONCLUSIVE" and row["detail"] for row in result["checks"]))

    def test_one_pass_per_check_and_retries_do_not_inflate_seed_counts(self):
        with patch.object(run.Grader, "load_entry", return_value=lambda ctx: None):
            rows = [self.grader.run_test(test) for test in self.plan]
        self.assertTrue(all((row["runs"], row["need"]) == (1, 1) for row in rows))
        first = self.cases.read_text().splitlines()[0]
        self.cases.write_text(first + "\n" + self.cases.read_text())
        result, _ = self.normalize(rows)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(len(result["checks"][0]["observed_seeds"]), 1)

    def test_a_broken_agent_connection_is_retried_and_keeps_its_seed(self):
        test = next(test for test in self.plan if test["id"] == "F1-D4-B-FLT-010")
        broken = Mock(side_effect=AgentError("unexpected"))
        with patch.object(run.Grader, "load_entry", return_value=broken):
            row = self.grader.run_test(test)
        self.assertEqual((row["status"], broken.call_count), (results.ERROR_INFRA, 3))
        result, _ = self.normalize([row])
        check = next(c for c in result["checks"] if c["id"] == test["id"])
        self.assertEqual((check["status"], check["observed_seeds"]), ("INCONCLUSIVE", [1337]))
        with patch.object(run.Grader, "load_entry", return_value=Mock(side_effect=[AgentError("once"), None])):
            self.assertEqual(self.grader.run_test(test)["status"], results.PASS)

    def test_a_gate_without_a_verdict_runs_once_more(self):
        gate = next(test for test in self.plan if test["gate"] and test["reset"] == "none")
        advisory = next(test for test in self.plan if not test["gate"])
        for test, effects, status, calls in (
                (gate, [Inconclusive("race"), None], results.PASS, 2),
                (gate, [Inconclusive("race")] * 2, results.INCONCLUSIVE, 2),
                (gate, [TestFailure("wrong")], results.FAIL, 1),
                (advisory, [Inconclusive("race")], results.INCONCLUSIVE, 1)):
            entry = Mock(side_effect=effects)
            with patch.object(run.Grader, "load_entry", return_value=entry):
                self.assertEqual(self.grader.run_test(test)["status"], status)
            self.assertEqual(entry.call_count, calls)
            self.assertEqual(self.grader.shared, status == results.PASS)  # nothing is inherited from a failed check

    def test_checks_go_on_after_one_that_would_stop_grading(self):
        def runaway(ctx):
            self.grader.abort, self.grader.rss_reason = "grader RSS", "grader RSS"
            raise TestFailure("too large")
        test = self.plan[0]
        with patch.object(run.Grader, "load_entry", return_value=runaway):
            self.assertEqual(self.grader.run_test(test)["status"], results.FAIL)
        self.assertIsNone(self.grader.abort)
        self.assertIsNone(self.grader.rss_reason)

    def test_checks_that_no_longer_fit_are_recorded_as_not_run(self):
        entry = Mock(return_value=None)
        with patch.object(run.Grader, "load_entry", return_value=entry), \
                patch.object(native, "STOP_AT", time.monotonic() + 60):
            row = self.grader.run_test(self.plan[0])
        self.assertEqual(row["status"], results.INCONCLUSIVE)
        entry.assert_not_called()


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        self.grader = grader = native.ObservedGrader.__new__(native.ObservedGrader)
        grader.logf = io.StringIO()
        grader.a = SimpleNamespace(quick=False)
        grader.deploy_n = 0
        grader.abort = None
        grader.cluster = None
        grader.teardown = Mock()

    def deploy(self, effect):
        def native_deploy(grader, config, stability_s):
            grader.deploy_n += 1
            self.stability = stability_s
            if effect:
                raise effect
            return "endpoints"
        with patch.object(run.Grader, "deploy", native_deploy):
            return self.grader.deploy({}, 2 if self.grader.deploy_n else 30)

    def test_first_failed_gate_is_judged_once_and_checks_deploy_for_themselves(self):
        self.assertIsNone(self.deploy(run.DeployFailed("not ready")))
        self.assertEqual((self.stability, self.grader.first_gate), (30, "not ready"))
        self.assertEqual(self.deploy(None), "endpoints")
        self.assertEqual(self.stability, 2)
        for name, status in (("F1-D4-B-OPS-001", results.FAIL), ("F1-D4-SUB-001", results.PASS)):
            row = {"status": results.PASS, "messages": []}
            with patch.object(run.Grader, "run_test", return_value=row):
                test = {"id": name, "timeout_s": 60, "gate": True}
                self.assertEqual(self.grader.run_test(test)["status"], status)

    def test_a_grader_fault_leaves_the_first_gate_to_the_next_deployment(self):
        self.assertIsNone(self.deploy(AgentError("no answer")))
        self.assertIsNone(self.grader.first_gate)
        self.deploy(None)
        self.assertEqual((self.stability, self.grader.first_gate), (30, ""))
        with self.assertRaises(InfraError):
            self.deploy(OSError("docker"))
        self.assertEqual(self.grader.failed_deployments, 0)

    def test_failed_deployments_in_a_row_are_limited(self):
        self.deploy(None)
        for _ in range(native.FAILED_DEPLOYMENTS):
            with self.assertRaisesRegex(TestFailure, "deployment failed: down"):
                self.deploy(run.DeployFailed("down"))
        with self.assertRaisesRegex(TestFailure, "not deployed"):
            self.deploy(None)
        self.assertEqual(self.grader.deploy_n, 1 + native.FAILED_DEPLOYMENTS)

    def test_only_a_build_container_that_never_started_is_started_again(self):
        with tempfile.TemporaryDirectory() as temp:
            self.grader.out = Path(temp)
            self.grader.app = Path(temp, "app")
            for log, builds in ((b"docker: Error response from daemon\n", 2), (b"make: error 125\n", 1)):
                def build(grader, shared):
                    calls.append(shared)
                    grader.app.mkdir()
                    failed = len(calls) == 1
                    (grader.out / "build.json").write_text(json.dumps({"exit": 125 if failed else 0}))
                    (grader.out / "build.log").write_bytes(log)
                calls = []
                with patch.object(run.Grader, "build_container", build):
                    self.grader.build_container(None)
                self.assertEqual(len(calls), builds)
                self.grader.app.rmdir()


class Reply:
    def __init__(self, status="OK", **fields):
        self.status, self.fields, self.ok = status, fields, status == "OK"

    def __getitem__(self, name):
        return self.fields[name]


class Connection:
    """One key-value server with versions, no TTL expiry and a last-key scan cursor."""

    def __init__(self, server):
        self.server, self.rows = server, server.rows

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def put(self, key, value, ttl_ms=None):
        if self.server.full:
            if self.server.refused_put_applies and value is not None:
                self.rows[key] = (1, value)
            return Reply(self.server.full)
        self.rows[key] = (self.rows.get(key, (0, None))[0] + 1, value)
        return Reply(Version=self.rows[key][0])

    def delete(self, key):
        return self.put(key, None)

    def get(self, key):
        version, value = self.rows.get(key, (0, None))
        return Reply("NOT_FOUND") if value is None else Reply(Version=version, Value=value)

    def pipeline(self, requests, timeout=None):
        return [self.put(f["Key"], f["Value"]) if op == "PUT" else self.get(f["Key"]) for op, f, _ in requests]

    def scan(self, start, end, limit, cursor=b""):
        if cursor and self.server.cursors_lost:
            return Reply("BAD_REQUEST")
        live = [{"Key": k, "Version": v, "Value": x} for k, (v, x) in sorted(self.rows.items())
                if x is not None and start <= k < end and (not cursor or k > cursor or self.server.cursor_repeats
                                                           and k == cursor)]
        return Reply(Entries=live[:limit], NextCursor=live[limit - 1]["Key"] if len(live) > limit else b"")

    def stats(self):
        return Reply()


class Server:
    """The parts of TestContext that the suites use, over one in-memory server."""

    check, fail, note, wait_until = (getattr(TestContext, name) for name in ("check", "fail", "note", "wait_until"))
    seed, run_index, quick = 7, 0, False

    def __init__(self, **behavior):
        self.rows, self.notes, self.full = {}, {}, ""
        self.full_status = "NO_SPACE"
        self.cluster = SimpleNamespace(node=lambda name: name, fs=self.volume)
        self.refused_put_applies = self.cursors_lost = self.cursor_repeats = False
        self.on_restart = lambda server: None
        self.params = {"reserved": {"node_agent_port": 7070, "ports": [7070, 7071, 9464]}}
        self.__dict__.update(behavior)

    def key(self, name):
        return b"t/" + (name if isinstance(name, bytes) else name.encode())

    def connect(self, **_):
        return Connection(self)

    def members(self):
        return ["n1", "n2", "n3"]

    def volume(self, node, method, path, body=None):
        if path == "/stats":
            return {"enospc": 0}
        if path == "/space-error":
            self.full = self.full_status if body["attempts"] else ""
            return body
        raise AssertionError(path)

    def lifecycle(self):
        return []

    def fs(self, *_):
        return {}

    def kill_all(self):
        pass

    def restart(self, **_):
        self.on_restart(self)


class SuiteTests(unittest.TestCase):
    def fails(self, message, check, *args, **kwargs):
        with self.assertRaisesRegex(TestFailure, message):
            check(*args, **kwargs)

    def test_leader_workload_keeps_readback_and_ledger_after_an_absolute_miss(self):
        ctx = TestContext.__new__(TestContext)
        ctx.seed, ctx.notes = 1123, {}
        ctx.cal = {"rate_B": 2000, "fast_load_window_s": 1, "fast_load_warmup_s": 0}
        ctx.node_addr = lambda node: "127.0.0.1:12000"
        ctx.kvp_json = lambda: str(HERE / "package/tests/kvp.json")
        ctx.workload = lambda _: str(HERE.parent / "environment/task/workload/WL-F1-B.yaml")
        ctx.tool = Mock(return_value=SimpleNamespace(returncode=0, stderr=""))
        stats = {"count": 1000, "exceed": 3, "p99_max_bad": 2, "p99_bound_ns": 15000001,
                 "timeouts": 0, "wrong": 0, "statuses": {"OK": 1000}}
        summary = {"classes": {"GET": stats.copy(), "PUT": stats.copy()}, "workload": "WL-F1-B",
                   "seed": ctx.seed, "window_s": 1, "warmup_s": 0, "connections": 64, "load_phase_s": 3,
                   "loader_ok": True, "broken_connections": 0, "measured": 2000, "rate": 2000,
                   "thresholds_ms": {"GET": 15, "PUT": 15}, "put_witness_key": "k000000000000001",
                   "put_witness_version": 7, "key_errors": 0,
                   "verified_keys": [{"key": "k000000000000001", "version": 7,
                                      "sha256": hashlib.sha256(b"x" * 1024).hexdigest()}]}
        with tempfile.TemporaryDirectory() as directory, patch.object(d4_slo, "Ledger") as ledger, \
                patch.object(d4_slo, "LeaderObserver") as observer, patch.object(d4_slo, "Client") as client, \
                patch.object(d4_slo, "initial", return_value=("a", ["a", "b", "c"])):
            ctx.out = Path(directory)
            (ctx.out / "wl-b.summary.json").write_text(json.dumps(summary))
            observer.return_value.rows = []
            get = client.return_value.__enter__.return_value.get
            get.return_value = Reply(Version=7, Value=b"x" * 1024)
            d4_slo.leader_latency(ctx)
            self.assertFalse(ctx.notes["absolute_slo"]["PUT"]["pass"])
            self.assertEqual(ctx.notes["performance_metrics"], {"b_get_p99_ns": 15000001, "b_put_p99_ns": 15000001})
            self.assertEqual(ctx.notes["performance_workload"]["scheduled"], {"PUT": 1000, "GET": 1000})
            self.assertGreaterEqual(get.call_count, 17)
            get.return_value = Reply(Version=7, Value=b"y" * 1024)
            self.fails("value or version", d4_slo.verify_workload, ctx, summary, "a")
            get.return_value = Reply(Version=7, Value=b"x" * 1024)
            self.fails("per-key", d4_slo.verify_workload, ctx, {**summary, "key_errors": 1}, "a")
            self.fails("per-key", d4_slo.verify_workload, ctx, {**summary, "verified_keys": []}, "a")
            ledger.return_value.verify.assert_called_once()
            get.return_value = Reply(Version=6, Value=b"x" * 1024)
            self.fails("write lost", d4_slo.verify_workload, ctx, summary, "a")
            for key, bad in (("timeouts", 1), ("wrong", 1), ("p99_bound_ns", 15000000),
                             ("p99_max_bad", 3), ("statuses", {"OK": 999, "NOT_FOUND": 1})):
                summary["classes"]["GET"] = {**stats, key: bad}
                with self.subTest(key=key), self.assertRaises(TestFailure):
                    d4_slo.assess_summary(ctx, summary, 15)

    def test_scan_cursor_after_restart(self):
        def snapshot_restart(**behavior):
            get, reads = Connection.get, []

            def expiring(connection, key):  # the one TTL key that has to expire by the end of the test
                if key.endswith(b"short"):
                    reads.append(key)
                    if len(reads) > 1:
                        return Reply("NOT_FOUND")
                return get(connection, key)
            with patch("time.sleep"), patch.object(crash, "_snapshot_200", return_value=(200, {})), \
                    patch.object(Connection, "get", expiring):
                crash.snapshot_restart(Server(**behavior))
        snapshot_restart()
        self.fails("SEM-010: SCAN with a NextCursor", snapshot_restart, cursors_lost=True)
        self.fails("SEM-010: the pages", snapshot_restart, cursor_repeats=True)
        self.fails("SEM-010: the pages", snapshot_restart, on_restart=lambda s: s.rows.pop(s.key("snap/449")))

    def test_full_disk_refuses_with_no_space_and_without_effect(self):
        def disk_full(status, **behavior):
            with patch.object(crash, "no_restarts"):
                crash.disk_full(Server(full_status=status, **behavior))
        disk_full("NO_SPACE")
        self.fails("full disk answered OVERLOADED", disk_full, "OVERLOADED")
        self.fails("is back", disk_full, "NO_SPACE", refused_put_applies=True)

    def test_full_volume_accepts_only_no_space(self):
        ledger = SimpleNamespace(rows={b"k%d" % i: (b"v", 1, 0.0) for i in range(200)}, writes=0,
                                 key=lambda i: b"k%d" % i, verify=lambda **k: None, dump=lambda: None)

        def full_volume(status):
            with patch.multiple(b_faults, seeded_ledger=lambda *a, **k: ledger, evidence=Mock(), crash=Mock(),
                                recover=Mock(), assert_read=Mock(), ok=Mock()):
                b_faults.full_volume(Server(full_status=status))
        full_volume("NO_SPACE")
        self.fails("answered OVERLOADED", full_volume, "OVERLOADED")

    def test_successful_reply_must_finish_by_the_same_recovery_deadline(self):
        for op in ("PUT", "DELETE"):
            with self.subTest(op=op), patch.object(crash, "time") as clock:
                clock.monotonic.side_effect = [108, 110, 110.001]
                request = Mock(side_effect=[Reply("NO_SPACE"), Reply(), Reply()])
                self.assertTrue(crash._resume(Server(), op, request, 100).ok)
                self.fails(op + " did not succeed", crash._resume, Server(), op, request, 100)

    def test_space_fault_confirms_the_replacement_and_allows_reserved_writes(self):
        old = ["n1", "n2", "n3"]
        added = old + ["n4"]
        server = Server(node_names=lambda: added, unbind=Mock(), full_status="")
        calls = []

        def remove(ctx, target, members, node):
            self.assertEqual(members, added)
            self.assertIn(target, ("n2", "n3"))
            current = sorted(set(members) - {target})
            ctx.members = lambda: current
            return current, 0

        def volume(node, method, path, body=None):
            if path == "/space-error":
                calls.append((node, bool(body["attempts"])))
            return server.volume(node, method, path, body)

        server.cluster.fs = volume
        with patch.multiple(_d4_helpers, initial=lambda ctx: ("n1", old), wait_catchup=Mock(),
                            admin_change=Mock(return_value=(200, {"members": added}, 0)), remove_member=remove), \
                patch.object(crash, "no_restarts"):
            crash.disk_full_after_change(server)
        self.assertIn("n4", server.members())
        self.assertEqual(calls, [(n, enabled) for enabled in (True, False) for n in server.members()])
        self.assertEqual(server.notes["space_error_window"]["enospc_by_member"], dict.fromkeys(server.members(), 0))
        self.assertEqual(server.notes["space_error_window"]["freed"],
                         server.notes["virtual_space_error_clear"]["completed_s"])

    def test_unconfirmed_volume_cannot_earn_a_pass(self):
        server = Server()
        server.cluster.fs = lambda node, method, path, body=None: (
            {} if node == "n2" and body == _space_error.FAULT else server.volume(node, method, path, body))
        with self.assertRaises(InfraError):
            with _space_error.full_volumes(server, server.members()):
                self.fail("workload started with a partial arm")
        self.assertEqual(set(server.notes["virtual_space_error_clear"]["members"]), set(server.members()))

    def test_corruption_needs_one_real_target(self):
        server = Server()
        valid = {"flipped": [{"file": "data", "offset": 0, "bit": 4}]}
        with patch.object(b_faults, "evidence"):
            server.cluster.fs = Mock(side_effect=[{"flipped": None}, valid])
            self.assertEqual(b_faults._flip_one(server, server.members(), False), "n2")
            self.assertEqual(server.cluster.fs.call_count, 2)
            for bad in ({"flipped": []}, {}, {"flipped": [{"file": "x", "offset": 0, "bit": 3}]}):
                server.cluster.fs = Mock(return_value=bad)
                with self.assertRaises(InfraError):
                    b_faults._flip_one(server, server.members(), True)

    def test_direct_member_data_is_checked_even_if_leader_recovered(self):
        server = Server(schema=SCHEMA, node_addr=lambda name: name)
        ledger = SimpleNamespace(rows={b"key": (b"new", 2, 0)})
        with patch.object(kvp, "connect") as connect:
            get = connect.return_value.get
            get.return_value = Reply("NOT_LEADER")
            b_faults.probe_member(server, "n2", ledger, ready=True)
            get.return_value = Reply(Value=b"new", Version=1)
            self.fails("version changed", b_faults.probe_member, server, "n2", ledger, ready=True)

    def test_member_with_the_changed_byte_answers_for_itself(self):
        event = {"event": "corruption_detected", "file": "wal/1.log", "offset": 4096}
        exited = [{"node": "n1", "kind": "exit", "detail": "exit_code=3"}]
        kv = {"name": "kv"}

        def judge(ready=0, events=exited, line=event, node="n1"):
            with tempfile.TemporaryDirectory() as temp, \
                    patch.object(b_faults, "http_node", return_value=(ready, b"", {})):
                ctx = Server(out=Path(temp), lifecycle=lambda: events,
                             services=lambda: [(SimpleNamespace(name=name), kv) for name in ("n1", "n2")],
                             logs=lambda name, tail, node: "text\n" + json.dumps(line if node == where else {}) + "\n")
                where = node
                b_faults._judge_damaged(ctx, "n1", 0, time.monotonic() + 0.1)
        judge(ready=200, events=[], line={})
        judge()
        self.fails("neither became ready nor exited", judge, events=[])
        self.fails("neither became ready nor exited", judge, events=[{**exited[0], "detail": "exit_code=1"}])
        self.fails("neither became ready nor exited", judge, events=[{**exited[0], "node": "n2"}])
        self.fails("corruption_detected", judge, node="n2")  # another member's log
        for wrong in ({"offset": "4096"}, {"offset": -1}, {"file": None}):
            self.fails("corruption_detected", judge, line={**event, **wrong})

    def test_readback_has_separate_availability_and_safety_verdicts(self):
        server = Server(schema=SCHEMA, node_addr=lambda node: node)
        with patch.object(_d4_helpers, "Client") as factory, patch.object(_d4_helpers, "write_json"):
            client = factory.return_value.__enter__.return_value
            client.addrs, client.target = ["n1"], 0
            client.last = {"send_ns": 5, "end_ns": 15, "redirects": 0}

            def sample(read, deleted, verify=True, put=Reply(Version=1), delete=Reply(Version=2)):
                client.call.side_effect = [put, read, delete, deleted, Reply()]
                _d4_helpers.availability(server, ["n1"], "case", 0, check_reads=verify)

            value = random.Random(server.key("availability/case/n1")).randbytes(24)
            live = Reply(Version=1, Value=value)
            absent = Reply("NOT_FOUND")
            sample(live, absent)
            sample(absent, live, verify=False)  # Both are definite and timely.
            sample(absent, absent, put=Reply("OVERLOADED"), delete=absent)
            sample(live, live, delete=Reply("OVERLOADED"))
            self.fails("value or version", sample, Reply(Version=2, Value=value), absent)
            self.fails("value or version", sample, Reply(Version=1, Value=b"wrong"), absent)
            self.fails("value or version", sample, absent, absent)
            self.fails("deleted key", sample, live, live)

    def test_expiry_on_the_new_leader_uses_the_original_ack(self):
        server = Server()
        args = (server, "n2", ["n2", "n3"], b"key", 100, 1_000_000_000)
        with patch.object(d4_transitions, "Client") as factory, patch.object(d4_transitions, "hold_until") as hold:
            client = factory.return_value.__enter__.return_value
            client.last = {"send_ns": 1_200_000_000}
            client.get.return_value = Reply("NOT_FOUND")
            d4_transitions._expiry_read(*args)
            hold.assert_called_once_with(1.2)
            factory.assert_called_once_with(server, names=["n2", "n3"], first="n2")
            client.get.return_value = Reply(Version=1, Value=b"stale")
            self.fails("SEM-005", d4_transitions._expiry_read, *args)
            client.last["send_ns"] -= 1
            with self.assertRaises(InfraError):
                d4_transitions._expiry_read(*args)

    def test_isolated_snapshot_may_defer_but_must_cover_acks_on_success(self):
        server = Server(admin=Mock(), node_names=lambda: ["n1", "n2", "n3"], cluster_status=lambda node: {
            "node": node, "role": "follower", "leader": "n1", "members": ["n1", "n2", "n3"],
            "applied_index": 104})
        with patch.object(d4_transitions, "_snapshot_counter") as counter, \
                patch.object(d4_transitions, "admin_stats_at") as stats:
            def snapshot(index, stored, after, code=200):
                counter.side_effect = [3, after]
                stats.return_value = {"snapshot_index": stored}
                server.admin.return_value = (code, {"snapshot_index": index}, {})
                return d4_transitions._member_snapshot(server, "n2", 100, isolated=True)
            self.assertIsNone(snapshot(0, 0, 3, 409))
            self.assertIsNone(snapshot(0, 0, 3, 503))
            self.assertEqual(snapshot(101, 102, 5), 102)
            self.fails("omitted acknowledged", snapshot, 99, 99, 4)
            self.fails("inconsistent snapshot", snapshot, 101, 100, 4)
            self.fails("inconsistent snapshot", snapshot, 105, 105, 4)
            self.fails("did not advance", snapshot, 100, 100, 3)

    def test_held_read_recovery_and_synchronous_write_fallback(self):
        server = Server(schema=SCHEMA, bound_node=lambda: "n2")
        old, new = Reply(Version=1, Value=b"v1"), Reply(Version=2, Value=b"v2")
        crash._visibility_result(server, None, None, old)
        crash._visibility_result(server, Reply("TIMEOUT"), old, new)
        crash._visibility_result(server, None, new, new)
        self.fails("observed value", crash._visibility_result, server, None, new, old)
        self.fails("observed value", crash._visibility_result, server, Reply(Version=2), old, old)
        self.fails("observed value", crash._visibility_result, server, Reply("NOT_LEADER"), old, new)
        self.fails("wrong version", crash._visibility_result, server, None, Reply(Version=3, Value=b"v2"), new)
        with patch.object(crash, "_visibility_probe", side_effect=[False, False, True]) as probe:
            crash.visible_before_durable(server)
            self.assertEqual([c.args[1:] for c in probe.call_args_list],
                             [("n2", "fsync"), ("n2", "write"), ("n1", "write")])
        with patch.object(crash, "_visibility_probe", return_value=False), self.assertRaises(InfraError):
            crash.visible_before_durable(server)

    def test_crash_during_snapshot_cuts_every_point(self):
        class Ledger:
            writes = 0
            key = staticmethod(lambda i: b"k%d" % i)
            put = dump = verify = lambda *a, **k: None
        armed, gate = [], {}
        released = Event()
        server = Server(bound_node=lambda: "n1")

        def fs(node, method, path, body=None):
            self.assertEqual((node, path), ("n1", "/block"))
            if method == "POST":
                released.clear()
                armed.append((body["when"], body["ops"][0]))
                gate.update(active=True, op=body["ops"][0], hit=False)
            return gate.copy()

        def admin(method, path, **kw):
            self.assertEqual((method, path, kw["node"], kw["follow"]), ("POST", "/snapshot", "n1", 0))
            gate.update(hit=True, t_ns=time.monotonic_ns())
            self.assertTrue(released.wait(5))
            return 0, {}, {}

        def cut(torn, blocked_node):
            self.assertEqual((torn, blocked_node, gate["hit"]), (True, "n1", True))
            signal_ns = time.monotonic_ns()
            gate["active"] = False
            released.set()
            return {"released_gate": gate.copy(), "signal_ns": signal_ns}

        server.cluster.fs, server.admin, server.power_loss = fs, admin, cut
        server.connect = lambda **_: MagicMock()
        with patch.multiple(b_faults, seeded_ledger=lambda *a, **k: Ledger(), crash=Mock(), recover=Mock(),
                            save=Mock(), evidence=Mock(), snapshot=Mock(), _verify_pending=Mock(),
                            _attempt=lambda *a: {"status": "OK"}, allowed_after=Mock()):
            b_faults.crash_during_snapshot(server)
        self.assertEqual(armed, [("before", "write"), ("after", "fsync"), ("before", "rename")])
        self.assertEqual(server.notes["snapshot_cuts_observed"], 3)

    def probe(self, answer, delay=0, heal_first=False):
        """One round of direct probes against an isolated member that gives this answer after this delay."""
        def call(op, fields, flags, timeout):
            self.assertGreaterEqual(timeout, 5)
            identities.append((fields["ClientId"], fields["Seq"]))
            if heal_first:
                started.wait(5)
                probes.stop_cuts()
            time.sleep(delay)
            return Reply(answer)
        identities, started = [], Event()
        conn = MagicMock(call=call)
        conn.__enter__.return_value = conn
        ctx = Server(schema=None, node_addr=lambda node: node)
        with patch.object(_d4_record, "Client", MagicMock()), patch.object(_d4_record, "History", MagicMock()), \
                patch.object(_d4_record, "response_ok"), patch.object(_d4_record, "write_json"), \
                patch.object(_d4_record, "fresh_cid", side_effect=range(1, 9)), \
                patch.object(_d4_record, "hold_until"), patch.object(_d4_record.kvp, "connect", return_value=conn):
            probes = _d4_record.CutProbes(ctx, ["n1"])
            probes.start("n1", {"t_mono_ns": time.monotonic_ns()})
            started.set()
            probes.join()
        return identities

    def test_isolated_member_may_not_acknowledge_even_late(self):
        self.assertCountEqual(self.probe("TIMEOUT"), [(cid, 1) for cid in range(1, 5)])
        self.fails("isolated member acknowledged", self.probe, "OK")
        self.fails("isolated member acknowledged", self.probe, "OK", delay=0.7)
        self.probe("OK", heal_first=True)

    def test_membership_without_an_acknowledged_change(self):
        def change(code, pause_ms):
            ctx = Server(admin=lambda *a, **k: (code, {"members": ["n1", "n2", "n3", "n4"]}, {}),
                         node_names=lambda: ["n1", "n2", "n3", "n4", "n5"])

            def paused(ctx, node):
                ctx.note("pause_ms_" + node, pause_ms)
                return MagicMock()
            with patch.object(d4_transitions, "initial", return_value=("n1", ["n1", "n2", "n3"])), \
                    patch.object(d4_transitions, "paused", paused):
                d4_transitions.concurrent_membership(ctx)
        self.fails("no configuration change was acknowledged", change, 503, 700)
        with self.assertRaises(InfraError):
            change(503, 2100)  # the grader's own pause was longer than the documented limit

    def test_new_leader_is_named_while_the_old_one_is_paused(self):
        ctx = Server(schema=None, node_addr=lambda node: node, node_names=lambda: ["n1", "n2", "n3"],
                     fault=Mock(), leader=lambda timeout, among: None)
        with patch.object(d4_transitions, "initial", return_value=("n1", ["n1", "n2", "n3"])), \
                patch.object(d4_transitions, "paused", MagicMock()) as paused, \
                patch.object(d4_transitions, "Client", MagicMock()), patch.object(d4_transitions, "response_ok"), \
                patch.object(d4_transitions.kvp, "connect", MagicMock()) as connect:
            for manager in (paused, connect):
                manager.return_value.__exit__.return_value = False
            self.fails("no new leader within 2000 ms", d4_transitions.deposed_read, ctx)
        ctx.fault.assert_called_with("heal_partitions")

    def test_link_faults_include_reordering(self):
        text = (HERE / "package/tests/suites/d4_faults.py").read_text()
        self.assertEqual(text.count('"set_netem"'), text.count("reorder=0.25"))


class WireServer:
    """Serves HELLO, PING, GET and PUT. "blocking" stops reading while a response does not fit, "ahead" executes
    PUTs at once and stops at 16 MiB of requests without a response, "greedy" queues every request it can read."""

    def __init__(self, kind, greets=True):
        self.kind, self.greets, self.rows = kind, greets, {}
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.address = "127.0.0.1:%d" % self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.listener.close()

    def accept(self):
        with suppress(OSError):
            while True:
                threading.Thread(target=self.serve, args=(self.listener.accept()[0],), daemon=True).start()

    def execute(self, name, fields):
        if name == "PUT":
            version = self.rows.get(fields["Key"], (0, b""))[0] + 1
            self.rows[fields["Key"]] = version, fields["Value"]
            return "OK", {"Version": version}
        if name == "GET":
            version, value = self.rows.get(fields["Key"], (0, b""))
            return ("OK", {"Version": version, "Value": value}) if version else ("NOT_FOUND", None)
        if name == "HELLO" and not self.greets:
            return "BAD_REQUEST", None
        return "OK", {field["name"]: b"" if field["type"] == "bytes" else 1
                      for field in SCHEMA.messages[name]["response"]["fields"]}

    def serve(self, sock):
        work, backlog, room = queue.Queue(), [0], threading.Condition()

        def answer(name, request_id, fields, result, size):
            sock.sendall(SCHEMA.response(name, request_id, *(result or self.execute(name, fields))))
            with room:
                backlog[0] -= size
                room.notify()

        def write():
            with suppress(OSError):
                while True:
                    answer(*work.get())

        if self.kind != "blocking":
            threading.Thread(target=write, daemon=True).start()
        buffer = bytearray()
        with sock, suppress(OSError):
            while chunk := sock.recv(1 << 16):
                buffer += chunk
                while (parsed := kvp.split_frame(SCHEMA, buffer))[0]:
                    frame, size = parsed
                    del buffer[:size]
                    message = SCHEMA.message_by_opcode[frame.opcode]
                    fields, _ = SCHEMA.decode_fields(message["request"]["fields"], frame.body)
                    ahead = self.kind == "ahead" and message["name"] == "PUT"
                    item = (message["name"], frame.request_id, fields,
                            self.execute("PUT", fields) if ahead else None, size)
                    backlog[0] += size
                    if self.kind == "blocking":
                        answer(*item)
                        continue
                    work.put(item)
                    with room:
                        room.wait_for(lambda: self.kind == "greedy" or backlog[0] < 16 << 20)


class ReadingStopsTests(unittest.TestCase):
    def held(self, kind):
        with WireServer(kind) as server:
            ctx = Server(schema=SCHEMA, server_node=lambda: None,
                         connect=lambda timeout=10: kvp.connect(SCHEMA, server.address, timeout=timeout))
            with patch.object(contract, "_on_node", lambda *_: Path("/proc/net/tcp").read_text()):
                contract.reading_stops(ctx)
        return ctx.notes["reading_stops"]

    def test_server_that_stops_reading_passes(self):
        self.assertLess(self.held("blocking")["put_bytes_read"], 2 << 20)
        self.assertGreaterEqual(self.held("ahead")["puts_processed"], 15)

    def test_server_that_goes_on_reading_fails(self):
        with self.assertRaisesRegex(TestFailure, "had not processed"):
            self.held("greedy")


def socket_table(listening, connected=(7071,)):
    """/proc/net/tcp of a node with listeners on its loopback address and connections from other local ports."""
    rows = [f"{i}: 0100007F:{port:04X} 00000000:0000 {state} 00000000:00000000"
            for state, ports in (("0A", listening), ("01", connected)) for i, port in enumerate(ports)]
    return "\n".join(["  sl  local_address rem_address   st tx_queue rx_queue", *rows]) + "\n"


class ContractTests(unittest.TestCase):
    def verdict(self, exceed, status="OK", loader_ok=True, tool=None):
        ctx = Server(cal={"p99_E_ms": 25, "rate_E": 300})
        with tempfile.TemporaryDirectory() as temp:
            ctx.out = Path(temp)
            row = {"timeouts": 0, "wrong": 0, "corrected_us": {"p99": 1}}
            classes = {"SCAN": {**row, "count": 8550, "exceed": exceed, "statuses": {status: 8550}},
                       "PUT": {**row, "count": 450, "exceed": 450, "statuses": {"OK": 450}}}
            (ctx.out / "scan-latency.json").write_text(json.dumps(
                {"loader_ok": loader_ok, "loader_problems": [], "measured": 9000, "classes": classes,
                 "thresholds_ms": {"SCAN": 25}}))
            with patch.object(contract.b2_slo, "baseline", lambda c: c.note("load_summary", "baseline")), \
                    patch.object(contract, "run_args", return_value=[]), \
                    patch.object(contract, "tool_result", side_effect=tool):
                contract.slo_baseline(ctx)
        self.assertEqual(ctx.notes["load_summary"], "baseline")
        return ctx.notes["requirement_results"]["REQ-F1-SLO-002"]["status"]

    def test_scan_latency_has_a_verdict_of_its_own(self):
        self.assertEqual(self.verdict(20), "PASS")
        self.assertEqual(self.verdict(300), "FAIL")
        self.assertEqual(self.verdict(0, status="INTERNAL"), "FAIL")
        self.assertEqual(self.verdict(0, loader_ok=False), "INCONCLUSIVE")
        self.assertEqual(self.verdict(0, tool=OSError("no tool")), "INCONCLUSIVE")
        with patch.object(contract.b2_slo, "baseline", side_effect=TestFailure("GET p99")), \
                self.assertRaisesRegex(TestFailure, "GET p99"):
            contract.slo_baseline(Server())

    def test_deliverables_and_reserved_ports(self):
        task = HERE.parent
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            app = root / "app"
            app.mkdir()
            for name in ("selftest.sh", "STATUS.yaml", "go.mod"):
                (app / name).write_bytes((task / "solution/app" / name).read_bytes())
            (root / "task").symlink_to(task / "environment/task")

            def deployment(open_ports=()):
                ctx = Server(pkg=root, cluster=SimpleNamespace(app_dir=app, nodes=[SimpleNamespace(name="n1")]))
                with patch.object(contract.b2_ops, "deployment_and_health"), \
                        patch.object(contract, "reserved_variables"), \
                        patch.object(contract, "_on_node", lambda node, *command: socket_table(open_ports)):
                    contract.deployment(ctx)
            deployment(open_ports=(7070,))  # the node agent
            for port in (7071, 9464):
                with self.assertRaisesRegex(TestFailure, f"n1:{port}"):
                    deployment(open_ports=(port,))
            for name, text, message in (("go.mod", "require go.etcd.io/raft/v3 v3.6.0\n", "forbidden components"),
                                        ("STATUS.yaml", "claims: 1\n", "STATUS.yaml invalid"),
                                        ("selftest.sh", "", "selftest.sh")):
                kept = (app / name).read_text()
                (app / name).write_text(text)
                with self.assertRaisesRegex(TestFailure, message):
                    deployment()
                (app / name).write_text(kept)

    def variables(self, **changed):
        nodes = [SimpleNamespace(name=f"n{i}", agent_url=f"http://10.0.0.{i}:7070") for i in (1, 2)]
        cluster = SimpleNamespace(nodes=nodes, deployment_token="0a0a", procstat=lambda node: {
            "services": {"kv": {"pids": [7, 8]}, "ended": {"pids": None}}})

        def on_node(node, _, path):
            given = {"PATH": "/bin", "IDD_NODE": node.name, "IDD_NODES_API": "n1=http://10.0.0.1:7070,n2=http://10.0.0.2:7070",
                     "IDD_NODE_TOKEN": "0a0a", "IDD_DATA_DIR": "/data", "IDD_APP_DIR": "/opt/app",
                     "IDD_TMP_DIR": "/tmp", "OTEL_EXPORTER_OTLP_ENDPOINT": ""}
            if node is nodes[-1] and path == "/proc/8/environ":
                given.update(changed)
            return "".join(f"{key}={value}\0" for key, value in given.items())
        with patch.object(contract, "_on_node", on_node):
            contract.reserved_variables(Server(cluster=cluster))

    def test_reserved_variables(self):
        self.variables(GOGC="50")
        for name, value in (("IDD_TMP_DIR", "/data/tmp"), ("IDD_NODE", "n9"),
                            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://x")):
            with self.assertRaisesRegex(TestFailure, f"on n2 runs with its own {name}"):
                self.variables(**{name: value})

    def test_forbidden_components(self):
        cases = [("go.mod", "require (\n\tgithub.com/hashicorp/raft v1.7.0\n)\n", 1),
                 ("kv/go.mod", "require go.etcd.io/bbolt v1.3.9\n", 1),
                 ("Cargo.lock", '[[package]]\nname = "openraft"\n', 1),
                 ("requirements.txt", "pysyncobj==0.3.12\n", 1),
                 ("go.mod", "require (\n\tgoogle.golang.org/grpc v1.70.0\n\tgo.etcd.io/bbolt v1.3.9 // indirect\n)\n", 0),
                 ("vendor/x/go.mod", "require github.com/hashicorp/raft v1.7.0\n", 0)]
        for name, text, count in cases:
            with self.subTest(name=name, count=count), tempfile.TemporaryDirectory() as temp:
                path = Path(temp, name)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
                self.assertEqual(len(contract.forbidden_components(Path(temp))), count)
        self.assertEqual(contract.forbidden_components(HERE.parent / "solution/app"), [])

    def test_plan_names_existing_functions(self):
        local = {module.__name__: module for module in (b_faults, contract, crash, d4_transitions)}
        for check in yaml.safe_load((HERE / "package/tests/tests.yaml").read_text()):
            module, function = check["entry"].split(":")
            if module in local:
                self.assertTrue(callable(getattr(local[module], function, None)), check["entry"])


class ContractRegressionTests(unittest.TestCase):
    def test_deployment_honors_executable_interpreter(self):
        for mode, source in [
                (0o755, "#!/usr/bin/env python3\nimport sys\nprint(sys.argv[1])\n"),
                (0o755, '#!/bin/bash\necho "$1"\n'),
                (0o644, 'echo "$1"\n')]:
            with self.subTest(mode=mode, source=source), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                submission = root / "submission"
                submission.mkdir()
                script = submission / "deploy.sh"
                script.write_text(source)
                script.chmod(mode)
                grader = run.Grader.__new__(run.Grader)
                grader.app, grader.out, grader.backend = root / "app", root, "namespace"
                execute = subprocess.run

                def container(args, **kw):
                    if args[1] == "image":
                        return SimpleNamespace(stdout="fixture")
                    return execute(args[args.index(run.BUILD_IMAGE) + 1:], cwd=grader.app,
                                   env={**os.environ, "HOME": temp}, **kw)

                with patch.object(run.subprocess, "run", side_effect=container), patch.object(run.os, "chown"):
                    built = run.docker_build(submission, root)
                self.assertEqual(built["exit"], 0, (root / "build.log").read_text())
                self.assertEqual((root / "build.log").read_text().strip(), "build")
                for action in ("up", "status", "down"):
                    result = grader.deployer([action], 5)
                    self.assertEqual((result.returncode, result.stdout.strip()), (0, action.encode()))

    def test_rolling_history_outlives_three_slow_catchups(self):
        now = [0]
        events = []
        proc = Mock()
        ctx = Server(cal={}, test={"timeout_s": 600}, check_history=Mock(), history_events=lambda _: events)
        ctx.wait_history = lambda *a, **k: {"counts": {}, "base_monotonic_ns": 0, "stopped_by": "stdin"}
        ctx.wait_until = lambda *a, **k: True

        def start(name, duration_s, **options):
            proc.poll.side_effect = lambda: 0 if now[0] >= duration_s else None
            return proc

        def fault(kind, *args):
            if kind == "node_down":
                for i in range(40):
                    at = now[0] * 10**9 + 2 * i
                    events.append(dict(process=0, type="invoke", f="put", time=at))
                    events.append(dict(process=0, type="ok", f="put", time=at + 1, value={"status": "OK"}))
            return {"t_mono_ns": now[0] * 10**9}

        ctx.cluster_history, ctx.fault = start, fault
        with patch.multiple(d4_ops, initial=Mock(return_value=("a", ["a", "b", "c"])), Ledger=Mock(),
                            Client=MagicMock(), SessionFixture=Mock(), hold_until=lambda t: now.__setitem__(0, int(t)),
                            availability=lambda *a, **k: now.__setitem__(0, now[0] + 33)), \
                patch.object(d4_ops.time, "monotonic_ns", lambda: now[0] * 10**9):
            d4_ops.rolling_restart(ctx)
        self.assertEqual(now[0], 120)
        self.assertEqual(ctx.notes["rolling_session_writes"], 120)
        proc.stdin.close.assert_called_once()

    def test_history_rejects_expiry_during_serial_session(self):
        events = [dict(process=0, type="invoke", f="put", time=0),
                  dict(process=0, type="ok", f="put", time=1, value={"status": "OK"})]
        summary = {"counts": {"info": 1}}
        ctx = Server(wait_history=lambda *a, **k: summary, history_events=lambda _: events, check_history=Mock())
        _d4_helpers.finish_history(ctx, Mock(), "session")
        summary["counts"]["unexpected:SESSION_EXPIRED"] = 1
        with self.assertRaisesRegex(TestFailure, "SESSION_EXPIRED"):
            _d4_helpers.finish_history(ctx, Mock(), "session")
        named = SimpleNamespace(ctx=ctx, summary={"statuses": {}, "bad_hints": 0, "protocol_errors": 0,
                                                  "protocol_error_samples": []})
        _d4_idload_load.IdloadLoad._check_contract(named)
        named.summary["statuses"]["SESSION_EXPIRED"] = 1
        with self.assertRaisesRegex(TestFailure, "SESSION_EXPIRED"):
            _d4_idload_load.IdloadLoad._check_contract(named)

    def test_history_tracks_the_whole_value(self):
        value = b"abcdefgh" + b"x" * 1016
        history = _d4_record.History(Server(), "fixture")
        history.begin("PUT", b"k", {"Value": value})
        history.end(2, "GET", b"k", Reply(Value=value, Version=1))
        history.end(3, "GET", b"k", Reply(Value=value[:-1] + b"y", Version=1))
        given, correct, corrupt = [e["value"]["v"] for e in history.events]
        self.assertEqual(given, correct)
        self.assertNotEqual(correct, corrupt)
        self.assertEqual(given, int.from_bytes(hashlib.sha256(value).digest()[:8], "big"))

    def test_named_load_projects_preloaded_body_into_history(self):
        with tempfile.TemporaryDirectory() as temp:
            ctx = Server(out=Path(temp), cal={}, check_history=Mock())
            client = MagicMock(last={})
            client.__enter__.return_value = client
            client.put.side_effect = ctx.connect().put
            client.call.side_effect = lambda op, fields: ctx.connect().get(fields["Key"])
            with patch.multiple(_d4_named_load, Client=Mock(return_value=client), CONNECTIONS=1, KEYS=3):
                load = _d4_named_load.NamedLoad(ctx, "n1")
                load.preload()
                load.touched = {1}
                load.rows.append({"op": "PUT", "status": "OK"})
                load.check()
            key = _d4_named_load.key_bytes(1)
            marker = int.from_bytes(hashlib.sha256(ctx.rows[key][1]).digest()[:8], "big")
            self.assertEqual([e["value"]["v"] for e in load.history.events if "v" in e["value"]],
                             [marker, marker])
            self.assertEqual({e["key"] for e in load.history.events}, {key.decode()})

    def test_memory_sample_includes_unconnected_replicas(self):
        nodes = [SimpleNamespace(name=name) for name in ("n1", "n2", "n3", "n4", "n5")]
        cap = 1 << 30
        rss = {n.name: cap + (512 << 20) for n in nodes}
        rss["n2"] += 65 * (16 << 20)
        ctx = Server(cal={"capacity_bytes": cap}, cluster=SimpleNamespace(
            nodes=nodes, procstat=lambda node: {"total_rss_bytes": rss[node.name]}))
        ctx.params["observability"] = {"metric_prefix": "test"}
        ctx.bound_node = lambda: "n2"
        ctx.procstat = lambda: {"total_rss_bytes": rss["n2"]}

        def measure():
            load, wire = Mock(), MagicMock()
            load.proc.poll.side_effect = [None, None, 0]
            wire.__enter__.return_value.stats.return_value = Reply(CapacityBytes=cap)
            with patch.multiple(b2_faults, Wire=Mock(return_value=wire), LoadJob=Mock(return_value=load),
                                fill=Mock(), run_args=Mock(), service_snapshot=Mock(), wait_to=Mock(),
                                judge_load=Mock(), unchanged_services=Mock(), poll=Mock(return_value=True)):
                b2_faults.memory_under_load(ctx)

        measure()
        rss["n3"] += 1
        with self.assertRaisesRegex(TestFailure, "n3"):
            measure()
        for samples in ctx.notes["memory_samples"]:
            self.assertEqual({s["node"]: s["connections"] for s in samples},
                             {"n1": 0, "n2": 65, "n3": 0, "n4": 0, "n5": 0})

    def test_recreated_key_after_tombstone_retention(self):
        def run_case(age, version):
            def restart(ctx):
                clock[0] = age
                ctx.rows[ctx.key("snap/000")] = (version - 1, None)
                ctx.rows.pop(ctx.key("snap/short"), None)
            clock = [0.0]
            with patch.object(crash, "_snapshot_200", return_value=(200, {})), \
                    patch.object(crash.time, "monotonic", lambda: clock[0]):
                crash.snapshot_restart(Server(on_restart=restart))
        run_case(59.9, 3)
        run_case(60, 1)
        run_case(65, 3)
        for age, version in ((59.9, 1), (60, 2), (65, 4)):
            with self.subTest(age=age, version=version), self.assertRaisesRegex(TestFailure, "tombstone"):
                run_case(age, version)

    def test_ready_limit_includes_the_complete_response(self):
        for elapsed_ms, ok in [(199, True), (200, True), (201, False), (250, False)]:
            with self.subTest(ms=elapsed_ms), patch.object(b_operations, "http_node", return_value=(200, b"", {})), \
                    patch.object(b_operations.time, "monotonic_ns", side_effect=[0, elapsed_ms * 1_000_000]):
                self.assertEqual(b_operations._ready_sample(Server(), "n1")["ready"], ok)

    def test_recovery_uses_each_process_start_before_leader_lookup(self):
        def recover(delays, dissent=False):
            nodes = [SimpleNamespace(name=name) for name in ("n1", "n2", "n3")]
            now = [100.0]
            starts = {"n1": 102.0, "n2": 102.1, "n3": 102.2}
            elections = []
            clock = Mock(monotonic=lambda: now[0], monotonic_ns=lambda: round(now[0] * 1e9),
                         time=lambda: now[0] + 1000,
                         sleep=lambda s: now.__setitem__(0, now[0] + s))
            original = True

            def services():
                return [(n, dict(name="kv", state="running", pid=1 if original else 2, restarts=int(not original),
                                 started_at_ms=1 if original else round((1000 + starts[n.name]) * 1000)))
                        for n in nodes]

            def restart(**kw):
                nonlocal original
                original = False
                now[0] = 102.3

            def readiness(ctx, node, service, path, timeout):
                self.assertEqual((service, path, timeout), ("admin", "/readyz", 0.2))
                return (200 if now[0] >= starts[node] + delays[node] else 503), b"", {}

            def elect(*args, **kw):
                elections.append(now[0])
                now[0] = max(now[0], 133.0)
                return {name: {"leader": "n3" if dissent and name == "n3" else "n1"} for name in starts}

            with tempfile.TemporaryDirectory() as temp:
                ctx = Server(out=Path(temp), rebind="leader", cal={}, services=services, restart=restart,
                             bound_node=elect, leader=elect, node_names=lambda: list(starts),
                             http=lambda *a, **kw: (200, b""))
                conn = MagicMock()
                conn.__enter__.return_value = conn
                conn.stats.return_value = Reply(UsedBytes=1024 << 20, LiveKeys=1024)
                conn.get.return_value = Reply(Version=2, Value=b"x")
                ctx.connect = Mock(return_value=conn)
                job = Mock()
                job.result.return_value = {}
                with patch.multiple(b_operations, time=clock, _fill_gib=Mock(), crash=Mock(), until=Mock(),
                                    Job=Mock(return_value=job), recovery_value=Mock(return_value=b"x"),
                                    http_node=readiness, views=elect):
                    b_operations.recover_one_gib(ctx)
                self.assertEqual(conn.get.call_count, 1024)
                self.assertTrue(elections and elections[0] >= 131.2)
                self.assertLess(elections[0], 132.0)
        delays = {"n1": 29, "n2": 29, "n3": 29}
        recover(delays)
        with self.assertRaisesRegex(TestFailure, "n2"):
            recover({**delays, "n2": 31})
        with self.assertRaisesRegex(TestFailure, "REP-004"):
            recover(delays, dissent=True)

    def test_snapshot_overlap_orders_held_operation_and_puts(self):
        for op in ("write", "fsync", "rename"):
            gate = dict(active=True, hit=True, op=op, t_ns=20)
            released = dict(gate, active=False)
            request = dict(sent_ns=10, finished_ns=60, status=0)
            self.assertTrue(b_faults._snapshot_overlap(op, gate, released, request, 30, 40))
            for observation in (dict(request, sent_ns=21), dict(request, finished_ns=39),
                                dict(request, status=200), dict(request, status=409)):
                self.assertFalse(b_faults._snapshot_overlap(op, gate, released, observation, 30, 40))
            self.assertFalse(b_faults._snapshot_overlap(op, gate, released, request, 19, 40))
            self.assertFalse(b_faults._snapshot_overlap(op, gate, released, request, 30, None))
            self.assertFalse(b_faults._snapshot_overlap(op, gate, dict(released, t_ns=21), request, 30, 40))
            self.assertFalse(b_faults._snapshot_overlap(op, dict(gate, hit=False), released, request, 30, 40))

    def test_snapshot_cut_requires_an_inflight_observed_gate(self):
        ctx = Server(seed=42, out=Path("."), bound_node=lambda: "n1", rebind="leader")
        ledger = Mock(writes=0)
        ledger.key.side_effect = lambda i: str(i).encode()
        with patch.multiple(b_faults, seeded_ledger=Mock(return_value=ledger), snapshot=Mock(), blob=Mock(),
                            _cut_snapshot=Mock(return_value=(0, False))):
            with self.assertRaises((Inconclusive, InfraError)):
                b_faults.crash_during_snapshot(ctx)
            b_faults._cut_snapshot.side_effect = [(0, True), (1, False), (0, False)]
            b_faults.crash_during_snapshot(ctx)


if __name__ == "__main__":
    unittest.main()
