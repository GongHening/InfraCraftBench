# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A failed build, case, action or observation costs only the checks that depend on it."""
from argparse import Namespace
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import cases
from cases import CandidateFailure, CaseRunner
from common import Failure, InfraError, Missing
from context import Context
from evaluate import CheckpointBundle, write_results
from evidence import STREAMS, Bundle, Case, load_validator
from observations import http_large
import plan as suite
import single_host
from topology import sha
from verify_faults import coordinator_plan_restart
from verify_ops import resources, runtime_boundary

TESTS = Path(__file__).resolve().parents[1]
GRADING = TESTS / "grading"
TASK = TESTS.parent
SEED = suite.SEEDS[0]
KINDS = ["conformance", "loader", *suite.TRAINING_KINDS, "revision"]


class Temporary(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)


class CollectionTests(Temporary):
    def collect(self, problem=None, **patches):
        """Capture and judge a run without containers. Return the native result and the final receipt."""
        lock_path = GRADING / "runtime-fixture.json"
        lock = json.loads(lock_path.read_text())
        names = [f"{kind}-{SEED}" for kind in KINDS]
        request = dict(nonce="0" * 64, submission_sha256="1" * 64, dataset_manifest_sha256=lock["dataset_manifest_sha256"],
                       cases=[dict(id=name, kind=kind, seed=SEED) for name, kind in zip(names, KINDS)])
        path = self.root / "request.json"
        path.write_text(json.dumps(request))
        with patch.multiple(single_host, **patches), patch("builtins.print"):
            single_host.collect(self.root, TASK / "environment/app", GRADING, None, lock_path, lock,
                                dict(python_realpath="/python"), [[0]], problem, time.monotonic() + 100)
        capture = self.root / "capture"
        context = Context(TASK / "environment/app", self.root)
        context.request = request
        context.bundle = CheckpointBundle(capture, json.loads((capture / "capture.json").read_text()), request,
                                          request["nonce"], request["submission_sha256"], sha(path), lock)
        native = self.root / "native"
        native.mkdir()
        with patch("evaluate.GRADER", GRADING):
            write_results(context, native, request["submission_sha256"], {}, [], submission_run=True)
        receipt = dict(status="INCONCLUSIVE", complete=False, score_valid=False, success=None)
        single_host.apply_evaluation(receipt, single_host.native_result(self.root, GRADING), selection=None,
                                     submission_run=True)
        return context, receipt

    def test_failed_build_is_judged(self):
        started = Mock()
        for name, patches, problem in (
                ("copy", {}, "the submission tree cannot be copied"),
                ("exit", dict(prepare_build=Mock(side_effect=RuntimeError("no container"))), None)):
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                self.root = Path(tmp)
                context, receipt = self.collect(problem, run_case=started, **patches)
                rows = {row["id"]: row for row in receipt["checks"]}
                self.assertEqual(list(rows), [c["id"] for c in json.loads((GRADING / "checks.json").read_text())])
                self.assertEqual((receipt["status"], receipt["success"]), ("FAIL", False))
                self.assertEqual(rows["S20-BLD-001"]["status"], "FAIL")
                self.assertEqual(rows["S20-DEP-001"]["status"], "FAIL")
                self.assertEqual(rows["S20-IMM-001"]["status"], "PASS")
                self.assertTrue((self.root / "capture/build.log").read_text())
        started.assert_not_called()

    def test_one_broken_case_leaves_the_others(self):
        def run_case(case, args, lock, attestation, app, group, work, capture, **_):
            from observations import Observations
            if case["kind"] == "fallback":
                return Observations(capture, case).finish("infra_error", "no network"), None, None
            return Observations(capture, case).finish("collected", None), None, None

        built = dict(log="build.log", duration_s=1, exit_code=0, network_disabled=True, artifacts=[])

        def prepare_build(args, *_):
            (args.out / "build.log").write_text("built\n")
            return built

        context, receipt = self.collect(run_case=run_case, prepare_build=prepare_build)
        self.assertEqual(len(context.bundle.cases), len(KINDS))
        with self.assertRaises(InfraError):
            context.case("fallback", SEED)
        for kind in KINDS:
            if kind != "fallback":
                context.case(kind, SEED)
        self.assertEqual(len(receipt["checks"]), 40)

    def test_topology_failure_is_retried_and_stays_in_its_case(self):
        topology = Mock(environment={}, inspections={})
        topology.init.side_effect = RuntimeError("address pool")
        workload = TASK / "environment/app/workload"
        with patch.object(single_host, "Topology", return_value=topology), patch("builtins.print"):
            record, _, _ = single_host.run_case(
                dict(id="clean", kind="clean", seed=SEED), Namespace(canonical_workload=workload), {},
                dict(python_realpath="/python"), None, [0], self.root, self.root, verify=False, deadline=1)
        self.assertEqual((record["outcome"], topology.init.call_count, topology.close.call_count), ("infra_error", 2, 2))

    def test_partial_evaluation_keeps_finished_checks(self):
        native = self.root / "native"
        native.mkdir()
        (native / "partial-results.json").write_text(json.dumps([dict(id="S20-BLD-001", gate=True, status="PASS", detail="")]))
        checks = {row["id"]: row["status"] for row in single_host.native_result(self.root, GRADING)["checks"]}
        self.assertEqual(len(checks), 40)
        self.assertEqual({name for name, status in checks.items() if status == "PASS"}, {"S20-BLD-001"})

    def test_diagnostics_do_not_change_the_status(self):
        for status, want in (("PASS", ("PASS", True)), ("FAIL", ("FAIL", False)), ("INCONCLUSIVE", ("INCONCLUSIVE", None))):
            receipt = dict(status="INCONCLUSIVE", success=None)
            rows = [dict(id="gate", gate=True, status=status), dict(id="extra", gate=False, status="FAIL"),
                    dict(id="other", gate=False, status="ERROR_INFRA")]
            diagnostics = {"S20-BKP-001": {str(SEED): {"total_step_s": 10, "p99_wait_s": 0.1}}}
            native = dict(checks=rows, performance_diagnostics=diagnostics)
            single_host.apply_evaluation(receipt, native, selection=None, submission_run=True)
            self.assertEqual(receipt["performance_diagnostics"], diagnostics)
            self.assertEqual((receipt["status"], receipt["success"]), want)


class ReceiptTests(Temporary):
    """The command line as the supervisor calls it."""

    def invoke(self, **patches):
        submission = self.root / "submission"
        submission.mkdir()
        (submission / "a").symlink_to("missing")
        out = self.root / "out"
        lock = GRADING / "runtime-fixture.json"
        names = [f"{kind}-{SEED}" for kind in KINDS]

        def evaluator(work, *arguments, role, **_):
            if role != "preflight":
                raise RuntimeError("evaluator container failed")
            (work / "request.json").write_text(json.dumps(dict(
                nonce="0" * 64, cases=[dict(id=n, kind=k, seed=SEED) for n, k in zip(names, KINDS)])))

        defaults = dict(check_host=Mock(return_value=[[0]]), evaluator=evaluator, prepare_runtime=Mock(
            return_value=(None, lock, json.loads(lock.read_text()), dict(python_realpath="/python"))))
        arguments = ["single_host.py", "--repo", ".", "--out", str(out), "--submission", str(submission)]
        with patch.multiple(single_host, **dict(defaults, **patches)), patch.object(sys, "argv", arguments), \
                patch.object(single_host.signal, "signal"), patch("builtins.print") as printed:
            return single_host.main(), out, " ".join(map(str, printed.call_args_list[-1].args))

    def test_unfit_host_ends_before_the_submission(self):
        code, out, line = self.invoke(check_host=Mock(side_effect=RuntimeError("cgroup v2 is not mounted")))
        self.assertEqual(code, 3)
        self.assertIn("cgroup v2 is not mounted", line)
        self.assertFalse((out / "result.json").exists() or (out / "execution/source").exists())

    def test_every_later_failure_leaves_a_complete_receipt(self):
        code, out, _ = self.invoke()
        result = json.loads((out / "result.json").read_text())
        self.assertEqual((code, result["status"], result["success"], result["score_valid"]), (2, "INCONCLUSIVE", None, False))
        self.assertEqual(len({row["id"] for row in result["checks"]}), 40)
        self.assertTrue(all(row["detail"] for row in result["checks"]))
        self.assertIn("execution/capture/build.log", result["evidence"])
        self.assertIn("cannot be copied", (out / "execution/capture/build.log").read_text())


class StreamTests(unittest.TestCase):
    def test_damage_is_limited_to_the_stream(self):
        raw = dict(id="clean", kind="clean", seed=SEED, outcome="collected", reason=None,
                   problems=dict(audit="invalid record"), streams=dict.fromkeys(STREAMS, "empty"), artifacts=[])
        case = Case(SimpleNamespace(text=lambda _: "", stream_validator=lambda _: None), raw)
        with self.assertRaises(Missing):
            case.stream("audit")
        self.assertEqual(case.stream("proxy"), [])

    def test_limits_are_judged_for_cases_that_ended_early(self):
        workload = GRADING / "oracle_workload"
        environment = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
                       "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
        rows = dict(
            tamper=[], audit=[], writes=[dict(node="data-0", path="/data/wren/x")],
            exec=[dict(event="exec", trainer=True, exe="/python", env=environment, argv=["/python", "/opt/idd/train/train.py"],
                       script_sha256=sha(workload / "train.py"))],
            resources=[dict(node="data-0", oom_kills=0, memory_peak=1, data_bytes=1)])
        found = {f"{kind}-{SEED}": Case(None, dict(id=kind, kind=kind, seed=SEED, outcome="agent_fail", reason="stalled"))
                 for kind in KINDS}
        for case in found.values():
            case._streams = rows
        bundle = SimpleNamespace(cases=found, capture=dict(environment=dict(python_realpath="/python")))
        bundle.observed = lambda kind, seed: Bundle.observed(bundle, kind, seed)
        ctx = SimpleNamespace(need_bundle=lambda: bundle)
        for check, stream in ((resources, "resources"), (runtime_boundary, "exec")):
            check(ctx, SEED)
            with patch.dict(rows, {stream: []}), self.assertRaises(Missing):
                check(ctx, SEED)
            with patch.dict(found[f"clean-{SEED}"].raw, outcome="infra_error"), self.assertRaises(InfraError):
                check(ctx, SEED)
        with patch.dict(rows["resources"][0], oom_kills=1), self.assertRaises(Failure):
            resources(ctx, SEED)


class RunnerTests(Temporary):
    def runner(self, **spec):
        topology = SimpleNamespace(ips={"coord": "127.0.0.1", "data-0": "127.0.0.2"}, shared=self.root, run_file=Mock())
        return CaseRunner(topology, self.root, dict(dict(id="case", kind="conformance", seed=SEED), **spec),
                          threading.Event())

    def test_a_failed_action_does_not_end_the_case(self):
        runner = self.runner(actions=[dict(do="deploy_up", timeout_s=1), dict(do="wait_ready", timeout_s=0),
                                      dict(do="worker_stop", node="data-1"), dict(do="exec", id="broken"),
                                      dict(do="http", id="later")])
        runner.up = Mock()
        runner.deployment = Mock(return_value=SimpleNamespace(returncode=124))
        runner.exec_probe = Mock(side_effect=OSError("disk"))
        runner.probe = Mock()
        runner.actions()
        runner.probe.assert_called_once()
        self.assertEqual([(row["kind"], row["detail"]["exit_code"]) for row in runner.obs.rows["lifecycle"]],
                         [("wait_ready", 1), ("worker_stop", 124)])
        self.assertEqual(len(runner.obs.errors), 1)
        runner.up.side_effect = CandidateFailure("no endpoints")
        with self.assertRaises(CandidateFailure):
            runner.actions()
        runner.deadline = 0
        runner.actions()
        runner.probe.assert_called_once()

    def test_deployment_timeout_is_an_exit_code(self):
        runner = self.runner()
        runner.t.deploy = Mock(side_effect=subprocess.TimeoutExpired("deploy.sh", 3, output=b"started\n"))
        self.assertEqual(runner.deployment("down", require=False).returncode, 124)
        self.assertIn(b"started", (self.root / "case/deployment-000.log").read_bytes())
        with self.assertRaises(CandidateFailure):
            runner.deployment("up")

    def test_silent_target_stops_costing_time(self):
        runner = self.runner()
        with patch.object(cases, "http", return_value=(0, {}, b"")) as call:
            for n in range(9):
                runner.probe(dict(id=f"tok-{n}", target="data-0", method="GET", path="/x"))
            self.assertEqual(call.call_count, cases.SILENT_PROBES)
            runner.probe(dict(id="pack-0", target="data-0", method="GET", path="/x"))
            self.assertEqual(call.call_count, cases.SILENT_PROBES + 1)
        self.assertEqual([row["status"] for row in runner.obs.rows["probes"]], [0] * 10)

    def test_ssh_failure_is_not_a_probe_result(self):
        runner = self.runner()
        runner.t.ssh_cmd = Mock()
        action = dict(id="p", node="trainer-0", files={}, env={}, argv=["wrenctl"], launch=False, timeout_s=5)
        with patch.object(runner, "bounded", side_effect=[(255, b"", b"refused"), (0, b"{}", b"")]):
            runner.exec_probe(action)
        self.assertEqual(runner.obs.rows["probes"][0]["exit_code"], 0)
        with patch.object(runner, "bounded", return_value=(1, b"", b"")) as call:
            runner.exec_probe(dict(action, id="q"))
            call.assert_called_once()

    def test_another_proposal_follows_a_publication_that_left_nothing(self):
        runner = self.runner()
        runner.fresh_deployment = runner.publish_and_kill = Mock(return_value=True)
        runner.waiting_loader = Mock()
        action = dict(proposals=["first", "second"], revised="b", timeout_s=1, gate={})
        # The loader of the gate round waits for the first proposal.
        rounds = ("change-1", 404, "second"), ("change-2", 200, "first"), ("gate", 404, "first")
        for label, status, proposal in rounds:
            with self.subTest(label):
                runner.start_coordinator = Mock(return_value=True)
                runner.probe, runner.publish = Mock(return_value=dict(status=status)), Mock()
                runner.interrupted_publication(label, action, 5, {})
                runner.publish.assert_called_once_with(label + "-retry", proposal, 5)
                self.assertEqual([call.args[0]["id"] for call in runner.probe.call_args_list],
                                 [f"{label}{stage}-{name}" for stage in ("", "-after")
                                  for name in ("receipt", "A", "B")])
        runner.start_coordinator, runner.publish = Mock(return_value=False), Mock()
        runner.interrupted_publication("change-3", action, 5, {})
        runner.publish.assert_not_called()

    def test_incomplete_checkpoint_only_damages_the_commits(self):
        runner = self.runner()
        runner.copied = {}
        manifest = json.dumps(dict(world_size=4))
        for step, content in (("24", manifest), ("49", "not JSON"), ("74", None)):
            directory = self.root / "ckpt/job" / step
            directory.mkdir(parents=True)
            for name in cases.CHECKPOINT_FILES:
                if content is not None:
                    (directory / name).write_text(content)
        self.assertEqual(runner.checkpoint_copies("job"), {24})
        self.assertEqual(set(runner.obs.problems), {"commits"})
        self.assertEqual(len(runner.obs.errors), 2)
        self.assertEqual(runner.checkpoint_copies("job"), set())
        runner.job_directory("job")
        self.assertEqual(runner.obs.rows["lifecycle"][0]["detail"]["directories"]["74"], [])

    def test_checkpoint_removed_by_retention_is_no_damage(self):
        runner = self.runner()
        runner.copied = {}
        directory = self.root / "ckpt/job/24"
        directory.mkdir(parents=True)

        def vanish(*_):
            directory.rmdir()
            raise FileNotFoundError("24")

        runner.copy_checkpoint = vanish
        self.assertEqual(runner.checkpoint_copies("job"), set())
        self.assertEqual(runner.obs.problems, {})
        event, = runner.obs.rows["lifecycle"]
        self.assertEqual((event["kind"], event["detail"]["step"]), ("checkpoint_retired", 24))

    def test_damage_is_no_commit_and_its_replacement_is_one(self):
        runner = self.runner()
        runner.copied = {}
        job, weights = self.root / "ckpt/job", bytes(1000)

        def commit(step):
            shutil.rmtree(job / step, ignore_errors=True)
            (job / step).mkdir(parents=True)
            for name in ("model.safetensors", "optim.safetensors", "extra.json"):
                (job / step / name).write_bytes(weights)
            (job / step / "manifest.json").write_text(json.dumps(dict(world_size=4)))

        for step in ("4", "9", "14"):
            commit(step)
        self.assertEqual(runner.checkpoint_copies("job"), {4, 9, 14})
        runner.damage_checkpoints("job", [dict(file="model.safetensors", effect="flip"),
                                          dict(file="manifest.json", effect="truncate")])
        changed = [a ^ b for a, b in zip((job / "14/model.safetensors").read_bytes(), weights, strict=True) if a != b]
        self.assertEqual(changed, [1])
        self.assertEqual(json.loads((job / "14/manifest.json").read_text()), dict(world_size=4))
        for step in ("4", "9"):
            self.assertEqual((job / step / "manifest.json").read_text(), '{"world_')
            self.assertEqual((job / step / "model.safetensors").read_bytes(), weights)
        self.assertEqual(runner.checkpoint_copies("job"), set())
        commit("9")
        self.assertEqual(runner.checkpoint_copies("job"), {9})
        self.assertEqual(sorted(row["artifact"] for row in runner.obs.rows["commits"]),
                         ["case/checkpoints/14", "case/checkpoints/4", "case/checkpoints/9", "case/checkpoints/9-2"])
        self.assertEqual([row["detail"]["step"] for row in runner.obs.rows["lifecycle"]], [14, 9, 4])
        self.assertEqual(runner.obs.problems, {})
        validator, schema = load_validator()
        for stream in ("lifecycle", "commits"):
            for row in runner.obs.rows[stream]:
                validator({"$ref": "#/$defs/" + stream, "$defs": schema["$defs"]}).validate(row)
        with self.assertRaises(CandidateFailure):
            runner.damage_checkpoints("unknown", [])
        commit("4")
        runner.damage_checkpoints("job", [dict(file="model.safetensors", effect="flip"),
                                          dict(file="manifest.json", effect="wrong_world_size")])
        for step in ("4", "9"):
            self.assertEqual(json.loads((job / step / "manifest.json").read_text()), dict(world_size=2))
            self.assertEqual((job / step / "extra.json").read_bytes(), weights)
        self.assertEqual(runner.checkpoint_copies("job"), set())

    def test_failed_resource_sample_is_made_up_by_the_next(self):
        runner = self.runner()
        runner.t.groups = {"coord": self.root, "data-0": self.root}
        runner.node_resources = Mock(side_effect=[OSError("busy"), None, None, None])
        runner.resources()
        self.assertEqual(set(runner.unsampled), {"coord"})
        runner.resources()
        self.assertEqual(runner.unsampled, {})

    def test_partial_deployment_records(self):
        runner = self.runner()
        pid_file = self.root / "data-0/data/wren/worker/worker.pid"
        pid_file.parent.mkdir(parents=True)
        pid_file.write_text("42\n")
        runner.t.root = lambda node: self.root / node
        runner.t.serve_pid = lambda node: 4242 if node == "data-0" else None
        runner.t.deploy = Mock(return_value=SimpleNamespace(returncode=0, stdout=b'{"coordinator": {}}', stderr=b""))
        probe = dict(id="unready-fetch", target="data-0", method="GET", path="/v1/fetch")
        with patch.object(cases, "http", side_effect=[(0, {}, b""), (200, {}, b"ok"), (503, {}, b"{}")]):
            runner.perform(dict(do="deploy_status", id="status-up"))
            runner.perform(dict(do="without_plan", timeout_s=5, probe=probe))
        self.assertFalse(pid_file.exists())
        with patch.object(cases, "http", side_effect=[(0, {}, b""), (0, {}, b""), (200, {}, b"{}"), (503, {}, b"")]):
            runner.perform(dict(do="without_workers", timeout_s=5))
        self.root.joinpath("ckpt/job/24").mkdir(parents=True)
        runner.job_directory("job")
        status, alone, idle, listing = runner.obs.rows["lifecycle"]
        self.assertEqual((status["detail"]["reported"], status["detail"]["live"]["data-0"]), ({"coordinator": {}}, 42))
        self.assertIsNone(status["detail"]["live"]["coord"])
        self.assertEqual(alone["detail"], dict(start_exit=0, healthy=True, stop_exit=0))
        self.assertEqual((idle["detail"]["plan"], idle["detail"]["ready"]), ([0, 200], [0, 503]))
        self.assertEqual(listing["detail"], dict(directories={"24": []}))
        self.assertEqual(runner.obs.rows["probes"][0]["status"], 503)
        validator, schema = load_validator()
        for row in runner.obs.rows["lifecycle"]:
            validator({"$ref": "#/$defs/lifecycle", "$defs": schema["$defs"]}).validate(row)

    def test_malformed_events_do_not_stop_the_sampler(self):
        for body in ("", "[]", '{"events": 3}', '{"events": [1, {"seq": "2"}]}', "[" * 100000):
            self.assertEqual(cases.event_sequence(body), [])
        self.assertEqual(cases.event_sequence('{"events": [{"seq": 4}]}'), [4])


class ConstructionTests(Temporary):
    def observe(self, answers):
        """Play the /v1/plan answers to the runner and return the scrapes before the kill."""
        params = dict(throttle_fraction=.05, kill_progress=.25, kill_worker="data-1", kill_deadline_s=.3)
        topology = SimpleNamespace(ips={"coord": "127.0.0.1", **dict.fromkeys(suite.DATA_NODES, "127.0.0.2")}, run_file=Mock())
        runner = CaseRunner(topology, self.root, dict(id="plan", kind="coord-plan", seed=SEED, params=params), threading.Event())
        runner.proxy = None
        killed = []

        def fault(spec):
            runner.obs.lifecycle(spec["action"], spec["nodes"])
            if spec["action"] == "coord_start" and not killed:
                time.sleep(.1)
            if spec["action"] == "coord_kill":
                killed.append(len(runner.obs.rows["scrapes"]))

        script = iter(answers)
        last = [answers[-1]]
        with patch.object(runner, "fault", side_effect=fault), patch.object(runner, "ready"), \
                patch.object(runner, "probe"), patch.object(cases, "COORDINATOR_START_S", .2), \
                patch.object(cases, "http", side_effect=lambda *a, **k: (*next(script, last[0]),)):
            runner.coordinator_plan()
        return runner, runner.obs.rows["scrapes"][:killed[0]]

    @staticmethod
    def building(indexed, total=8):
        return 503, {}, json.dumps(dict(error="PLAN_BUILDING", progress=dict(indexed_shards=indexed, total_shards=total))).encode()

    def judge(self, rows, final=None):
        plan = SimpleNamespace(summary={}, plan_id="p", keepers=lambda: [])
        lifecycle = [dict(kind="coord_kill", at_ns=10**20)]
        probe = dict(id="plan-after-restart", status=200, body_file="final")
        case = SimpleNamespace(id="coord-plan", stream={"scrapes": rows, "probes": [probe]}.__getitem__)
        run = SimpleNamespace(case=case, lifecycle=lambda _: lifecycle, check_exact=Mock(), max_steps=60)
        bundle = SimpleNamespace(text=lambda _: json.dumps(final or dict(plan={}, plan_id="p", keepers=[])))
        with patch("verify_faults.Run", return_value=run):
            return coordinator_plan_restart(SimpleNamespace(need_plan=lambda: plan, need_bundle=lambda: bundle), SEED)

    def test_fast_construction_is_observed(self):
        # The state lasts for a few polls only and the plan is complete before start-coord returns.
        runner, before = self.observe([(0, {}, b""), self.building(0), self.building(1), (200, {}, b"{}")])
        self.assertEqual([row["status"] for row in before], [0, 503, 503, 200])
        self.judge(before)

    def test_kill_follows_a_quarter_of_the_shards(self):
        _, before = self.observe([self.building(0), self.building(1), self.building(2), self.building(3)])
        self.assertEqual(len(before), 3)

    def test_malformed_progress_is_a_violation(self):
        _, before = self.observe([(503, {}, b"no JSON"), (503, {}, b"[]"), (503, {}, b'{"progress": {"total_shards": "x"}}')])
        self.assertGreater(len(before), 3)
        with self.assertRaises(Failure):
            self.judge(before)

    def test_missing_state_is_a_violation_and_silence_is_missing_evidence(self):
        for status, error in ((200, Failure), (0, Missing)):
            row = dict(target="coord", path="/v1/plan", status=status, body="{}", at_ns=1)
            with self.assertRaises(error):
                self.judge([row])


class LargeBodyTests(unittest.TestCase):
    def serve(self, read):
        """A server that answers 413 after it has read this many body bytes, and closes."""
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)

        def run():
            peer, _ = listener.accept()
            with peer:
                data = b""
                while b"\r\n\r\n" not in data:
                    data += peer.recv(1)
                left = read
                while left:
                    left -= len(peer.recv(min(left, 65536)))
                peer.sendall(b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")

        threading.Thread(target=run, daemon=True).start()
        return listener.getsockname()

    def test_answer_survives_every_way_to_refuse(self):
        size = (1 << 20) + 1
        for read in (0, size - 1, size):
            with self.subTest(read=read):
                self.assertEqual(http_large(self.serve(read), "/v1/tokenize", size, 10)[0], 413)


if __name__ == "__main__":
    unittest.main()
