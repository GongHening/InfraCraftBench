"""An observation that fails costs only what depends on it, and says whether the platform or the evaluator missed it."""
from contextlib import contextmanager
from http.client import IncompleteRead
import itertools
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

from jsonschema import Draft202012Validator

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import grader
    import plan
    import verify
    from multinode import multinode_cases as cases
    from multinode import multinode_driver as driver
    from multinode import multinode_loader as loader
    from multinode import multinode_probe as probe
    from multinode import multinode_queries as queries
    from multinode import multinode_training as training
    from multinode.multinode_probe import SubmissionFailure
finally:
    del sys.path[:2]


class FieldTests(unittest.TestCase):
    def test_reason_reaches_the_check_that_reads_the_field(self):
        data = training.Observed(events=[1])
        with data.observing("groups"):
            raise OSError("trace lost")
        with data.observing("logs", "metrics"):
            raise SubmissionFailure("logs query failed with HTTP 500")
        with data.observing("recoveries"):
            data["recoveries"] = data["groups"]
        case = verify.Case(id="a", **data, unobserved=data.unobserved, violations=data.violations)
        self.assertEqual(verify.need(case, "events"), [1])
        with self.assertRaisesRegex(verify.MissingEvidence, "^groups: OSError: trace lost"):
            case["groups"]
        with self.assertRaisesRegex(verify.MissingEvidence, "recoveries.*trace lost"):
            verify.need(case, "recoveries")
        with self.assertRaisesRegex(verify.Failure, "HTTP 500"):
            verify.need(case, "metrics")

    def test_failed_and_missing_cases_are_told_apart(self):
        plans = verify.cases()[:3]
        rows = [dict(id=plan["id"], config=plan["job"], kind=plan["kind"], outcome=outcome, reason="r")
                for plan, outcome in zip(plans, ("collected", "agent_fail", "infra_error"))]
        evidence = verify.Evidence(None, None, capture={"deployment": {"build_exit_code": 0}, "cases": rows})
        evidence.expected = {plan["id"]: plan for plan in plans}
        self.assertEqual([case["id"] for case in evidence.all_cases("single")], [plans[0]["id"]])
        self.assertEqual((len(evidence.failed), len(evidence.missing)), (1, 1))


class CaseIsolationTests(unittest.TestCase):
    def test_each_case_keeps_its_own_outcome(self):
        def collect(args, request, plan, root, app, network, runtime, seen, *, cpus):
            case, kind = seen["case"], plan["id"]
            if kind == "lost":
                raise KeyError("observer")
            if kind == "refused":
                raise SubmissionFailure("worker-0 failed to start")
            case.update(outcome="collected", value=float("nan") if kind == "nan" else 1)
            if kind == "cleanup":
                raise RuntimeError("container was not removed")

        @contextmanager
        def network():
            yield Mock()

        plans = [{"id": name, "job": {}, "kind": "single"} for name in ("lost", "refused", "nan", "cleanup", "good")]
        with tempfile.TemporaryDirectory() as root, patch.object(cases, "collect_terminal_case", collect), \
                patch.object(driver, "Network", network), patch.object(driver, "case_cpu_pools", lambda: [None]), \
                patch("builtins.print"):
            seen = driver.observe_cases(None, None, plans, Path(root), None, None)
        rows = {row["case"]["id"]: row["case"] for row in seen}
        self.assertEqual([row["outcome"] for row in rows.values()],
                         ["infra_error", "agent_fail", "infra_error", "collected", "collected"])
        self.assertIn("container was not removed", rows["cleanup"]["cleanup_error"])

    def test_coverage_skips_cases_without_audit_records(self):
        with tempfile.TemporaryDirectory() as root:
            case = {"id": "a", "outcome": "collected", "job_id": "j", "status_trace": "t", "status_history": [1]}
            driver.publish_coverage(Path(root), [case, {"id": "b", "outcome": "infra_error"}])
            self.assertEqual(len((Path(root) / "coverage.jsonl").read_text().splitlines()), 1)


class PhaseTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "app").mkdir()
        (self.root / "out").mkdir()
        (self.root / "lock.json").write_text('{"wheel_sha256": {}}')
        request = {**plan.request(), "nonce": "0" * 64, "submission_sha256": "0" * 64}
        (self.root / "request.json").write_text(json.dumps(request))
        self.request = request
        self.args = SimpleNamespace(request=self.root / "request.json", runtime_lock=self.root / "lock.json",
                                    submission=self.root / "app", out=self.root / "out", dataset=None,
                                    canonical_workload=None)

    def capture(self, exit_code=0, **observers):
        node = MagicMock()
        node.__enter__.return_value.command.return_value = {"exit_code": exit_code, "stdout": "", "stderr": ""}
        case = {"id": "a", "config": {}, "kind": "single", "job_id": "", "outcome": "agent_fail", "reason": "r"}
        seen = [{"case": case, "ready": [1], "rejected": [{"pid": 1}]}]
        with patch.object(driver, "Network", MagicMock()), patch.object(driver, "Node", return_value=node), \
                patch.object(driver.os, "chown"), patch.dict(driver.os.environ, {"CB_F3_RUNTIME": str(self.root)}), \
                patch.object(driver, "observe_cases", return_value=seen), \
                patch.object(probe, "collect_probes", observers.get("probes", Mock())), \
                patch.object(loader, "collect_loaders", observers.get("loaders", Mock())):
            capture = driver.capture_build(self.args)
        schema = json.loads((HERE / "grading/evidence.schema.json").read_text())
        Draft202012Validator(schema).validate(capture)
        return capture

    def test_later_phases_run_after_a_failed_one(self):
        capture = self.capture(probes=Mock(side_effect=SubmissionFailure("worker-0 failed to start")),
                               loaders=Mock(side_effect=OSError("no loop device")))
        self.assertEqual(capture["deployment"]["failure"], "worker-0 failed to start")
        self.assertEqual(capture["deployment"]["selftest"]["exit_code"], 0)
        self.assertEqual(capture["probe_errors"], [{"id": "loader", "error": "OSError: no loop device"}])
        self.assertEqual((len(capture["cases"]), len(capture["tamper_events"])), (1, 1))

    def test_failed_build_ends_the_experiment(self):
        capture = self.capture(exit_code=1)
        self.assertEqual((capture["deployment"]["build_exit_code"], capture["cases"]), (1, []))

    def test_each_probe_keeps_its_own_result(self):
        rejected, storage = [], SimpleNamespace(keep_work_image=True)
        controller = SimpleNamespace(command=Mock(return_value={"exit_code": 5, "stdout": "", "stderr": ""}))

        @contextmanager
        def started(*args, **kwargs):
            yield {"controller": controller}, SimpleNamespace(rejected=rejected), storage
            rejected.append({"pid": 1})

        def recover(*args):
            args[-1]["partition"] = {}
            raise RuntimeError("cancel failed")

        capture = {"deployment": {}, "probe_errors": [], "environment": {"lock": {}}, "recovery_trials": {}}
        rows = [{"api_url": "http://c", "node_probes": {}}]
        with patch.object(probe, "started_nodes", started), \
                patch.object(probe, "readiness", side_effect=[SubmissionFailure("status exited 1"), rows]), \
                patch.object(probe, "mounted_environment", side_effect=OSError("gone")), \
                patch.object(probe, "invalid_jobs", return_value=([1], [{"id": "x", "error": "y"}])), \
                patch.object(probe, "protocol_probes", return_value=([2], [3], [4], {"job_id": "j"})), \
                patch("multinode.multinode_trials.recovery_trials", recover):
            probe.collect_probes(self.args, self.request, capture, None, None, None, None)
        self.assertEqual(capture["deployment"], {"failure": "status exited 1", "readiness": rows})
        self.assertEqual([row["id"] for row in capture["probe_errors"]], ["environment", "x", "recovery"])
        self.assertEqual((capture["invalid_jobs"], capture["http_error_probes"]), ([1], [4]))
        self.assertEqual(capture["recovery_trials"], {"partition": {}})
        self.assertEqual(capture["unavailable_probe"]["exit_code"], 5)
        self.assertEqual(capture["tamper_events"], [{"pid": 1}])


class FinishTests(unittest.TestCase):
    """The observers are stand-ins; what counts is which fields a failed one takes with it."""

    def finish(self, *, trace_launches=False, **changes):
        root = Path("/capture")
        live = object.__new__(training.LiveTraining)
        source = Mock(iterdir=lambda: [Path("9"), Path("final.safetensors")])
        rank = {"pid": 1, "start_time_ticks": 2, "job_id": "j", "attempt_id": "a"}
        live.__dict__.update(
            audit=SimpleNamespace(lock=threading.Lock(), attempts={(1, 2): rank}, rows=[], out=root / "audit"),
            checkpoints=Mock(source=source, out=root / "survey"), capture_dir=root, controller=None, origin="http://c",
            job="j", kind="single", world=2, measure_gradients=True, nodes={}, network=Mock(), clean=None,
            trace_launches=trace_launches, audit_timing=Mock(output=root / "send", tasks=[]),
            traffic=Mock(anchors=[]), sockets=None, gloo=None,
            output=Mock(directory=root / "pipes", interruptions=[], untraced=[]), parser=Mock(output=root / "parser"),
            collectives=Mock(output=root / "collectives"), _file_events=lambda: [], _groups=lambda attempts: ["group"],
            _copy_final=lambda fs, faults: {"snapshot": "final"})
        live.checkpoints.finish.return_value = {"views": [{"http_steps": [9]}]}
        live.checkpoints.inspect.return_value = [9], []
        live.output.finish.return_value = []
        live.traffic.finish.return_value = root / "packets"
        stand_ins = {
            "attach_durability": Mock(return_value=[{"durable_ns": 1}]), "bind_recovery": Mock(return_value=([], [])),
            "metadata_publications": Mock(return_value=[]), "page_all": Mock(return_value=[]),
            "query_snapshot": Mock(return_value={"metrics": [], "events": [], "logs": [], "prometheus": "", "read_pairs": []}),
            "restart_controller": Mock(return_value={"metrics": [], "events": [], "prometheus": ""}),
            "inventory": Mock(return_value=["j"]), "http": Mock(return_value=(200, {"state": "SUCCEEDED"})),
            "worker_intervals": Mock(return_value=([], [])), "process_birth_clock": Mock(),
            "gradient_collectives": Mock(return_value=[]), "tcp_packets": Mock(return_value=[]), **changes}
        with patch.multiple(training, **stand_ins), patch.object(training.time, "sleep"):
            return live.finish([{"at_ns": 0, "value": {"state": "SUCCEEDED"}}],
                               SimpleNamespace(faults=[], rows=lambda: []))

    def test_complete_observation(self):
        data = self.finish()
        self.assertEqual((data.unobserved, data.violations), ({}, {}))
        self.assertEqual(data["retention"]["entries"], ["9", "final.safetensors"])
        self.assertEqual((data["known_job_states"], data["groups"]), (["SUCCEEDED"], ["group"]))
        self.assertNotIn("launch_execs", data)

    def test_relaunch_collects_launch_events(self):
        launches = Mock(return_value=[{"pid": 1}])
        data = self.finish(trace_launches=True, launch_execs=launches)
        launches.assert_called_once()
        self.assertEqual(data["launch_execs"], launches.return_value)

    def test_failed_observers_take_only_their_dependents(self):
        data = self.finish(worker_intervals=Mock(side_effect=OSError("x")), tcp_packets=Mock(side_effect=OSError("x")))
        self.assertEqual(set(data.unobserved), {"overlapping_worker_intervals", "native_worker_separations",
                                                "gradient_collectives"})
        data = self.finish(attach_durability=Mock(side_effect=SubmissionFailure("no directory flush")))
        self.assertEqual(data.violations["commits"], "no directory flush")
        self.assertEqual(set(data.violations), {"commits", "retention", "restore_reads", "recoveries"})
        self.assertIn("metrics", data)

    def test_unavailable_api_after_the_job_is_the_platforms_failure(self):
        data = self.finish(restart_controller=Mock(side_effect=SubmissionFailure("controller did not become ready")))
        self.assertEqual(set(data.violations), {"diagnostic_restart", "metrics_after_runner_restart",
                                                "events_after_runner_restart", "prometheus_after_runner_restart"})


class TerminalTests(unittest.TestCase):
    def collect(self, reply, *, submit=0, final=True, finish=None, timeout=600, case_id="single-17-w1"):
        planned = next(row for row in plan.cases() if row["id"] == case_id)
        node = {"pids": [1], "health_status": 200, "ready_status": 200, "health_body": {"ok": True},
                "ready_body": {"ok": True}, "api_url": "http://192.0.2.1:9"}
        ready = [{**node, "node_probes": {"controller": node, "worker-3": node}}]
        accepted = {"exit_code": submit, "stdout": '{"job_id": "j"}', "stderr": ""}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "lock.json").write_text("{}")
            library = root / "venv/lib/python3/site-packages/torch/lib/libtorch_cpu.so"
            library.parent.mkdir(parents=True)
            library.touch()
            if final:
                (root / "data/ckpt/j").mkdir(parents=True)
                (root / "data/ckpt/j/final.safetensors").touch()
            storage = SimpleNamespace(data=root / "data", keep_work_image=True, gates=[])
            audit = SimpleNamespace(lock=threading.Lock(), attempts={}, rejected=[], out=root / case_id / "audit")
            nodes = MagicMock()
            started = MagicMock()
            started.return_value.__enter__.return_value = nodes, audit, storage
            started.return_value.__exit__.return_value = False
            live, survey, gloo = MagicMock(), MagicMock(), MagicMock()
            live.return_value.__enter__.return_value.finish.side_effect = finish or (
                lambda history, *rest: training.Observed(status_history=history, attempts=[]))
            survey.return_value.__enter__.return_value.finish.return_value = {"snapshots": []}
            gloo.return_value.__enter__.return_value.snapshot.return_value = []
            seen = {"case": {"id": case_id, "config": planned["job"], "kind": planned["kind"], "job_id": "",
                             "outcome": "infra_error", "reason": "the case did not end"}, "ready": [], "rejected": []}
            args = SimpleNamespace(out=root, runtime_lock=root / "lock.json", dataset=None, canonical_workload=root / "w")
            request = {"case_timeout_seconds": timeout, "extra_seconds_per_fault": 0}
            clock = itertools.count(1, 10**9)
            with patch.multiple(cases, started_nodes=started, readiness=Mock(return_value=ready), LiveTraining=live,
                                CheckpointSurvey=survey, GlooTrace=gloo, stage_input=Mock(), http=Mock(side_effect=reply),
                                submit_job=Mock(return_value=(accepted, [])), worker_processes=Mock(return_value=[]),
                                mounted_environment=Mock(return_value={}), http_all=Mock(return_value=["row"]),
                                restart_controller=Mock(return_value={"events": []}), inventory=Mock(return_value=["j"])), \
                    patch.object(cases.time, "sleep"), patch.object(cases.time, "monotonic_ns", lambda: next(clock)):
                cases.collect_terminal_case(args, request, planned, root, None, None, root, seen)
        case = seen["case"]
        json.dumps(case)
        if case["outcome"] != "infra_error":
            schema = json.loads((HERE / "grading/evidence.schema.json").read_text())["properties"]["cases"]["items"]
            Draft202012Validator(schema).validate(case)
        return case

    def reply(self, state):
        return lambda *args: (200, {"state": state, "error": {"code": "RENDEZVOUS_TIMEOUT"}})

    def test_succeeded_job_is_collected(self):
        self.assertEqual(self.collect(self.reply("SUCCEEDED"))["outcome"], "collected")

    def test_failures_of_the_platform(self):
        def unreachable(*args):
            raise OSError("connection refused")

        for reason, arguments in (("rejected", {"reply": self.reply("SUCCEEDED"), "submit": 2}),
                                  ("ended in FAILED", {"reply": self.reply("FAILED")}),
                                  ("without a final model", {"reply": self.reply("SUCCEEDED"), "final": False}),
                                  ("HTTP 500", {"reply": lambda *args: (500, {})}),
                                  ("unavailable for 30 seconds", {"reply": unreachable}),
                                  ("unavailable for 30 seconds", {"reply": lambda *args: (200, {"error": 1})}),
                                  ("case deadline", {"reply": self.reply("RUNNING"), "timeout": .05})):
            with self.subTest(reason=reason):
                case = self.collect(**arguments)
                self.assertEqual(case["outcome"], "agent_fail")
                self.assertIn(reason, case["reason"])

    def test_failed_gang_is_collected_with_its_events(self):
        states = itertools.chain(["RUNNING"], itertools.repeat("FAILED"))
        case = self.collect(lambda *args: self.reply(next(states))(), case_id="gang-capacity-17")
        self.assertEqual((case["outcome"], case["events"], case["error_code"]),
                         ("collected", ["row"], "RENDEZVOUS_TIMEOUT"))


class ProbeTests(unittest.TestCase):
    def test_runtime_checks_resolved_mount_identity_and_permissions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runtime = root / "opt/tools/torch-venv"
            runtime.mkdir(parents=True)
            (root / "opt/infracraftbench").symlink_to("tools", target_is_directory=True)
            with patch.object(Path, "read_text", return_value="mnt_id:\t27\n"):
                target = "/opt/tools/torch-venv"
                mounts = {"27": (target, ["ro"]), "41": (target, ["rw"])}
                self.assertTrue(probe.readonly_runtime(root, runtime, mounts))
                self.assertFalse(probe.readonly_runtime(root, root, mounts))
                self.assertFalse(probe.readonly_runtime(root, runtime, {}))
                self.assertFalse(probe.readonly_runtime(root, runtime, {"27": ("/opt", ["ro"])}))
                mounts.update({"27": (target, ["rw"]), "41": (target, ["ro"])})
                self.assertFalse(probe.readonly_runtime(root, runtime, mounts))

    def test_process_that_exits_while_it_is_read(self):
        def read_text(path):
            if path.parent.name == "7":
                raise ProcessLookupError(3, "No such process")
            return "Name:\tpython3\nNSpid:\t8\t2\n"

        with patch.object(queries.Path, "read_text", read_text):
            self.assertEqual(queries.daemon_pid(SimpleNamespace(pids=lambda: [7, 8]), 2), 8)

    def test_slow_deploy_command_is_a_failed_command(self):
        node = SimpleNamespace(command=Mock(side_effect=subprocess.TimeoutExpired("deploy.sh", 20)))
        self.assertEqual(probe.deploy(node, "stop", 20)["exit_code"], 124)

    def test_http_bodies(self):
        for payload, expected in ((b'{"a": 1}', {"a": 1}), (b'{"a": NaN}', '{"a": NaN}'), (b"1e999", "1e999")):
            with self.subTest(payload=payload), patch.object(probe, "HTTPConnection") as connection:
                connection.return_value.getresponse.return_value = Mock(status=200, read=lambda size: payload)
                self.assertEqual(probe.http("http://192.0.2.1:1", "GET", "/"), (200, expected))
        with patch.object(probe, "HTTPConnection") as connection:
            connection.return_value.getresponse.side_effect = IncompleteRead(b"")
            with self.assertRaises(OSError):
                probe.http("http://192.0.2.1:1", "GET", "/")


class GraderTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def test_submission_with_a_symlink_fails_every_check(self):
        submission = self.root / "submission"
        submission.mkdir()
        (submission / "link").symlink_to("/etc/passwd")
        done = subprocess.run([sys.executable, "-B", str(HERE / "grading/grader.py"), "--submission", str(submission),
                               "--out", str(self.root / "out")], capture_output=True, text=True)
        result = json.loads((self.root / "out/result.json").read_text())
        self.assertEqual((done.returncode, result["status"]), (1, "FAIL"), result["infrastructure"])
        self.assertEqual({(row["status"], row["detail"]) for row in result["checks"]},
                         {("FAIL", "submission symlink not allowed: link")})

    def test_replay_gets_one_more_attempt(self):
        python = self.root / "python"
        python.write_text('#!/bin/sh\necho run >> "$COUNT"\n[ "$(wc -l < "$COUNT")" -ge "$GOOD" ] || exit 1\n'
                          'while [ "$1" != --out ]; do shift; done\n'
                          'echo \'{"seed": 1, "max_steps": 1, "world_size": 1, "steps": [0]}\' > "$2"\n')
        python.chmod(0o755)
        args = SimpleNamespace(out=self.root, python=python, dataset=self.root, runtime_lock=python, reference_cache=None)
        for good, runs in (("1", 1), ("2", 2), ("3", 2)):
            count = self.root / ("count-" + good)
            replay = lambda: grader.observe_replay(args, 1, 1, 1, {"COUNT": str(count), "GOOD": good})
            with self.subTest(good=good), patch.dict(grader.os.environ, {"CB_F3_D3_CPUSET": ""}):
                if good == "3":
                    with self.assertRaisesRegex(RuntimeError, "reference replay 1/1/w1 unavailable"):
                        replay()
                else:
                    self.assertEqual(replay()["steps"], [0])
                self.assertEqual(len(count.read_text().splitlines()), runs)


if __name__ == "__main__":
    unittest.main()
