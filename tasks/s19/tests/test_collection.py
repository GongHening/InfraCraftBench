# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A failed step costs only the checks that need it. No Docker, processes or signals to other programs."""
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import capture_case
import cluster as cluster_module
from cluster import Cluster, Docker, ROLES
from observe import Observer
import single_host

JOB = "j-0123456789ab"


class FakeCluster:
    """The public API of a job that is finished when it is first polled."""
    broken = {}

    def __init__(self, docker, runtime, app, directory, **_):
        self.directory, self.proxy = directory, None
        self.shared = directory / "shared"
        self.shared.mkdir()
        self.audit_mounts, self.info, self.starts, self.stops, self.idle_pids = {}, {}, {}, {}, {}

    def provision(self):
        self.info = {role: {"address": role, "root_read_only": True,
                            "mounts": [{"destination": "/shared", "rw": True}, {"destination": "/opt/app", "rw": False},
                                       {"destination": "/data/heron", "rw": True}]} for role in ROLES}

    def deploy(self, role, action):
        code, output = self.broken.get((role, action), (0, json.dumps({"ready": True, "daemon_pid": 7})))
        return {"started_ns": 1, "at_ns": 2, "exit_code": code, "output": output, "remaining_pids": []}

    def start(self):
        self.starts = {role: self.deploy(role, "start") for role in ROLES}
        return [role for role, row in self.starts.items() if row["exit_code"]]

    def http(self, path, *, method="GET", body=None, raw=False, role="controller"):
        path = path.split("?")[0]
        answers = {("POST", "/v1/jobs"): (201, {"job_id": JOB, "state": "PENDING"}),
                   ("GET", "/v1/jobs"): (200, {"jobs": [{"job_id": JOB}]}),
                   ("GET", f"/v1/jobs/{JOB}"): (200, {"state": "SUCCEEDED"}),
                   ("GET", f"/v1/jobs/{JOB}/events"): (200, {"events": [{"seq": 1}], "next_after": None}),
                   ("GET", f"/v1/jobs/{JOB}/checkpoints"): (200, {"checkpoints": []}),
                   ("GET", "/metrics"): (200, "")}
        status, document = self.broken.get((method, path), answers.get((method, path), (404, {})))
        return {"at_ns": time.monotonic_ns(), "status": status, "body": document}

    def close(self):
        if "close" in self.broken:
            raise subprocess.TimeoutExpired("docker top", 60)
        self.stops = {role: [self.deploy(role, "stop")] * 2 for role in ROLES}

    def cleanup(self):
        pass


class FakeObserver(Observer):
    broken = {}

    def setup(self):
        pass

    def start(self):
        self.cgroups = {}

    def memory(self):
        return [{"node": role, "peak_bytes": 1, "oom_kills": 0, "source": "memory.peak", "max_sample_gap_ms": 0,
                 "samples": 1} for role in ROLES]

    def checkpoint_inventory(self, job, local_spec=None):
        if "inventory" in self.broken:
            raise ValueError("checkpoint file is not regular")
        return {"at_ns": 1, "manifests": [], "shard_dirs": [], "tmp_files": []}


class CaseCollection(unittest.TestCase):
    def collect(self, *, cluster=None, observer=None, **plan):
        with tempfile.TemporaryDirectory() as name:
            raw = Path(name)
            plan = {"id": "pp", "seed": 1, "kind": "pipeline", "spec": {"name": "x"}, "faults": [],
                    "timeout_seconds": 30, "quiescence_seconds": 0, **plan}
            with (patch.object(capture_case, "Cluster", FakeCluster), patch.object(capture_case, "Observer", FakeObserver),
                  patch.object(FakeCluster, "broken", cluster or {}), patch.object(FakeObserver, "broken", observer or {}),
                  patch.object(capture_case, "observe_readiness", return_value=[])):
                case, _ = capture_case.run_case(None, None, None, raw, plan, [])
            capture = {"cases": [case], "api_probes": [], "reference_pairs": []}
            return case, single_host.seal(raw, capture)["cases"][0]

    def test_complete_case(self):
        _, case = self.collect()
        self.assertEqual((case["outcome"], case["gaps"], case["job_id"]), ("collected", {}, JOB))
        self.assertEqual(set(case["deployment"]["resources"]), set(ROLES))
        self.assertEqual(len(case["events_pages"]), 3)

    def test_start_output_that_is_not_json(self):
        _, case = self.collect(cluster={("worker-1", "start"): (0, "ready!")})
        self.assertEqual((case["outcome"], case["gaps"]), ("collected", {}))
        starts = {row["node"]: row for row in case["deployment"]["start"]}
        self.assertIsNone(starts["worker-1"]["status_json"])
        self.assertEqual(starts["worker-1"]["output"], "ready!")

    def test_failed_start_keeps_the_deployment_record(self):
        _, case = self.collect(cluster={("worker-1", "start"): (124, "")})
        self.assertEqual((case["outcome"], case["reason"]), ("agent_fail", "deploy.sh start failed on worker-1"))
        self.assertEqual(len(case["deployment"]["stops"]), 2)

    def test_malformed_answers(self):
        events = f"/v1/jobs/{JOB}/events"
        for broken in ({("GET", events): (200, {"events": 5})}, {("GET", events): (200, [])},
                       {("GET", events): (200, {"events": [1], "next_after": 0})},
                       {("GET", f"/v1/jobs/{JOB}/checkpoints"): (0, "refused")},
                       {("GET", f"/v1/jobs/{JOB}/checkpoints"): (200, {"checkpoints": [3]})}):
            with self.subTest(broken=broken):
                self.assertEqual(self.collect(cluster=broken)[1]["outcome"], "collected")
        for answer in ((0, "refused"), (500, "text"), (201, []), (201, {"job_id": "../../etc"})):
            with self.subTest(answer=answer):
                _, case = self.collect(cluster={("POST", "/v1/jobs"): answer})
                self.assertEqual(case["outcome"], "agent_fail")
                self.assertIn("submit answered", case["reason"])

    def test_job_without_a_terminal_state(self):
        for state in ("RUNNING", ["SUCCEEDED"]):
            _, case = self.collect(cluster={("GET", f"/v1/jobs/{JOB}"): (200, {"state": state})}, timeout_seconds=0.2)
            self.assertEqual((case["outcome"], case["reason"]), ("agent_fail", "no terminal state within 0.2 s"))
            self.assertTrue(case["events_final"])

    def test_step_errors_become_gaps(self):
        case, _ = self.collect(observer={"inventory": True})
        self.assertEqual(case["outcome"], "collected")
        self.assertEqual(set(case["gaps"]), {"inventory", "commits"})
        self.assertNotIn("inventory", case)
        case, _ = self.collect(cluster={"close": True})
        self.assertIn("TimeoutExpired", case["gaps"]["stops"])
        self.assertNotIn("stops", case["deployment"])
        with patch.object(capture_case.Faults, "visit", side_effect=OSError("gone")):
            case, _ = self.collect()
        self.assertEqual((case["outcome"], case["gaps"]["faults"]), ("collected", "OSError: gone"))
        self.assertNotIn("faults", case)
        with patch.object(FakeCluster, "provision", side_effect=OSError("no network")):
            case, _ = self.collect()
        self.assertEqual((case["outcome"], case["reason"]), ("infra_error", "OSError: no network"))

    def test_malformed_field_leaves_the_others(self):
        case, sealed = self.collect()
        with tempfile.TemporaryDirectory() as name:
            admission = single_host.Admission(Path(name))
            deep = []
            for _ in range(100_000):
                deep = [deep]
            changed = {**sealed, "status_history": [{"at_ns": -1}], "events_final": float("inf"),
                       "checkpoint_views": deep, "gaps": {}}
            for field in ("audit_path", "fs_path", "p2p_path", "metrics_path"):
                changed.pop(field)
            admission.case(changed)
            del deep
        self.assertEqual(set(changed["gaps"]), {"status_history", "events_final", "checkpoint_views"})
        self.assertEqual(changed["job_id"], JOB)


class Observation(unittest.TestCase):
    def receive(self, payload, **register):
        observer = Observer(None, None)
        stage = {"role": "stage", "imports": [], "env": {"HERON_JOB_ID": JOB, "HERON_ATTEMPT_ID": "a", "HERON_STAGE": "1"}}
        ours, theirs = socket.socketpair()
        theirs.sendall(payload)
        theirs.close()
        with patch.object(observer, "register", **(register or {"return_value": stage})):
            observer.receive(ours, "worker-1", "telemetry")
        return [row["kind"] for row in observer.hooks], observer.rejections

    def test_a_killed_stage_is_not_tampering(self):
        self.assertEqual(self.receive(b'{"kind": "send"}\n{"kind": "re'), (["send"], []))
        for error in (FileNotFoundError(), ProcessLookupError()):
            self.assertEqual(self.receive(b"", side_effect=error), ([], []))

    def test_malformed_records_are_reported(self):
        for payload in (b"[]\n", b'{"kind": NaN}\n', b"{}\n", b"x" * 70_000 + b"\n"):
            with self.subTest(payload=payload[:12]):
                self.assertEqual([len(rows) for rows in self.receive(payload)], [0, 1])

    def test_sampling_survives_a_refused_process(self):
        with tempfile.TemporaryDirectory() as name:
            Path(name, "cgroup.procs").write_text("11\n")
            observer = Observer(None, None)
            observer.cgroups = {"worker-0": Path(name)}
            with patch.object(observer, "register", side_effect=ValueError("stage 11 has no attempt identity")):
                observer.tick()
                observer.tick()
            self.assertEqual([row["channel"] for row in observer.rejections], ["exec"])
            self.assertEqual(observer.daemon("worker-0", 1), None)

    def test_corruption_waits_for_the_manifest(self):
        with tempfile.TemporaryDirectory() as name:
            observer = SimpleNamespace(cluster=SimpleNamespace(shared=Path(name)))
            faults = capture_case.Faults({"faults": [{"id": "f0"}]}, observer, JOB)
            faults.flip({"id": "f0", "checkpoint_step": 7}, None)
            self.assertEqual((len(faults.pending), faults.rows), (1, []))


class Transport(unittest.TestCase):
    def ask(self, payload, *, length=None):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload) if length is None else length))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *_):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.handle_request, daemon=True).start()
        target = SimpleNamespace(info={"controller": {"address": "127.0.0.1"}})
        opened = cluster_module.Request
        with patch.object(cluster_module, "Request", lambda url, **kwargs: opened(
                url.replace(":7400", f":{server.server_port}"), **kwargs)):
            try:
                return Cluster.http(target, "/x")
            finally:
                server.server_close()

    def test_answers(self):
        self.assertEqual(self.ask(b'{"a": 1}')["body"], {"a": 1})
        for payload in (b"{", b"\xff", b'{"a": NaN}', b'{"a": 1e999}', b"[" * 100_000):
            with self.subTest(payload=payload[:12]):
                answer = self.ask(payload)
                self.assertEqual((answer["status"], type(answer["body"])), (200, str))
        self.assertEqual(self.ask(b"{}", length=50)["status"], 0)

    def test_engine_error_is_retried_and_a_timeout_is_not(self):
        with patch.dict(os.environ, {"CB_SINGLE_HOST_RUN": "x", "CB_DOCKER": "false"}):
            docker = Docker()
        with patch.object(Docker, "remove"), patch.object(Docker, "bounded", side_effect=[(125, "busy"), (0, "ok")]):
            self.assertEqual(docker.run("n", "image", timeout=1), (0, "ok"))
        with patch.object(Docker, "remove"), patch.object(Docker, "bounded", return_value=(124, "")) as call:
            self.assertEqual(docker.run("n", "image", timeout=1)[0], 124)
            self.assertEqual(call.call_count, 1)
        docker.command = ["sh", "-c", "printf 'half\\377'; sleep 5"]
        self.assertEqual(docker.bounded(timeout=0.3), (124, "half\ufffd"))


class Run(unittest.TestCase):
    def setUp(self):
        self.enterContext(redirect_stdout(io.StringIO()))
        self.errors = self.enterContext(redirect_stderr(io.StringIO()))
        self.out = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.profile = json.loads((single_host.HERE / "profile.json").read_text())

    def host(self):
        lock = self.out / "lock.json"
        lock.write_text(json.dumps({name: "x" for name in ("cpu_isa", "python_version", "torch_version", "numpy_version",
                                                           "safetensors_version")}))
        return {"runtime": SimpleNamespace(lock=lock), "image_id": "sha256:" + "a" * 64,
                "docker": None, "reference": self.out, "cpus": 30,
                "request": single_host.make_request(),
                "declarations": json.loads((single_host.HERE / "evaluator/checks.json").read_text())}

    def grade(self, submission, **patches):
        self.enterContext(patch.object(single_host, "preflight", return_value=self.host()))
        for name, value in patches.items():
            self.enterContext(patch.object(single_host, name, value))
        self.enterContext(patch("sys.argv", ["s19", "--repo", ".", "--out", str(self.out / "o"),
                                             "--submission", str(submission)]))
        handler = signal.getsignal(signal.SIGTERM)
        self.addCleanup(signal.signal, signal.SIGTERM, handler)
        code = single_host.main()
        result = json.loads((self.out / "o/result.json").read_text())
        self.assertEqual([row["id"] for row in result["checks"]], [row["id"] for row in self.profile["checks"]])
        self.assertTrue(all(row["detail"] for row in result["checks"]))
        self.assertTrue(all((self.out / "o" / name).stat().st_size for name in result["evidence"]))
        return code, result, {row["id"]: row["status"] for row in result["checks"]}

    def test_unfit_host_writes_no_result(self):
        with patch.object(single_host, "preflight", side_effect=single_host.Unfit("6 logical CPUs are required")), \
                patch("sys.argv", ["s19", "--repo", ".", "--out", str(self.out / "o"), "--submission", "/nowhere"]):
            self.assertEqual(single_host.main(), 3)
        self.assertFalse((self.out / "o/result.json").exists())
        self.assertIn("6 logical CPUs", self.errors.getvalue().splitlines()[-1])

    def test_missing_host_facilities(self):
        environment = {"S19_RUNTIME_DIR": str(self.out), "CB_SINGLE_HOST_RUN": "x", "CB_DOCKER": "false"}
        steps = (("CB_SINGLE_HOST_RUN", {**environment, "CB_SINGLE_HOST_RUN": ""}, range(30)),
                 ("logical CPUs", environment, range(5)), ("Docker", environment, range(6)))
        for message, variables, cpus in steps:
            with patch.dict(os.environ, variables), patch.object(single_host, "Runtime"), \
                    patch.object(os, "sched_getaffinity", return_value=set(cpus)), \
                    self.assertRaisesRegex(single_host.Unfit, message):
                single_host.preflight(self.out, self.profile)

    def test_submission_that_cannot_be_built(self):
        tree = self.out / "tree"
        tree.mkdir()
        (tree / "link").symlink_to("/etc/passwd")
        code, result, states = self.grade(tree)
        self.assertEqual((code, result["status"], result["success"]), (1, "FAIL", False))
        self.assertEqual([name for name, state in states.items() if state == "FAIL"], ["S19-DEP-001"])
        self.assertIn("symlink", result["checks"][-1]["detail"])

    def test_failed_build(self):
        def failing(docker, source, directory):
            (directory / "build.log").write_text("no\n")
            return directory, {"exit_code": 124, "offline": True, "duration_ms": 1, "log": "build.log"}

        code, _, states = self.grade(self.out, build=failing)
        self.assertEqual((code, states["S19-DEP-001"]), (1, "FAIL"))

    def build(self, docker, source, directory):
        (directory / "build.log").write_text("ok\n")
        return directory / "app", {"exit_code": 0, "offline": True, "duration_ms": 1, "log": "build.log"}

    def test_every_step_can_raise(self):
        broken = Mock(side_effect=RuntimeError("engine gone"))
        code, result, states = self.grade(self.out, build=self.build, run_selftest=broken, run_replay=broken,
                                          run_case=broken, grader=Mock(source_digest=lambda _: "0" * 64,
                                                                       strict_json=single_host.grader.strict_json))
        self.assertEqual((code, result["status"]), (1, "FAIL"))     # REG-001: the selftest has no exit status.
        self.assertEqual(states["S19-REG-001"], "FAIL")
        self.assertEqual(set(states.values()), {"FAIL", "INCONCLUSIVE"})
        self.assertIn("engine gone", (self.out / "o/raw/errors.log").read_text())

    def test_control_run_is_repeated_once(self):
        host = self.host()
        host["request"]["reference_platform_sha256"] = "0" * 64
        collection = single_host.Collection(self.out, host, None)
        plan = next(case for case in host["request"]["cases"] if case["kind"] == "perf")

        def run(docker, runtime, app, raw, plan, probes):
            failed = plan["id"].endswith("-baseline")
            return {**plan, "outcome": "infra_error" if failed else "collected", "gaps": {},
                    **({"reason": "x"} if failed else {})}, []

        with patch.object(single_host, "run_case", side_effect=run):
            collection.timing_pair(plan, "comparator")
        pair, = collection.capture["reference_pairs"]
        self.assertEqual((pair["outcome"], pair["case"]["id"], pair["case"]["plan_id"]),
                         ("collected", plan["id"] + "-baseline", plan["id"]))
        self.assertEqual([case["id"] for case in collection.capture["cases"]], [plan["id"]])

    def test_time_limit(self):
        started = threading.Event()

        def endless(*_):
            started.set()
            time.sleep(60)

        def expire():
            started.wait()
            os.kill(os.getpid(), signal.SIGTERM)

        threading.Thread(target=expire, daemon=True).start()
        code, _, states = self.grade(self.out, build=self.build, run_replay=Mock(return_value={"steps": []}),
                                     run_selftest=endless)
        self.assertIn(code, (1, 2))
        self.assertEqual(states["S19-NUM-001"], "INCONCLUSIVE")

    def test_outage_exemption_needs_all_scheduled_commits_and_complete_outages(self):
        from checks_ckpt import _publication
        from evidence import Evidence, NS

        host = self.host()
        request = host["request"]
        request["cases"] = [c for c in request["cases"] if c["kind"] == "controller"]
        declarations = [c for c in host["declarations"] if c["id"] in ("S19-REC-006", "S19-CKP-001")]
        steps = range(1, 12, 2)
        cases = [dict(c, outcome="collected", job_id=JOB,
                      faults=[dict(c["faults"][0], at_ns=6 * NS + 1, effective=True)],
                      operations=[dict(op="controller_start", ready=True, settled_ns=8 * NS - 1)],
                      commits=[dict(step=s, rename_ns=(s + 1) * NS, manifest_copy=str(s)) for s in steps],
                      events_before_controller_kill=[1], events_after_controller_restart=[1, 2],
                      checkpoint_views=[dict(at_ns=13 * NS, status=200,
                                             body=dict(checkpoints=[dict(step=s) for s in (7, 9, 11)]))],
                      status_history=[dict(at_ns=13 * NS, status=200, body=dict(state="SUCCEEDED"))])
                 for c in request["cases"]]

        def evaluate(captured):
            metrics, metadata = {}, {}
            # Use the real schedule and restart predicates on synthetic capture records.
            event = dict(first_seen_ns=8 * NS, event=dict(details=dict(step=7)))
            with patch.multiple(Evidence, attempts=lambda *_: [dict(processes=[])], events_of=lambda *_: [],
                                final_events=lambda *_: [1, 2], observed_events=lambda *_: [event],
                                copied_json=lambda *_: dict(attempt_id="a"),
                                completed_steps=lambda *_: {("a", s): s * NS for s in steps}), \
                    patch("checks_ckpt.atomic_commit", lambda e, s: _publication(e, e.case(f"controller-{s}"))):
                rows = single_host.evaluate(request, self.out, dict(cases=captured), self.out, {}, {},
                                            declarations, metrics, metadata)
            return single_host.report(self.profile, rows, metrics, [], metadata)

        result = evaluate(cases)
        self.assertEqual(result["status"], "PASS")
        self.assertTrue(result["performance_exemptions"]["outage_event_s"].strip())
        self.assertNotIn("outage_event_s", result["performance_metrics"])
        self.assertEqual(len(result["performance_diagnostics"]["S19-REC-006"]), len(request["seeds"]))
        self.assertEqual(evaluate(cases[:-1])["performance_exemptions"], {})
        commits = cases[0]["commits"]
        for incomplete in (commits[1:], commits + commits[:1]):
            self.assertEqual(evaluate([dict(cases[0], commits=incomplete), *cases[1:]])["performance_exemptions"], {})
        for ready in (6 * NS, 8 * NS, 8 * NS + 1):
            cases[0]["operations"][0]["settled_ns"] = ready
            result = evaluate(cases)
            self.assertEqual(result["performance_exemptions"], {})
            if ready == 8 * NS:
                self.assertEqual(result["performance_metrics"]["outage_event_s"], 0)
            else:
                self.assertNotIn("outage_event_s", result["performance_metrics"])

    def test_top_level_status(self):
        rows = [{"id": "a", "gate": True, "status": "PASS"}, {"id": "b", "gate": True, "status": "PASS"},
                {"id": "c", "gate": False, "status": "FAIL"}]
        for states, wanted in ((("PASS", "PASS"), ("PASS", True, True)), (("FAIL", "INCONCLUSIVE"), ("FAIL", False, False)),
                               (("PASS", "INCONCLUSIVE"), ("INCONCLUSIVE", False, None))):
            for row, state in zip(rows, states):
                row["status"] = state
            result = single_host.report(self.profile, rows, {}, ["x"])
            self.assertEqual((result["status"], result["score_valid"], result["success"]), wanted)


if __name__ == "__main__":
    unittest.main()
