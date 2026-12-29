"""Offline tests of result.py and of the check rules in verifier-rules.patch; no container is started."""
import argparse
from collections import deque
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import time
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
TEMPORARY = tempfile.TemporaryDirectory()
unittest.addModuleCleanup(TEMPORARY.cleanup)
STAGE = Path(TEMPORARY.name)
SOURCE = next(Path(p) for p in sys.path if (Path(p) / "cbtools/grader/run.py").is_file())
(STAGE / "shared").mkdir()
shutil.copytree(SOURCE / "cbtools", STAGE / "shared/cbtools")
(STAGE / "shared/simaccel").symlink_to(SOURCE / "simaccel")
subprocess.run(["patch", "--batch", "--fuzz=0", "--silent", "-d", STAGE, "-p1",
                "-i", HERE / "verifier-rules.patch"], check=True)
sys.path[:0] = [str(STAGE / "shared"), str(HERE)]

from cbtools.grader import promparse, run as grading  # noqa: E402
from cbtools.grader.context import Inconclusive, InfraError, TestFailure  # noqa: E402
from cbtools.grader.f2 import api, inference, operations, paired, registry, wire, workloads  # noqa: E402
from cbtools.grader.f2.context import InferenceContext  # noqa: E402
import result  # noqa: E402

PARAMS = json.loads((HERE / "package/tests/params.json").read_text())
PROFILE = json.loads((HERE / "profile.json").read_text())
MS = 1_000_000


def fake(depth=2, **members):
    """A check context whose collaborators are the given members."""
    ctx = SimpleNamespace(depth=depth, params=PARAMS["params"], cal=PARAMS["calibration"], notes={}, check=wire.require,
                          quick=False, seed=1, **members)
    ctx.note = ctx.notes.__setitem__
    return ctx


def overloaded(**changes):
    error = {"error": {"message": "x", "type": "overloaded", "param": None, "code": None}}
    return wire.Response(**{"status": 503, "headers": {"retry-after": "1"}, "raw": json.dumps(error).encode(),
                            **changes})


class Result(unittest.TestCase):
    def build(self, statuses, default="PASS"):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "native").mkdir()
            (out / "driver.log").write_text("log\n")
            rows = [{"id": row["id"], "status": statuses.get(row["id"], default)} for row in PROFILE["checks"]]
            (out / "native/tests.json").write_text(json.dumps([row for row in rows if row["status"]]))
            document = result.build(PROFILE, out)
        self.assertEqual([row["id"] for row in document["checks"]], [row["id"] for row in PROFILE["checks"]])
        self.assertTrue(all(row["detail"] for row in document["checks"]))
        self.assertIn("driver.log", document["evidence"])
        return document

    def test_status_follows_the_mandatory_checks(self):
        passed = self.build({})
        self.assertEqual((passed["status"], passed["success"], passed["score_valid"]), ("PASS", True, True))
        failed = self.build({"F2-D2-LEAF-001": "FAIL", "F2-D2-COMP-001": "ERROR_INFRA"})
        self.assertEqual((failed["status"], failed["success"]), ("FAIL", False))
        verdicts = {row["id"]: row["status"] for row in failed["checks"]}
        self.assertEqual(verdicts["F2-D2-COMP-001"], "INCONCLUSIVE")
        self.assertEqual(verdicts["F2-D2-COMP-002"], "PASS")

    def test_missing_rows_and_failed_build(self):
        unobserved = self.build({"F2-D2-OPS-002": None})
        self.assertEqual((unobserved["status"], unobserved["success"], unobserved["score_valid"]),
                         ("INCONCLUSIVE", None, False))
        self.assertEqual(self.build({}, default="BLOCKED")["status"], "FAIL")

    def test_diagnostic_check_does_not_change_the_verdict(self):
        self.assertEqual(self.build({"F2-D2-LEAF-008": None})["status"], "PASS")


class PairedLatency(unittest.TestCase):
    def setUp(self):
        self.ctx = fake(test={"id": "F2-D2-SLO-001"})
        self.ctx.cal = dict(self.ctx.cal, ttft_mult=1, tpot_mult=1, tpot_add_ms=0)
        self.ctx.params = {"device": {"latency_ns": dict(c0=100, c1=0, c2=0, c3=0, c4=0)}}
        self.ctx.note("workload", dict(name="CONV", warmup_s=60, window_s=1200, measured=662))

    @staticmethod
    def sample(offset, first=100, gap=100, n=16):
        start = 1_000_000 + offset
        return wire.Response(status=200, body={"model": "sim-7b-v1", "stream": True}, tenant="bench",
                             expected=dict(prompt_tokens=5, completion_tokens=n, finish_reason="length"),
                             scheduled_ns=start, sent_ns=start + 10,
                             event_ns=[start + 10] + [start + first + i * gap for i in range(n)])

    def test_joint_misses_use_one_allowance_and_the_scheduled_origin(self):
        responses = [self.sample(1, first=250), self.sample(2, gap=180),
                     self.sample(3, n=15, gap=999)] + [self.sample(i) for i in range(4, 663)]
        self.ctx.slo_schedule = [self.sample(0)] + responses
        workloads.judge_slo(self.ctx, responses, 0)
        notes = self.ctx.notes
        self.assertEqual(notes["performance_metrics"], {"slo_001_joint_critical": 1.8})
        self.assertEqual(notes["slo"], {"requests": 662, "tpot_requests": 661, "allowed": 1,
                                        "misses": 2, "absolute_pass": False})
        self.assertRegex(notes["performance_workload"], "^[0-9a-f]{64}$")
        # A warm-up change must prevent pairing, without changing the measured metric.
        previous = notes["performance_workload"]
        self.ctx.slo_schedule[0].body["temperature"] = .7
        workloads.judge_slo(self.ctx, responses, 0)
        self.assertNotEqual(previous, notes["performance_workload"])
        self.assertEqual(notes["performance_metrics"]["slo_001_joint_critical"], 1.8)

    def test_drain_covers_warmup_and_is_tied_to_last_planned_arrival(self):
        for late in (False, True):
            ctx = fake(test={"id": "F2-D2-SLO-001"}, verify=mock.Mock())
            origin = 1_000_000_000
            clock = SimpleNamespace(monotonic_ns=lambda: origin, monotonic=lambda: 3.0)
            # Two observations, one warm-up. Only the warm-up can violate the bound.
            deadline = origin + (1 + ctx.cal["slo_drain_s"]) * 1_000_000_000
            def send(body, **kwargs):
                end = deadline + int(body["warmup"] and late)
                return wire.Response(status=200, body=body, ended_ns=end)
            ctx.chat = send
            with mock.patch.object(workloads, "Workloads") as generator, mock.patch.object(workloads, "time", clock):
                generator.return_value.schedule.return_value = [(i, {"warmup": not i}, "bench", {}) for i in range(2)]
                if late:
                    with self.assertRaisesRegex(TestFailure, "scheduled drain"):
                        workloads.replay(ctx, "CONV", rate=1, window=1, warmup=1)
                else:
                    measured = workloads.replay(ctx, "CONV", rate=1, window=1, warmup=1)
                    self.assertEqual(measured, ctx.slo_schedule[1:])
                    self.assertEqual(len(ctx.slo_schedule), 2)
                self.assertEqual(ctx.verify.call_count, 2)

    def test_decision_table_and_short_windows(self):
        for n, allowance in ((459, 0), (662, 1), (838, 2), (1001, 3), (1157, 4), (1307, 5)):
            with self.subTest(n=n):
                rows = [self.sample(i, first=200 if i < allowance else 100) for i in range(n)]
                self.ctx.slo_schedule = rows
                workloads.judge_slo(self.ctx, rows, 0)
                self.assertEqual(self.ctx.notes["slo"]["allowed"], allowance)
                self.assertTrue(self.ctx.notes["slo"]["absolute_pass"])
                self.assertEqual(self.ctx.notes["performance_metrics"]["slo_001_joint_critical"], 1.0)
        with self.assertRaises(InfraError):
            workloads.judge_slo(self.ctx, rows[:458], 0)

    def test_digest_covers_order_and_outcome_but_not_observed_time_or_tags(self):
        def digest(rows):
            return paired.workload_digest(self.ctx, rows)
        rows = [self.sample(0), self.sample(12, n=1)]
        target = digest(rows)
        for row in rows:
            row.scheduled_ns += 100000
            row.tag = "fresh"
            row.ended_ns = 12345
        self.assertEqual(target, digest(list(reversed(rows))))
        rows[1].scheduled_ns += 1
        self.assertNotEqual(target, digest(rows))
        rows[1].scheduled_ns -= 1
        rows[1].expected["completion_tokens"] = 2
        self.assertNotEqual(target, digest(rows))
        rows[1].scheduled_ns = rows[0].scheduled_ns
        self.assertNotEqual(digest(rows), digest(list(reversed(rows))))

    def test_invalid_timing_and_non_streaming_production(self):
        row = self.sample(0)
        row.event_ns.pop()
        with self.assertRaises(InfraError):
            paired.normalized_samples(self.ctx, [row], 0)
        row.body["stream"] = False
        tokens = [{"position": i, "produced_ns": row.scheduled_ns + 100 + i * 200} for i in range(16)]
        self.ctx.tokens = lambda tag: [{"position": 0, "produced_ns": row.scheduled_ns + 9999}] + tokens[::-1]
        self.assertEqual(paired.normalized_samples(self.ctx, [row], 0), [(1, 2)])

    def test_only_hard_pass_with_complete_evidence_is_exported(self):
        identity = self.ctx.test["id"]
        fields = {"slo_001_joint_critical": 1.23}
        note = {"performance_metrics": fields, "performance_workload": "a" * 64}
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "native").mkdir()
            def export(status, sample):
                rows = [{"id": identity, "status": status, "notes": [sample]},
                        {"id": "F2-D2-FLT-001", "status": "FAIL"}]
                (out / "native/tests.json").write_text(json.dumps(rows))
                return result.build(PROFILE, out)
            doc = export("PASS", note)
            self.assertEqual(doc["status"], "FAIL")
            self.assertEqual(doc["performance_metrics"], fields)
            self.assertEqual(doc["performance_workloads"], {identity: "a" * 64})
            for status, sample in (("FAIL", note), ("PASS", {}),
                                   ("PASS", dict(note, performance_metrics={"slo_001_joint_critical": -1})),
                                   ("PASS", dict(note, performance_workload=""))):
                doc = export(status, sample)
                self.assertEqual(doc["performance_metrics"], {})
                self.assertEqual(doc["performance_workloads"], {})


class Grading(unittest.TestCase):
    """Grader.run with the deployment and the checks replaced."""

    def grade(self, deploys, check=lambda ctx: None):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        shutil.copytree(HERE / "package", root / "package")
        shutil.copytree(HERE.parent / "environment/task", root / "package/task")
        (root / "submission").mkdir()
        outcomes = iter(deploys)

        class Stub(grading.Grader):
            attempts = 0

            def host_requirements(self):
                pass

            def build(self):
                return True

            def teardown(self):
                pass

            def _canary(self):
                return None

            def _deploy(self, config, stability_s):
                self.attempts += 1
                outcome = next(outcomes, None)
                if outcome is not None:
                    raise outcome
                self.deployed = True
                self.endpoints = {"services": {}}

            def load_entry(self, entry):
                return check

        cpus = ",".join(map(str, sorted(os.sched_getaffinity(0))[-3:]))
        grader = Stub(argparse.Namespace(task=root / "package", submission=root / "submission", out=root / "native",
                                         backend="containers", tools_bin=None, sut_cpus="0", grader_cpus=cpus,
                                         rss_limit_gib=None, quick=False, tests=None, suites=None, canary="record",
                                         build="docker"))
        with mock.patch("builtins.print"):
            grader.run()
        grader.logf.close()
        rows = {row["id"]: row for row in json.loads((root / "native/tests.json").read_text())}
        self.assertEqual(len(rows), len(PROFILE["checks"]))
        return grader, rows

    def test_simulator_identity_follows_case_and_seed_even_after_retry(self):
        cases = []
        def record(ctx):
            cases.append((ctx.test["id"], ctx.seed, os.environ.get("ICB_PAIR_CASE")))
            if len(cases) == 1:
                raise InfraError("transient deployment error")
        with mock.patch.dict(os.environ, ICB_PAIR_SEED="a" * 64, ICB_PAIR_CASE="F2-D2-SETUP:0"):
            _, rows = self.grade([], check=record)
        self.assertEqual(cases[0], cases[1])
        self.assertTrue(all(actual == f"{key}:{seed}" for key, seed, actual in cases))
        self.assertEqual({key for key, _, _ in cases}, set(rows))
        self.assertEqual({row["status"] for row in rows.values()}, {"PASS"})

    def test_failed_first_deployment_leaves_the_checks_running(self):
        for error in (grading.DeployFailed("up exited 1"), InfraError("docker"), RuntimeError("bug")):
            grader, rows = self.grade([error])
            self.assertEqual({row["status"] for row in rows.values()}, {"PASS"})
            self.assertEqual(grader.first_deploy_error, "up exited 1" if isinstance(error, grading.DeployFailed) else None)

    def test_hopeless_deployments_stop_after_three_attempts(self):
        grader, rows = self.grade([grading.DeployFailed("no")] * 50)
        self.assertEqual(grader.attempts, 3)
        self.assertEqual({row["status"] for row in rows.values()}, {"FAIL"})

    def test_one_bad_check_costs_only_itself(self):
        for error, status in ((TestFailure("odd \ud800"), "FAIL"), (ValueError("odd \ud800"), "VERIFIER_BUG"),
                              (Inconclusive("x"), "INCONCLUSIVE"), (grading.TestTimeout(), "FAIL")):
            def check(ctx, error=error):
                if ctx.test["id"] == "F2-D2-LEAF-003":
                    raise error
            _, rows = self.grade([], check)
            self.assertEqual({key for key, row in rows.items() if row["status"] != "PASS"}, {"F2-D2-LEAF-003"})
            self.assertEqual(rows["F2-D2-LEAF-003"]["status"], status)


    def test_premature_readiness_waits_for_the_load_and_is_kept(self):
        states = deque(["LOADED_LOADING", "LOADED_LOADING", "LOADED_LOADED"])
        device = SimpleNamespace(rpc=lambda method: {"item": [{"release": "sim-7b-v1", "state": states.popleft()}]})
        with tempfile.TemporaryDirectory() as directory:
            cluster = SimpleNamespace(deploy_dir=Path(directory), devices=[device], events=lambda: [],
                                      inventory=lambda *a: {"nodes": [{"address": "h"}]})
            (cluster.deploy_dir / "endpoints.json").write_text('{"services": {"admin": ["h:1"]}}')
            grader = grading.Grader.__new__(grading.Grader)
            grader.__dict__.update(family="F2", topology={}, task={"id": "F2-D2", "depth": 2}, hidden=PARAMS, deployed=False,
                                   pkg=HERE.parent / "environment", cluster=cluster, provision=lambda: None,
                                   deployer=lambda *a: SimpleNamespace(returncode=0, stdout=b'{"ready": true}', stderr=b""))
            with mock.patch.object(grading.jsonschema, "validate"), mock.patch.object(grading, "http_status", return_value=200):
                grader._deploy({}, 0)
        self.assertTrue(grader.deployed)
        self.assertIn("0/1", cluster.premature_readiness)


class Adapter(unittest.TestCase):
    """evaluate.py with the Docker CLI replaced."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        environment = {"CB_F2_TRIAL": temporary.name, "CB_F2_KIT": "/kit", "CB_SINGLE_HOST_RUN": "r", "CB_F2_NETWORK": "n"}
        with mock.patch.dict(os.environ, environment):
            spec = importlib.util.spec_from_file_location("f2_d2_evaluate", HERE / "evaluate.py")
            self.evaluate = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(self.evaluate)
        (self.root / "submission").mkdir()

    def build(self, wait):
        grader = self.evaluate.SingleHostGrader.__new__(self.evaluate.SingleHostGrader)
        grader.__dict__.update(sub=self.root / "submission", app=self.root / "app", out=self.root, deployment_prefix="p")
        calls = []

        def run(command, **kwargs):
            calls.append(command[1])
            if command[1] == "wait" and wait is None:
                raise subprocess.TimeoutExpired(command, 900)
            return SimpleNamespace(stdout=wait or b"", stderr=b"")
        with mock.patch.object(self.evaluate.subprocess, "run", side_effect=run), mock.patch.object(os, "chown"):
            return grader.build(), calls

    def test_build(self):
        self.assertTrue(self.build(b"0\n")[0])
        shutil.rmtree(self.root / "app")
        self.assertFalse(self.build(b"1\n")[0])
        shutil.rmtree(self.root / "app")
        built, calls = self.build(None)
        self.assertFalse(built)
        self.assertEqual(calls, ["run", "wait", "kill", "logs", "rm"])
        self.assertTrue(json.loads((self.root / "build.json").read_text())["timeout"])

    def test_tree_that_cannot_be_copied_is_a_failed_build(self):
        os.mkfifo(self.root / "submission/pipe")
        built, calls = self.build(b"0\n")
        self.assertEqual((built, calls), (False, []))
        self.assertIn("pipe", (self.root / "build.log").read_text())

    def test_stop_outlives_a_stuck_engine(self):
        cluster = self.evaluate.SingleHostCluster.__new__(self.evaluate.SingleHostCluster)
        (self.root / "device").mkdir()
        cluster.__dict__.update(root=self.root, nodes=[SimpleNamespace(container="a")], deployer_name="b", device_name="c",
                                oracle=SimpleNamespace(close=lambda: None))
        with mock.patch.object(self.evaluate.subprocess, "run", side_effect=subprocess.TimeoutExpired("docker", 60)), \
                mock.patch("builtins.print"):
            cluster.stop()


class Rules(unittest.TestCase):
    def rejects(self, function, *args):
        with self.assertRaises(TestFailure):
            function(*args)

    def test_token_pacing(self):
        lags = lambda late, n: [wire.Response(lag_ns=[250 * MS] * (n - late) + [251 * MS] * late)]  # noqa: E731
        inference.pacing(fake(), lags(1, 100))
        inference.pacing(fake(), lags(0, 1) + lags(3, 299))
        self.rejects(inference.pacing, fake(), lags(1, 99))
        self.rejects(inference.pacing, fake(), lags(2, 100))
        self.rejects(inference.pacing, fake(), [])

    def test_slo_check_judges_the_pacing_of_the_whole_run(self):
        for lag, accepted in ((MS, True), (2000 * MS, False)):   # 2 s: a response that is sent in one piece
            measured = [wire.Response(lag_ns=[MS] * 10)]
            ctx = fake(test={"id": "F2-D2-SLO-001"}, devices=[], records=[wire.Response(lag_ns=[lag] * 10), *measured])
            with mock.patch.object(inference, "replay", return_value=measured), \
                    mock.patch.object(inference, "judge_slo"):
                inference.objectives(ctx) if accepted else self.rejects(inference.objectives, ctx)

    def test_verify_bounds_the_response_time_and_records_the_lag(self):
        expected = {"completion_tokens": 1, "prompt_tokens": 5, "tokens": [7]}
        token = {"position": 4, "token": 7, "produced_ns": 10, "model_release": 1, "lora_release": 0}
        for seconds, scheduled, accepted in ((119, 0, True), (121, 0, False), (121, 1, True)):
            ctx = InferenceContext.__new__(InferenceContext)
            ctx.depth, ctx.documents = 2, {}
            ctx.tokens = lambda tag: [token]
            ctx._get_cluster = lambda: SimpleNamespace(oracle=SimpleNamespace(
                expected=lambda *a, **k: (expected, ["x"]), release_ids=lambda release: (1, 0)))
            response = wire.Response(status=200, body={"model": "sim-7b-v1", "stream": True}, sent_ns=1, body_sent_ns=2,
                                     event_ns=[5, 30], ended_ns=2 + seconds * 10**9, scheduled_ns=scheduled)
            with mock.patch.object(wire, "completion"):
                ctx.verify(response) if accepted else self.rejects(ctx.verify, response)
            self.assertEqual(response.lag_ns, [20] if accepted else [])

    def test_start_is_judged_against_the_end_of_the_load(self):
        second = 10**9
        ready = lambda status, end=5: wire.Response(status=status, ended_ns=end * second)  # noqa: E731
        chat = lambda end, make=overloaded, sent=4, **k: make(  # noqa: E731
            body_sent_ns=int(sent * second), ended_ns=int(end * second), **k)
        served = lambda **k: wire.Response(status=200, **k)  # noqa: E731
        seen = lambda *probes, file=1, refused=(): {"file_ns": file * second, "refused": list(refused),  # noqa: E731
                                                    "load_end_ns": 7 * second, "probes": list(probes)}
        inference.judge_start(fake(), seen((ready(503), chat(4.1)), (ready(200, 8), chat(8, served, sent=6.5))))
        for bad in (seen((ready(200), chat(4.1))), seen((ready(503), chat(4.1, served))),
                    seen((ready(503), chat(5.5))), seen((ready(503), chat(8, served)),),
                    seen((ready(503), chat(4.1, headers={}))), seen((ready(503), chat(4.1)), file=8),
                    seen((ready(503), chat(4.1)), refused=["a"]), {}):
            self.rejects(inference.judge_start, fake(), bad)
        with self.assertRaises(Inconclusive):
            inference.judge_start(fake(), seen())

    def watch(self, ready_status, chat_status):
        """watch_load against a local server whose model is loaded after 0.6 s."""
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        begin = time.monotonic_ns()
        end = begin + 600 * MS

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200 if time.monotonic_ns() > end else ready_status)
                self.end_headers()

            def log_message(self, *args):
                pass
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        address = "127.0.0.1:%d" % server.server_address[1]
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        def rpc(method):
            loaded = time.monotonic_ns() > end
            return {"item": [{"release": "sim-7b-v1", "state": "LOADED_LOADED" if loaded else "LOADED_LOADING",
                              "t_load_end_ns": str(end if loaded else 0)}]}

        def chat(body, **kwargs):
            now = time.monotonic_ns()
            return overloaded(body_sent_ns=now, ended_ns=now + 1, status=200 if now > end else chat_status)
        ctx = fake(cluster=SimpleNamespace(name="old"), chat=chat, body=lambda **k: k)

        def redeploy():
            ctx.cluster = None
            time.sleep(.05)
            ctx.cluster = SimpleNamespace(deploy_dir=Path(directory.name), devices=[SimpleNamespace(rpc=rpc)])
            path = Path(directory.name) / "endpoints.json"
            path.write_text("{")
            time.sleep(.05)
            path.write_text(json.dumps({"services": {name: [address] for name in ("llm", "admin", "metrics")}}))
            time.sleep(1.2)
        ctx.redeploy = redeploy
        inference.observe_start(ctx)
        return ctx.notes["start"]

    def test_start_is_observed_during_the_load(self):
        self.assertGreaterEqual(self.watch(503, 503)["chats"], 1)
        self.rejects(self.watch, 200, 503)
        self.rejects(self.watch, 503, 200)

    def test_metrics_per_code_and_gauges(self):
        def account(second=(12, 2, 3), used=4):
            text = lambda ok, bad, missing: promparse.parse(  # noqa: E731
                f'llm_requests_total{{model="sim-7b-v1",code="200"}} {ok}\n'
                f'llm_requests_total{{model="sim-7b-v1",code="400"}} {bad}\n'
                f'llm_requests_total{{model="unknown",code="404"}} {missing}\n')
            expositions = deque([text(1, 0, 0), text(*second)])
            totals = deque([1, 1 + sum(second) - 1])
            answered = lambda status, model: wire.Response(status=status, body={"model": model})  # noqa: E731
            metric = {"requests_total": totals.popleft, "queue_depth": lambda: 0, "kv_blocks_used": lambda: used}
            ctx = fake(test={"id": "F2-D2-E2E-002"}, devices=[SimpleNamespace(stats=lambda: {"kv_blocks_allocated": 4})],
                       chat=lambda *a: answered(200, "sim-7b-v1"), body=lambda **k: {"model": "sim-7b-v1", **k},
                       sleep=lambda s: None, empty=lambda **k: None, metrics=lambda: [expositions.popleft()],
                       metric=lambda name, **k: metric.get(name, lambda: 0)(),
                       tag_stats=lambda tag: {"tokens_produced": 0})
            with mock.patch.object(inference, "closed", return_value=[answered(200, "sim-7b-v1")] * 10), \
                    mock.patch.object(inference, "histogram_accounting"), \
                    mock.patch.object(inference, "rejected",
                                      side_effect=lambda ctx, body, code=400, **k: answered(code, body["model"])):
                inference.metrics_accounting(ctx)
        account()
        self.rejects(account, (12, 3, 2))   # the right total under the wrong codes
        self.rejects(account, (12, 2, 3), 3)

    def test_metrics_exist_before_the_first_request(self):
        plain = "".join(f"# TYPE {name} {kind}\n{sample} 0\n" for name, kind, sample in (
            ("llm_ttft_seconds", "histogram", "llm_ttft_seconds_count"),
            ("llm_tpot_seconds", "histogram", "llm_tpot_seconds_count"),
            ("llm_queue_depth", "gauge", "llm_queue_depth"), ("llm_kv_blocks_used", "gauge", "llm_kv_blocks_used")))
        labelled = ('# TYPE llm_requests_total counter\nllm_requests_total{model="m",code="200"} 1\n'
                    '# TYPE llm_tokens_generated_total counter\nllm_tokens_generated_total{model="m"} 2\n')

        def schema(first, count=2):
            texts, sent = deque([first, plain + labelled]), []
            lengths = deque([1, count])
            api.metrics_schema(fake(pkg=HERE / "package", metrics=lambda: [promparse.parse(texts.popleft())],
                                    body=lambda **k: k, chat=sent.append,
                                    oracle=SimpleNamespace(expected=lambda b: ({"completion_tokens": lengths.popleft()}, []))))
            self.assertIn("probe 1", sent[0]["messages"][0]["content"])   # probe 0 ends with its first token
        schema(plain)
        self.rejects(schema, "")

    def test_validation_order_and_defaults(self):
        calls = []

        def answer(ctx, body, code=400, error="", detail=None, *, raw=None, headers=()):
            calls.append((code, detail, bool(headers), raw is not None, body))
        ctx = fake(body=lambda **k: {"model": "sim-7b-v1", "messages": "short", "max_tokens": 32, **k},
                   prompt=lambda n: n, chat=lambda body: calls.append((200, None, False, False, body)),
                   pkg=STAGE)
        with mock.patch.object(api, "rejected", side_effect=answer):
            api.validation_order(ctx)
            api.dependent_members(ctx)
        for code, detail, bad_tag, oversized, body in calls:
            unknown = body["model"] != "sim-7b-v1"
            invalid = {"n", "temperature", "stop", "response_format", "stream_options"} & set(body) \
                or body["max_tokens"] == 0 or isinstance(body["messages"], list)
            self.assertEqual((code, detail), (413, None) if oversized else (400, None) if bad_tag or invalid
                             else (404, "model_not_found") if unknown else ("two rules expected", body))

    def test_services_survive_the_fault_scenarios(self):
        def scenario(kind, offset):
            now = int(time.time() * 1000)
            cluster = SimpleNamespace(nodes=["n1"], events=lambda node: [{"kind": kind, "time_ms": now + offset}])
            ctx = fake(test={"id": "F2-D2-FLT-007", "suite": "flt"}, cluster=cluster)
            with mock.patch.dict(registry.CHECKS, {"FLT-007": lambda ctx: None}):
                registry.run(ctx)
        scenario("start", 5000)
        scenario("exit", -5000)
        self.rejects(scenario, "exit", 5000)
        self.rejects(scenario, "restart", 5000)

    def faulted(self, key, *, status=200, tokens=0, sent=0):
        chunk = lambda delta: {"choices": [{"delta": delta}]}  # noqa: E731
        events = [chunk({"role": "assistant"}), *[chunk({"content": "x"})] * tokens,
                  {"error": {"message": "x", "type": "internal_error", "param": None, "code": None}}]
        response = overloaded(body_sent_ns=sent) if status == 503 else wire.Response(status=200, events=events)
        fault = {"id": 1, "applied_ns": 10**9, "first_effect_ns": 1}
        device = SimpleNamespace(rpc=lambda *a: {"item": [{"release": "sim-7b-v1", "state": "LOADED_LOADED"}]},
                                 inject=lambda kind: fault, fault_effect=lambda f: fault, token_events=lambda tag: [1])

        def chat(body, on_event=None, **kwargs):
            if on_event:
                on_event(SimpleNamespace(events=[1, 2, 3], tag="t"))
            return response
        ctx = fake(test={"id": "F2-D2-" + key}, devices=[device], run_index=1, sleep=lambda s: None, chat=chat,
                   body=lambda **k: k, prompt=lambda n: [], empty=lambda **k: None,
                   oracle=SimpleNamespace(expected=lambda body: ({}, ["x"] * 9)))
        with mock.patch.object(operations, "recover"), mock.patch.object(operations, "device_errors_once"):
            operations.device_errors(ctx)

    def test_requests_hit_by_a_device_error(self):
        self.faulted("FLT-002")
        self.faulted("FLT-002", status=503)
        self.rejects(lambda: self.faulted("FLT-002", tokens=1))            # sent after the fault, failed mid-stream
        self.faulted("FLT-003", tokens=1)
        self.faulted("FLT-003", status=503, sent=950 * MS)                 # may have arrived after the fault
        self.rejects(lambda: self.faulted("FLT-003", status=503, sent=1))  # was in flight

    def test_cancelled_request_is_judged_at_the_time_of_the_sample(self):
        ended = time.monotonic_ns() - 990 * MS   # 10 ms of the second are left

        def ctx_with(open_samples):
            samples = deque(open_samples)

            def tag_stats(tag):
                time.sleep(.03)
                return {"seqs_open": samples.popleft() if samples else 0, "table_blocks": 0}
            return fake(tag_stats=tag_stats, tokens=lambda tag: [], sleep=lambda s: None)
        operations.cancelled(ctx_with([1]), wire.Response(cancelled=True, ended_ns=ended))
        self.rejects(operations.cancelled, ctx_with([1, 1, 1]), wire.Response(cancelled=True, ended_ns=ended))

    def shutdown(self, late_status):
        order = []

        def chat(body, on_sent=None, on_event=None, **kwargs):
            if on_sent is None:
                return wire.Response(status=late_status)
            order.append("sent")
            on_sent(0)
            on_event(SimpleNamespace(events=[1, 2]))
            return wire.Response(status=200)
        service = {"name": "llm", "pid": 7, "state": "running"}
        cluster = SimpleNamespace(
            nodes=[SimpleNamespace(name="n1")], signal=lambda *a, **k: (order.append("term"), service.update(state="exited")),
            services=lambda node: {"n1": [dict(service)]},
            events=lambda node: [{"kind": "exit", "service": "llm", "pid": 7, "detail": "exit_code=0"}])
        ctx = fake(test={"id": "F2-D2-OPS-001"}, cluster=cluster, chat=chat, body=lambda **k: k, sleep=lambda s: None,
                   endpoints={"services": {"admin": ["a:1"]}}, verify=lambda r: None,
                   wait=lambda predicate, *a: self.assertTrue(predicate()))
        with mock.patch.object(wire, "request", return_value=wire.Response(status=0)):
            operations.shutdown(ctx)
        self.assertEqual(order, ["sent"] * 8 + ["term"])

    def test_no_new_request_is_served_after_sigterm(self):
        self.shutdown(503)
        self.shutdown(0)
        self.rejects(self.shutdown, 200)

    def test_deployment_contract(self):
        def contract(status=b'{"ready": true}', first_error=None, files=("selftest.sh", "STATUS.yaml"),
                     claims='{"task": "F2-D2", "claims": []}'):
            with tempfile.TemporaryDirectory() as directory:
                for name in files:
                    (Path(directory) / name).write_text(claims)
                answers = deque([(0, status), (0, b""), (0, b""), (1, b"")])

                def cli(args):
                    code, out = answers.popleft()
                    if out is None:
                        raise subprocess.TimeoutExpired(args, 10)
                    return SimpleNamespace(returncode=code, stdout=out)
                package = Path(directory) / "package"
                package.mkdir()
                (package / "task").symlink_to(HERE.parent / "environment/task")
                ctx = fake(first_deploy_error=first_error, _deploy_cli=cli, redeploy=lambda: None, pkg=package,
                           cluster=SimpleNamespace(app_dir=Path(directory), nodes=[]))
                with mock.patch.object(operations, "closed"):
                    operations.deploy_contract(ctx)
        contract()
        for bad in ({"status": b"ready"}, {"status": b"[]"}, {"status": None}, {"first_error": "up exited 1"},
                    {"files": ("STATUS.yaml",)}, {"files": ("selftest.sh",)}, {"claims": '{"task": "F2-D2"}'}):
            with self.assertRaises(TestFailure, msg=bad):
                contract(**bad)

    def test_malformed_clients(self):
        import random
        import socket
        for answer, accepted in ((b"HTTP/1.1 400 Bad Request\r\n\r\n", True), (b"HTTP/1.1 200 OK\r\n\r\n", False), (b"", False)):
            server = socket.create_server(("127.0.0.1", 0), backlog=128)
            received = []

            def serve():
                for _ in range(64):
                    client, _ = server.accept()
                    data = client.recv(4096)
                    received.append((client, data))
                    if data.endswith(b"\\u4e16") or len(received) % 4 == 0:
                        client.sendall(answer)
                        client.shutdown(socket.SHUT_WR)
            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            ctx = fake(addr=lambda: "127.0.0.1:%d" % server.getsockname()[1], rng=random.Random(1),
                       body=lambda: {"model": "sim-7b-v1", "messages": []})
            with mock.patch.object(operations, "closed", side_effect=lambda *a: thread.join(10)), \
                    mock.patch.object(operations, "recover"):
                operations.malformed_clients(ctx) if accepted else self.rejects(operations.malformed_clients, ctx)
            server.close()
            for client, _ in received:
                client.close()
            headers, _, body = received[1][1].partition(b"\r\n\r\n")
            self.assertIn(b"x-idd-request-id", headers.lower())
            self.assertLess(len(body), int(headers.lower().split(b"content-length: ")[1]))
            with self.assertRaises(ValueError):
                json.loads(received[3][1].partition(b"\r\n\r\n")[2])

    @unittest.skipUnless(os.environ.get("SIMACCEL_LIB"), "needs the oracle's library (SIMACCEL_LIB, SIMTOK_LIB)")
    def test_oracle_searches(self):
        import random
        from cbtools.runtime.simaccel import OraclePool
        for salt in (b"a" * 16, b"b" * 16, b"c" * 16):
            ctx = fake(oracle=OraclePool(salt), rng=random.Random(1),
                       body=lambda **k: {"model": "sim-7b-v1", "messages": [{"role": "user", "content": "Hi"}], **k})
            case = inference.overlapping_stops_case(ctx, ctx.body(stream=True, max_tokens=48, temperature=1.5, seed=1))
            shorter, longer = case["stop"]
            text = ctx.oracle.expected({**case, "stop": []})[0]["text"]
            stopped = ctx.oracle.expected(case)[0]["text"]
            self.assertTrue(longer.endswith(shorter) and stopped + longer == text[:len(stopped) + len(longer)])
            ended = inference.eos_case(ctx, ctx.body(stream=True, max_tokens=512, temperature=1.0))
            length = ctx.oracle.expected(ended)[0]["completion_tokens"]
            self.assertEqual(ctx.oracle.expected({**ended, "max_tokens": length})[0]["finish_reason"], "stop")
            ctx.oracle.close()


if __name__ == "__main__":
    unittest.main()
