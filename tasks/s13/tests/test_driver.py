"""Exit paths of the adapter and of the collector. No Docker and no device services."""
from concurrent.futures import Future
import contextlib
import io
import json
import os
from pathlib import Path
import runpy
import socket
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest.mock import patch

TESTS = Path(__file__).resolve().parent
sys.path[:0] = [str(TESTS), str(TESTS / "grading")]
import capture
import deployment
import grader

os.environ.setdefault("HALYARD_SIMTOK_MERGES", "unused")
import score

# The collector runs in a container with the shared libraries. These tests do not use them.
with patch.dict(sys.modules, {"cb_sandbox": types.SimpleNamespace(Processes=None),
                              "cbtools.runtime": types.SimpleNamespace(InfraError=ConnectionError),
                              "cbtools.runtime.simaccel": types.SimpleNamespace(Device=object),
                              "simaccel_oracle.oracle": types.SimpleNamespace(Oracle=None)}):
    import trial

DRIVER = runpy.run_path(str(TESTS / "driver.py"))
SCOPE = DRIVER["main"].__globals__


class ResultTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name)

    def test_unfit_host_gives_status_3_and_no_result(self):
        messages = io.StringIO()
        with patch.object(sys, "argv", ["run", "--repo", str(self.out), "--out", str(self.out / "o")]), \
                patch.dict(SCOPE, check_cpu=lambda: (_ for _ in ()).throw(ValueError("no\navx2"))), \
                contextlib.redirect_stderr(messages):
            self.assertEqual(DRIVER["main"](), 3)
        self.assertFalse((self.out / "o/result.json").exists())
        self.assertEqual(messages.getvalue().splitlines()[-1], "S13 host check failed: no avx2")

    def test_device_salt_depends_on_pair_plan_and_seed_only(self):
        salt = DRIVER["device_salt"]
        with patch.dict(os.environ, ICB_PAIR_SEED="a" * 64, ICB_PAIR_SIDE="submission"):
            sample = salt("canary-rollback", 1)
            self.assertEqual(len(sample), 16)
            os.environ["ICB_PAIR_SIDE"] = "reference"
            self.assertEqual(sample, salt("canary-rollback", 1))
            self.assertNotEqual(sample, salt("full-rollout-slow", 1))
            self.assertNotEqual(sample, salt("canary-rollback", 2))
            os.environ["ICB_PAIR_SEED"] = "b" * 64
            self.assertNotEqual(sample, salt("canary-rollback", 1))
            del os.environ["ICB_PAIR_SEED"]
            self.assertNotEqual(salt("canary-rollback", 1), salt("canary-rollback", 1))

    def test_fallback_keeps_the_offline_results(self):
        self.assertEqual(DRIVER["fallback"](self.out, "scoring stopped"), 2)
        result = json.loads((self.out / "result.json").read_text())
        self.assertIsNone(result["success"])
        self.assertEqual({row["status"] for row in result["checks"]}, {"INCONCLUSIVE"})
        (self.out / "local").mkdir()
        (self.out / "local/local.json").write_text(json.dumps([
            dict(id="S13-BLD-001", status="PASS", detail="x"), dict(id="S13-SDK-001", status="FAIL", detail="y")]))
        self.assertEqual(DRIVER["fallback"](self.out, "scoring stopped"), 1)
        result = json.loads((self.out / "result.json").read_text())
        self.assertEqual([row["status"] for row in result["checks"][:3]], ["PASS", "FAIL", "INCONCLUSIVE"])
        self.assertEqual((result["status"], result["success"], result["complete"]), ("FAIL", False, False))

    def test_conclusion(self):
        def rows(*states):
            return [dict(status=state, gate=True) for state in states] + [dict(status="FAIL", gate=False)]

        self.assertEqual(score.conclude(rows("PASS", "PASS")), ("PASS", True, 0))
        self.assertEqual(score.conclude(rows("PASS", "FAIL", "INCONCLUSIVE")), ("FAIL", False, 1))
        self.assertEqual(score.conclude(rows("PASS", "INCONCLUSIVE")), ("INCONCLUSIVE", False, 2))

    def test_one_failed_trial_leaves_the_others(self):
        first, second = "canary-rollback-130021", "canary-rollback-130027"
        (self.out / first).mkdir()
        (self.out / first / "run.json").write_text('{"deployment": {}}')
        (self.out / first / "down.json").write_text('{"exit_code": 0}')
        (self.out / "trial-errors.json").write_text(json.dumps([dict(trial=second, detail="up failed", submission=True)]))
        bundles, failed = score.trials(self.out)
        self.assertEqual(bundles, [{"deployment": {"down": {"exit_code": 0}}}])
        self.assertEqual(failed, {("canary-rollback", 130027): "up failed"})

    def test_trial_is_prepared_again_only_before_the_submission_runs(self):
        attempts = []

        def direct_run(docker, plan, seed, root, output, started=False):
            attempts.append(root.name)
            root.mkdir()
            output.mkdir()
            if started:
                (root / "deployment-started").touch()
            if started or len(attempts) == 1:
                raise RuntimeError("stopped")

        work = self.out / "work"
        work.mkdir()
        with patch.dict(SCOPE, direct_run=direct_run), contextlib.redirect_stderr(io.StringIO()):
            DRIVER["trial"](None, "p", 1, work, self.out)
        self.assertEqual(attempts, ["p-1", "p-1-again"])
        with patch.dict(SCOPE, direct_run=lambda *args: direct_run(*args, started=True)), self.assertRaises(RuntimeError):
            DRIVER["trial"](None, "p", 2, work, self.out)
        self.assertEqual(attempts[2:], ["p-2"])

    def test_source_digest_covers_links_and_unusual_names(self):
        def digest():
            return grader.source_digest(self.out)

        (self.out / "a").write_text("x")
        plain = digest()
        (self.out / "link").symlink_to("a")
        linked = digest()
        (self.out / "link").unlink()
        (self.out / "link").symlink_to("missing")
        self.assertEqual(len({plain, linked, digest()}), 3)
        os.close(os.open(os.fsencode(self.out) + b"/\xff", os.O_CREAT))
        digest()

    def test_status_file(self):
        reference = TESTS.parent / "solution/app/STATUS.yaml"
        problem, path = DRIVER["status_problem"], self.out / "STATUS.yaml"
        self.assertIsNone(problem(reference))
        self.assertIsNotNone(problem(path))
        text = reference.read_text()
        for old, new in (("task: S13", "task: S12"), ("REQ-S13-REG-001", "REQ-S13-OPS-001"), ("status: done", "status: finished"),
                         ("status: done", "status: blocked"), ("p_pass: 0.9", "p_pass: 2"), ("claims:", "claims: [")):
            path.write_text(text.replace(old, new, 1))
            self.assertIsNotNone(problem(path), new)


class CommandTests(unittest.TestCase):
    def test_a_command_that_hangs_is_reported(self):
        with patch.object(deployment, "APP", "/"):
            self.assertEqual(deployment.command(["-c", "exit 3"], 10, None, None), 3)
            self.assertEqual(deployment.command(["-c", "sleep 60"], 0.2, None, None), 124)


class Local:
    """Stands for the process service of the participant container."""
    def __init__(self, uid):
        pass

    def Popen(self, argv, **kwargs):
        process = subprocess.Popen([sys.executable, "-c", Local.program], **dict(kwargs, cwd="/"))
        process.proxy = process
        return process


LOAD = """
import json, sys, time
for line in sys.stdin:
    command = json.loads(line)
    if command["cmd"] == "connect":
        print(json.dumps({"result": "connected"}), flush=True)
    if command["cmd"] == "submit":
        SUBMIT
    if command["cmd"] == "drain":
        print(json.dumps({"result": "drained"}), flush=True)
        break
"""
ANSWER = 'print(json.dumps({"id": command["id"], "sdk_result": {"result": "ok"}}), flush=True)'


class AdapterTests(unittest.TestCase):
    def run_load(self, submit, abort=None):
        Local.program = LOAD.replace("SUBMIT", submit)
        rows = [dict(id=str(i), key="k", request_id="r", session="s", scheduled_ms=0, abort_after_events=abort,
                     sdk_result=None, body=dict(model="m", seed=1)) for i in range(3)]
        with tempfile.TemporaryDirectory() as directory, \
                patch.dict(sys.modules, cb_sandbox=types.SimpleNamespace(Processes=Local)), \
                patch.object(capture.Adapter, "DRAIN_S", 2):
            adapter = capture.Adapter("python", {}, capture.Clock(), Path(directory))
            for row in rows:
                adapter.submit(row)
            problem = adapter.finish()
            adapter.process.stdout.close()
        return [row["sdk_result"] is not None for row in rows], problem

    def test_compliant_adapter(self):
        self.assertEqual(self.run_load(ANSWER), ([True] * 3, None))

    def test_cancelled_load_requires_cancellation_result(self):
        reply = ANSWER.replace('"ok"', '"error", "code": "cancelled"')
        self.assertEqual(self.run_load(reply, 4), ([True] * 3, None))
        self.assertIn("did not report cancellation", self.run_load(ANSWER, 4)[1])

    def test_lost_calls_are_reported_and_do_not_stop_the_trial(self):
        for name, submit, answered, expected in (
                ("crash", ANSWER + '; sys.exit(3)', 1, "status 3"),
                ("silence", ANSWER + ' if command["id"] == "0" else None', 1, "2 calls without a result"),
                ("noise", 'print("[]", flush=True); ' + ANSWER, 3, "3 malformed"),
                ("hang", 'time.sleep(60)', 0, "did not exit")):
            with self.subTest(name):
                calls, problem = self.run_load(submit)
                self.assertEqual(sum(calls), answered)
                self.assertIn(expected, problem)

    def test_unanswered_connect(self):
        with patch(__name__ + ".LOAD", LOAD.replace('"connected"', '"ready"')):
            calls, problem = self.run_load(ANSWER)
        self.assertIn("did not answer connect", problem)

    def test_unencodable_documents_do_not_enter_the_evidence(self):
        for raw in (b'{"a": NaN}', b'{"a": 1e999}', b'{"a": "\\ud800"}', b"[" * 100000, b"\xff", b"3"):
            self.assertIsNone(capture.document(raw))
        self.assertEqual(capture.document(b'[{"a": 1}]'), [{"a": 1}])
        self.assertIsNone(capture.mapping(b"[]"))


class StreamTests(unittest.TestCase):
    def test_first_role_and_cancellation_across_read_boundaries(self):
        role = b'data: {"choices":[{"delta":{"role":"assistant"}}],"halyard":{}}\r\n\r\n'
        token = b'data: {"choices":[{"delta":{"content":""}}]}\n\n'
        prefix = role + token * 4
        full = prefix + token + b'data: [DONE]\n\n'
        for size in (1, 13, len(role), len(prefix), len(full)):
            tap = capture.StreamTap(4)
            observed = b""
            for i in range(0, len(full), size):
                chunk, stopped = tap.forward(full[i:i+size])
                observed += chunk
                self.assertEqual(tap.begun, len(observed) >= len(role))
                if stopped:
                    break
            self.assertTrue(stopped)
            self.assertEqual(observed, prefix)
        tap = capture.StreamTap(7)
        self.assertEqual(tap.forward(full), (full, False))
        tap = capture.StreamTap(None)
        tap.forward(token + role)
        self.assertFalse(tap.begun)

    def test_client_close_requires_peer_eof(self):
        ingress, sdk = socket.socketpair()
        with ingress, sdk:
            self.assertFalse(capture.client_closed(ingress, 0))
            sdk.shutdown(socket.SHUT_WR)
            self.assertTrue(capture.client_closed(ingress, 1))

    def test_early_stop_shortens_only_the_affected_probe(self):
        collector = trial.Trial.__new__(trial.Trial)
        collector.plan = "canary-rollback"
        leaving = trial.LEAVING
        target = trial.WORKLOAD.DRAIN_TOKENS

        def oracle(calls, only_release=None):
            for call in calls:
                length = call["length"] if only_release is None else (1 if call["body"]["seed"] == 1 else target)
                call["oracle"][leaving] = dict(release=leaving, token_ids=list(range(length)))

        collector.oracle = oracle
        calls = [dict(id=str(i), phase="billing-retry", abort_after_events=12, length=n)
                 for i, n in enumerate((1, 7, 12, 22))]
        collector.prepare_cancellations(calls)
        self.assertEqual([c["abort_after_events"] for c in calls], [1, 6, 11, 12])
        calls = [dict(id=str(i), phase="rec-transition", body=dict(seed=1, max_tokens=n))
                 for i, n in enumerate((32, target))]
        collector.prepare_drains(calls)
        self.assertNotIn("drain_variant", calls[0])
        self.assertEqual((calls[1]["body"]["seed"], calls[1]["drain_variant"]), (2, 1))


class BillingRecoveryTests(unittest.TestCase):
    def test_schedule_both_queries_at_the_deadline(self):
        now, scheduled, waits = [1000], [], []
        collector = trial.Trial.__new__(trial.Trial)
        collector.keys = {"acme": "a", "globex": "g"}
        collector.run = {"record_queries": []}

        def wait(at):
            waits.append(at)
            now[0] = max(now[0], at)

        collector.clock = types.SimpleNamespace(epoch_ms=0, now=lambda: now[0], wait=wait)
        health = iter(((503, 1300), (200, 1750)))

        def exchange(url, **kwargs):
            if url.endswith("/healthz"):
                self.assertEqual(kwargs["timeout"], 20)
                status, now[0] = next(health)
                return status, {}, b""
            self.assertEqual(len(scheduled), 2)
            self.assertGreaterEqual(now[0], 11750)
            return 200, {}, b'{"data":[]}'

        def submit(fn, *args):
            # Defer execution until result() so serial submission and waiting cannot pass.
            scheduled.append(args)
            return types.SimpleNamespace(result=lambda: fn(*args))

        outage = {"ended_ms": 1000}
        with patch.object(trial, "exchange", exchange), patch.object(trial.time, "sleep"):
            collector.recovered_records(outage, 0, types.SimpleNamespace(submit=submit))
        self.assertEqual(outage["billing_health"], {"at_ms": 1750, "status": 200})
        self.assertEqual(waits, [11750, 11750])
        self.assertEqual([(r["tenant"], r["sent_ms"]) for r in collector.run["record_queries"]],
                         [("acme", 11750), ("globex", 11750)])


class RolloutEndTests(unittest.TestCase):
    """What the collector does while the last rollout of a trial ends."""
    def collector(self, **parts):
        collector = trial.Trial.__new__(trial.Trial)
        vars(collector).update(clock=types.SimpleNamespace(now=lambda: 0, wait=lambda at: None), next_rollout="/ro-2", **parts)
        return collector

    def test_only_an_engine_that_has_given_up_the_release_is_killed(self):
        def killed(answers, limit_s=60):
            """answers holds what the device of each replica says, round by round. The last answer stays."""
            def holds_leaving(name):
                rows = answers[name]
                answer = rows.pop(0) if len(rows) > 1 else rows[0]
                if answer is None:
                    raise ConnectionError("late")
                return answer

            kills, ready = [], [False, True]
            collector = self.collector(holds_leaving=holds_leaving,
                                       kill=lambda name, *_: kills.append(name) or {},
                                       restarted=lambda *_: (ready.pop(0), {}))
            collector.kill_changed_engine(list(answers), time.monotonic() + limit_s)
            self.assertEqual(ready, [] if kills else [False, True], "the next process has to be ready")
            return kills

        self.assertEqual(killed(dict(r1=[True], r2=[True, None, False])), ["r2"])
        self.assertEqual(killed(dict(r1=[False], r2=[False])), ["r1"])
        self.assertEqual(killed(dict(r1=[True], r2=[None]), limit_s=0.2), [])
        self.assertEqual(killed({}), [])

    def test_polling_ends_with_the_engine_the_rollout_and_the_placement(self):
        engine, polls = Future(), []

        def control(label, path):
            polls.append(label)
            if len(polls) == 6:
                engine.set_result(None)
            if label == "rec-status":
                return dict(state="finalized" if len(polls) > 2 else "finalizing")
            return dict(replicas=[dict(state="serving"), dict(state="starting" if len(polls) == 8 else "serving")])

        self.collector(control=control).await_rollout_end(engine, time.monotonic() + 60)
        self.assertEqual(len(polls), 10)
        polls.clear()
        self.collector(control=lambda label, path: polls.append(label)).await_rollout_end(Future(), time.monotonic())
        self.assertEqual(polls, ["rec-status", "rec-placement"])


if __name__ == "__main__":
    unittest.main()
