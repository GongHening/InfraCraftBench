"""Exit paths of the adapter and of the collector. No Docker and no device services."""
import contextlib
import io
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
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
    def run_load(self, submit):
        Local.program = LOAD.replace("SUBMIT", submit)
        rows = [dict(id=str(i), key="k", request_id="r", session="s", scheduled_ms=0, abort_after_events=None,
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


if __name__ == "__main__":
    unittest.main()
