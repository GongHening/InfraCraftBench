"""Success, retention, buffer bound, purge and the workload behind a check: a compliant record passes and each deviation fails."""
import base64
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace as Row
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import checks_platform
import checks_rl
from context import Context
from evidence import Case, source_digest
from model import Incomplete, Violation

JOB, TOTAL = "j-1", 16


class Success(unittest.TestCase):
    """The first poll that shows SUCCEEDED comes at 50, after the trainer, the final version and the final checkpoint."""

    def setUp(self):
        self.attempt = Row(node="x3-trainer", pid=7, start_ns=1, end_ns=40)
        self.written = {"version": 20, "checkpoint": 30}

    def check(self):
        view = Row(job_id=JOB, initial=0, total=TOTAL, generations=[Row(begin_ns=5)], attempts={"t-1": self.attempt},
                   final_attempt=lambda: self.attempt)
        log = Row(latest_history=lambda *_: [{"value": {"version": TOTAL}, "end_ns": self.written["version"]}],
                  checkpoints=lambda *_: [{"version": TOTAL, "end_ns": self.written["checkpoint"]}])
        context = Mock(jobs=lambda _: [{"job_id": JOB, "tenant": "orchid"}], view=lambda *_: view,
                       polls=lambda *_: [(9, {"state": "RUNNING"}), (50, {"state": "SUCCEEDED"})],
                       state_times=lambda *_: {"SUCCEEDED": 50})
        with patch.object(checks_platform, "ObjectLog", return_value=log), \
                patch.object(checks_platform, "_exit_ns", return_value=60), \
                patch.object(checks_platform, "_job_probes"), patch.object(checks_platform, "_pending_job_operations"):
            return checks_platform.job_lifecycle(context, 29)

    def test_order(self):
        self.assertEqual(self.check()["job_drain_s"], 10 / checks_platform.SECOND)
        for change in (lambda: setattr(self.attempt, "end_ns", 51), lambda: setattr(self.attempt, "end_ns", None),
                       lambda: self.written.update(version=51), lambda: self.written.update(checkpoint=51)):
            self.setUp()
            change()
            with self.assertRaises(Violation):
                self.check()


class Retention(unittest.TestCase):
    """Staleness 2, a checkpoint every 4 updates, the last 2 kept. Update u commits from 100u+100 to 100u+110."""

    def setUp(self):
        self.view = Row(job_id=JOB, initial=0, total=TOTAL, staleness=2, spec={"checkpoint": {"keep_last": 2}},
                        all_executions=lambda: [Row(update=u, commit_begin_ns=100 * u + 100) for u in range(TOTAL)])
        self.commits = [{"version": v, "start_ns": 100 * v + 5, "end_ns": 100 * v + 6} for v in (4, 8, 12, 16)]
        self.deleted = {v: 100 * (v + 4) + 1 for v in range(12)}
        self.deleted.update({4: 1206, 8: 1606})
        self.reads = []

    def check(self):
        def entry(method, version, at):
            return {"method": method, "bucket": "b", "key": "jobs/%s/versions/%019d/manifest.json" % (JOB, version),
                    "start_ns": at, "end_ns": at}
        deletes = [(v, entry("DELETE", v, at)) for v, at in self.deleted.items()]
        log = Row(checkpoints=lambda *_: self.commits, deletions=lambda *_: deletes,
                  failed_version_reads=lambda *_: [(v, entry("GET", v, at)) for v, at in self.reads],
                  writes=[entry("PUT", v, 0) for v in range(TOTAL + 1)] + [e for _, e in deletes])
        context = Mock(tenant_bucket=lambda *_: "b")
        return checks_rl._retention(context, None, {"tenant": "orchid"}, self.view, log, range(TOTAL + 1))

    def test_deletion_during_the_releasing_commit(self):
        self.reads = [(0, 500)]
        self.assertEqual(self.check(), 12)

    def test_deviations(self):
        for change in (lambda: self.deleted.update({3: 650}),    # still inside the window
                       lambda: self.deleted.update({8: 1300}),   # still named by a retained checkpoint
                       lambda: self.deleted.update({12: 1700}),  # a checkpoint retained at the end
                       lambda: self.deleted.update({16: 1700}),  # the final version
                       lambda: self.deleted.pop(5),              # never deleted
                       lambda: self.reads.append((6, 900))):     # unreadable inside the window
            self.setUp()
            change()
            with self.assertRaises(Violation):
                self.check()


class Buffer(unittest.TestCase):
    def test_peak(self):
        generations = [Row(submitted_ns=i, done={"record_sha256": str(i)}) for i in range(4)]
        batch = {"groups": [{"record_sha256": str(i)} for i in range(4)]}
        view = Row(generations=generations, spec={"buffer": {"max_samples": 32}},
                   all_executions=lambda: [Row(batch=batch, batch_ns=9)])
        self.assertEqual(checks_rl._buffer_peak(view), 32)
        view.spec["buffer"]["max_samples"] = 24
        with self.assertRaises(Violation):
            checks_rl._buffer_peak(view)


class Lifecycle(unittest.TestCase):
    def setUp(self):
        def status(ready):
            stdout = base64.b64encode(json.dumps({"ready": ready, "components": []}).encode()).decode()
            return {"stdout_b64": stdout, "exit_code": 0 if ready else 1, "expected_ready": ready}
        down = {"exit_code": 0, "started_ns": 1, "ended_ns": 2, "remaining": [{"kind": "PersistentVolumeClaim"}]}
        self.deploy = {"up_exit_code": 0, "status_runs": [status(True), status(False)], "down_runs": [down, down],
                       "up_again_exit_code": 0, "purge_run": {"exit_code": 0, "remaining": []}}

    def check(self):
        case = Row(http=lambda _: Row(status=200, json=lambda: {}))
        return checks_platform.lifecycle(Mock(case=lambda *_: type("C", (), {
            "__getitem__": lambda _, name: self.deploy, "http": lambda _, name: case.http(name)})()), 29)

    def test_purge(self):
        self.check()
        for change in ({"exit_code": 1}, {"remaining": [{"kind": "PersistentVolumeClaim"}]}):
            self.setUp()
            self.deploy["purge_run"].update(change)
            with self.assertRaisesRegex(Violation, "purge"):
                self.check()

    def test_a_command_that_was_not_run_is_no_violation(self):
        for field in ("purge_run", "up_again_exit_code", "down_runs"):
            self.setUp()
            del self.deploy[field]
            with self.assertRaises(Incomplete):
                self.check()


class SubmissionTree(unittest.TestCase):
    def test_links(self):
        for target, valid in (("a", True), ("../outside", False), ("missing", False), ("link", False)):
            with self.subTest(target), tempfile.TemporaryDirectory() as directory:
                root = Path(directory) / "tree"
                root.mkdir()
                (Path(directory) / "outside").touch()
                (root / "a").write_text("a")
                plain = source_digest(root)
                (root / "link").symlink_to(target)
                if valid:
                    self.assertNotEqual(source_digest(root), plain)
                else:
                    with self.assertRaises(ValueError):
                        source_digest(root)


class Workload(unittest.TestCase):
    """A record without any violation must not pass when the jobs behind it did no work."""

    def setUp(self):
        self.context = Context(None, None, None, None)

    def test_the_clean_job_has_to_end(self):
        case = Mock(spec=Case, family="clean", key="clean:29")
        checks = (checks_rl.version_tags, checks_rl.publish_atomicity, checks_rl.load_consistency, checks_rl.memory,
                  checks_platform.isolation)
        for state, error in (("FAILED", Violation), (None, Incomplete)):
            final = patch.object(Context, "final_job", return_value=({"state": state}, b"")) if state else \
                patch.object(Context, "final_job", side_effect=Incomplete("not recorded"))
            with final, patch.object(Context, "case", return_value=case), patch.object(Context, "view", return_value=Mock()), \
                    patch.object(Context, "jobs", return_value=[{"job_id": JOB, "tenant": "orchid"}]):
                for check in checks:
                    with self.subTest(check.__name__, state=state), self.assertRaises(error):
                        check(self.context, 29)

    def test_a_job_of_every_tenant_has_to_train(self):
        committed = {"A": 3, "B": 1, "CO1": 1}
        case = Case(None, "tenancy:29", {"family": "tenancy", "seed": 29, "status": "completed", "ended_ns": 9,
                                         "jobs": [{"job_id": "j-" + symbol, "symbol": symbol} for symbol in committed]})
        with patch.object(Context, "view", side_effect=lambda _, job: Row(committed_before=lambda _: committed[job["symbol"]])), \
                patch.object(Context, "case", return_value=case):
            self.context.require_workload(case)
            committed["CO1"] = 0
            self.context.require_workload(case, ("A", "B"))
            for call in (self.context.require_workload, lambda _: checks_platform.secret_hygiene(self.context, 29)):
                with self.assertRaisesRegex(Violation, "committed no update"):
                    call(case)
            case.jobs().pop()
            with self.assertRaises(Incomplete):
                self.context.require_workload(case)


if __name__ == "__main__":
    unittest.main()
