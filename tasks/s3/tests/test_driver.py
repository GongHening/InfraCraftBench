# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise teardown and job admission offline with real filesystem entries."""
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from cluster import AuditReceiver, Cluster
from compact_plan import case_matrix
import deliverables
import evaluate
from evaluate import read_lines, run_case
from observations import NODE_ALLOWANCE, generation_inventory, occupancy
from score import name_probe


class DriverTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "topology.json").write_text("{}")
        self.case = next(case for case in case_matrix() if case["id"] == "sut-clean-31")
        self.path = self.root / "cases" / self.case["id"]
        scratch = tempfile.mkdtemp(dir=self.root)
        with patch("cluster.tempfile.mkdtemp", return_value=scratch):
            self.cluster = Cluster(self.root, self.path, self.root, self.root, "offline")
        self.addCleanup(self.cluster.trace.out.close)
        self.docker = Mock(return_value=SimpleNamespace(returncode=0, stdout="", stderr=""))
        mocked = patch("cluster.docker", self.docker)
        mocked.start()
        self.addCleanup(mocked.stop)

    def test_archive_only_regular_files_and_directories(self):
        cluster = self.cluster
        storage = cluster.storage["worker-0"] = cluster.scratch / "worker-0-data"
        nested = storage / "sub"
        nested.mkdir(parents=True)
        (nested / "log").write_text("worker log")
        os.mknod(storage / "checkpoint-agent.sock", stat.S_IFSOCK | 0o600)
        os.mkfifo(nested / "pipe")
        (nested / "link").symlink_to(self.root, target_is_directory=True)
        (storage / "broken").symlink_to("missing")
        self.assertEqual(cluster.close(), [])
        copied = self.path / "worker-0-data"
        self.assertEqual((copied / "sub/log").read_text(), "worker log")
        self.assertEqual({str(path.relative_to(copied)) for path in copied.rglob("*")}, {"sub", "sub/log"})
        rows = read_lines(self.path / "host.jsonl")
        self.assertEqual({r["path"] for r in rows if r["op"] == "archive_skip"},
                         {"sub/link", "broken", "sub/pipe", "checkpoint-agent.sock"})
        self.assertEqual(rows[-1]["op"], "network_remove")
        self.assertFalse(cluster.scratch.exists())
        self.assertTrue(cluster.trace.out.closed)

    def test_archive_exception_does_not_discard_measured_case(self):
        cluster = self.cluster
        cluster.storage["worker-0"] = cluster.scratch / "missing"
        cluster.storage["worker-1"] = cluster.scratch / "other"
        cluster.storage["worker-1"].mkdir()
        cluster.provision = Mock()
        cluster.submitted_ns, cluster.terminal_ns = 11, 42
        cluster.run_control = Mock(return_value={"state": "COMPLETED"})
        cluster.audit = Mock(rows=[("worker-0", 22, {"rank": 0})], rejected=[])
        observer = Mock(errors=[], fired=[], commits=[], shards=[])
        case = next(c for c in case_matrix() if c["id"] == "baseline-clean-31")
        args = SimpleNamespace(assets=self.root, run_id="offline", image="offline")
        with patch("evaluate.ControlCluster", return_value=cluster), patch("evaluate.Sampler"), \
                patch("evaluate.PhaseObserver", return_value=observer):
            run_case(self.root, self.root, self.root, args, case, ())
        result = json.loads((cluster.out / "case.json").read_text())
        self.assertEqual(result["terminal"]["state"], "COMPLETED")
        self.assertIn("archive worker-0", result["observer_errors"][0])
        self.assertTrue((cluster.out / "worker-1-data").is_dir())
        self.assertFalse(cluster.scratch.exists())
        self.docker.assert_called_once_with("network", "rm", cluster.net, check=False)

    def test_held_uploads_and_readers_wait_for_the_terminal_state(self):
        order = []

        def step(name, value):
            return lambda *_: order.append(name) or value

        cluster = Mock(out=self.path, submitted_ns=11, audit=Mock(rows=[], rejected=[]))
        cluster.wait.side_effect = step("terminal", {"state": "CANCELLED"})
        cluster.call.return_value = [200, []]
        cluster.close.return_value = []
        observer = Mock(errors=[], fired=[], commits=[], shards=[])
        observer.settle.side_effect = step("settle", None)
        case = next(c for c in case_matrix() if c["id"] == "sut-ack_cancel-31")
        args = SimpleNamespace(assets=self.root, run_id="offline", image="offline")
        with patch.multiple("evaluate", Cluster=Mock(return_value=cluster), PhaseObserver=Mock(return_value=observer),
                            ManifestWindow=Mock(), Sampler=Mock(), CatalogSampler=Mock(),
                            verify_processing=step("processing", {}), capture_final=step("final", None),
                            generation_inventory=lambda _: {}), patch("evaluate.time.sleep"):
            result = run_case(self.root, self.root, self.root, args, case, ())
        self.assertNotIn("error", result)
        self.assertEqual(order, ["terminal", "settle", "processing", "final"])

    def streamed_completion(self, finished_by_state):
        cluster = self.cluster
        cluster.job = "job"
        cluster.addresses["controller"] = "127.0.0.1"
        cluster.audit = Mock()
        peers = [{"pid": rank + 1, "start_ticks": 1, "exited": False} for rank in range(4)]
        cluster.audit.exits.return_value = peers
        local = cluster.shared / "ckpt/job/final.safetensors"
        local.parent.mkdir(parents=True)
        # A nested state and a split UTF-8 character may precede the top-level job state.
        job = {"id": "job", "attempt_id": "a", "spec": self.case["job"],
               "events": [{"type": "completed", "detail": {"state": "COMPLETED", "text": "✓"}, "at_unix_ns": 1}],
               "state": "COMPLETED", "metrics": {}}
        body = json.dumps(job, ensure_ascii=False).encode().replace(b'"state": "COMPLETED"',
                                                                   br'"st\u0061te": "COMPLET\u0045D"')
        boundary = body.index(b', "metrics"')
        finish = boundary - 2 if finished_by_state else boundary + 1

        class Response(io.BytesIO):
            status = 200

            def read1(self, size):
                return self.read(1)

            def read(self, size=-1):
                start = self.tell()
                data = super().read(size)
                if start < finish <= self.tell():
                    cluster.audit.exits.return_value = [dict(p, exited=True) for p in peers]
                    local.write_bytes(b"final")
                return data

        with patch("cluster.urllib.request.urlopen", side_effect=[Response(body), Response(body)]):
            for _ in range(2):
                self.assertEqual(cluster.call("/api/v1/jobs/job"), (200, job))
        cluster.audit.exits.assert_called_once_with()
        return cluster.completion

    def test_completion_after_headers_before_the_state_is_valid(self):
        probe = self.streamed_completion(True)
        self.assertTrue(all(p["exited"] for p in probe["peers"]))
        self.assertIn("local", probe)

    def test_a_late_response_tail_and_later_queries_cannot_supply_completion_evidence(self):
        probe = self.streamed_completion(False)
        self.assertFalse(any(p["exited"] for p in probe["peers"]))
        self.assertNotIn("local", probe)

    @unittest.skipUnless(hasattr(os, "pidfd_open"), "requires Linux pidfds")
    def test_exit_probe_does_not_wait_for_a_live_process(self):
        audit = AuditReceiver.__new__(AuditReceiver)
        audit.cv = threading.Condition()
        with subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE) as child:
            fd = os.pidfd_open(child.pid)
            self.addCleanup(os.close, fd)
            audit.peers = {(child.pid, 1): fd}
            self.assertFalse(audit.exits()[0]["exited"])
            child.stdin.close()
            child.wait(timeout=10)
            self.assertTrue(audit.exits()[0]["exited"])

    def test_cleanup_continues_after_stop_and_inventory_errors(self):
        cluster = self.cluster
        cluster.containers["io"] = "test-io"
        cluster.deploy = Mock(side_effect=RuntimeError("stop failed"))
        errors = cluster.close(on_stopped=Mock(side_effect=OSError("inventory failed")))
        self.assertEqual(len(errors), 2)
        self.assertIn("stop failed", errors[0])
        self.assertIn("inventory failed", errors[1])
        self.assertEqual([r["op"] for r in read_lines(self.path / "host.jsonl")], ["remove", "network_remove"])
        self.assertFalse(cluster.scratch.exists())

    def submit(self, reject_unicode):
        cluster = self.cluster
        cluster.blob = SimpleNamespace(scope=None)
        job = self.case["job"]

        def reply(endpoint, body):
            if reject_unicode and not body["name"].isascii():
                code, payload = 400, {"error": "invalid_job"}
            else:
                code, payload = 201, {"id": "job", "spec": body}
            cluster.trace.record(op="http", role="controller", endpoint=endpoint, body=body,
                                 status=code, reply=payload)
            return code, payload

        cluster.call = reply
        cluster.submit(job, self.case["fallback_name"])
        self.assertEqual(cluster.blob.scope, "job")
        cluster.blob = None
        self.assertEqual(cluster.close(), [])
        return read_lines(self.path / "host.jsonl")

    def test_character_limit_and_echo(self):
        job = self.case["job"]
        self.assertEqual(len(job["name"]), 96)
        self.assertGreater(len(job["name"].encode()), 96)
        rows = self.submit(False)
        self.assertEqual(len([r for r in rows if r["op"] == "http"]), 1)
        self.assertIsNone(name_probe(rows, job))
        rows[0]["reply"]["spec"]["name"] = "lost"
        self.assertIsNotNone(name_probe(rows, job))
        self.assertIsNotNone(name_probe([], job))

    def test_rejected_name_falls_back_to_ascii(self):
        rows = self.submit(True)
        self.assertEqual([r["status"] for r in rows if r["op"] == "http"], [400, 201])
        self.assertEqual(rows[1]["body"], {**self.case["job"], "name": self.case["fallback_name"]})
        self.assertEqual(name_probe(rows, self.case["job"])["status"], 400)


class StorageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        nodes = ("io", "worker-0")
        blob = SimpleNamespace(objects=root / "objects", uploads=root / "uploads", lock=threading.RLock(),
                               index={}, active={})
        self.cluster = SimpleNamespace(shared=root / "shared", blob=blob, job="job",
                                       storage={node: root / node for node in nodes},
                                       tmp={node: root / (node + "-tmp") for node in nodes})
        self.write(self.cluster.shared / "ckpt/job/7/rank-0/padding.bin", 4 << 20)

    def write(self, path, size):
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("wb") as stream:
            stream.truncate(size)

    def test_staging_outside_the_checkpoint_directories_counts(self):
        cluster = self.cluster
        self.write(cluster.storage["io"] / "transactions/state.json", 1000)
        self.write(cluster.storage["worker-0"] / "jobs/a.log", 1 << 20)
        (cluster.shared / "link").symlink_to(cluster.storage["worker-0"] / "jobs/a.log")
        self.assertEqual(occupancy(cluster), (4 << 20) + 1000)
        self.write(cluster.tmp["worker-0"] / "stage", 8 << 20)
        self.assertEqual(occupancy(cluster), (4 << 20) + 1000 + (1 << 20) + (8 << 20) - NODE_ALLOWANCE)

    def test_abandoned_files_have_no_owner(self):
        cluster = self.cluster
        self.write(cluster.shared / "ckpt/job/final.safetensors", 1 << 20)
        self.write(cluster.shared / "ckpt/job/index.json", 500)
        cluster.blob.index = {"job/7/rank-0/padding.bin": {"bytes": 4 << 20}}
        self.assertEqual(generation_inventory(cluster)["abandoned"], [])
        self.write(cluster.shared / "work/padding.bin", 4 << 20)
        self.write(cluster.shared / "ckpt/job/7/rank-0/padding.bin.tmp", 4 << 20)
        cluster.blob.index["job/old/model.safetensors"] = {"bytes": 1 << 20}
        self.assertEqual(generation_inventory(cluster)["abandoned"], [
            "ckpt/job/7/rank-0/padding.bin.tmp", "ckpt/job/old/model.safetensors", "work/padding.bin"])


class DeliverablesTest(unittest.TestCase):
    base = evaluate.TASK / "environment/app"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.app = Path(tmp.name) / "app"
        shutil.copytree(self.base, self.app)

    def inspect(self):
        return deliverables.inspect(self.base, self.app, self.app)

    def test_starting_tree_and_solution_have_no_deviation(self):
        self.assertEqual(set(map(len, self.inspect().values())), {0})
        subprocess.run([str(evaluate.TASK / "solution/solve.sh"), str(self.app)], check=True)
        self.assertEqual(set(map(len, self.inspect().values())), {0})

    def test_the_reference_is_graded_as_a_submission_would_be(self):
        """The assembled tree holds the delivered bytes, without any adjustment for the grading scale."""
        work = self.app.parent / "work"
        work.mkdir()
        evaluate.prepare(work)
        evaluate.install(work, None)
        delivered = evaluate.TASK / "solution/app"
        for path in delivered.rglob("*"):
            if path.is_file():
                name = path.relative_to(delivered)
                self.assertEqual((work / "app" / name).read_bytes(), path.read_bytes(), name)
        for name in (evaluate.TASK / "solution/deleted.txt").read_text().split():
            self.assertFalse((work / "app" / name).exists(), name)

    def test_deviations(self):
        (self.app / "codebase/workload/train.py").write_text("print()\n")
        (self.app / "codebase/node.py").write_text("# import ray\nfrom torch.distributed import checkpoint\n")
        (self.app / "selftest.sh").unlink()
        status = (self.app / "STATUS.yaml").read_text()
        (self.app / "STATUS.yaml").write_text(status.replace("REQ-S3-CKP-002", "REQ-S3-CKP-001"))
        facts = self.inspect()
        self.assertEqual(facts["altered_contracts"], ["codebase/workload/train.py"])
        self.assertEqual(facts["forbidden_imports"], [["codebase/node.py", "torch.distributed.checkpoint"]])
        self.assertEqual(facts["deliverables"], ["selftest.sh is missing or empty", "REQ-S3-CKP-001: more than one claim",
                                                 "REQ-S3-CKP-002: no claim"])
        (self.app / "STATUS.yaml").write_text("[")
        self.assertIn("malformed", self.inspect()["deliverables"][-1])


class ExitTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "out"
        for name, value in (("host_problem", None), ("assign_cpus", ([()] * 3, [])), ("runtime", self.root),
                            ("sha", "x"), ("launch_replay", 0)):
            mocked = patch.object(evaluate, name, return_value=value)
            setattr(self, name, mocked.start())
        self.build = patch.object(evaluate, "build", return_value=SimpleNamespace(
            returncode=0, stdout="ok", stderr="")).start()
        self.observe = patch.object(evaluate, "observe_case", side_effect=lambda *a: {"case": a[4]}).start()
        self.docker = patch.object(evaluate, "docker").start()
        self.addCleanup(patch.stopall)

    def grade(self, submission=None):
        arguments = ["evaluate", "--repo", "/", "--out", str(self.out), "--assets", str(self.root)]
        arguments += ["--submission", str(submission)] if submission else []
        with patch("sys.argv", arguments), patch("builtins.print"):
            code = evaluate.main()
        path = self.out / "result.json"
        return code, json.loads(path.read_text()) if path.exists() else None

    def assert_all(self, result, status):
        required = json.loads((evaluate.HERE / "profile.json").read_text())["checks"]
        self.assertEqual([row["status"] for row in result["checks"]], [status] * len(required))
        self.assertTrue(all(row["detail"] for row in result["checks"]))
        self.assertTrue((self.out / result["evidence"][0]).stat().st_size)

    def test_unfit_host_is_refused_before_the_build(self):
        self.host_problem.return_value = "cgroup v2 is not mounted"
        self.assertEqual(self.grade(), (3, None))
        self.build.assert_not_called()

    def test_failed_or_hanging_build_fails_every_check(self):
        for effect in ([SimpleNamespace(returncode=2, stdout="", stderr="error")],
                       subprocess.TimeoutExpired("docker", 240, output=b"\xff")):
            self.build.side_effect = effect
            code, result = self.grade()
            self.assertEqual(code, 1)
            self.assert_all(result, "FAIL")
            shutil.rmtree(self.out)

    def test_submission_that_cannot_be_copied_fails_every_check(self):
        submission = self.root / "submission"
        (submission / "deploy.sh").mkdir(parents=True)
        code, result = self.grade(submission)
        self.assertEqual(code, 1)
        self.assert_all(result, "FAIL")

    def test_scoring_container_is_repeated_once(self):
        verdict = SimpleNamespace(stdout='{"status": "FAIL"}', stderr="")
        self.docker.side_effect = [SimpleNamespace(stdout="", stderr="daemon error"), verdict]
        self.assertEqual(self.grade(), (1, {"status": "FAIL"}))
        shutil.rmtree(self.out)
        self.docker.side_effect = subprocess.TimeoutExpired("docker", 600)
        code, result = self.grade()
        self.assertEqual(code, 2)
        self.assert_all(result, "INCONCLUSIVE")


class RepetitionTest(unittest.TestCase):
    def observe(self, role, *results):
        with tempfile.TemporaryDirectory() as tmp:
            case = {"id": "case", "role": role}

            def run(*_):
                (Path(tmp) / "cases/case").mkdir(parents=True, exist_ok=True)
                return remaining.pop(0)
            remaining = list(results)
            with patch.object(evaluate, "run_case", side_effect=run):
                evaluate.observe_case(None, Path(tmp), None, None, case, ())
            return len(results) - len(remaining)

    def test_only_the_graders_own_work_is_repeated(self):
        failed = {"provisioned": True, "error": "deploy.sh start failed"}
        done = {"provisioned": True, "terminal": {"state": "COMPLETED"}}
        self.assertEqual(self.observe("sut", failed, done), 1)
        self.assertEqual(self.observe("sut", {"provisioned": False}, done), 2)
        self.assertEqual(self.observe("baseline", failed, done), 2)
        self.assertEqual(self.observe("baseline", done, done), 1)


if __name__ == "__main__":
    unittest.main()
