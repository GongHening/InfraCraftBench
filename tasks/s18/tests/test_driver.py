# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regressions for the shared volume, host checks, failed stages, API probes and incomplete jobs."""
import ctypes
import errno
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cluster
import device
import driver
import schedule
import test_checks

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "grading"))
import outcomes
import plan
SEED = schedule.SEEDS[0]
JOB = "j-000000000001"
ROOT = f"/shared/osprey/ckpt/{JOB}"


class VolumeTest(unittest.TestCase):
    def test_metadata_permissions_and_pinned_parents(self):
        compiler = shutil.which(os.getenv("CC", "cc")) or shutil.which("clang") or shutil.which("clang-18")
        if not compiler:
            self.skipTest("C compiler unavailable")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "osprey/ckpt").mkdir(parents=True)
            (root / "osprey/import").mkdir()
            (root / "alias").symlink_to(root / "osprey/import")
            target = root / "policy.so"
            subprocess.run([compiler, "-shared", "-fPIC", "-Wall", "-Werror", "-I", str(HERE),
                            "-o", str(target), "-x", "c", "-"], input="""
#define _GNU_SOURCE
#include "shared_paths.h"
int parent(int fd, const char *path) {
    const char *name;
    return parent_fd(fd, path, &name);
}
int readonly_tree(const char *path) { return imported(path); }
""", text=True, check=True)
            lib = ctypes.CDLL(str(target))
            fd = os.open(root, os.O_DIRECTORY)
            try:
                for path in ("/scratch", "/osprey/control", "/osprey/import-copy", "/osprey/ckpt/job"):
                    self.assertFalse(lib.readonly_tree(path.encode()))
                    parent = lib.parent(fd, path.encode())
                    self.assertGreaterEqual(parent, 0)
                    try:
                        os.mkdir(Path(path).name, dir_fd=parent)
                        self.assertTrue((root / path[1:]).is_dir())
                    finally:
                        os.close(parent)
                for path in ("/", "/osprey", "/osprey/ckpt", "/osprey/import", "/osprey/import/job",
                             "/scratch/../osprey/import/x", "//osprey/import/x", "/./osprey/import/x"):
                    self.assertEqual(lib.parent(fd, path.encode()), -errno.EROFS)
                self.assertTrue(lib.readonly_tree(b"/osprey/import/job"))
                self.assertEqual(lib.parent(fd, b"/alias/job"), -errno.ELOOP)
            finally:
                os.close(fd)

    def test_probe_rejects_writable_imports(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "osprey/ckpt").mkdir(parents=True)
            imports = root / "osprey/import"
            imports.mkdir()
            command = [sys.executable, "-I", "-B", "-S", "-c", device.VOLUME_PROBE, tmp]
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("writable evaluator imports", result.stderr)
            imports.chmod(0o555)
            if not os.access(imports, os.W_OK):
                subprocess.run(command, check=True)
            self.assertEqual(list(imports.iterdir()), [])

    def test_probe_requires_mount_and_independent_fsync_events(self):
        node = SimpleNamespace(cmd=lambda *args: {"exit_code": 0})
        controller = device.Device("controller")
        volume = SimpleNamespace(problems=lambda: [], devices={"controller": controller})
        with tempfile.TemporaryDirectory() as tmp:
            for base in ("/shared", "/shared/osprey", "/shared/osprey/ckpt"):
                with self.assertRaises(RuntimeError):
                    driver.check_volume(node, volume, Path(tmp))
                controller.rows.append(dict(op="fsync", path=base + "/tmp123/probe"))
            driver.check_volume(node, volume, Path(tmp))
            node.cmd = lambda *args: {"exit_code": 1}
            with self.assertRaises(RuntimeError):
                driver.check_volume(node, volume, Path(tmp))

    def test_scratch_does_not_consume_faults_or_hide_renames(self):
        worker = device.Device("worker-0")
        prefix = f"/{JOB}/step-00000007/shard-00000-of-"
        worker.configure([("eio", "write", prefix, "a", 0)])
        suffix = prefix + "00004." + "a" * 32 + ".osd"
        src, dst = "/shared/tmp" + suffix, "/shared/osprey/ckpt" + suffix
        self.assertEqual(worker.observe("before-write", src, "", 0, 1, 65534), 0)
        self.assertEqual(worker.observe("before-write", dst, "", 0, 1, 65534), -errno.EIO)
        worker.observe("rename", src, dst, 0, 1, 65534)
        worker.observe("write", src, "", 4, 1, 65534)
        rows = driver.job_disk({"worker-0": worker}, ROOT)
        self.assertEqual([row["op"] for row in rows], ["eio", "rename"])

    def test_kill_stops_the_rank_whoever_writes(self):
        rank = subprocess.Popen(["/bin/sleep", "60"])
        self.addCleanup(rank.kill)
        peer = {**cluster.identity(rank.pid), "node": "worker-0", "job_id": JOB}
        worker = device.Device("worker-0", [peer])
        prefix = f"/{JOB}/step-00000011/shard-00000-of-"
        worker.configure([("kill", "written", prefix, "k", 0)])
        path = "/shared/osprey/ckpt" + prefix + "00004." + "a" * 32 + ".osd"
        worker.observe("write", path, "", 4, os.getpid(), 65534)
        self.assertEqual(rank.wait(10), -signal.SIGKILL)
        self.assertEqual([(row["op"], row["pid"]) for row in worker.rows], [("write", os.getpid()), ("kill", rank.pid)])


class ClusterTest(unittest.TestCase):
    def test_record_cut_by_a_kill_is_not_tampering(self):
        for tail, tampered in ((b'{"job_id": "', 0), (b'{"job_id": "\n', 1)):
            owner = SimpleNamespace(groups={"n": Path("/proc/self/cgroup").read_text().strip()}, participants=[],
                                    audit=[], tamper=[], changed=threading.Condition())
            peer = dict(job_id=JOB, attempt_id="a1", rank=0, world_size=4, job_file="/data/osprey/jobs/x")
            record = json.dumps(dict(job_id=JOB, attempt_id="a1", rank=0, world_size=4, seq=0)).encode() + b"\n"
            ours, theirs = socket.socketpair()
            theirs.sendall(record + tail)
            theirs.close()
            audit = SimpleNamespace(owner=owner, node="n", hash="", runtime_hash="")
            with patch.object(cluster, "participant", return_value=peer):
                cluster.Audit.read(audit, ours)
            self.assertEqual((len(owner.audit), len(owner.tamper)), (1, tampered))

    def test_unanswered_request_is_an_observation(self):
        with socket.socket() as closed:
            closed.bind(("127.0.0.1", 0))
            address = "http://127.0.0.1:%d" % closed.getsockname()[1]
            reply = cluster.Cluster.http(SimpleNamespace(address=address), "/v1/jobs", b"{")
        self.assertIsNone(reply["status"])
        self.assertEqual(driver.fields(reply["body"]), {})


class CaptureTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        # A caller's ancestor directory must not match excluded work subtrees.
        self.out = Path(temp.name) / "topology" / "out"
        self.out.mkdir(parents=True)
        self.location = self.out / f"seed-{SEED}/clean"
        self.location.parent.mkdir()
        self.devices = {node: device.Device(node) for node in cluster.NODES}
        self.case = schedule.cases(SEED)["clean"]
        self.view = dict(id=JOB, spec=self.case["spec"], world_size=4, state="FAILED",
                         attempt=None, last_completed_step=-1, last_committed_step=-1, restarts=0)
        self.events = [dict(type="submitted", seq=1, detail={"world_size": 4}),
                       dict(type="failed", seq=2, detail={"reason": "launch failed"})]
        self.node = SimpleNamespace(shared=self.out / "shared", audit=[], participants=[], tamper=[],
                                    platform_pids=lambda node: [], http=self.http, cmd=self.cmd)
        (self.node.shared / "osprey/ckpt").mkdir(parents=True)

    def http(self, path, body=None):
        value = {"events": {"events": self.events}, "checkpoints": {"checkpoints": []},
                 "metrics": {}, "jobs": {**self.view, "state": "QUEUED"},
                 JOB: self.view}[path.split("/")[-1].split("?")[0]]
        return dict(status=201 if body else 200, body=json.dumps(value), at_ns=10, end_ns=20)

    def cmd(self, node, cli, name, job):
        return dict(exit_code=0, stdout=self.http("/" + (job if name == "status" else name))["body"])

    def capture(self):
        memory = dict(at_ns=15, nodes={node: {"oom_kill": 0, "max": 4 * 1024**3} for node in cluster.NODES})
        with patch.object(driver, "memory", return_value=memory):
            result = driver.case_run(self.node, self.devices, self.case, self.location, HERE / "grading",
                                     {}, None, None, "clean")
        driver.save(self.location / "terminal.json", result[0])
        return result

    def test_absent_inventory_keeps_terminal_and_requires_verified_failure(self):
        final, responses, memory = self.capture()
        self.assertIsNone(final["inventory"])
        self.assertEqual(final["view"], self.view)
        self.assertEqual((self.location / "ranks.jsonl").read_text(), "")
        def proof():
            return driver.clean_launch_failure(SEED, final, responses, memory, self.node, self.devices)
        self.assertEqual(proof()["check"], "S18-PRF-001")
        for changed in ({"state": "RUNNING"}, {"state": "COMPLETED"}, {"id": "j-ffffffffffff"},
                        {"spec": {}}, {"attempt": {"id": "a1"}}):
            with patch.dict(final["view"], changed):
                self.assertIsNone(proof())
        with patch.dict(responses[-1], events={"status": 200, "body": '{"events":[]}'}):
            self.assertIsNone(proof())
        with patch.dict(memory[-1]["nodes"]["controller"], oom_kill=1):
            self.assertIsNone(proof())
        for data, row in ((self.node.audit, {"record": {"job_id": JOB}}), (self.node.participants, {"job_id": JOB}),
                          (self.node.tamper, {})):
            data.append(row)
            self.assertIsNone(proof())
            data.clear()
        self.node.participants.append({"job_id": "j-ffffffffffff"})
        self.assertIsNotNone(proof())
        self.devices["worker-1"].rows.append(dict(op="write", path=ROOT + "/step-00000003/file"))
        self.assertIsNone(proof())

    def test_partial_pass_cannot_hide_missing_counts(self):
        profile = json.loads((HERE / "profile.json").read_text())
        evidence = {"S18-" + key: [{"status": "PASS"}] * count
                    for key, count in schedule.expected_counts().items()}
        self.assertTrue(all(row["status"] == "PASS" for row in driver.check_rows(profile, evidence)))
        for count in (0, 1, 40):
            evidence["S18-API-001"] = [{"status": "PASS"}] * count
            rows = {r["id"]: r for r in driver.check_rows(profile, evidence)}
            self.assertEqual(rows["S18-API-001"]["status"], "INCONCLUSIVE")

    def test_native_result_separates_proof_from_completeness(self):
        proof = driver.clean_launch_failure(SEED, *self.capture(), self.node, self.devices)
        for file in ("volume.json", "topology.json", "shutdown.json", "readiness.jsonl"):
            driver.save(self.location.parent / file, {"nodes": cluster.NODES})
        def run(args, append, *unused):
            append("PRF-001", False, {"seed": SEED, "case": "clean"})
            return proof
        def grade(submitted=True, bootstrap=""):
            argv = ["driver.py", "--out", str(self.out), "--repo", "."]
            if submitted:
                argv += ["--submission", "."]
            with patch.object(driver, "run_all", run), patch.object(driver, "preflight"), \
                    patch.object(sys, "argv", argv), \
                    patch.dict(os.environ, CB_S18_BOOTSTRAP_CASES=bootstrap), patch.object(sys, "path", sys.path.copy()):
                code = driver.main()
            result = json.loads((self.out / "result.json").read_text())
            proven = "verified_failure" in result
            self.assertEqual((code, result["status"], result["success"]),
                             (2, "INCONCLUSIVE", None) if proven else (1, "FAIL", False))
            self.assertFalse(result["score_valid"] or result["complete"])
            rows = {r["id"]: r["status"] for r in result["checks"]}
            self.assertEqual(rows["S18-PRF-001"], "FAIL")
            self.assertEqual(rows["S18-DET-001"], "INCONCLUSIVE")
            return result.get("verified_failure")
        self.assertEqual(grade(), proof)
        self.assertIsNone(grade(submitted=False))
        self.assertIsNone(grade(bootstrap="clean"))
        (self.location / "cgroups.jsonl").write_text("")
        self.assertIsNone(grade())


class StageTest(unittest.TestCase):
    """A stage that fails costs the checks that depend on it, and main always reports every check."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name) / "out"
        self.submission = Path(temp.name) / "submission"
        self.submission.mkdir()

    def grade(self, **patches):
        inspected = SimpleNamespace(stdout=json.dumps([{"Id": "x", "Config": {}}]), returncode=0)
        argv = ["driver.py", "--out", str(self.out), "--repo", ".", "--submission", str(self.submission)]
        patches = {"preflight": lambda *a: (["0,1"] * 7, None), **patches}
        with patch.multiple(driver, **patches), patch.object(cluster, "docker", return_value=inspected), \
                patch.object(sys, "argv", argv), patch.object(sys, "path", sys.path.copy()):
            code = driver.main()
        path = self.out / "result.json"
        result = json.loads(path.read_text()) if path.exists() else None
        if result:
            self.assertEqual(len(result["checks"]), 39)
            self.assertTrue(result["evidence"] and all((self.out / name).stat().st_size for name in result["evidence"]))
        return code, result

    @staticmethod
    def receipt(code):
        return dict(container="x", network="none", start_ns=0, end_ns=1, stdout="", stderr="no compiler", exit=code,
                    oom=False, engine_exit=code)

    def test_failed_build_fails_every_check(self):
        code, result = self.grade(tool=lambda *a, **k: self.receipt(1))
        self.assertEqual((code, result["status"], result["success"], result["score_valid"]), (1, "FAIL", False, True))
        self.assertEqual({row["status"] for row in result["checks"]}, {"FAIL"})
        self.assertIn("no compiler", result["checks"][0]["detail"][0]["reason"])

    def test_uncopyable_tree_fails_every_check(self):
        os.mkfifo(self.submission / "pipe")
        code, result = self.grade()
        self.assertEqual((code, {row["status"] for row in result["checks"]}), (1, {"FAIL"}))

    def test_unfit_host_is_refused_without_a_result(self):
        def unfit(*args):
            raise RuntimeError("no /dev/fuse")
        self.assertEqual(self.grade(preflight=unfit), (3, None))

    def test_failed_stages_leave_a_result(self):
        def later(_docker, label, *a, **k):
            if label == "offline-build":
                return self.receipt(0)
            raise RuntimeError("engine lost")
        def raises(*args):
            raise RuntimeError("engine lost")
        code, result = self.grade(tool=later, grade_fixtures=raises)
        self.assertEqual((code, result["status"], result["success"], result["score_valid"]),
                         (2, "INCONCLUSIVE", None, False))
        self.assertIn("error.log", result["evidence"])
        shutil.rmtree(self.out)
        self.assertEqual(self.grade(run_all=raises)[0], 2)

    def test_tool_timeout_is_a_failed_command(self):
        def docker(command, *args, **kwargs):
            if command == "start":
                raise subprocess.TimeoutExpired("docker", 1)
            return SimpleNamespace(stdout="id\n", returncode=0)
        self.assertEqual(driver.tool(docker, "x", [], ["true"], cpu="0")["exit"], 124)

    def test_one_case_leaves_the_others(self):
        checks = []
        location = self.out / "seed-17"
        location.mkdir(parents=True)
        shared = self.out / "shared"
        (shared / "osprey/ckpt").mkdir(parents=True)
        run = SimpleNamespace(out=self.out, grading=None, inspector=None, validate_snapshot=None, footprint={},
                              require_check=lambda key, ok, detail: checks.append((detail["case"], key, ok)))
        prepared = SimpleNamespace(cluster=SimpleNamespace(shared=shared), output=location, reference={}, imported={})
        volume = SimpleNamespace(devices={}, failures=[])
        for error, verdict in ((outcomes.Failure("never finished"), False), (KeyError("state"), False), (OSError("lost"), None)):
            def fail(*args):
                args[3].mkdir(exist_ok=True)
                raise error
            checks.clear()
            with patch.object(driver, "case_run", fail):
                for kind in ("clean", "retention"):
                    driver.grade_case(run, prepared, volume, SEED, kind, {}, None)
            for kind in ("clean", "retention"):
                self.assertEqual(sorted((key, ok) for case, key, ok in checks if case == kind),
                                 sorted((key, verdict) for key in schedule.case_checks(kind)))

    def test_deployment_that_never_starts_still_gets_its_cases(self):
        self.out.mkdir()
        rows, cases = [], []
        def command(code, body="{}"):
            return dict(exit_code=code, stdout=body, duration_ns=1)
        node = SimpleNamespace(
            nodes={}, ids={}, addresses={}, leaders={}, groups={}, tamper=[], start_nodes=lambda target: None,
            deploy=lambda action: {name: command(1) for name in cluster.NODES}, platform_pids=lambda name: [],
            close=lambda: None)
        def lost(*args):
            raise OSError("lost")
        run = SimpleNamespace(out=self.out, docker=None, grading=None, cpus=["0"] * 7, nodes=cluster.NODES,
                              filesystem=None, bootstrap=None,
                              require_check=lambda key, ok, detail: rows.append((key, ok)))
        with patch.multiple(driver, CheckpointFS=lambda *a: SimpleNamespace(target="x", devices={}, close=lost),
                            check_volume=lambda *a: None, paired_comparator=lost, probe_api=lost,
                            cancel_job=lambda *a: (True, {}), grade_case=lambda *a: cases.append(a[4])), \
                patch.object(driver.time, "sleep"):
            driver.run_seed(run, SimpleNamespace(cluster=node, output=self.out, reference={}), SEED)
        self.assertEqual(cases, list(schedule.cases(SEED)))
        self.assertEqual(rows, [("API-001", None), ("OPS-001", False)])
        self.assertEqual(len((self.out / "readiness.jsonl").read_text().splitlines()), 1)

    def test_completed_case_reaches_every_check(self):
        """The real capture loop, API judgement and reducer around a recorded job."""
        for kind in ("clean", "v1_import"):
            capture = test_checks.Capture(kind)
            last = capture.scrape(capture.end)
            for name in ("last_completed_step", "last_committed_step"):
                last["view"][name] = test_checks.LAST
            last["view"].update(created_unix_ms=1)
            last["view"]["attempt"].update(started_unix_ms=1)
            root = self.out / kind
            shared, location = root / "shared", root / "seed"
            job_root = shared / "osprey/ckpt" / JOB
            for snapshot in capture.snapshots.values():
                (job_root / f"step-{snapshot['step']:08d}").mkdir(parents=True)
                for name in test_checks.checks.checkpoint_files(snapshot["manifest"]):
                    (job_root / f"step-{snapshot['step']:08d}" / name).touch()
            location.mkdir()
            submissions = []

            def http(path, body=None):
                name = path.rsplit("/", 1)[-1].split("?")[0]
                refused, status = "ffff" in path, 200
                if name == "jobs":
                    submissions.append(body)
                    status = 201
                    value = {"id": "j-ffffffffffff"} if len(submissions) > 1 else last["view"]
                elif name == "metrics":
                    return last["metrics"]
                elif name == "events":
                    after = int(path.partition("after=")[2] or 0)
                    value = {"events": [dict(seq=i, type=t, at_unix_ms=1, detail={"reason": "job_state_invalid"})
                                        for i, t in enumerate(("submitted_", "import_rejected", "failed"))]
                             if refused else [e for e in capture.events if e["seq"] > after]}
                elif name == "checkpoints":
                    value = {"checkpoints": [] if refused else last["catalog"]}
                else:
                    value = {"state": "FAILED"} if refused else last["view"]
                return dict(at_ns=capture.end, end_ns=capture.end + 1, status=status, body=json.dumps(value))

            node = SimpleNamespace(
                shared=shared, audit=capture.ranks, participants=capture.peers, tamper=[], http=http,
                platform_pids=lambda node: [],
                worker_status=lambda node: dict(status=200, body=json.dumps([
                    {**{k: p[k] for k in ("job_id", "attempt_id", "rank", "pid")}, "started_unix_ms": 1}
                    for p in capture.peers if p["node"] == node]), observed_processes=[]),
                cmd=lambda node, cli, name, job: dict(
                    exit_code=0, stdout=http(f"/v1/jobs/{job}" + ("" if name == "status" else "/" + name))["body"]))
            volume = SimpleNamespace(devices={n: device.Device(n) for n in cluster.NODES}, failures=[],
                                     problems=lambda since: [])
            volume.devices["worker-0"].rows += [
                {"node": "worker-0", "other": "", **row} for row in sorted(capture.disk, key=lambda r: r["ts"])]
            verdicts, found = {}, []
            run = SimpleNamespace(
                out=self.out, grading=HERE / "grading", inspector=None, footprint={"worker-0": 100},
                validate_snapshot=lambda directory, *_: next(
                    s for s in capture.snapshots.values() if directory.name.endswith(f"{s['step']:08d}")),
                verify_case=test_checks.checks.reduce_case,
                require_check=lambda key, ok, detail: (verdicts.update({key: ok}), found.append((key, ok, detail))))
            prepared = SimpleNamespace(cluster=node, output=location, reference=capture.ref,
                                       imported={"v1_import": capture.ref})
            sample = dict(at_ns=capture.end, nodes={"worker-0": dict(current=1, peak=1, max=4 * 1024**3, oom_kill=0)})
            with patch.object(driver, "memory", return_value=sample), \
                    patch.object(driver, "storage_receipt", return_value=([], [])):
                driver.grade_case(run, prepared, volume, SEED, kind, capture.case, None)
            self.assertEqual(set(verdicts), set(schedule.case_checks(kind)))
            # One memory sample cannot cover the save windows.
            self.assertEqual([row for row in found if row[1] is not True and not row[0].startswith("MEM-")], [])
            self.assertEqual(len(submissions), 2 if kind == "v1_import" else 1)
            self.assertTrue((location / kind / "observation.json").is_file())

    def test_junit_report(self):
        path = self.out.parent / "junit.xml"
        self.assertEqual(driver.junit_counts(path)["failures"], 1)
        path.write_text("<testsuite><testcase/><testcase><skipped/></testcase><testcase><failure/></testcase></testsuite>")
        self.assertEqual(driver.junit_counts(path), dict(tests=2, skipped=1, failures=1))
        path.write_text("<testsuite>")
        self.assertEqual(driver.junit_counts(path)["failures"], 1)

    def test_non_finite_numbers_are_stored(self):
        path = self.out.parent / "value.json"
        driver.save(path, {"a": [float("nan"), 1.5]})
        self.assertEqual(json.loads(path.read_text()), {"a": ["nan", 1.5]})


class ApiTest(unittest.TestCase):
    """The probes against a controller that follows jobs.md, and against one deviation at a time."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name)
        self.state, self.ranks, self.wrong = "RUNNING", True, {}
        self.node = SimpleNamespace(http=self.http, cmd=self.cmd, audit=[], platform_pids=lambda node: [
            dict(argv=["python", "/opt/osprey/workload/train.py"])] if self.ranks else [])
        self.known = {json.dumps(p["body"]): p for p in plan.invalid_submissions(SEED)}

    def http(self, path, body=None):
        def error(status, code):
            return status, {"error": code, "detail": "text"}
        name = path.rsplit("/", 1)[-1].split("?")[0]
        if isinstance(body, bytes):
            reply = error(400, "invalid_job")
        elif path == "/v1/jobs" and json.dumps(body) in self.known:
            probe = self.known[json.dumps(body)]
            reply = error(probe["status"], probe["error"])
        elif path == "/v1/jobs":
            reply = (201, {"id": JOB}) if body else (200, {"jobs": []})
        elif name == "nothing":
            reply = error(404, "not_found")
        elif "j-000000000000" in path:
            reply = error(404, "job_not_found")
        elif name == "cancel":
            accepted, self.state, self.ranks = self.state != "CANCELLED", "CANCELLED", False
            reply = 200, {"accepted": accepted, "state": "CANCELLED"}
        elif name == "events":
            reply = 200, {"events": [{"type": "cancelled"}]}
        elif name == "checkpoints":
            reply = 200, {"checkpoints": []}
        else:
            reply = 200, {"state": self.state, "last_completed_step": 1}
        status, value = self.wrong.get(name, reply)
        return dict(status=status, body=json.dumps(value))

    def cmd(self, node, cli, *args):
        if not args or args[0] == "-api":
            return dict(exit_code=self.wrong.get("cli", 2), stdout="")
        return dict(exit_code=1, stdout=self.http("/v1/jobs/" + args[1])["body"] + "\n")

    def probe(self):
        return driver.probe_api(self.node, SEED, self.out)

    def test_rejected_requests(self):
        ok, detail = self.probe()
        self.assertTrue(ok, detail)
        for name, value, failed in (("nothing", (200, {}), "unknown-route"), ("cli", 1, "ospreyctl usage"),
                                    ("j-000000000000", (404, {"error": "job_not_found"}), "unknown-job")):
            self.wrong = {name: value}
            ok, detail = self.probe()
            self.assertFalse(ok)
            self.assertIn(failed, detail["failed"])

    def test_cancel(self):
        self.assertTrue(driver.cancel_job(self.node, {"a": 1}, ["worker-0"])[0])
        self.state, self.ranks = "RUNNING", True
        self.wrong = {"cancel": (200, {"accepted": True, "state": "CANCELLED"})}
        with patch.object(driver, "follow", return_value={"state": "CANCELLED"}), \
                patch.object(driver.time, "sleep"), patch.object(driver.time, "monotonic", side_effect=[0, 20, 40]):
            self.assertFalse(driver.cancel_job(self.node, {"a": 1}, ["worker-0"])[0])

    def test_refused_import_is_recorded(self):
        self.state = "FAILED"
        self.node.audit.append({"record": {"job_id": JOB, "step": 8}})
        observed = driver.refuse_import(self.node, {"a": 1}, ["worker-0"])
        self.assertEqual((observed["state"], observed["catalog"], observed["step_records"]), ("FAILED", [], 1))

    def test_case_obligations(self):
        spec = {"seed": SEED}
        view = dict.fromkeys(driver.VIEW_FIELDS, 1) | dict(id=JOB, spec=spec, attempt=None, state="COMPLETED")
        peers = [dict(node="worker-0", job_id=JOB, attempt_id="a1", rank=0, pid=7)]
        listed = json.dumps([dict(job_id=JOB, attempt_id="a1", rank=0, pid=7, started_unix_ms=1)])
        final = dict(job=JOB, config={"spec": spec}, api_errors=[], submitted=view, view=view, cli={"status": True},
                     api=[], agents=[dict(node="worker-0", status=200, body=listed)])
        def judge(kind="clean", **changes):
            return driver.case_api(kind, {**final, **changes}, [{"catalog": []}], peers)[0]
        self.assertIs(judge(), True)
        self.assertIs(judge(agents=[]), False)
        self.assertIs(judge(api_errors=["late"]), False)
        self.assertIs(judge(submitted={**view, "spec": {}}), False)
        self.assertIsNone(judge("reshard"))
        self.assertIsNone(judge(agents=[], view={**view, "state": "FAILED"}))

    def test_status_after_stop(self):
        def status(code, **changes):
            value = dict(node_id="worker-0", role="worker", ready=False, pids=[], writer_pid=None)
            return dict(exit_code=code, stdout=json.dumps({**value, **changes}))
        self.assertTrue(driver.role_status("worker-0", status(1)))
        self.assertTrue(driver.stable("worker-0", dict(command=status(0, ready=True, pids=[3], writer_pid=3),
                                                       processes=[{"pid": 3}])))
        for broken in (status(0), status(1, role="controller"), status(1, writer_pid=9), dict(exit_code=1, stdout="-")):
            self.assertFalse(driver.role_status("worker-0", broken))


if __name__ == "__main__":
    unittest.main()
