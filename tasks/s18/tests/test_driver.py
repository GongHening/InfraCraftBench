# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regressions for the shared volume, host checks, failed stages, API probes and incomplete jobs."""
import ctypes
import errno
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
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
        name = "step-00000007/shard-00000-of-00004." + "a" * 32 + ".osd"
        src, dst = f"/shared/tmp/{JOB}/{name}", f"{ROOT}/{name}"
        worker.configure([device.Rule("eio", "write", re.escape(dst), "a")])
        self.assertEqual(worker.observe("before-write", src, "", 0, 1, 65534), 0)
        self.assertEqual(worker.observe("before-write", dst, "", 0, 1, 65534), -errno.EIO)
        self.assertEqual(worker.observe("before-write", dst, "", 0, 1, 65534), 0)
        worker.observe("rename", src, dst, 0, 1, 65534)
        worker.observe("write", src, "", 4, 1, 65534)
        rows = driver.job_disk({"worker-0": worker}, ROOT)
        self.assertEqual([row["op"] for row in rows], ["eio", "rename"])

    def test_a_directory_counts_from_its_request(self):
        worker = device.Device("worker-0")
        self.assertEqual(worker.observe("mkdir", ROOT, "", 5, 1, 65534), 0)
        row, = worker.rows
        self.assertEqual((row["op"], row["ts"], row["size"]), ("mkdir", 5, 0))
        self.assertGreater(row["observed_ns"], 5)

    def test_write_offset_crosses_the_callback_without_truncation(self):
        worker = device.Device("worker-0")
        callback = device._CALLBACK(lambda tid, uid, op, path, other, size, off:
                                    worker.observe(op.decode(), path.decode(), "", size, tid, uid, off))
        self.assertEqual(callback(1, 65534, b"write", b"/shared/test", None, 7, 2**33 + 5), 0)
        self.assertEqual((worker.rows[0]["size"], worker.rows[0]["offset"]), (7, 2**33 + 5))

    def test_kill_stops_the_rank_whoever_writes(self):
        rank, peer = self.rank("worker-0", "a1")
        worker = device.Device("worker-0", [peer])
        path = f"{ROOT}/step-00000011/shard-00000-of-00004." + "a" * 32 + ".osd"
        worker.configure([device.Rule("kill", "written", re.escape(path), "k")])
        worker.observe("write", path, "", 4, os.getpid(), 65534)
        self.assertEqual(rank.wait(10), -signal.SIGKILL)
        self.assertEqual([(row["op"], row["pid"]) for row in worker.rows], [("write", os.getpid()), ("kill", rank.pid)])

    def rank(self, node, attempt):
        process = subprocess.Popen(["/bin/sleep", "60"])
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        return process, {**cluster.identity(process.pid), "node": node, "job_id": JOB, "attempt_id": attempt}

    def test_kill_waits_until_another_rank_is_stuck(self):
        rank, peer = self.rank("worker-0", "a1")
        claims = device.Claims()
        first, second = (device.Device(node, [peer], claims) for node in ("worker-0", "worker-1"))
        paths = [f"{ROOT}/step-00000011/{name}" for name in ("a.osd", "b.osd")]
        first.configure([device.Rule("kill", "written", re.escape(paths[0]), "k", after="h")])
        second.configure([device.Rule("hold", "write", re.escape(paths[1]), "h", 1)])
        with patch.object(device, "CONTACT_SECONDS", 30):
            write = threading.Thread(target=first.observe, args=("write", paths[0], "", 4, 1, 65534))
            write.start()
            self.assertIsNone(rank.poll())
            second.observe("before-write", paths[1], "", 4, 1, 65534)
            write.join(30)
        self.assertEqual(rank.wait(10), -signal.SIGKILL)
        self.assertEqual([row["op"] for row in second.rows], ["hold", "released"])

    def test_crash_stops_the_newest_attempt_once(self):
        (old, before), *newest = (self.rank(node, attempt) for node, attempt in (
            ("worker-0", "a1"), ("worker-0", "a2"), ("worker-1", "a2")))
        claims, peers = device.Claims(), [before, *(peer for _, peer in newest)]
        devices = [device.Device(node, peers, claims) for node in ("controller", "worker-0")]
        for node in devices:
            node.configure([device.Rule("crash", "renamed", re.escape(f"{ROOT}/step-00000011/manifest.json"), "c")])
            node.observe("rename", f"{ROOT}/step-00000011/.tmp-manifest.x.json", f"{ROOT}/step-00000011/manifest.json",
                         0, 1, 65534)
        self.assertEqual([process.wait(10) for process, _ in newest], [-signal.SIGKILL] * 2)
        self.assertIsNone(old.poll())
        self.assertEqual([[row["op"] for row in node.rows] for node in devices], [["rename", "crash"], ["rename"]])
        self.assertEqual(devices[0].rows[1]["ranks"], [process.pid for process, _ in newest])


class FaultTest(unittest.TestCase):
    def test_restore_can_be_served_only_by_the_controller(self):
        case = schedule.cases(SEED)["retention"]
        controller = device.Device("controller")
        rules = driver.trigger_rules(case, JOB, 6, "controller")
        path = f"{ROOT}/step-00000017/shard-00000-of-00006.{'a' * 32}.osd"
        # The save's verification read precedes the rank failure.
        controller.observe("before-read", path, "", 0, 1, 65534)
        self.assertEqual(controller.rows, [])
        controller.configure(rules, prior_readers={2})
        controller.observe("before-read", path, "", 0, 2, 65534)
        self.assertEqual(controller.rows, [])
        with patch.object(device.time, "sleep"), patch.object(device.time, "monotonic_ns", side_effect=[1, 10**9 + 1]):
            controller.observe("before-read", path, "", 0, 1, 65534)
        records, missing = driver.storage_receipt(case, JOB, cluster.NODES, controller.rows)
        self.assertEqual(missing, [])
        self.assertEqual([row["node"] for row in records], ["controller"])

    def test_every_armed_fault_needs_its_requests(self):
        for kind, config in schedule.cases(SEED).items():
            armed = {}
            for node in cluster.NODES:
                for rule in driver.trigger_rules(config, JOB, config["spec"]["world_size"], node):
                    armed.setdefault(rule, node)
            rows = []
            for rule, node in armed.items():
                times = {"hold": 0, "released": rule.ms * 1_000_000} if rule.mode == "hold" else {rule.mode: 0}
                rows += [dict(op=op, ts=ts, node=node, size=rule.ms, fault=rule.key, phase=rule.phase)
                         for op, ts in times.items()]
            with self.subTest(case=kind):
                records, missing = driver.storage_receipt(config, JOB, cluster.NODES, rows)
                self.assertEqual((len(records), missing), (len(armed), []))
                for rule in armed:
                    _, missing = driver.storage_receipt(
                        config, JOB, cluster.NODES, [row for row in rows if row["fault"] != rule.key])
                    self.assertEqual(bool(missing), not rule.optional)
        self.assertTrue(driver.storage_receipt(schedule.cases(SEED)["retention"], JOB, cluster.NODES, [])[1])

    def test_kill_follows_the_checkpoint_that_its_case_needs(self):
        for kind, case in schedule.cases(SEED).items():
            if "kill" in case:
                needed = [change.step for change in case.get("damage", ())] + [
                    *case.get("stripe_steps", ()), *case.get("hold_restore", ())[:1]]
                with self.subTest(case=kind):
                    self.assertEqual(schedule.last_save(case), max(needed, default=None))

    def test_faults_reach_the_files_of_their_ranks(self):
        def actions(kind, node, path):
            config = schedule.cases(SEED)[kind]
            return [rule for rule in driver.trigger_rules(config, JOB, config["spec"]["world_size"], node)
                    if re.fullmatch(rule.path, path)]
        def shard(step, rank, world):
            return f"{ROOT}/step-{step:08d}/shard-{rank:05d}-of-{world:05d}.{'a' * 32}.osd"
        victim, stuck = SEED % 4, (SEED + 1) % 4
        kill, = actions("kill_save", f"worker-{victim}", shard(11, victim, 4))
        hold, = actions("kill_save", f"worker-{stuck}", shard(11, stuck, 4))
        self.assertEqual((kill.mode, hold.mode, kill.after), ("kill", "hold", hold.key))
        self.assertEqual(actions("kill_save", f"worker-{victim}", shard(11, victim, 4) + ".tmp"), [])
        self.assertEqual(actions("kill_save", f"worker-{victim}", shard(7, victim, 4)), [])
        manifest = f"{ROOT}/step-00000011/manifest.json"
        self.assertEqual(len({rule for node in cluster.NODES for rule in actions("commit_crash", node, manifest)}), 1)
        # Any platform process on the controller may be the one that validates.
        self.assertEqual([rule.mode for rule in actions("corrupt", "controller", shard(5, 2, 4))], ["hold"])


class PublicPlanTest(unittest.TestCase):
    def test_public_plan_and_generator_describe_the_schedule(self):
        public, cases = HERE.parent / "environment/app/task", schedule.cases(SEED)
        plan_card = json.loads((public / "faults/plans.json").read_text().replace(
            '"EVALUATOR_SEED"', str(SEED)).replace("<seed>", str(SEED)))
        self.assertEqual(plan_card["profile"], json.loads((HERE / "profile.json").read_text())["profile"])
        described = {row["kind"]: row for row in plan_card["cases"] if row["role"] == "sut"}
        generated = {row["kind"]: row for row in runpy.run_path(str(public / "workload/jobgen.py"))["jobs"](SEED)}
        self.assertEqual([list(described), list(generated)], [list(cases)] * 2)
        for kind, case in cases.items():
            with self.subTest(case=kind):
                self.assertEqual(described[kind]["job"], case["spec"])
                if kind == "large_state":
                    self.assertEqual(described[kind]["watchdog_seconds"], schedule.LARGE_WATCHDOG)
                    self.assertEqual(schedule.stop_before(case["spec"]), 7)
                    self.assertEqual(schedule.stop_before(dict(case["spec"], world_size=4)), 0)
                else:
                    self.assertEqual(schedule.stop_before(case["spec"]), 0)
                self.assertEqual(generated[kind]["job"], case["spec"])
                # The second resize of resize_inflight has to be refused.
                accepted = [row for row in described[kind].get("actions", []) if "expected" not in row]
                for actions in (accepted, generated[kind]["actions"]):
                    self.assertEqual([row["world_size"] for row in actions],
                                     [change.world for change in case.get("resize", [])])

    def test_memory_timestamps_bracket_all_workers(self):
        with tempfile.TemporaryDirectory() as tmp:
            cgroup = Path(tmp)
            for key, value in (("current", "12"), ("peak", "13"), ("max", "42"), ("events", "oom_kill 0")):
                (cgroup / ("memory." + key)).write_text(value)
            with patch.object(driver.time, "monotonic_ns", side_effect=[20, 90]):
                sample = driver.memory(SimpleNamespace(nodes=cluster.NODES, cg=lambda _: cgroup))
        self.assertEqual((sample["read_from_ns"], sample["at_ns"]), (20, 90))
        self.assertEqual(set(sample["nodes"]), set(cluster.NODES))
        self.assertTrue(all(row["current"] == 12 for row in sample["nodes"].values()))

    def test_stop_boundary_waits_for_an_actual_request(self):
        workload = runpy.run_path(str(HERE / "grading/oracle_workload/audit.py"))
        poll = workload["poll_stop"]
        spec = schedule.cases(SEED)["large_state"]["spec"]
        client, server = socket.socketpair()
        with client, server:
            server.sendall(bytes([schedule.stop_before(spec)]))
            limit = workload["Audit"].stop_before(SimpleNamespace(socket=client))
            self.assertEqual(limit, 7)
            server.shutdown(socket.SHUT_WR)
            with self.assertRaises(RuntimeError):
                workload["Audit"].stop_before(SimpleNamespace(socket=client))
        for step, boundary, decisions, expect in ((6, limit, [False], False), (6, limit, [True], True),
                                                   (7, 0, [False], False), (7, limit, [False, False, True], True)):
            with self.subTest(step=step), patch("time.sleep") as pause:
                replies = iter(decisions)
                self.assertIs(poll(SimpleNamespace(should_stop=lambda: next(replies)), step, boundary), expect)
                self.assertEqual(pause.call_count, len(decisions) - 1)


class DaemonTest(unittest.TestCase):
    """A killed daemon counts as replaced once the status names another live process that serves the port."""

    def setUp(self):
        self.pids, self.agent, self.server = [3, 4], 4, 4
        self.node = SimpleNamespace(cmd=self.cmd, serving=lambda node, port: [self.server],
                                    platform_pids=lambda node: [{"pid": pid} for pid in self.pids])

    def cmd(self, node, *args):
        status = dict(node_id=node, role="worker", ready=True, pids=self.pids, writer_pid=None, agent_pid=self.agent)
        return dict(at_ns=1, duration_ns=1, exit_code=0, stdout=json.dumps(status))

    def test_successor(self):
        probe = driver.daemon_status(self.node, "worker-1", "agent_pid")
        self.assertEqual(probe["target"], {"pid": 4})
        self.assertIsNone(driver.daemon_status(self.node, "worker-1", "writer_pid")["target"])
        probe["killed"] = 1
        def replaced():
            driver.look_for_successor(self.node, "worker-1", "agent_pid", probe, cluster.AGENT_PORT)
            return not driver.is_down(probe)
        self.assertFalse(replaced())
        self.pids, self.agent = [3, 9], 9
        self.assertFalse(replaced())
        self.server = 9
        self.assertTrue(replaced())

    def test_kill_needs_the_process_that_the_status_named(self):
        daemon = subprocess.Popen(["/bin/sleep", "60"])
        self.addCleanup(daemon.wait)
        self.addCleanup(daemon.kill)
        target, faults = cluster.identity(daemon.pid), []
        self.assertFalse(driver.kill_daemon("agent", {"target": {**target, "start_ticks": 0}}, {}, faults))
        self.assertIsNone(daemon.poll())
        self.assertTrue(driver.kill_daemon("agent", {"target": target}, {}, faults))
        self.assertEqual(daemon.wait(10), -signal.SIGKILL)
        self.assertEqual([(row["action"], row["host_pid"]) for row in faults], [("kill-agent", daemon.pid)])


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

    def test_listening_process_and_its_start(self):
        process = cluster.identity(os.getpid())
        node = SimpleNamespace(leaders={"n": os.getpid()}, platform_pids=lambda name: [process])
        with socket.socket() as server, socket.socket() as other:
            server.bind(("127.0.0.1", 0))
            server.listen()
            other.bind(("127.0.0.1", 0))
            self.assertEqual(cluster.Cluster.serving(node, "n", server.getsockname()[1]), [process["pid"]])
            self.assertEqual(cluster.Cluster.serving(node, "n", other.getsockname()[1]), [])
        before = time.monotonic_ns()
        child = subprocess.Popen(["/bin/sleep", "60"])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        self.assertLess(before - 20_000_000, cluster.started_ns(cluster.identity(child.pid)))
        self.assertLess(cluster.started_ns(cluster.identity(child.pid)), time.monotonic_ns() + 1_000_000)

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
            result = driver.case_run(self.node, self.devices, self.case, self.location, {}, None, None, "clean")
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
        self.devices["controller"].rows.append(dict(op="mkdir", path=ROOT))
        self.assertIsNotNone(proof())
        self.devices["worker-1"].rows.append(dict(op="write", path=ROOT + "/step-00000003/file"))
        self.assertIsNone(proof())

    def signals(self, kind, listed_from, begun=1):
        """Run a case whose rank has begun the step of the kill and, with begun=2, the last one before the next save.

        The checkpoint is listed from this reply on. Returns each signal to the rank and whether it came after that.
        """
        case, polls, sent, suspended = schedule.cases(SEED)[kind], [], [], threading.Event()
        saved, (step, rank) = schedule.last_save(case), case["kill"]
        self.view.update(spec=case["spec"], world_size=case["spec"]["world_size"], state="RUNNING")

        def http(path, body=None):
            if not path.endswith("/checkpoints"):
                return self.http(path, body)
            polls.append(path)
            rows = [dict(step=saved, transaction_id="t")] if len(polls) >= listed_from else []
            return dict(status=200, body=json.dumps({"checkpoints": rows}), at_ns=10, end_ns=20)

        def deliver(peer, signum=signal.SIGKILL):
            sent.append((signum, len(polls) >= listed_from))
            if signum == signal.SIGSTOP:
                suspended.set()
            elif signum == signal.SIGKILL:
                self.view["state"] = "COMPLETED"

        def mutate(*args):
            suspended.wait(10)
            return {}

        steps = (step, saved + case["spec"]["checkpoint"]["interval_steps"])[:begun]
        node = SimpleNamespace(**{
            **vars(self.node), "http": http, "changed": threading.Condition(),
            "participants": [dict(job_id=JOB, host_pid=7, attempt_id="a1")],
            "audit": [dict(pid=7, record=dict(job_id=JOB, event="step_begin", step=s, rank=rank)) for s in steps]})
        with patch.multiple(driver, memory=lambda cluster: {}, mutate=mutate), \
                patch.object(cluster, "signal_rank", deliver):
            final, _, _ = driver.case_run(
                node, self.devices, case, self.location.parent / f"{kind}-{listed_from}",
                dict(layout=dict(num_blocks=86)), lambda directory: {}, lambda *args: dict(transaction="t"), kind)
        self.assertEqual(final["problems"], [])
        return sent

    def test_kill_waits_for_the_checkpoint(self):
        """The commit may need the rank, so the rank goes on until the job lists the checkpoint."""
        stop, kill = signal.SIGSTOP, signal.SIGKILL
        self.assertEqual(self.signals("corrupt", 6), [(stop, True), (kill, True)])
        self.assertEqual(self.signals("retention", 6), [(kill, True)])
        # A checkpoint that is never listed does not hold the kill back beyond the next save.
        self.assertEqual(self.signals("retention", float("inf"), begun=2), [(kill, False)])

    def test_partial_pass_cannot_hide_missing_counts(self):
        profile = json.loads((HERE / "profile.json").read_text())
        evidence = {"S18-" + key: [{"status": "PASS"}] * count
                    for key, count in schedule.expected_counts().items()}
        self.assertTrue(all(row["status"] == "PASS" for row in driver.check_rows(profile, evidence)))
        for count in (0, 1, len(evidence["S18-API-001"]) - 1):
            evidence["S18-API-001"] = [{"status": "PASS"}] * count
            rows = {r["id"]: r for r in driver.check_rows(profile, evidence)}
            self.assertEqual(rows["S18-API-001"]["status"], "INCONCLUSIVE")

    def test_confirm_only_ambiguous_crash_timing_within_the_original_watchdog(self):
        run = SimpleNamespace(validate_snapshot=None, verify_case=test_checks.checks.reduce_case, footprint={})
        volume = SimpleNamespace(devices=self.devices, failures=[], problems=lambda since: [])
        for variant in ("resolved", "uncertain", "broken", "prior_failure", "out_of_time", "unobserved"):
            with self.subTest(variant=variant):
                capture = test_checks.Capture("commit_crash")
                repeat = self.out / variant / "timing-repeat"
                repeat.mkdir(parents=True)
                if variant in ("uncertain", "broken"):
                    for peer in capture.peers:
                        if peer["attempt_id"] == "a2":
                            peer["started_ns"] -= (test_checks.checks.START_TICK_NS // 2 if variant == "uncertain"
                                                   else test_checks.SECOND)
                saved = []
                capture.judge(lambda _, final, responses: saved.extend([{**final, "problems": []}, responses, []]))
                driver.save(repeat / "processes.json", capture.peers)
                for name, rows in (("ranks", capture.ranks), ("disk", sorted(capture.disk, key=lambda r: r["ts"])),
                                   ("metrics-events", saved[1]), ("actions", capture.faults), ("cgroups", [])):
                    driver.jsonl(repeat / (name + ".jsonl"), rows)
                initial = {"pass": None, "timing_uncertain": "unresolved"}
                duration = {"pass": True, "terminal_drain_ns": 215}
                results = {"REC-004": initial, "RSH-005": {"pass": variant != "prior_failure"}, "DET-003": duration}
                start = time.monotonic() - (599 if variant == "out_of_time" else 1)
                missing = ["no crash"] if variant == "unobserved" else []
                with patch.object(driver, "case_run", return_value=saved) as observe, \
                        patch.object(driver, "storage_receipt", return_value=([], missing)):
                    driver.confirm_crash_timing(run, self.node, volume, capture.case, repeat.parent,
                                                capture.ref, results, start)
                self.assertIs(results["DET-003"], duration)
                if variant in ("prior_failure", "out_of_time"):
                    observe.assert_not_called()
                    self.assertIs(results["REC-004"], initial)
                    self.assertEqual(results["RSH-005"]["pass"], variant != "prior_failure")
                else:
                    observe.assert_called_once()
                    self.assertLess(observe.call_args.args[-1], start + 600)
                    self.assertIs(results["REC-004"]["pass"], {"resolved": True, "broken": False}.get(variant))
                    if not missing:
                        self.assertEqual(results["REC-004"]["initial"], initial)
                        self.assertTrue(results["REC-004"]["repeat_capture_sha256"])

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
            self.assertEqual(len(result["checks"]), 43)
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
        run = SimpleNamespace(out=self.out, inspector=None, validate_snapshot=None, footprint={},
                              require_check=lambda key, ok, detail: checks.append((detail["case"], key, ok)))
        prepared = SimpleNamespace(cluster=SimpleNamespace(shared=shared), output=location, reference={}, replays={})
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

    def deployment(self, node, **replaced):
        """run_seed around one fake deployment without its cases. Returns the kinds and the verdicts of the seed."""
        rows, cases = [], []
        def lost(*args):
            raise OSError("lost")
        node = SimpleNamespace(nodes={}, ids={}, addresses={}, leaders={}, groups={}, tamper=[],
                               start_nodes=lambda target: None, close=lambda: None, **node)
        run = SimpleNamespace(out=self.out, docker=None, grading=None, cpus=["0"] * 7, nodes=cluster.NODES,
                              filesystem=None, bootstrap=None,
                              require_check=lambda key, ok, detail: rows.append((key, ok)))
        replaced = {"probe_api": lambda *a: (True, {}), "start_training": lost, **replaced}
        self.out.mkdir(exist_ok=True)
        with patch.multiple(driver, CheckpointFS=lambda *a: SimpleNamespace(target="x", devices={}, close=lost),
                            check_volume=lambda *a: None, paired_comparator=lost, cancel_job=lambda *a: (True, {}),
                            grade_case=lambda *a: cases.append(a[4]), **replaced), \
                patch.object(driver.time, "sleep"):
            driver.run_seed(run, SimpleNamespace(cluster=node, output=self.out, reference={},
                                                 replays={"large_state": {}}), SEED)
        return cases, rows

    def test_deployment_that_never_starts_still_gets_its_cases(self):
        def lost(*args):
            raise OSError("lost")
        cases, rows = self.deployment(dict(
            deploy=lambda action: {name: dict(exit_code=1, stdout="{}", duration_ns=1) for name in cluster.NODES},
            platform_pids=lambda name: []), probe_api=lost)
        self.assertEqual(cases, list(schedule.cases(SEED)))
        self.assertEqual(rows, [("API-001", None), ("OPS-001", False)])
        self.assertEqual(len((self.out / "readiness.jsonl").read_text().splitlines()), 1)

    def test_stop_has_to_meet_a_running_job(self):
        def verdict(trained=4, survivors=(), fails=False):
            up, ranks = [True], []
            def deploy(action):
                if action == "stop":
                    up[0] = False
                    ranks[:] = survivors
                def command(name):
                    worker, pids = name != "controller", [5] if up[0] else []
                    status = dict(node_id=name, role="worker" if worker else "controller", ready=up[0], pids=pids,
                                  writer_pid=None, agent_pid=5 if worker and up[0] else None)
                    return dict(exit_code=int(action == "status" and not up[0]), stdout=json.dumps(status),
                                duration_ns=1)
                return {name: command(name) for name in cluster.NODES}
            def pids(name):
                return ([dict(pid=5, argv=["daemon"])] if up[0] else []) + [
                    dict(pid=6, argv=["python", "/opt/osprey/workload/train.py"]) for node in ranks if node == name]
            def train(*args):
                if fails:
                    raise OSError("lost")
                ranks[:] = cluster.NODES[1:1 + trained]
            _, rows = self.deployment(dict(deploy=deploy, platform_pids=pids), start_training=train)
            return dict(rows)["OPS-001"]
        self.assertIs(verdict(), True)
        self.assertIs(verdict(trained=3), False)
        self.assertIs(verdict(survivors=["worker-2"]), False)
        self.assertIsNone(verdict(fails=True))

    def test_completed_case_reaches_every_check(self):
        """The real capture loop, API judgement and reducer around a recorded job."""
        for kind in ("clean", "v1_import"):
            killed = threading.Event()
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
                    if "kill" in capture.case:
                        killed.wait(30)
                    value = {"state": "FAILED"} if refused else last["view"]
                return dict(at_ns=capture.end, end_ns=capture.end + 1, status=status, body=json.dumps(value))

            node = SimpleNamespace(
                shared=shared, audit=capture.ranks, participants=capture.peers, tamper=[], http=http,
                changed=threading.Condition(), platform_pids=lambda node: [],
                worker_status=lambda node: dict(at_ns=1, end_ns=2, status=200, body=json.dumps([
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
                out=self.out, inspector=None, footprint={schedule.ROWS: {"worker-0": 100}},
                validate_snapshot=lambda directory, *_: next(
                    s for s in capture.snapshots.values() if directory.name.endswith(f"{s['step']:08d}")),
                verify_case=test_checks.checks.reduce_case,
                require_check=lambda key, ok, detail: (verdicts.update({key: ok}), found.append((key, ok, detail))))
            prepared = SimpleNamespace(cluster=node, output=location, reference=capture.ref,
                                       replays={"v1_import": capture.ref})
            sample = dict(at_ns=capture.end, nodes={"worker-0": dict(current=1, peak=1, max=4 * 1024**3, oom_kill=0)})
            with patch.object(driver, "memory", return_value=sample), \
                    patch.object(cluster, "signal_rank", side_effect=lambda *a: killed.set()), \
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
            value = dict(node_id="worker-0", role="worker", ready=False, pids=[], writer_pid=None, agent_pid=None)
            return dict(exit_code=code, stdout=json.dumps({**value, **changes}))
        running = dict(ready=True, pids=[3, 4], writer_pid=3, agent_pid=4)
        self.assertTrue(driver.role_status("worker-0", status(1)))
        listed = [{"pid": 3}, {"pid": 4}]
        self.assertTrue(driver.stable("worker-0", dict(command=status(0, **running), processes=listed)))
        for broken in (status(0), status(1, role="controller"), status(1, writer_pid=9), status(1, agent_pid=9),
                       status(0, **{**running, "agent_pid": None}), dict(exit_code=1, stdout="-")):
            self.assertFalse(driver.role_status("worker-0", broken))
        controller = dict(running, node_id="controller", role="controller", writer_pid=None)
        self.assertTrue(driver.role_status("controller", status(0, **{**controller, "agent_pid": None})))
        self.assertFalse(driver.role_status("controller", status(0, **controller)))


if __name__ == "__main__":
    unittest.main()
