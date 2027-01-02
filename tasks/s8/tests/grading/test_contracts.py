"""Small protocol and observation fixtures for S8, without a deployment."""
import errno
import json
import os
import shutil
import subprocess
import threading
import time
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.append(str(HERE.parent / "driver"))
os.environ.setdefault("S8_GRADING", str(HERE))

import clonechecks
import datachecks
import evidence
import harness
import history
import nschecks
import perf_worker
import power_trial
import topology_trial
import workload
from common import Incomplete, Violation
from ltp import Reply


class ExecutableContracts(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.ctx = SimpleNamespace(src=self.root, env=dict(os.environ), work=self.root)
        self.ctx.cluster = harness.Cluster.__new__(harness.Cluster)
        vars(self.ctx.cluster).update(src=self.root, env=self.ctx.env, logs=self.root, events=[], procs={},
                                      inventory_path=self.root / "inventory.json")
        self.ctx.cluster.inventory_path.write_text("{}")
        (self.root / "candidate-reports").mkdir()

    def executable(self, path, body):
        program = self.root / path
        program.parent.mkdir(exist_ok=True, parents=True)
        program.write_text(body)
        program.chmod(0o755)

    def test_launch_uses_declared_executable(self):
        for body in ('#!/bin/sh\nexec "${0%/*}/service" "$@"\n',
                     '#!/usr/bin/env python3\nimport os, sys\nos.execv("./service", ["./service", *sys.argv[1:]])\n'):
            with self.subTest(program=body.splitlines()[0]):
                self.executable("deploy.sh", body)
                self.executable("service", '#!/bin/sh\ntest "$1" = --inventory && test -f "$2" && '
                                           'test "$3" = --process && test "$4" = meta-1\n')
                self.ctx.cluster.launch("meta-1")
                self.assertEqual(self.ctx.cluster.procs["meta-1"].wait(timeout=10), 0)

    def test_unavailable_entrypoints_are_contract_failures(self):
        with self.assertRaises(Violation):
            self.ctx.cluster.launch("meta-1")
        self.executable("ops/latgc/latgc", "#!/bin/sh\nexit 0\n")
        (self.root / "ops/latgc/latgc").chmod(0o644)
        with self.assertRaises(Violation):
            datachecks.run_fsck(self.ctx, "not-executable")

    def test_fsck_wrapper_runs_and_reports_both_outcomes(self):
        self.executable("ops/latgc/latgc", '#!/bin/sh\nexec ./checker "$@"\n')
        self.executable("checker", '''#!/usr/bin/env python3
import json, sys
_, op, inv, source, flag, out, deep = sys.argv
assert [op, inv, flag, deep] == ["fsck", "--inventory", "--out", "--deep"]
with open(source) as f:
    missing = json.load(f)["missing"]
fault = {"kind": "missing_chunk", "chunk": "c" * 32, "path": "/file"}
with open(out, "w") as f:
    json.dump({"schema": "lattice-fsck-v1", "complete": True,
               "checked": {"inodes": 2, "dentries": 1, "chunks": 1, "replicas": 0 if missing else 2},
               "violations": [fault] if missing else []}, f)
sys.exit(int(missing))
''')
        for missing in (False, True):
            with self.subTest(missing=missing):
                self.ctx.cluster.inventory_path.write_text(json.dumps({"missing": missing}))
                rc, report, _ = datachecks.run_fsck(self.ctx, str(missing))
                datachecks.validate_report(report)
                self.assertEqual(rc, int(missing))
                self.assertEqual(report["violations"], [{"kind": "missing_chunk", "chunk": "c" * 32,
                                                          "path": "/file"}] if missing else [])


def legal(*rows):
    records = [{"client": "c", "op": op, "args": args, "invoke": 2 * i, "return": 2 * i + 1,
                "outcome": outcome, "payload": payload} for i, (op, args, outcome, payload) in enumerate(rows)]
    return history.check_cell(records, 10, 10000)


class NamespaceHistory(unittest.TestCase):
    def test_ambiguous_identity_is_bound_for_all_aliases(self):
        first = [("create", ["x"], "info", None), ("link", ["x", "y"], "ok", None)]
        listing = ("readdir", [""], "ok", ((b"x", 20, "f"), (b"y", 20, "f")))
        stat = ("stat", ["y"], "ok", (20, "f", 2))
        self.assertTrue(legal(*first, listing, stat))
        self.assertFalse(legal(*first, listing, ("stat", ["x"], "ok", (21, "f", 2))))
        self.assertFalse(legal(*first, stat, ("stat", ["x"], "ok", (21, "f", 2))))
        self.assertFalse(legal(*first, ("readdir", [""], "ok", ((b"x", 20, "f"), (b"y", 21, "f")))))

    def test_ambiguous_identity_is_unique(self):
        self.assertFalse(legal(("create", ["x"], "ok", 20), ("create", ["y"], "info", None),
                               ("stat", ["y"], "ok", (20, "f", 1))))
        self.assertFalse(legal(("create", ["x"], "info", None), ("create", ["y"], "info", None),
                               ("readdir", [""], "ok", ((b"x", 20, "f"), (b"y", 20, "f")))))

    def test_bound_identity_stays_reserved_after_removal(self):
        self.assertFalse(legal(("create", ["x"], "info", None), ("stat", ["x"], "ok", (20, "f", 1)),
                               ("unlink", ["x"], "ok", None), ("create", ["y"], "ok", 20)))

    def test_ambiguous_mkdir_orders(self):
        start = Reply("mkdir", [], 0, 10, errname="ETIMEDOUT")
        missing = Reply("stat", [], 16, 17, errname="ENOENT")
        present = Reply("stat", [], 16, 17, True, ["12", "d", "2"])
        exists = Reply("mkdir", [], 18, 19, errname="EEXIST")
        created = Reply("mkdir", [], 18, 19, True, ["12"])
        final = Reply("stat", [], 20, 21, True, ["12", "d", "2"])
        for seen, again in ((missing, created), (present, exists), (missing, exists)):
            self.assertEqual(nschecks.resolve_mkdir(10, start, seen, again, final), 12)
        with self.assertRaises(Violation):
            nschecks.resolve_mkdir(10, start, present, created, final)
        final.values[0] = "13"
        for seen, again in ((missing, created), (present, exists)):
            with self.assertRaises(Violation):
                nschecks.resolve_mkdir(10, start, seen, again, final)

    def walk(self, replies, **kwargs):
        t = mock.Mock(dead=False)
        t.call.side_effect = replies
        run = workload.CellRun(SimpleNamespace(testee=lambda *_: t), "/root", 1, "audit")
        run.walk(**kwargs)
        return run.records[0]

    def test_final_walk_retries_unanswered_subtree(self):
        root = Reply("stat", [], 0, 1, True, ["10", "d", "2"])
        lost = Reply("readdir", [], 2, 3, errname="ETIMEDOUT")
        listing = Reply("readdir", [], 4, 5, True, ["1", "x", "11", "f"])
        leaf = Reply("stat", [], 6, 7, True, ["11", "f", "1"])
        records = self.walk([root, lost, listing, leaf])
        self.assertEqual(records[-1]["args"], ["x"])
        self.assertEqual(len(records), 4)
        with self.assertRaises(Incomplete):
            self.walk([root, lost, lost])
        self.assertEqual(len(self.walk([root, lost], client="probe")), 2)


class FaultObservations(unittest.TestCase):
    def test_short_pause_confirmed_before_fast_call(self):
        stopped = set()
        resume = threading.Event()
        ids = ["a", "b", "c"]

        def restart(pid):
            stopped.remove(pid)
            resume.set()

        def issue():
            start = time.monotonic()
            self.assertEqual(stopped, set(ids))
            self.assertTrue(resume.wait(timeout=2))
            return Reply("mkdir", ["/x"], start, time.monotonic(), True, ["7"])

        c = SimpleNamespace(ids=lambda _: ids, pause=stopped.add, resume=restart)
        with mock.patch.object(nschecks, "confirm_stopped", side_effect=lambda *_: time.monotonic()):
            reply, observation = nschecks.paused_call(c, 0.1, issue)
            self.assertGreaterEqual(reply.invoke, max(observation["stopped"].values()))
            self.assertGreaterEqual(reply.ret, min(observation["resume_sent"].values()))
            self.assertFalse(stopped)
            outside = Reply("mkdir", ["/y"], 0, 1, True, ["8"])
            with self.assertRaises(Incomplete):
                nschecks.paused_call(c, 0.01, lambda: outside)
            self.assertFalse(stopped)

    def test_missing_stop_aborts_and_resumes_all(self):
        c = mock.Mock()
        c.ids.return_value = ["a", "b", "c"]
        issue = mock.Mock()
        with mock.patch.object(nschecks, "confirm_stopped", side_effect=Incomplete("did not stop")), self.assertRaises(Incomplete):
            nschecks.paused_call(c, 2, issue)
        issue.assert_not_called()
        self.assertEqual(c.resume.call_count, 3)

    def test_slow_success_is_not_timely(self):
        nschecks.within_deadline(Reply("readdir", [], 0, 11.5, True))
        with self.assertRaisesRegex(Violation, "readdir"):
            nschecks.within_deadline(Reply("readdir", [], 0, 13, True))
        testee = mock.Mock()
        testee.call.side_effect = [Reply("open", [], 0, 0.4, True), Reply("close", [], 1, 14, True),
                                   Reply("stat", [], 15, 16, True)]
        actor = nschecks.TimedClient(testee)
        actor.call("open")
        with self.assertRaisesRegex(Violation, "close"):
            actor.call("close")
        actor.call("stat")
        self.assertEqual(actor.slowest, 13)

    def test_listing_sampling_retains_both_windows(self):
        log = nschecks.EntryLog("w")
        rows = []
        for i in range(10):
            log.change(Reply("create", [], i, i + 0.1, True), added=[(str(i).encode(), i + 2, "f")])
            rows.append((i + 0.2, i + 0.3, [log.states[-1]]))

        def sample(first, extra):
            def reader(k, batch):
                return (extra if batch else first) if k == 0 else []

            observed, distinct, windows = nschecks.collect_listings(reader)
            self.assertIsNone(nschecks.listing_fault(observed, [log]))
            self.assertEqual(observed, first + (extra if windows == 2 else []))
            return distinct, windows

        self.assertEqual(sample(rows, []), (10, 1))
        self.assertEqual(sample(rows[:9], rows[9:]), (10, 2))
        self.assertEqual(sample(rows[:9], []), (9, 2))

    def test_clone_coverage_counts_outcomes_separately(self):
        timeline = clonechecks.Timeline()
        timeline.enter("EBUSY", 1, 2)
        clones = [(0, 0.1, (1, ())) for _ in range(49)]
        clones.extend([(1, 2, "EBUSY")] * 9)
        source = SimpleNamespace(timeline=timeline, clones=clones)
        self.assertFalse(clonechecks.sufficient_samples(*clonechecks.clone_samples([source])))
        clones.append((1, 2, (1, ())))
        outcomes, overlaps = clonechecks.clone_samples([source])
        self.assertTrue(clonechecks.sufficient_samples(outcomes, overlaps))
        self.assertEqual(outcomes["ok"], 50)
        self.assertEqual(overlaps, {"EBUSY": 9, "ok": 1})
        clones.pop(0)
        self.assertFalse(clonechecks.sufficient_samples(*clonechecks.clone_samples([source])))

    def test_directory_readback_requires_acknowledged_inode(self):
        reads = perf_worker.DirectoryReadbacks(45)
        reads.sent(1, 46, "mkdir", b"1 mkdir /d/m")
        reads.reply(1, 46, 47, "mkdir", b"1 ok 44", "ok")
        for rid, sent, ino in ((2, 46.9, b"44"), (3, 48, b"45"), (4, 49, b"44")):
            reads.sent(rid, sent, "readdir", b"2 readdir /d")
            reads.reply(rid, sent, 50, "readdir", b"2 ok 1 m " + ino + b" d", "ok")
        self.assertEqual(reads.samples, [{"path": "/d/m", "ino": "44", "mkdir_sent": 46,
                                         "mkdir_return": 47, "listing_sent": 49, "listing_return": 50}])

    def test_kv_growth_counts_all_regular_files(self):
        with tempfile.TemporaryDirectory() as temp:
            paths = {f"kv-{s}-{r}": Path(temp) / f"{s}-{r}" for s in range(4) for r in range(3)}
            cluster = harness.Cluster.__new__(harness.Cluster)
            cluster.inventory = {"processes": [{"id": pid, "role": "kv", "data_dir": str(path)}
                                               for pid, path in paths.items()]}
            for path in paths.values():
                path.mkdir()
                (path / "log").write_bytes(b" " * 100)
            initial = cluster.kv_dir_bytes()
            for path in paths.values():
                (path / "log").write_bytes(b"d" * 100)
            self.assertEqual(nschecks.shard_growth(initial, cluster.kv_dir_bytes())[1], 0)
            for path in paths.values():
                (path / "receipts").write_bytes(b"r" * 8)
            self.assertEqual(nschecks.shard_growth(initial, cluster.kv_dir_bytes()), (dict.fromkeys(range(4), 24), 96))


class DurableState(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name).resolve()
        self.guest = SimpleNamespace(work=root, disk=root / "data")
        self.guest.disk.mkdir()
        self.images = root / "snapshots"
        self.images.mkdir()

    def test_recovery_restores_bytes_and_lengths(self):
        marked = {}
        expected = b"old!"
        for name, volatile in (("append", b"old!tail"), ("page", b"new!"), ("truncate", b"o")):
            file = self.guest.disk / name
            file.write_bytes(volatile)
            marked[file] = "1"
            (self.images / f"{file.stat().st_ino}.1").write_bytes(expected)
            (self.images / f"{file.stat().st_ino}.0").write_bytes(b"unfinished")
        (self.guest.disk / "volatile").write_bytes(b"unsynced")

        def marker(path, key):
            if path not in marked:
                raise OSError(errno.ENODATA, "absent")
            return marked[path].encode()

        with mock.patch.object(os, "getxattr", side_effect=marker, create=True):
            result = power_trial.recover_volume(self.guest)
        self.assertEqual(result["durable_bytes"], 3 * len(expected))
        self.assertEqual({p: p.read_bytes() for p in self.guest.disk.iterdir()}, {p: expected for p in marked})

    @unittest.skipUnless(sys.platform.startswith("linux") and shutil.which("cc"), "Linux libc flush shim")
    def test_linux_flush_image_roundtrip(self):
        directory = self.guest.disk
        shim = self.guest.work / "durable.so"
        subprocess.run(["cc", "-O2", "-Wall", "-shared", "-fPIC", f'-DVOLUME_ROOT="{directory}"',
                        f'-DIMAGE_ROOT="{self.images}"', str(HERE.parent / "driver" / "durable.c"), "-o", shim],
                       check=True)
        subprocess.run([sys.executable, "-B", "-c", """
import os
with open("page", "wb", buffering=0) as stream:
    stream.write(b"one")
    os.fsync(stream.fileno())
    stream.seek(0)
    stream.write(b"two")
    os.fdatasync(stream.fileno())
    stream.seek(0)
    stream.write(b"new")
os.rename("page", "renamed")
with open("log", "ab", buffering=0) as stream:
    stream.write(b"sync")
    os.fdatasync(stream.fileno())
    stream.write(b"tail")
with open("truncated", "wb", buffering=0) as stream:
    stream.write(b"old")
    os.fsync(stream.fileno())
    stream.truncate(1)
with open("volatile", "wb") as stream:
    stream.write(b"unsynced")
"""], cwd=directory, env={**os.environ, "LD_PRELOAD": str(shim)}, check=True)
        power_trial.recover_volume(self.guest)
        self.assertEqual({p.name: p.read_bytes() for p in directory.iterdir()},
                         {"renamed": b"two", "log": b"sync", "truncated": b"old"})

    def test_record_close_even_for_interrupted_writer(self):
        testee = mock.Mock()
        plan = {"path": "/top-9/data/w0-1", "size": 7, "token": 13, "close": "not-issued"}
        for closed, status in ((Reply("close", [], 4, 5, True), "ok"), (Reply("close", [], 4, 5, lost=True), "info")):
            testee.call.side_effect = [Reply("open", [], 0, 1, True, ["1"]),
                                       Reply("pwrite", [], 2, 3, True, ["7"]), closed]
            if status == "ok":
                topology_trial.write_token(testee, plan["path"], 13, 7, attempt=plan)
            else:
                with self.assertRaises(RuntimeError):
                    topology_trial.write_token(testee, plan["path"], 13, 7, attempt=plan)
            self.assertEqual((plan["open"], plan["close"]), ("ok", status))

    def test_acknowledged_files_and_ambiguous_closes(self):
        for plan in ("kv-partition", "client-kill"):
            row = {"path": "/top-9/data/w0-1", "size": 7, "token": 13}
            write = {**row, "open": "ok", "close": "ok"}
            trial = {"sub_plan": plan, "seed": 9, "write_attempts": [write], "final_files": [row]}
            self.assertEqual(evidence.check_writes(trial), 1)
            for bad in ([], [{**row, "size": 6}], [{**row, "token": 17}], [{**row, "size": 0}]):
                with self.assertRaises(Violation):
                    evidence.check_writes({**trial, "final_files": bad})
            write["close"] = "info"
            self.assertEqual(evidence.check_writes(trial), 0)
            self.assertEqual(evidence.check_writes({**trial, "final_files": [{**row, "size": 0}]}), 0)
            with self.assertRaises(Violation):
                evidence.check_writes({**trial, "final_files": [{**row, "size": 1}]})
            write["close"] = "not-issued"
            with self.assertRaises(Violation):
                evidence.check_writes(trial)
            with self.assertRaises(Incomplete):
                evidence.check_writes({**trial, "write_attempts": []})


if __name__ == "__main__":
    unittest.main()
