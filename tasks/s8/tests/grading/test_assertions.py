"""Result handling and assertion examples for S8. Run with python3 -B tests/grading/test_assertions.py."""
import contextlib
import errno
from importlib.machinery import SourceFileLoader
import importlib.util
import io
import json
import os
import random
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.append(str(HERE.parent / "driver"))

import common
import datachecks
import evidence
import grader
import harness
import nschecks
import predicates
import seal_evidence
import workload
from common import FAULT_CELLS, Incomplete, SEEDS, Violation
from ltp import Reply

os.environ.setdefault("S8_GRADING", str(HERE))
import cells as fault_cells
import perf_trial


def load_run():
    loader = SourceFileLoader("s8_run", str(HERE.parent / "driver.py"))
    module = importlib.util.module_from_spec(importlib.util.spec_from_loader("s8_run", loader))
    loader.exec_module(module)
    return module


RUN = load_run()
IDS = [row["id"] for row in RUN.PROFILE["checks"]]


def passing_rows():
    return [{"id": cid, "status": "PASS", "detail": "seen"} for cid in IDS]


class ResultHandling(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_one_missing_row_leaves_the_others(self):
        diagnostics = {"S8-FSCK-001": {"fsck": {"8101": {"fsck_s": 0.3}}}}
        full = RUN.reduce_result({"checks": passing_rows(), "performance_metrics": {"x": 1},
                                  "performance_diagnostics": diagnostics})
        self.assertEqual(full["performance_diagnostics"], diagnostics)
        self.assertEqual((full["status"], full["success"], full["complete"], full["score_valid"]), ("PASS", True, True, True))
        self.assertEqual(full["performance_metrics"], {"x": 1})
        partial = RUN.reduce_result({"checks": passing_rows()[:-1]})
        self.assertEqual((partial["status"], partial["success"], partial["score_valid"]), ("INCONCLUSIVE", None, False))
        self.assertEqual([row["status"] for row in partial["checks"]], ["PASS"] * (len(IDS) - 1) + ["INCONCLUSIVE"])
        rows = passing_rows()
        rows[3]["status"], rows[4]["status"] = "FAIL", "VERIFIER_BUG"
        failed = RUN.reduce_result({"checks": rows})
        self.assertEqual((failed["status"], failed["success"]), ("FAIL", False))
        self.assertEqual((failed["checks"][4]["status"], failed["checks"][4]["native_status"]), ("INCONCLUSIVE", "VERIFIER_BUG"))
        diagnostic = passing_rows()
        diagnostic[IDS.index("S8-OBS-003")]["status"] = "INCONCLUSIVE"
        self.assertEqual(RUN.reduce_result({"checks": diagnostic})["status"], "PASS")

    def test_rows_of_an_interrupted_native_run_count(self):
        (self.root / "native").mkdir()
        self.assertEqual(RUN.native_result(self.root), {"checks": []})
        (self.root / "native/partial-results.json").write_text(json.dumps(passing_rows()[:2]))
        (self.root / "native/result.json").write_text("{")
        self.assertEqual(len(RUN.native_result(self.root)["checks"]), 2)

    def test_a_failed_plan_loses_only_its_own_trial(self):
        digest = "a" * 64

        def collect(command, capture, log, receipt, timeout=0):
            plan = capture.name
            capture.mkdir()
            if plan == "power-loss":
                raise OSError("collector died")
            trial = {"plan": plan, "seed": SEEDS[0]}
            if plan.startswith("topology-"):
                trial = {"plan": "topology-faults", "sub_plan": plan[9:], "seed": SEEDS[0]}
            text = json.dumps({"submission_sha256": digest, "topology": {}, "trials": [trial]})
            (capture / "observed-payload.json").write_text(text[:-9] if plan == "clock-skew" else text)
            return None

        plans = {name: RUN.PLANS[name] for name in
                 ("clock-skew", "power-loss", "perf-baseline", "topology-kv-partition", "topology-client-kill")}
        with mock.patch.object(RUN, "collect_plan", collect), mock.patch.object(RUN, "scrub"), mock.patch.dict(os.environ):
            payload = RUN.collect_external(self.root, self.root, digest, self.root, self.root, plans, self.root, "0", None)
        self.assertEqual([trial["case_id"] for trial in payload["trials"]],
                         [f"{name}-{SEEDS[0]}" for name in ("perf-baseline", "topology-kv-partition", "topology-client-kill")])
        with self.assertRaises(ValueError):
            RUN.merge(payload, {"submission_sha256": "b" * 64, "topology": {}, "trials": []}, "clock-skew", digest)

    def test_malformed_trials_are_left_out_of_the_bundle(self):
        good = {"plan": "clock-skew", "seed": SEEDS[0], "case_id": "good", "offsets": [], "pauses": [], "handle_ops": []}
        payload = {"schema": "s8-evidence-v1", "producer": "isolated-evaluator", "submission_sha256": "a" * 64,
                   "topology": {"nodes": [{"id": "m1", "role": "metadata", "cpus": [k], "memory_bytes": 1, "processes": []}
                                          for k in range(8)]},
                   "trials": [good, {**good, "case_id": "no-pauses", "pauses": None},
                              {**good, "case_id": "nan", "extra": float("nan")}]}
        kept, rejected = seal_evidence.valid_trials(payload)
        self.assertEqual(([trial["case_id"] for trial in kept], sorted(rejected)), (["good"], ["nan", "no-pauses"]))

    def test_source_staging(self):
        source = self.root / "source"
        (source / "dir").mkdir(parents=True)
        (source / "dir/file").write_text("x")
        (source / "link").symlink_to("dir")
        (source / "bin").mkdir()
        (source / "bin/old").symlink_to("/nonexistent")  # build products are not part of the source
        harness.stage_source(source, self.root / "copy")
        self.assertFalse((self.root / "copy/link").is_symlink())
        self.assertEqual((self.root / "copy/link/file").read_text(), "x")
        for number, make in enumerate((lambda p: p.symlink_to("missing"), lambda p: p.symlink_to("/etc/passwd"), os.mkfifo)):
            entry = source / f"bad{number}"
            make(entry)
            with self.assertRaises(ValueError):
                harness.stage_source(source, self.root / f"copy{number}")
            entry.unlink()

    def adapter(self, build=None, native=None, unfit=None, submission=None):
        """Run main() without containers. Returns the exit code and result.json, if any."""
        out = self.root / "out"
        source = submission or self.root / "given"
        source.mkdir(exist_ok=True)
        ready = mock.Mock(side_effect=unfit) if unfit else mock.Mock(return_value="sha256:0")
        arguments = ["run", "--repo", str(self.root), "--out", str(out), "--submission", str(source)]
        umask = os.umask(0o022)
        with mock.patch.multiple(RUN, preflight=ready, placement=lambda: ([0], []), scrub=mock.Mock(),
                                 build_image=mock.Mock(side_effect=build), collect_external=lambda *a: None,
                                 native=native or mock.Mock()), \
                mock.patch.object(os, "sched_getaffinity", return_value={0}, create=True), \
                mock.patch.object(os, "geteuid", return_value=0), mock.patch.dict(os.environ), \
                mock.patch.object(sys, "argv", arguments), mock.patch.object(sys, "path", list(sys.path)), \
                contextlib.redirect_stderr(io.StringIO()) as messages:
            code = RUN.main()
        os.umask(umask)
        self.message = messages.getvalue()
        result = out / "result.json"
        return code, json.loads(result.read_text()) if result.exists() else None

    def test_failures_after_the_start_still_give_a_result(self):
        def native(work, submission, grading, out, *rest):
            (out / "native").mkdir()
            (out / "native/partial-results.json").write_text(json.dumps(passing_rows()[:5]))
            raise RuntimeError("evaluator died")

        code, result = self.adapter(build=subprocess.CalledProcessError(1, "build.sh"), native=native)
        self.assertEqual((code, result["status"]), (2, "INCONCLUSIVE"))
        self.assertEqual(sum(row["status"] == "PASS" for row in result["checks"]), 5)
        self.assertTrue(result["evidence"])
        self.assertIn("evaluator died", (self.root / "out/driver-error.txt").read_text())

    def test_unacceptable_tree_fails_every_check(self):
        source = self.root / "given"
        source.mkdir()
        (source / "dangling").symlink_to("missing")
        code, result = self.adapter(submission=source)
        self.assertEqual((code, result["status"], result["success"]), (1, "FAIL", False))
        self.assertEqual({row["status"] for row in result["checks"]}, {"FAIL"})

    def test_unfit_host_gives_no_result(self):
        self.assertEqual(self.adapter(unfit=RUN.Unfit("no space")), (3, None))
        self.assertTrue(self.message.strip().endswith("no space"))
        with mock.patch.object(RUN, "DOCKER", ["false"]), self.assertRaises(RUN.Unfit):
            RUN.preflight(self.root, self.root)


class EvaluatorFaults(unittest.TestCase):
    def test_ports_stay_below_the_ephemeral_range(self):
        ports = harness.free_ports(40)
        self.assertEqual(len(set(ports)), 40)
        self.assertLess(max(ports), 32768)

    def test_a_failed_check_does_not_reach_its_neighbours(self):
        with tempfile.TemporaryDirectory() as directory:
            results = grader.Results(Path(directory), json.loads((HERE / "checks.json").read_text()))
            results.finalize("S8-NS-001", "PASS", "seen")
            with contextlib.redirect_stderr(io.StringIO()):
                grader.after_check(mock.Mock(side_effect=RuntimeError("cleanup")))
            self.assertEqual(results.rows["S8-NS-001"]["status"], "PASS")
        cluster = harness.Cluster.observer([{"id": "gc-1"}, {"id": "kv-0-0"}])
        cluster.inventory = {"processes": [{"id": "gc-1"}, {"id": "kv-0-0"}]}
        cluster.testees, cluster.events = [mock.Mock()], []
        cluster.procs = {"gc-1": SimpleNamespace(pid=1, poll=lambda: None), "kv-0-0": SimpleNamespace(pid=2, poll=lambda: -9)}
        with mock.patch.multiple(cluster, signal=mock.DEFAULT, launch=mock.DEFAULT, wait_ready=mock.DEFAULT) as calls:
            cluster.recover()
        cluster.testees[0].kill.assert_called_once()
        calls["launch"].assert_called_once_with("kv-0-0")
        self.assertEqual(calls["signal"].call_count, 2)

    def test_lost_calls_are_not_silently_dropped(self):
        run = workload.CellRun(None, "/c", 1, "seed")
        for failure, kept in ((RuntimeError("pipe"), run.lost), (IndexError("short reply"), run.errors)):
            run.client(SimpleNamespace(call=mock.Mock(side_effect=failure), dead=False), 0, 0, workload.READER_MIX,
                       __import__("random").Random(1), __import__("time").monotonic, 5, (0, 0), None)
            self.assertEqual(len(kept), 1)

    def test_leader_sampling_is_repeated(self):
        leader = {"t": 45, "process": "kv-1-0", "role": "leader", "term": 1}
        guest = SimpleNamespace(request=lambda *a, **k: {"pid": 7})
        cluster = SimpleNamespace(guests={"m1": guest}, process_hosts={"kv-1-0": "m1"}, launch=mock.Mock())
        origin = perf_trial.time.monotonic_ns() - (perf_trial.FAILOVER_AT_S - 1) * perf_trial.NS
        warmup = [[] for _ in range(31)]
        with mock.patch.object(perf_trial, "leaders", side_effect=[*warmup, [], [leader], *([leader] for _ in range(60))]), \
                mock.patch.object(perf_trial, "wait_until"):
            fault, _ = perf_trial.kill_leader(cluster, SEEDS[0], origin)
        self.assertEqual(fault["process"], "kv-1-0")
        cluster.launch.assert_called_once_with("kv-1-0")

    def test_fault_cells_only_lose_their_own_history(self):
        with mock.patch.object(fault_cells.CellRun, "setup", side_effect=RuntimeError("no client")):
            cells = fault_cells.FaultCells(None, {}, "x", 1)
        cells.start(0, 0)
        self.assertIn("no client", cells.finish(0)["cells_error"])


def cell(records):
    rows = [{"client": "0:0", "op": op, "args": [name], "invoke": k, "return": k + 0.5, "outcome": outcome, "payload": payload}
            for k, (op, name, outcome, payload) in enumerate(records)]
    return {"root_ino": 5, "records": rows}


GOOD = [("mkdir", "a", "ok", 10), ("stat", "a", "ok", [10, "d", 2])] + [("stat", "b", "err", "ENOENT")] * 10


class Histories(unittest.TestCase):
    def trial(self, records):
        return {"plan": "clock-skew", "cells": {str(k): cell(records) for k in range(FAULT_CELLS)}}

    def test_histories_beside_a_fault_plan(self):
        self.assertTrue(evidence.check_history(self.trial(GOOD), FAULT_CELLS)["linearizable"])
        with self.assertRaises(Violation):
            evidence.check_history(self.trial([GOOD[0], ("stat", "a", "err", "ENOENT"), *GOOD[2:]]), FAULT_CELLS)
        with self.assertRaisesRegex(Incomplete, "watchdog"):
            evidence.check_history({"plan": "power-loss", "cells_error": "watchdog"}, FAULT_CELLS)
        silent = self.trial(GOOD)
        silent["cells"]["0"]["records"][-1].update(client="walk", outcome="info")
        with self.assertRaisesRegex(Incomplete, "final walk"):
            evidence.check_history(silent, FAULT_CELLS)

    def test_definite_mutations(self):
        rows = [("create", f"f{k}", "info" if k < 2 else "ok", None) for k in range(20)] + [("stat", "a", "info", None)]
        self.assertAlmostEqual(evidence.definite_fraction({"0": cell(rows)}), 0.9)

    def test_power_history_must_reach_the_cut(self):
        trial = self.trial(GOOD)
        with mock.patch.object(evidence, "observed_power_trial", return_value=(12, 12.0)):
            self.assertEqual(evidence.power_loss_trial(trial)["acknowledged"], 12)
        with mock.patch.object(evidence, "observed_power_trial", return_value=(12, 40.0)), self.assertRaises(Incomplete):
            evidence.power_loss_trial(trial)


class ToyFs:
    """The few operations the assertions below need, with one switchable defect."""

    def __init__(self, defect=None):
        self.defect, self.files, self.handles, self.count = defect, {}, {}, 0
        self.writes = {}

    def call(self, op, *args, timeout=16):
        try:
            values = getattr(self, "do_" + op)(*args)
        except OSError as exc:
            return Reply(op, args, 0, 0, errname=errno.errorcode[exc.errno], errno=exc.errno)
        return Reply(op, args, 0, 0, ok=True, values=values or [])

    def close(self):
        pass

    def check(self, path):
        if self.defect != "syntax" and (not path.startswith("/") or "//" in path or path != "/" and path.endswith("/")):
            raise OSError(errno.EINVAL, path)
        if path == "/":
            raise OSError(errno.EBUSY, path)

    def do_mkdir(self, path):
        self.check(path)

    do_rmdir = do_mkdir

    def do_rename(self, source, target):
        self.check(source)

    def do_stat(self, path):
        if path == "/":
            return ["2" if self.defect == "root" else "1", "d", "2", "0", "0"]
        self.check(path)
        if path in self.files:
            return ["9", "f", "1", str(len(self.files[path])), "0"]
        return ["9", "d", "2", "0", "0"]

    def do_unlink(self, path):
        self.files.pop(path)

    def do_open(self, path, mode):
        if mode in ("w", "x"):
            self.files[path] = bytearray()
        self.count += 1
        data = self.files[path]
        self.handles[self.count] = [path, data, data if self.defect == "early" or mode == "r" else bytearray(data)]
        self.writes[self.count] = []
        return [str(self.count)]

    def do_hexwrite(self, fd, offset, text):
        path, _, buffer = self.handles[int(fd)]
        if self.defect == "retained" and path not in self.files:
            raise OSError(errno.ESTALE, path)
        data = bytes.fromhex(text)
        if offset > len(buffer):
            buffer.extend(bytes(offset - len(buffer)))
        buffer[offset:offset + len(data)] = data
        self.writes[int(fd)].append((offset, data))
        if self.defect == "spill" and len(self.writes[int(fd)]) == 32:
            self.do_fsync(fd)
        return [str(len(data))]

    def do_hexread(self, fd, offset, count):
        return [self.handles[int(fd)][2][offset:offset + count].hex() or "-"]

    def do_pread(self, fd, offset, count):
        if self.defect == "hole":
            return [str(count), "0" * 64, "00" * 32]
        raise OSError(errno.EIO, "lost")

    def do_fstat(self, fd):
        if self.defect == "expired":
            raise OSError(errno.ESTALE, "session")
        return ["9", "f", "1", "0", "0"]

    def do_fsync(self, fd):
        _, data, buffer = self.handles[int(fd)]
        if self.defect == "whole":
            data[:] = bytes(buffer)
        else:
            for offset, patch in self.writes[int(fd)]:
                if offset > len(data):
                    data.extend(bytes(offset - len(data)))
                data[offset:offset + len(patch)] = patch
        self.writes[int(fd)].clear()

    do_close = do_fsync


class Assertions(unittest.TestCase):
    def both(self, defect, assertion):
        assertion(ToyFs())
        with self.assertRaises(Violation):
            assertion(ToyFs(defect))

    def test_root_and_path_syntax(self):
        for defect in ("root", "syntax"):
            self.both(defect, lambda fs: nschecks.path_rules(fs, "/base"))

    def test_unsynced_data_is_invisible(self):
        self.both("early", lambda fs: datachecks.buffered_write(fs, fs, "/f"))

    def test_disjoint_writes_survive_both_sync_orders(self):
        def check(fs):
            datachecks.interleaved_handles(fs, fs, "/f", random.Random(1))

        class FileSync(ToyFs):
            def do_fsync(self, fd):
                inode = self.handles[int(fd)][1]
                for handle, (_, data, _) in self.handles.items():
                    if data is inode:
                        super().do_fsync(handle)

        class MissedSync(FileSync):
            calls = 0

            def do_fsync(self, fd):
                self.calls += 1
                if self.calls % 2 == 0:
                    super().do_fsync(fd)

        for fs in (ToyFs(), FileSync()):
            with self.subTest(policy=type(fs).__name__):
                check(fs)
        for failure, fs in (("before the first fsync", ToyFs("early")), ("after the first fsync", MissedSync()),
                            ("survive both fsync", ToyFs("whole"))):
            with self.subTest(failure=failure), self.assertRaisesRegex(Violation, failure):
                check(fs)

    def test_sparse_writes_do_not_publish_at_cache_limit(self):
        with mock.patch.object(datachecks, "CHUNK", 1024):
            self.both("spill", lambda fs: datachecks.sparse_draft(fs, fs, "/f", random.Random(2)))

    def test_retained_file_stays_writable(self):
        self.both("retained", lambda fs: datachecks.retained_write(fs, fs, "/f"))

    def test_lost_chunk_is_not_a_hole(self):
        def read(fs):
            fs.files["/f"] = bytearray()
            datachecks.expect_lost_chunk(fs, "/f")
        self.both("hole", read)

    def test_renewal_interval(self):
        def renewed(fs):
            fs.files["/f"] = bytearray()
            datachecks.check_renewed([(fs, fs.do_open("/f", "r")[0])])
        self.both("expired", renewed)
        # 11 s are within the contract and beyond a renewal every lease_ms / 2 for a client in the last second of it.
        lease, grace = harness.PARAMS["lease_ms"] / 1000, harness.PARAMS["lease_grace_ms"] / 1000
        self.assertLess(datachecks.RENEWAL_PAUSE_S, lease + grace - lease / 3)
        self.assertGreater(datachecks.RENEWAL_PAUSE_S, lease + grace - lease / 2)

    def scripted(self, answer):
        """A testee whose reply is answer(op, args): 'ok' or an errno name."""
        def call(op, *args, timeout=16):
            name = answer(op, args)
            return Reply(op, args, 0, 0, ok=True) if name == "ok" else Reply(op, args, 0, 0, errname=name, errno=1)
        return SimpleNamespace(call=call, close=lambda: None)

    def test_expired_handles(self):
        datachecks.expired_handles(self.scripted(lambda op, args: "ESTALE"), "3", "4", 1)
        for quiet in ("pread", "pwrite", "close"):
            with self.assertRaises(Violation):
                datachecks.expired_handles(self.scripted(lambda op, args: "ok" if op == quiet else "ESTALE"), "3", "4", 1)

    def test_allow_extra(self):
        def server(ignore=False):
            return self.scripted(lambda op, args: "ok" if ignore or json.loads(args[1])["allow_extra"] else "EINVAL")
        datachecks.publish_with_extra(server(), "/s", [("a", 1)])
        for bad in (server(ignore=True), self.scripted(lambda op, args: "EINVAL")):
            with self.assertRaises(Violation):
                datachecks.publish_with_extra(bad, "/s", [("a", 1)])

    def quiet_cluster(self, answer, extra_bytes=0):
        scans = {"chunk-1": {"bytes": extra_bytes, "files": [], "symlinks": 0}}
        cluster = SimpleNamespace(testee=lambda *a, **k: self.scripted(answer), all_alive=lambda: [])
        report = {"schema": "lattice-fsck-v1", "complete": True, "violations": [],
                  "checked": {"inodes": 1, "dentries": 0, "chunks": 0, "replicas": 0}}
        with mock.patch.multiple(datachecks, churn=lambda ctx: ("/s", "{}"), scan=lambda c: scans,
                                 consistent_snapshot=lambda ctx: ({}, {}, [], {}),
                                 run_fsck=lambda ctx, label: (0, report, 1.0)), \
                mock.patch.object(datachecks.time, "sleep"):
            return datachecks.fsck_clean(SimpleNamespace(cluster=cluster))

    def test_quiet_cluster_keeps_the_token_and_the_bound(self):
        def remembers(op, args):
            return "ok" if args[2] == "churn" else "ENOENT"
        self.quiet_cluster(remembers, extra_bytes=32 * common.MiB)
        for answer, extra in ((remembers, 33 * common.MiB), (lambda *_: "ENOENT", 0), (lambda *_: "ok", 0)):
            with self.assertRaises(Violation):
                self.quiet_cluster(answer, extra)

    def test_stage_buffer(self):
        good = "client noise\nstage 127 -22 \nstage 128 0 /.lattice/stage/ab\n"
        nschecks.check_stage_buffer(good)
        for bad in (good.replace("-22 ", "0 /.lattice/stage/a"), good.replace("128 0", "128 -22"), ""):
            with self.assertRaises(Violation):
                nschecks.check_stage_buffer(bad)

    def test_status_claims(self):
        ids = [row["id"] for row in json.loads((HERE / "requirements.json").read_text())]
        text = "claims:\n" + "".join(f"- req: {rid}\n  status: done\n  p_pass: 0.5\n  evidence: []\n" for rid in ids)
        nschecks.check_claims(text, ids)
        nschecks.check_claims(json.dumps({"claims": [{"req": r, "status": "blocked", "p_pass": 1.0} for r in ids]}), ids)
        for bad in (text.replace(ids[0], ids[1], 1), text.replace("status: done", "status: maybe", 1),
                    text.replace("0.5", "1.5", 1), text + f"- req: {ids[0]}\n  status: done\n  p_pass: 0.5\n"):
            with self.assertRaises(Violation):
                nschecks.check_claims(bad, ids)

    def test_junit_names(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "r.xml"
            report.write_text('<testsuite><testcase name="a"/><testcase name="b"><skipped/></testcase></testsuite>')
            self.assertEqual(nschecks.passed_tests(report, "x"), {"a"})
            for bad in ('<testsuite><testcase name="a"><failure/></testcase></testsuite>', "<"):
                report.write_text(bad)
                with self.assertRaises(Violation):
                    nschecks.passed_tests(report, "x")

    def public_suite(self, selftest_cases):
        published = HERE.parents[1] / "environment/app/tests/public_test.py"
        if not published.is_file():
            self.skipTest("the starting tree is not part of this checkout")
        names = nschecks.re.findall(r"^def (test_\w+)", published.read_text(), nschecks.re.M)

        def run(argv, cwd, env, log, timeout):
            cases = names if argv[0] == "python3" else selftest_cases(names)
            Path(argv[-1]).write_text("<s>" + "".join(f'<testcase name="{n}"/>' for n in cases) + "</s>")
            return 0

        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as private:
            (Path(directory) / "candidate-reports").mkdir()
            (Path(private) / "public_test.py").write_bytes(published.read_bytes())
            ctx = SimpleNamespace(work=Path(directory), src=Path(directory), env={},
                                  cluster=SimpleNamespace(inventory_path="inventory.json"))
            with mock.patch.object(nschecks, "HERE", Path(private)), mock.patch.object(nschecks, "run", run):
                return nschecks.public_suite(ctx)

    def test_public_cases_must_stay_in_the_selftest(self):
        self.assertGreater(self.public_suite(lambda names: [*names, "own"]), 9)
        with self.assertRaisesRegex(Violation, "does not run"):
            self.public_suite(lambda names: names[1:])

    def deployment(self, start_codes, ready):
        ids = [f"p{k}" for k in range(20)]
        starts = iter(start_codes)

        def run(argv, cwd, env, log, timeout):
            state = Path(argv[-1])
            if argv[0] == "./stop.sh":
                return 0
            self.assertEqual(argv[0:2], ["./deploy.sh", "--local"])
            state.mkdir(parents=True)
            rows = [{"id": pid, "host": "127.0.0.1", "http_port": 1} for pid in ids]
            (state / "inventory.json").write_text(json.dumps({"processes": rows}))
            return next(starts)

        answers = iter(ready)
        state = {}

        def is_ready(cluster, pid):
            if pid == ids[0]:
                state["now"] = next(answers)
            return state["now"]

        with tempfile.TemporaryDirectory() as directory:
            cluster = harness.Cluster.observer([])
            cluster.inventory = {"processes": [{"id": pid} for pid in ids]}
            ctx = SimpleNamespace(work=Path(directory), src=Path(directory), env={}, cluster=cluster)
            with mock.patch.object(nschecks, "run", run), mock.patch.object(harness.Cluster, "ready", is_ready):
                nschecks.local_deployment(ctx)

    def test_local_deployment(self):
        self.deployment([0], [True, False])
        self.deployment([1, 0], [True, False])
        for codes, ready in (([1, 1], []), ([0], [False, False]), ([0], [True, True])):
            with self.assertRaises(Violation):
                self.deployment(codes, ready)

    def test_sigterm_ends_every_process(self):
        cluster = mock.Mock()
        cluster.all_alive.return_value = []
        cluster.stop_all.return_value = ["gc-1"]
        with mock.patch.object(nschecks, "walk_tree", return_value={}), self.assertRaisesRegex(Violation, "SIGTERM"):
            nschecks.restart_persistence(SimpleNamespace(cluster=cluster))
        cluster.stop_all.return_value = []
        cluster.ids.return_value = []
        with mock.patch.object(nschecks, "walk_tree", return_value={}):
            self.assertEqual(nschecks.restart_persistence(SimpleNamespace(cluster=cluster))["entries"], 0)

    def test_requirements_and_checks_agree(self):
        checks = {row["id"]: set(row["requirements"]) for row in json.loads((HERE / "checks.json").read_text())}
        for row in json.loads((HERE / "requirements.json").read_text()):
            self.assertEqual({cid for cid, ids in checks.items() if row["id"] in ids}, set(row["checks"]), row["id"])
        self.assertEqual(set(IDS), set(checks))
        local = {cid for ids in predicates.SCENARIOS.values() for cid in ids}
        self.assertEqual(local | set(evidence.PREDICATES) | {"S8-BLD-001"}, set(checks))


if __name__ == "__main__":
    unittest.main()
