"""Regression tests for observer-owned snapshots and file publication evidence."""
import os
from pathlib import Path
import shutil
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_admission import evidence, verify

with patch.dict(os.environ, CB_SINGLE_HOST_RUN="test", CB_F3D2_SCRATCH="/unused", CB_F3D2_ENGINE_ENDPOINT="unused"):
    import container_observer as observer


class SnapshotAccess(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.capture = Path(tmp.name)
        self.case = self.capture / "cases" / "job"
        self.source = self.capture / "source"
        self.source.mkdir(mode=0o700)
        for name in (*observer.native.SHARDS, "manifest.json"):
            file = self.source / name
            file.write_bytes(name.encode())
            file.chmod(0o600)
        self.snapshot = self.case / "snapshots" / "24-101"
        self.mutated = self.case / "mutated" / "24"
        for path in (self.snapshot, self.mutated):
            shutil.copytree(self.source, path)
        self.run = SimpleNamespace(capture=self.capture, assets=SimpleNamespace(workload=self.capture))
        node = SimpleNamespace(capture=self.case, run=self.run,
                               sandbox=SimpleNamespace(capture=self.case, local_pids={}),
                               audit=SimpleNamespace(drain=lambda: None))
        self.probe = observer.ContainerCase(node, {}, {})
        env = patch.dict(os.environ, CB_F3D2_EVALUATOR_GID=str(os.getgid()), CB_F3D2_EVALUATOR="test")
        env.start()
        self.addCleanup(env.stop)

    def check_access(self, directory):
        self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o750)
        for file in directory.iterdir():
            self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o640)
            self.assertEqual(file.stat().st_gid, os.getgid())
            self.assertEqual(file.read_bytes(), file.name.encode())
            self.assertEqual(stat.S_IMODE((self.source / file.name).stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.source.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(self.capture.stat().st_mode), 0o700)

    def test_collection_shares_copies_before_deduplication(self):
        def retain(path):
            self.check_access(path.parent)
        self.run.retain_blob = retain
        capture = {"commits": [{"snapshot": str(self.snapshot.relative_to(self.capture))}],
                   "mutations": [{"after_snapshot": str(self.mutated.relative_to(self.capture))}],
                   "attempts": [], "recoveries": []}
        with patch.object(observer.native.Case, "collect", return_value=capture):
            self.assertIs(self.probe.collect({}, 10), capture)
        for path in (self.snapshot, self.mutated):
            self.check_access(path)

    def test_collection_names_the_kill_behind_every_recovery(self):
        self.run.retain_blob = lambda path: None
        self.probe.faults = [dict(phase="published", observed_trigger_step=39, signal=9),
                             dict(phase="completion", observed_trigger_step=60, signal=None),
                             dict(phase="step_compute", observed_trigger_step=60, signal=9)]
        self.probe.fault_targets = [dict(at_ns=10), dict(at_ns=30)]        # none for the kill that found no worker
        self.probe.listed = {39: [12, 14], 49: [16]}
        capture = dict(commits=[], attempts=[dict(start_ns=at) for at in (5, 20, 40)], recoveries=[{}, {}])
        with patch.object(observer.native.Case, "collect", return_value=capture):
            self.probe.collect({}, 61)
        self.assertEqual([row["fault"] for row in capture["recoveries"]], [0, 2])
        self.assertEqual(self.probe.faults[0]["listed_ns"], [12, 14])

    def test_retry_digest_needs_access_before_collection_finishes(self):
        def digest(*args, **kwargs):
            self.check_access(self.snapshot)
            return SimpleNamespace(returncode=0, stdout="a" * 64)
        with patch.object(observer.subprocess, "run", side_effect=digest):
            self.assertEqual(self.probe.model_digest(self.snapshot), "a" * 64)

    def test_never_change_a_symlink_target(self):
        link = self.snapshot / "model.safetensors"
        link.unlink()
        link.symlink_to(self.source / link.name)
        with self.assertRaises(OSError):
            observer.share_snapshot(self.snapshot)
        self.assertEqual(stat.S_IMODE(link.stat().st_mode), 0o600)


class PublicationEvidence(unittest.TestCase):
    def test_staged_file_in_step_directory(self):
        temporary, final = "/ckpt/job/24/temp", "/ckpt/job/24/manifest.json"
        def observe(inode=23, error=0, intervening=None):
            records = [
                dict(seq=1, op="create", errno=0, path=temporary, h=5, ino=23),
                dict(seq=2, op="fsync", errno=0, path=temporary, h=5, t_ns=10),
                dict(seq=3, op="release", errno=0, path=temporary, h=5),
            ]
            if intervening:
                records.append(dict(seq=4, op=intervening, errno=0, path=temporary, t_ns=11))
            records.append(dict(seq=5, op="rename", errno=error, path=temporary, to=final, ino=inode))
            node = SimpleNamespace(oplog=SimpleNamespace(records=SimpleNamespace(items=records)))
            return observer.ContainerCase(node, {}, {}).fs_events()[0]
        row = observe()
        self.assertEqual(row["path"], "/data" + final)
        self.assertEqual((row["raw_path"], row["raw_seq"], row["at_ns"]), ("/data" + temporary, 2, 10))
        for row in (observe(42), observe(error=5), observe(intervening="unlink"), observe(intervening="write")):
            self.assertEqual(row["path"], "/data" + temporary)

    def test_missing_digest_cannot_prove_equality_or_mismatch(self):
        e, case = evidence("enospc_retry")
        del e.expected[case["id"]]["faults"][1:]
        step = e.expected[case["id"]]["faults"][0]["trigger_step"]
        details = dict(step=step, code="NO_SPACE", policy="retry")
        error = dict(op="write_error", errno="ENOSPC", logical_path=f"/{step}/model.safetensors", at_ns=1,
                     snapshot_digest="a" * 64)
        retry = dict(at_ns=60_000_000_001, step=step, snapshot_digest=None)
        case.update(events=[dict(type="checkpoint_failed", details=details)], fs_events=[error],
                    checkpoint_retries=[retry], commits=[dict(step=step, durable_ns=61_000_000_000)],
                    preserved_commits=[dict(before_sha256="b", after_sha256="b")],
                    space_released_ns=[dict(step=step, at_ns=5_000_000_000)],
                    status_history=[dict(value=dict(state="SUCCEEDED"))])
        e.audit = lambda case: []
        e.audit_timed = lambda case: True
        with self.assertRaisesRegex(verify.MissingEvidence, "missing checkpoint retry digest"):
            verify.check_enospc_retry(e)
        retry["snapshot_digest"] = "b" * 64
        with self.assertRaisesRegex(verify.Failure, "different training state"):
            verify.check_enospc_retry(e)
        retry["snapshot_digest"] = error["snapshot_digest"]
        verify.check_enospc_retry(e)
