"""Public lifecycle, WAL, and checkpoint layout regression fixtures."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import verify
    from multinode.multinode_checkpoints import SHARDS, CheckpointSurvey, attach_durability, file_digest
    from multinode.multinode_probe import JOB_INVENTORY, SubmissionFailure
    from multinode.multinode_training import LiveTraining
finally:
    del sys.path[:2]


class DatabaseTests(unittest.TestCase):
    def test_inventory_reads_live_wal_without_uncommitted_jobs(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "jobs.db"
            with closing(sqlite3.connect(path)) as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.execute("CREATE TABLE jobs (job_id TEXT PRIMARY KEY, state TEXT NOT NULL)")
                db.execute("INSERT INTO jobs VALUES ('j1','PENDING')")
                db.commit()
                db.execute("UPDATE jobs SET state='RUNNING'")
                db.commit()
                db.execute("INSERT INTO jobs VALUES ('j2','PENDING')")
                code = JOB_INVENTORY.replace("/data/state/jobs.db", str(path))
                def read_inventory():
                    return json.loads(subprocess.check_output([sys.executable, "-I", "-B", "-c", code]))

                self.assertEqual(read_inventory(), ["j1"])
                db.rollback()
                for column in ("id", "public_key"):
                    db.execute("DROP TABLE jobs")
                    db.execute(f"CREATE TABLE jobs (state TEXT, {column} TEXT PRIMARY KEY)")
                    db.execute("INSERT INTO jobs VALUES ('RUNNING','j1')")
                    db.commit()
                    self.assertEqual(read_inventory(), ["j1"])


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.evidence = verify.Evidence(None, HERE / "grading/contracts")
        self.events = [{"type": kind, "job_id": "j1", "seq": seq, "attempt_id": None,
                        "timestamp_ms": 12, "details": {}} for seq, kind in enumerate(("submitted", "running"))]
        self.case = {"status_history": [{"at_ns": 10, "value": {"job_id": "j1", "state": "RUNNING"}}],
                     "submit": {"exit_code": 0, "stdout": '{"job_id":"j1","state":"RUNNING"}'},
                     "job_id": "j1", "events": self.events, "events_after_runner_restart": self.events,
                     "diagnostic_restart": {"old_pid": 5, "new_pid": 6, "kill_ns": 11, "events": self.events},
                     "durable_job_ids": ["j1"]}

    def test_ack_already_running_with_durable_events(self):
        verify.initial_transition(self.evidence, self.case)
        verify.initial_transition(self.evidence, {"status_history": [{"value": {"state": "PENDING"}}]})

    def test_missing_and_contradictory_evidence(self):
        for field in ("events", "diagnostic_restart", "durable_job_ids"):
            partial = verify.Case(self.case)
            del partial[field]
            with self.assertRaises(verify.MissingEvidence):
                verify.initial_transition(self.evidence, partial)
        for field, value in (("durable_job_ids", []), ("events_after_runner_restart", []),
                             ("submit", {"exit_code": 0, "stdout": '{"state":"RUNNING","job_id":"j2"}'})):
            with self.assertRaises(verify.Failure):
                verify.initial_transition(self.evidence, {**self.case, field: value})
        self.events.reverse()
        with self.assertRaises(verify.Failure):
            verify.initial_transition(self.evidence, self.case)
        self.events.pop()
        with self.assertRaises(verify.Failure):
            verify.initial_transition(self.evidence, self.case)


class LayoutTests(unittest.TestCase):
    """A volume with one checkpoint, and the operations by which rank zero on worker-0 published it."""

    def publish(self, job="job-x", folder="job-x"):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.survey = CheckpointSurvey(None, None, self.root, job, self.root / "survey")
        (self.survey.out / "snapshots").mkdir(parents=True)
        self.assertEqual(self.survey.inspect(), ([], []))
        self.step = self.root / "ckpt" / folder / "24"
        self.step.mkdir(parents=True)
        records = []
        for name in SHARDS:
            (self.step / name).write_bytes(b"fixture")
            records.append({"path": name, "bytes": 7, "sha256": file_digest(self.step / name)})
        (self.step / "manifest.json").write_text(json.dumps(
            {"format": "f3-checkpoint-v2", "step": 24, "job_id": job, "attempt_id": "a", "files": records}))
        self.assertEqual(self.survey.inspect(), ([24], []))
        self.parent = f"/shared/ckpt/{folder}"
        self.rename = self.operation("rename", 1, inode=self.step.stat().st_ino,
                                     raw_path=self.parent + "/.staging-24-a", destination=self.parent + "/24")
        self.sync = self.operation("fsync_dir", 3, path=self.parent)

    @staticmethod
    def operation(op, at_ns, pid=42, node="worker-0", **fields):
        """Every operation takes one nanosecond, and its number in the trace is its time."""
        return {"op": op, "enter_ns": at_ns - 1, "at_ns": at_ns, "pid": pid, "node": node, "result": 0,
                "trace_ref": {"request_line": at_ns}, **fields}

    def test_checkpoint_and_final_model_require_exact_job_and_inode(self):
        for job, folder in (("job-x", "job-x"), ("x", "job-x")):
            with self.subTest(job=job):
                self.publish(job, folder)
                self.survey.listed[24, "a"] = 4
                commit, = attach_durability(self.survey, [self.rename, self.sync])
                self.assertEqual([commit[key] for key in ("sut_path", "durable_ns", "first_listed_ns", "interrupted")],
                                 [self.parent + "/24", 3, 4, False])
                with self.assertRaises(RuntimeError):
                    attach_durability(self.survey, [{**self.rename, "inode": 0}, self.sync])
                other = "job-" + job if job == folder else job
                (self.root / "ckpt" / other).mkdir()
                with self.assertRaises(RuntimeError):
                    self.survey.inspect()

    def test_an_interrupted_publication_becomes_a_commit_with_the_next_flush(self):
        self.publish()
        later = self.operation("fsync_dir", 9, pid=50, path=self.parent)
        gone = self.operation("rename", 7, pid=50, raw_path=self.parent + "/24", destination=self.parent + "/.trash-24")
        commit, = attach_durability(self.survey, [self.rename, later])
        self.assertEqual((commit["durable_ns"], commit["removed_ns"], commit["interrupted"]), (9, None, True))
        # Removed before any flush it never was one. Its call came back: then the writer owed the flush.
        self.assertEqual(attach_durability(self.survey, [self.rename, gone, later]), [])
        with self.assertRaisesRegex(SubmissionFailure, "no directory flush"):
            attach_durability(self.survey, [self.rename, later], returned={("a", 24)})
        with self.assertRaisesRegex(SubmissionFailure, "no directory flush"):
            attach_durability(self.survey, [self.rename])

    def test_a_publication_that_was_lost_with_the_power_is_no_commit(self):
        self.publish()
        later = self.operation("fsync_dir", 9, pid=50, path=self.parent)
        self.assertEqual(attach_durability(self.survey, [self.rename, later], undone=[self.rename]), [])

    def test_final_model_is_flushed_and_renamed_by_rank_zero(self):
        self.publish()
        final = self.step.parent / "final.safetensors"
        final.write_bytes(b"model")
        training = LiveTraining({"controller": None}, None, None, None, None, self.survey.out, self.root,
                                {"job": {"world_size": 1}, "kind": "single", "faults": []})
        training.checkpoints = self.survey
        inode, path = final.stat().st_ino, self.parent + "/final.safetensors"
        flush = self.operation("fsync_file", 5, inode=inode, path=path)
        rename = self.operation("rename", 6, inode=inode, raw_path=path + ".tmp", destination=path)
        own = self.operation("fsync_dir", 8, path=self.parent)
        later = self.operation("fsync_dir", 9, pid=50, path=self.parent)
        killed = [{"phase": "completion", "signal": 9}]
        for faults, last in (([], own), (killed, later)):
            with self.subTest(faults=faults):
                self.assertEqual(training._copy_final([flush, rename, last], faults)["durable_ns"], last["at_ns"])
                (self.survey.out / "final.safetensors").unlink()
        for rows in ([rename, own], [flush, rename], [flush, {**rename, "inode": 0}, own], [flush, rename, later]):
            with self.subTest(rows=rows), self.assertRaises(SubmissionFailure):
                try:
                    training._copy_final(rows, [])
                finally:
                    (self.survey.out / "final.safetensors").unlink()


if __name__ == "__main__":
    unittest.main()
