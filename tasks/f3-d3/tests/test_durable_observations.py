"""Public lifecycle, WAL, and checkpoint layout regression fixtures."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from jsonschema import Draft202012Validator
import yaml

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import verify
    from multinode.multinode_checkpoints import SHARDS, CheckpointSurvey, attach_durability, file_digest
    from multinode.multinode_legacy import database_operation
    from multinode.multinode_probe import JOB_INVENTORY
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

    def test_only_successful_database_operations_trigger_metadata(self):
        for name in ("jobs.db", "jobs.db-wal"):
            path = "/data/state/" + name
            self.assertEqual(database_operation(f'123.000000 pwrite64(8<{path}>, ""..., 512, 0) = 512'), path)
            self.assertEqual(database_operation(f"fdatasync(8<{path}>) = 0"), path)
        for line in ("fsync(8</data/state/jobs.db-shm>) = 0", "fsync(8</tmp/jobs.db>) = 0",
                     "pwrite64(8</data/state/jobs.db-wal>, ..., 512, 0) = -1",
                     "pwrite64(8</data/state/jobs.db>, ..., 0, 0) = 0"):
            self.assertIsNone(database_operation(line))


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        schema = yaml.safe_load((HERE / "grading/contracts/task/interfaces/jobs.yaml").read_text())
        self.validator = Draft202012Validator(schema["components"]["schemas"]["Event"])
        self.events = [{"type": kind, "job_id": "j1", "seq": seq, "attempt_id": None,
                        "timestamp_ms": 12, "details": {}} for seq, kind in enumerate(("submitted", "running"))]
        self.case = {"status_history": [{"at_ns": 10, "value": {"job_id": "j1", "state": "RUNNING"}}],
                     "submit": {"exit_code": 0, "stdout": '{"job_id":"j1","state":"RUNNING"}'},
                     "job_id": "j1", "events": self.events, "events_after_runner_restart": self.events,
                     "diagnostic_restart": {"old_pid": 5, "new_pid": 6, "kill_ns": 11, "events": self.events},
                     "durable_job_ids": ["j1"]}

    def test_ack_already_running_with_durable_events(self):
        original = json.dumps(self.case)
        verify.initial_transition(self.case, self.validator)
        self.assertEqual(json.dumps(self.case), original)
        verify.initial_transition({"status_history": [{"value": {"state": "PENDING"}}]}, self.validator)

    def test_missing_and_contradictory_evidence(self):
        for field in ("events", "diagnostic_restart", "durable_job_ids"):
            partial = self.case.copy()
            del partial[field]
            with self.assertRaises(verify.MissingEvidence):
                verify.initial_transition(partial, self.validator)
        for field, value in (("durable_job_ids", []), ("events_after_runner_restart", []),
                             ("submit", {"exit_code": 0, "stdout": '{"state":"RUNNING","job_id":"j2"}'})):
            with self.assertRaises(verify.Failure):
                verify.initial_transition({**self.case, field: value}, self.validator)
        self.events.reverse()
        with self.assertRaises(verify.Failure):
            verify.initial_transition(self.case, self.validator)
        self.events.pop()
        with self.assertRaises(verify.Failure):
            verify.initial_transition(self.case, self.validator)


class LayoutTests(unittest.TestCase):
    def test_checkpoint_and_final_model_require_exact_job_and_inode(self):
        for job, folder in (("job-x", "job-x"), ("x", "job-x")):
            with self.subTest(job=job), tempfile.TemporaryDirectory() as work:
                root = Path(work)
                survey = CheckpointSurvey(None, None, root, job, root / "survey")
                (survey.out / "snapshots").mkdir(parents=True)
                self.assertEqual(survey.inspect(), ([], []))
                step = root / "ckpt" / folder / "24"
                step.mkdir(parents=True)
                records = []
                for name in SHARDS:
                    (step / name).write_bytes(b"fixture")
                    records.append({"path": name, "bytes": 7, "sha256": file_digest(step / name)})
                manifest = {"format": "f3-checkpoint-v2", "step": 24, "job_id": job, "attempt_id": "a",
                            "files": records}
                (step / "manifest.json").write_text(json.dumps(manifest))
                self.assertEqual(survey.inspect(), ([24], []))
                survey.listed[24, "a"] = 4
                parent = f"/shared/ckpt/{folder}"
                common = {"node": "worker-0", "pid": 42, "trace_ref": "fixture", "result": 0}
                rename = dict(common, op="rename", at_ns=1, inode=step.stat().st_ino, destination=parent + "/24")
                sync = dict(common, op="fsync_dir", path=parent, enter_ns=2, at_ns=3)
                self.assertEqual(attach_durability(survey, [rename, sync])[0]["sut_path"], parent + "/24")
                with self.assertRaises(RuntimeError):
                    attach_durability(survey, [{**rename, "inode": 0}, sync])
                final = step.parent / "final.safetensors"
                final.write_bytes(b"model")
                training = LiveTraining({"controller": None}, None, None, None, None, survey.out,
                                        root, {"job": {"world_size": 1}, "kind": "single"})
                training.checkpoints = survey
                publish = dict(rename, inode=final.stat().st_ino, destination=parent + "/final.safetensors")
                flush = dict(common, op="fsync_file", at_ns=0, inode=publish["inode"], path=publish["destination"])
                self.assertEqual(training._copy_final([flush, publish, sync])["durable_ns"], 3)
                other = "job-" + job if job == folder else job
                (root / "ckpt" / other).mkdir()
                with self.assertRaises(RuntimeError):
                    survey.inspect()


if __name__ == "__main__":
    unittest.main()
