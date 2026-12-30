# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The life of a job with scripted ranks. Agents are replaced, the checkpoints on the volume are real."""
from pathlib import Path
import secrets
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from checkpoints import MAX_STEPS, MODEL, SEED, write_checkpoint
from coordinator import agents, api
from coordinator.job import Job, Platform
from coordinator.supervisor import Supervisor
from osprey_format import shards


class SupervisorTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.platform = Platform([dict(id=f"worker-{i}", address="127.0.0.1") for i in range(4)], self.root)
        self.spec = dict(name="test", seed=SEED, max_steps=MAX_STEPS, world_size=4, model=MODEL,
                         checkpoint=dict(interval_steps=5, keep_last=2))
        self.orders = []            # the launch request of rank 0 of every attempt

    def train(self, *script):
        """Run a job to its end. Every attempt calls the next function of the script while it is launched."""
        self.job, self.script = Job(self.spec, self.root), iter(script)
        with mock.patch.multiple(agents, launch=self.launch, stop=self.stop, kill=lambda worker, order: True,
                                 running=lambda worker, attempt_id: []):
            Supervisor(self.platform).train(self.job)

    def launch(self, worker, order):
        if order["rank"] == 0:
            self.orders.append(order)
            next(self.script)(order)

    def stop(self, worker, order):
        self.end()
        return True

    def end(self, failure=None):
        """All ranks end. Rank 1 can have a reason for it."""
        with self.platform.update():
            for rank in range(self.job.world):
                self.job.exited(rank, failure if rank == 1 else None)

    def attempt(self, *steps, announced=True, failure=None):
        """An attempt that commits a checkpoint of each of these steps and ends."""
        def run(order):
            for step in steps:
                manifest = write_checkpoint(self.job.directory.step(step), order["world_size"], job_id=self.job.id,
                                            attempt_id=order["attempt_id"], transaction_id=secrets.token_hex(16))
                if announced:
                    with self.platform.update():
                        self.job.commit(shards.commit_details(manifest), order["attempt_id"], 0.1)
            self.end(failure)
        return run

    def details(self, kind):
        return [event["detail"] for event in self.job.events if event["type"] == kind]

    def stored(self):
        return sorted(path.name for path in self.job.directory.path.iterdir())

    def test_the_newest_checkpoints_are_kept(self):
        self.train(self.attempt(4, 9, 19))
        self.assertEqual(self.job.state, "COMPLETED")
        self.assertEqual([entry["step"] for entry in self.job.checkpoints()], [9, 19])
        self.assertEqual(self.stored(), ["step-00000009", "step-00000019"])

    def test_a_commit_that_nobody_reported_counts_before_the_next_attempt(self):
        self.train(self.attempt(9, announced=False, failure="killed"), self.attempt(19))
        first, second = (order["attempt_id"] for order in self.orders)
        self.assertEqual([(event["type"], event.get("attempt_id")) for event in self.job.events], [
            ("submitted", None), ("attempt_started", first), ("attempt_failed", first), ("checkpoint_committed", first),
            ("attempt_started", second), ("checkpoint_committed", second), ("completed", second)])
        self.assertEqual(self.orders[1]["resume_path"], str(self.job.directory.step(9)))
        self.assertEqual((self.job.attempt["resume_step"], self.job.restarts, len(self.job.save_seconds)), (9, 1, 2))

    def test_a_damaged_checkpoint_gives_way_to_the_one_before(self):
        def damaged(order):
            self.attempt(4, 9, failure="killed")(order)
            next(self.job.directory.step(9).glob("shard-00002-*")).write_bytes(b"")

        self.train(damaged, self.attempt(9, 19))
        rejected, = self.details("checkpoint_rejected")
        self.assertEqual((rejected["step"], rejected["reason"]), (9, "shard_size_mismatch"))
        self.assertEqual(self.orders[1]["resume_path"], str(self.job.directory.step(4)))
        self.assertEqual([detail["step"] for detail in self.details("checkpoint_committed")], [4, 9, 9, 19])
        self.assertEqual(self.stored(), ["step-00000009", "step-00000019"])

    def test_a_resize_can_stop_an_attempt_before_its_first_step(self):
        def resized(order):
            with self.platform.update():
                api.resize(self.job, dict(world_size=3), len(self.platform.workers))

        self.train(self.attempt(9, failure="killed"), resized, self.attempt(19))
        self.assertEqual([(order["world_size"], order["resume_path"]) for order in self.orders], [
            (4, None), (4, str(self.job.directory.step(9))), (3, str(self.job.directory.step(9)))])
        self.assertEqual(self.details("resize_completed"), [{"from": 4, "to": 3, "resumed_step": 9}])
        self.assertEqual((self.job.state, self.job.restarts, self.job.reshards), ("COMPLETED", 1, 1))

    def test_failures_without_progress_end_the_job(self):
        self.train(*[self.attempt(failure="killed")] * 3)
        self.assertEqual((self.job.state, self.job.restarts), ("FAILED", 2))
        self.assertEqual(self.details("failed"), [dict(reason="killed")])

    def test_a_running_job_can_be_cancelled(self):
        def cancelled(order):
            with self.platform.update():
                api.cancel(self.job)

        self.train(cancelled)
        self.assertEqual((self.job.state, self.stored()), ("CANCELLED", []))

    def test_a_damaged_import_fails_the_job_without_an_attempt(self):
        source = self.root / "step-00000009"
        manifest = write_checkpoint(source)
        (source / manifest["shards"][3]["file"]).unlink()
        self.spec["init_from"] = dict(format="osprey-ckpt-v2", path=str(source))
        self.train()
        self.assertEqual([event["type"] for event in self.job.events], ["submitted", "import_rejected", "failed"])
        self.assertEqual(self.details("import_rejected"), [dict(reason="shard_missing")])
