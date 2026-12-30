# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import importlib.util
import tempfile
import time
import unittest
from pathlib import Path

from helpers import tiny_dataset

spec = importlib.util.spec_from_file_location("wren_coord", Path(__file__).resolve().parents[2] / "coord/serve.py")
coord = importlib.util.module_from_spec(spec)
spec.loader.exec_module(coord)


class RegistryTest(unittest.TestCase):
    """Two workers for two shards, so each of them owns one while both are up."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dataset = tiny_dataset(Path(tmp.name) / "data", {"a": [b"x" * 128], "b": [b"y" * 128]})
        self.state_dir = Path(tmp.name) / "state"
        self.service = self.start()
        for worker in ("w0", "w1"):
            self.assertEqual(self.beat(worker)[0], 200)
        self.assertEqual(self.owners(), ["w0", "w1"])

    def start(self):
        service = coord.Coordinator(self.dataset, self.state_dir, ("w0", "w1", "w2"))
        service.views.clear()  # Do not wait for the first reports.
        return service

    def beat(self, worker, capacity=1.0, **changes):
        message = {**self.service.identity, "id": worker, "addr": f"http://{worker}:7410", "capacity": capacity}
        return self.service.heartbeat({**message, **changes})

    def report(self, instance, late, fallback=0):
        return self.service.report({"instance": instance, "late": {"w0": False, "w1": late}, "wait": 0, "batches": 0,
                                    "fallback": {"a": fallback, "b": 0}})

    def states(self):
        return [row["state"] for row in self.service.workers()["workers"]]

    def owners(self):
        return self.service.state["owners"]

    def moved(self, reason):
        return self.service.state["reassigned"][reason]

    def test_a_throttled_worker_loses_its_shard_until_it_recovers(self):
        self.beat("w1", capacity=.05)
        self.assertEqual((self.states(), self.owners(), self.moved("worker_slow")), (["up", "slow"], ["w0", "w0"], 1))
        self.beat("w1")
        self.assertEqual((self.states(), self.owners(), self.moved("worker_slow")), (["up", "up"], ["w0", "w1"], 1))

    def test_late_answers_count_only_when_every_trainer_sees_them(self):
        self.report("r0", False)
        self.report("r1", True)
        self.assertEqual(self.states(), ["up", "up"])
        self.report("r0", None)
        self.assertEqual(self.states(), ["up", "up"])
        answer = self.report("r0", True)
        self.assertEqual(answer, {"owners": ["w0", "w0"], "workers": {"w0": "up", "w1": "slow"}})
        self.beat("w1")  # Its own view is that of a healthy worker.
        self.report("r1", None)
        self.assertEqual((self.states(), self.moved("worker_slow")), (["up", "slow"], 1))
        self.report("r1", False)
        self.assertEqual((self.states(), self.owners()), (["up", "up"], ["w0", "w1"]))

    def test_without_trainers_no_worker_stays_late(self):
        self.report("r0", True)
        self.assertEqual(self.states(), ["up", "slow"])
        self.service.views["r0"] = time.monotonic() - coord.VIEW_S - 1, {"w1": True}
        self.beat("w1")
        self.assertEqual(self.states(), ["up", "up"])

    def test_a_silent_worker_is_lost(self):
        self.service.beats["w1"] -= coord.LOST_S + 1
        self.service.checked = time.monotonic()
        self.service.expire()
        self.assertEqual((self.states(), self.owners(), self.moved("worker_lost")), (["up", "lost"], ["w0", "w0"], 1))
        self.report("r0", False)  # A report is no heartbeat.
        self.assertEqual(self.states(), ["up", "lost"])
        self.beat("w1")
        self.assertEqual((self.states(), self.owners()), (["up", "up"], ["w0", "w1"]))

    def test_a_stalled_coordinator_blames_no_worker(self):
        for worker in self.service.beats:
            self.service.beats[worker] -= 60
        self.service.checked -= 60
        self.service.expire()
        self.assertEqual(self.states(), ["up", "up"])

    def test_a_worker_with_another_tokenizer_is_rejected(self):
        self.assertEqual(self.beat("w1", vocab_sha256="0" * 64)[0], 409)
        self.assertEqual((self.states(), self.owners()), (["up", "rejected"], ["w0", "w0"]))
        self.report("r0", False)
        self.assertEqual(self.states(), ["up", "rejected"])

    def test_a_restart_keeps_states_and_counts(self):
        self.report("r0", True, fallback=3)
        self.report("r0", True, fallback=3)
        self.report("r0", True, fallback=2)  # an older report that was held up
        self.service = self.start()
        self.assertEqual((self.states(), self.owners()), (["up", "slow"], ["w0", "w0"]))
        self.report("r0", True, fallback=5)
        text = self.service.metrics().decode()
        for line in ('wren_fallback_samples_total{source="a"} 5', "wren_coordinator_restarts_total 1",
                     'wren_shard_reassignments_total{reason="worker_slow"} 1', 'wren_worker_up{worker="w1"} 1',
                     'wren_worker_up{worker="w2"} 0', "wren_plan_ready 0"):
            self.assertIn(line + "\n", text)
        kinds = [event["kind"] for event in self.service.events(0)["events"]]
        self.assertEqual(kinds.count("fallback_engaged"), 1)
        self.assertEqual(kinds.count("coordinator_recovered"), 1)


if __name__ == "__main__":
    unittest.main()
