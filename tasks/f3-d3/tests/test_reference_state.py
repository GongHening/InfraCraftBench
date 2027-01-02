"""Controller quarantine and loss detection in the reference, without training processes."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "solution/app/codebase"))
try:
    from trainplat import agent, ckpt, gang, registry
    from trainplat.store import Store
finally:
    sys.path.pop(0)


class ListingTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        environment = patch.dict(os.environ, IDD_DATA_DIR=str(root), IDD_CKPT_ROOT=str(root / "ckpt"))
        environment.start()
        self.addCleanup(environment.stop)
        Store.create()
        self.store = Store()
        self.addCleanup(self.store.db.close)
        spec = {"name": "test", "world_size": 1, "checkpoint": {"keep_last": 1}}
        self.store.submit("j", spec)
        self.attempt = self.store.begin_attempt("j")["attempt_id"]
        self.registry = registry.Registry(self.store, "j", self.attempt, spec)
        self.registry.source()
        self.publish(9)

    def publish(self, step):
        shards = {name: name.encode() for name in ckpt.SHARDS}
        digest = ckpt.publish("j", self.attempt, step, 1, shards, lambda *_: None)
        self.registry.commit(step, digest)

    def reports(self):
        return [row["details"]["step"] for row in self.store.events("j", -1, 100)["items"]
                if row["type"] == "checkpoint_corrupt"]

    def query(self):
        store = Store()
        try:
            return registry.listing(store, store.job("j"))
        finally:
            store.db.close()

    def test_bad_bytes_are_quarantined_once_during_training(self):
        self.assertEqual(self.query()[0]["step"], 9)
        (ckpt.directory("j", 9) / "optim.safetensors").write_bytes(b"damaged")
        with ThreadPoolExecutor(4) as pool:
            self.assertEqual([f.result() for f in [pool.submit(self.query) for _ in range(4)]], [[]] * 4)
        self.assertEqual(self.reports(), [9])
        self.assertFalse(ckpt.directory("j", 9).exists())
        self.publish(19)
        self.assertEqual(self.reports(), [9])
        self.assertEqual(self.query()[0]["step"], 19)
        quarantine, = ckpt.job_dir("j").glob("quarantine-9-*")
        self.assertEqual((quarantine / "optim.safetensors").read_bytes(), b"damaged")

    def test_missing_file_in_terminal_job_and_interrupted_quarantine(self):
        self.store.conclude("j", self.attempt, "CANCELLED")
        (ckpt.directory("j", 9) / "manifest.json").unlink()
        with patch.object(ckpt, "quarantine", side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):
                self.query()
        self.assertEqual(self.reports(), [9])
        self.assertEqual(self.query(), [])
        self.assertFalse(ckpt.directory("j", 9).exists())
        self.assertEqual(self.reports(), [9])

    def test_intact_touch_and_normal_retention(self):
        shard = ckpt.directory("j", 9) / "optim.safetensors"
        shard.write_bytes(shard.read_bytes())
        self.assertEqual(self.query()[0]["step"], 9)
        self.publish(19)
        self.assertEqual(self.reports(), [])
        self.assertEqual(self.query()[0]["step"], 19)


class RankTests(unittest.TestCase):
    def silent_for(self, seconds, *, beat=False, progressing=False):
        empty = ([], [], [])
        observed = ([1], [], [])
        polls = [empty] * int(seconds / agent.BEAT_WAIT_SECONDS)
        if beat:
            polls.insert(0, observed)
        with patch.object(agent.threading, "Thread"), patch.object(agent.select, "select", side_effect=polls+[observed]), \
                patch.object(agent.os, "read", side_effect=[b".", b""] if beat else [b""]), patch.object(agent.os, "close"):
            rank = agent.Rank(1, Mock(pid=0), 1)
            with patch.object(agent.processes, "cpu_ticks", side_effect=range(200) if progressing else None,
                              return_value=1):
                rank.listen(1)
        member = gang.Member(0, {}, {})
        member.update(dict(state="running", status=None, complete=False, silent=rank.silent, output=[]), seconds)
        return member

    def test_stall_before_or_after_initialization_is_a_loss_but_no_slot_is_not(self):
        self.assertFalse(self.silent_for(20, progressing=True).lost())
        for beat in (True, False):
            with self.subTest(beat=beat):
                self.assertFalse(self.silent_for(9, beat=beat).lost())
                self.assertTrue(self.silent_for(12, beat=beat).lost())
        member = gang.Member(0, {}, {})
        member.update(dict(state="absent", status=None, complete=False, silent=None, output=[]), 45)
        self.assertFalse(member.lost())
