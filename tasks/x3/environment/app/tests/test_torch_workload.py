# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Determinism of the immutable numerics (skipped without torch and safetensors).

These tests set the determinism environment themselves; the graded runtime is the
evaluator's frozen image, so they show the properties, not bitwise equality with it.
"""
import os
import tempfile
import unittest
from pathlib import Path
import subprocess
import sys

from common import TOOLS, have_torch

for _key, _value in {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "PYTHONHASHSEED": "0"}.items():
    os.environ.setdefault(_key, _value)


@unittest.skipUnless(have_torch(), "torch/safetensors not installed")
class TorchWorkloadTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import torch
        torch.set_num_threads(1)
        torch.use_deterministic_algorithms(True)
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name) / "ds"
        subprocess.run([sys.executable, "-B", str(TOOLS / "make_dev_dataset.py"), "--out", str(cls.root), "--count", "64"],
                       check=True, capture_output=True)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        from prompts import PromptSet
        self.prompt_set = PromptSet(self.root)

    def fresh_state(self, seed):
        import pg
        import policy
        from state import TrainerState
        model = policy.load_initial(self.prompt_set)
        optimizer, scheduler = pg.components(model)
        return TrainerState(model, optimizer, scheduler, pg.trainer_rng(seed))

    def group(self, state, position, version, seed=5):
        import records
        import reward
        import sampler
        from state import tensor_digest
        prompt_id = position % self.prompt_set.count
        prompt = self.prompt_set.tokens(prompt_id)
        samples = []
        for index in range(8):
            key = sampler.sample_key(seed, prompt_id, version, index)
            completion = sampler.generate(state.model, prompt, key)
            value = reward.reward(prompt, list(completion.tokens), self.prompt_set.rules(prompt_id))
            samples.append(records.sample_entry(index, key, completion, value["reward_f32_hex"],
                                                records.reward_key("j-test", position, version, index)))
        return records.group_record("j-test", position, prompt_id, version, tensor_digest(state.model.state_dict()), samples)

    def test_sampling_depends_only_on_key(self):
        state = self.fresh_state(5)
        self.assertEqual(self.group(state, 3, 0), self.group(state, 3, 0))
        self.assertNotEqual(self.group(state, 3, 0), self.group(state, 3, 1))

    def test_update_and_restore_are_bitwise(self):
        import pg
        import records
        import state as state_module
        first, second = self.fresh_state(5), self.fresh_state(5)
        batch = [records.parse_group(self.group(first, p, 0)) for p in range(4)]
        pg.update(first, batch, self.prompt_set)
        members = state_module.snapshot_members(first.capture(1, 1))
        restored = self.fresh_state(5)
        restored.restore(state_module.snapshot_from_members(members))
        self.assertEqual(restored.digests(1, 1), first.digests(1, 1))
        pg.update(second, batch, self.prompt_set)
        self.assertEqual(second.digests(1, 1), first.digests(1, 1))
        next_batch = [records.parse_group(self.group(first, p, 1)) for p in range(4, 8)]
        a = pg.update(first, next_batch, self.prompt_set)
        b = pg.update(restored, next_batch, self.prompt_set)
        self.assertEqual(a, b)
        self.assertEqual(first.digests(2, 2), restored.digests(2, 2))


if __name__ == "__main__":
    unittest.main()
