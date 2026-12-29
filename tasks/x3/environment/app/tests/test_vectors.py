# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reference vectors for the reward, the sample key and the prompt stream."""
import json
import unittest

from common import VECTORS
import prompts
import reward
import sampler


class VectorTests(unittest.TestCase):
    def test_reward_vectors(self):
        data = json.loads((VECTORS / "reward-vectors.json").read_text())
        self.assertGreaterEqual(len(data["cases"]), 32)
        for case in data["cases"]:
            result = reward.reward(case["prompt_tokens"], case["completion_tokens"], case["rules"])
            self.assertEqual(result["reward_f32_hex"], case["reward_f32_hex"])
            self.assertEqual(result["reward"], case["reward"])
            self.assertEqual(result["rule_hits"], case["rule_hits"])

    def test_display_is_not_the_value(self):
        result = reward.reward([5] * 8, [7, 0], [{"kind": "ends_with_eos", "points": 13}])
        self.assertEqual(result["reward"], "0.203")
        self.assertEqual(result["reward_f32_hex"], "0000503e")  # 13/64 = 0.203125

    def test_sample_keys(self):
        data = json.loads((VECTORS / "sampler-vectors.json").read_text())
        for row in data["keys"]:
            key = sampler.sample_key(row["seed"], row["prompt_id"], row["version"], row["sample_index"])
            self.assertEqual(key, row["sample_key"])
            self.assertEqual([sampler.uniform(key, s).hex() for s in (0, 1, 31)], row["uniform"])
        for row in data["choices"]:
            self.assertEqual(sampler.choose(row["probabilities"], float.fromhex(row["u"])), row["index"])

    def test_sample_key_rejects_out_of_range(self):
        with self.assertRaises(ValueError):
            sampler.sample_key(-1, 0, 0, 0)
        with self.assertRaises(ValueError):
            sampler.sample_key(0, 0, 1 << 63, 0)

    def test_prompt_stream(self):
        data = json.loads((VECTORS / "stream-vectors.json").read_text())
        for row in data["streams"]:
            stream = prompts.PromptStream(row["seed"], row["count"])
            self.assertEqual([stream.prompt_at(p) for p in row["positions"]], row["prompt_ids"])
            first_epoch = [stream.prompt_at(p) for p in range(row["count"])] if row["count"] <= 1024 else None
            if first_epoch is not None:
                self.assertEqual(sorted(first_epoch), list(range(row["count"])))

    def test_work(self):
        self.assertEqual(sampler.work(10, 4), 46)
        self.assertEqual(sampler.work(8, 1), 8)


if __name__ == "__main__":
    unittest.main()
