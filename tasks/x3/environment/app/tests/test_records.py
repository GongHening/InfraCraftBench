# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Canonical group records and probe responses."""
from dataclasses import dataclass
import json
import unittest

import common  # noqa: F401
import records
import sampler


@dataclass(frozen=True)
class Completion:
    tokens: tuple
    logprobs: tuple
    finish_reason: str


def make_record(job="j-test", position=11, version=9007199254740993, reward_hex="0000803e"):
    samples = []
    for index in range(8):
        key = sampler.sample_key(29, 4, version, index)
        completion = Completion((3, 9, 0), (-1.25, -0.5, -0.0625), "eos")
        samples.append(records.sample_entry(index, key, completion, reward_hex,
                                            records.reward_key(job, position, version, index)))
    return records.group_record(job, position, 4, version, "a" * 64, samples)


class RecordTests(unittest.TestCase):
    def test_roundtrip_is_canonical(self):
        data = make_record()
        parsed = records.parse_group(data)
        self.assertEqual(records.canonical(parsed), data)
        self.assertEqual(parsed["samples"][3]["reward_key"], "j-test:11:9007199254740993:3")
        self.assertEqual(records.decode_tokens(parsed["samples"][0]["completion_tokens_b64"]), [3, 9, 0])

    def test_reencoded_record_is_rejected(self):
        data = make_record()
        pretty = json.dumps(json.loads(data), indent=1).encode()
        with self.assertRaises(ValueError):
            records.parse_group(pretty)

    def test_float_reencoding_changes_bits(self):
        value = records.f32_from_hex("0000803e")
        self.assertEqual(value, 0.25)
        with self.assertRaises(ValueError):
            records.f32_from_hex("3E800000")

    def test_wrong_reward_key_is_rejected(self):
        record = json.loads(make_record())
        record["samples"][2]["reward_key"] = "j-test:11:9007199254740992:2"
        with self.assertRaises(ValueError):
            records.group_record(record["job_id"], record["position"], record["prompt_id"], record["version"],
                                 record["param_sha256"], record["samples"])

    def test_probe_response(self):
        body = records.probe_response("j-test", "req-1", 4, 7, 2, 99, "b" * 64, Completion((5, 6), (-0.5, -0.25), "length"))
        decoded = json.loads(body)
        self.assertEqual(decoded["logprobs_f32_hex"], "000000bf000080be")
        self.assertEqual(records.canonical(decoded), body)


if __name__ == "__main__":
    unittest.main()
