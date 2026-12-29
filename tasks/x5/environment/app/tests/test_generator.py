# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The synthetic workload generator is deterministic and stays within the published plan."""
import hashlib
import importlib.util
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("twl_generate", ROOT / "task" / "workload" / "generate.py")
generate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(generate)


class GeneratorTest(unittest.TestCase):
    def test_deterministic(self):
        self.assertEqual(generate.generate("chat", 7, 20, "dev"), generate.generate("chat", 7, 20, "dev"))
        self.assertNotEqual(generate.chat_request(7, 0), generate.chat_request(8, 0))

    def test_stream_known_prefix(self):
        stream = generate.Stream(1, "x")
        expected = hashlib.sha256(b"twl-wl-v1\0" + (1).to_bytes(8, "big") + b"x\0" + (0).to_bytes(8, "big")).digest()
        self.assertEqual(stream.take(32), expected)

    def test_chat_shape(self):
        plan = json.loads((ROOT / "task" / "workload" / "plan.json").read_text())
        low, high = plan["inference"]["max_tokens"]
        for index in range(200):
            request = generate.chat_request(3, index)
            body = request["body"]
            self.assertIn(request["tenant"], ("alpha", "gamma"))
            self.assertTrue(low <= body["max_tokens"] <= high)
            self.assertTrue(0 <= body["seed"] < 2 ** 62)
            self.assertLessEqual(len(request["request_id"]), 48)

    def test_probe_payload_size_and_digest(self):
        for seq in range(50):
            payload = generate.probe_payload(11, "routed", seq)
            self.assertTrue(1024 <= len(payload) <= 64 * 1024)
            self.assertTrue(payload.startswith(b"twl-probe routed %d\n" % seq))

    def test_chain_keys_ordered(self):
        links = generate.chain("dev", 5, 3)
        self.assertEqual([link["key"] for link in links], sorted(link["key"] for link in links))
        self.assertEqual(len(links), 5)


if __name__ == "__main__":
    unittest.main()
