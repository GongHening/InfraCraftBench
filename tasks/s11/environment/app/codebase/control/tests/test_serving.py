# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Unit tests of the 2.2 serving-config store (colocated only)."""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fennel_control.serving import ConfigError, ServingConfigStore  # noqa: E402


class ServingConfigTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ServingConfigStore(Path(self.tmp.name) / "serving.json", ["n1", "n2", "n3", "n4"])

    def tearDown(self):
        self.tmp.cleanup()

    def test_initial_document(self):
        doc = self.store.public_view(["n2", "n1"])
        self.assertEqual(doc["version"], 1)
        self.assertEqual(doc["mode"], "colocated")
        self.assertEqual(doc["state"], "applied")
        self.assertEqual([d["node"] for d in doc["devices"]], ["n1", "n2"])
        self.assertTrue(all(d["role"] == "colocated" for d in doc["devices"]))

    def test_noop_put_keeps_version(self):
        doc = self.store.put({"mode": "colocated"})
        self.assertEqual(doc["version"], 1)

    def test_rejects_bodies(self):
        for body in (None, [], {}, {"mode": "hybrid"}):
            with self.assertRaises(ConfigError) as ctx:
                self.store.put(body)
            self.assertEqual(ctx.exception.status, 400)

    def test_internal_view_has_engine_parameters(self):
        view = self.store.internal_view("n3")
        self.assertEqual(view["role"], "colocated")
        self.assertEqual(view["prefill_chunk_tokens"], 512)
        self.assertEqual(sorted(view["roles"]), ["n1", "n2", "n3", "n4"])

    def test_persists_version(self):
        self.store.version = 5
        self.store._save()
        again = ServingConfigStore(self.store.path, ["n1"])
        self.assertEqual(again.version, 5)


if __name__ == "__main__":
    unittest.main()
