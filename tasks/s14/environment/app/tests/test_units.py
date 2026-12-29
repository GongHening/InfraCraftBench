# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Unit tests of the Python services and the Python SDK helpers (no network, no device)."""
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "lanternfish"
for sub in ("billing", "control", "sdk/python"):
    sys.path.insert(0, str(ROOT / sub))

import lanternfish  # noqa: E402
import ledger  # noqa: E402
import rating  # noqa: E402
import store  # noqa: E402

PRICES = {"input": 3000, "cached": 750, "shared_cached": 300, "output": 12000}


class RatingTest(unittest.TestCase):
    def test_charge_uses_tenant_plan(self):
        plans = rating.load_plans({"77": {"input_per_1k": 0.003, "cached_per_1k": 0.00075, "output_per_1k": 0.012}})
        rows = rating.rate({"request_id": "r1", "tenant_id": 77, "model": "sim-7b-v1", "admitted_ms": 1,
                            "prompt_tokens": 1000, "completion_tokens": 500, "cached_tokens": 0}, plans)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].kind, "charge")
        self.assertAlmostEqual(rows[0].charge_credits, 0.003 + 0.006)

    def test_rejects_negative_counts(self):
        with self.assertRaises(ValueError):
            rating.rate({"request_id": "r", "tenant_id": 1, "admitted_ms": 0, "prompt_tokens": -1,
                         "completion_tokens": 0}, {})

    def test_large_tenant_ids_survive(self):
        rows = rating.rate({"request_id": "r", "tenant_id": 9007199254740993, "admitted_ms": 0,
                            "prompt_tokens": 1, "completion_tokens": 1}, {})
        self.assertEqual(rows[0].tenant_id, 9007199254740993)


class LedgerTest(unittest.TestCase):
    def test_totals_and_export_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "ledger.sqlite3")
            book = ledger.Ledger(path)
            rows = rating.rate({"request_id": "r1", "tenant_id": 9223372036854775807, "admitted_ms": 5000,
                                "prompt_tokens": 100, "completion_tokens": 10}, {})
            book.append(rows)
            totals = book.totals(9223372036854775807, 0, 10000)
            self.assertEqual(totals["requests"], 1)
            self.assertEqual(totals["prompt_tokens"], 100)
            exported = list(ledger.Ledger(path, read_only=True).rows())
            self.assertEqual(exported[0]["tenant_id"], 9223372036854775807)


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.store = store.Store(str(Path(self.directory.name) / "control.sqlite3"))

    def tearDown(self):
        self.store.db.close()
        self.directory.cleanup()

    def test_keys_resolve_to_exact_tenants(self):
        self.store.create_tenant(9007199254740993, "acme", PRICES, 96, True)
        self.store.create_tenant(9007199254740992, "birch", PRICES, 96, False)
        issued = self.store.issue_key(9007199254740993, key="lf-secret", key_id="k1")
        record = self.store.key_record(store.key_hash("lf-secret"))
        self.assertEqual(record["tenant_id"], 9007199254740993)
        self.assertEqual(record["status"], "active")
        self.assertEqual(issued["key_id"], "k1")

    def test_revocation_is_idempotent(self):
        self.store.create_tenant(5, "e", PRICES, 64, False)
        self.store.issue_key(5, key="lf-x", key_id="kx")
        first = self.store.revoke_key("kx")
        second = self.store.revoke_key("kx")
        self.assertEqual(first["revoked_ms"], second["revoked_ms"])
        self.assertEqual(self.store.key_record(store.key_hash("lf-x"))["status"], "revoked")

    def test_prompt_versions_increase(self):
        first, created = self.store.publish("support-faq", "You answer questions.")
        second, created_again = self.store.publish("support-faq", "You answer questions politely.")
        self.assertTrue(created)
        self.assertFalse(created_again)
        self.assertEqual((first["version"], second["version"]), (1, 2))
        self.store.unpublish("support-faq")
        with self.assertRaises(store.NotFound):
            self.store.unpublish("support-faq")
        third, _ = self.store.publish("support-faq", "Back again.")
        self.assertEqual(third["version"], 3)

    def test_rejects_bad_prices(self):
        with self.assertRaises(ValueError):
            self.store.create_tenant(9, "x", {"input": 1.5, "cached": 0, "shared_cached": 0, "output": 0}, 1, False)


class SdkHelpersTest(unittest.TestCase):
    def test_classify(self):
        self.assertEqual(lanternfish.classify(401), "authentication")
        self.assertEqual(lanternfish.classify(429), "rate_limited")
        self.assertEqual(lanternfish.classify(500), "internal")

    def test_fingerprint_vectors(self):
        self.assertEqual(lanternfish.fingerprint(""), "811c9dc5")
        self.assertEqual(lanternfish.fingerprint("a"), "e40c292c")


if __name__ == "__main__":
    unittest.main()
