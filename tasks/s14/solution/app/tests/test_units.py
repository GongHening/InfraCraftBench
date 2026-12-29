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
        plans = rating.load_plans({"77": PRICES})
        row = rating.rate({"request_id": "r1", "tenant_id": 77, "model": "sim-7b-v1", "admitted_ms": 1,
                           "prompt_tokens": 1000, "completion_tokens": 500,
                           "cached_tokens": 100, "shared_cached_tokens": 200}, plans)
        self.assertEqual(row.charge_nano, 700 * 3000 + 100 * 750 + 200 * 300 + 500 * 12000)

    def test_invalid_snapshot_cannot_fall_back_to_startup_prices(self):
        plans = rating.load_plans({"77": PRICES})
        event = {"request_id": "r", "tenant_id": 77, "model": "sim-7b-v1", "admitted_ms": 1,
                 "prompt_tokens": 33, "completion_tokens": 2}
        for prices in (None, {"input": 1}, dict(PRICES, cached=-1), dict(PRICES, output=True)):
            with self.subTest(prices=prices), self.assertRaises(ValueError):
                rating.rate(dict(event, prices_nano=prices), plans)

    def test_rejects_negative_counts(self):
        with self.assertRaises(ValueError):
            rating.rate({"request_id": "r", "tenant_id": 1, "admitted_ms": 0, "prompt_tokens": -1,
                         "completion_tokens": 0}, {})

    def test_large_tenant_ids_survive(self):
        tenant = 9007199254740993
        event = {"request_id": "r", "tenant_id": tenant, "admitted_ms": 0, "model": "sim-7b-v1",
                 "prompt_tokens": 1, "completion_tokens": 1}
        row = rating.rate(event, rating.load_plans({str(tenant): PRICES}))
        self.assertEqual(row.tenant_id, tenant)


class LedgerTest(unittest.TestCase):
    def test_totals_and_export_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "ledger.sqlite3")
            book = ledger.Ledger(path)
            tenant = 9223372036854775807
            event = {"request_id": "r1", "tenant_id": tenant, "admitted_ms": 5000, "model": "sim-7b-v1",
                     "prompt_tokens": 100, "completion_tokens": 10, "shared_cached_tokens": 16,
                     "prompt_ref": "test", "prompt_version": 1}
            row = rating.rate(event, rating.load_plans({str(tenant): PRICES}))
            book.append(row, event)
            book.append(row, event)
            totals = book.totals(tenant, 0, 10000)
            self.assertEqual(totals["requests"], 1)
            self.assertEqual(totals["prompt_tokens"], 100)
            recovered = ledger.Ledger(path, read_only=True)
            self.assertEqual(list(recovered.rows())[0]["tenant_id"], tenant)
            self.assertEqual(recovered.audit(0, 10000, tenant)[0]["hit_tokens"], 16)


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

    def test_rejected_patch_keeps_both_prices_and_opt_in(self):
        self.store.create_tenant(5, "acme", PRICES, 64, True)
        key = self.store.issue_key(5)["key"]
        before = self.store.key_record(store.key_hash(key))
        with self.assertRaises(ValueError):
            self.store.update_tenant(5, {"prices_nano": dict(PRICES, input=17), "shared_opt_in": "false"})
        self.assertEqual(self.store.key_record(store.key_hash(key)), before)

    def test_delayed_usage_keeps_admission_prices_and_audit_time(self):
        tenant = 9007199254740993
        self.store.create_tenant(tenant, "acme", PRICES, 64, True)
        digest = store.key_hash(self.store.issue_key(tenant)["key"])
        plans = rating.load_plans({str(tenant): PRICES})
        private = dict(input=13, cached=17, shared_cached=19, output=23)
        large_price = 2**64 + 3
        shared = dict(input=29, cached=31, shared_cached=large_price, output=37)

        def admit(request_id, stamp):
            record = self.store.key_record(digest)
            return dict(request_id=request_id, admitted_ms=stamp, tenant_id=record["tenant_id"],
                        prices_nano=record["prices_nano"], model="sim-7b-v1", prompt_tokens=33,
                        completion_tokens=2, prompt_ref="guide", prompt_version=1,
                        cached_tokens=0 if record["shared_opt_in"] else 16,
                        shared_cached_tokens=16 if record["shared_opt_in"] else 0)

        first = admit("first", 1000)
        self.store.update_tenant(tenant, dict(shared_opt_in=False, prices_nano=private))
        second = admit("second", 2000)
        self.store.update_tenant(tenant, dict(shared_opt_in=True, prices_nano=shared))
        third = admit("third", 3000)

        book = ledger.Ledger(str(Path(self.directory.name) / "ledger.sqlite3"))
        self.addCleanup(book.db.close)
        for event in (third, second, first):
            book.append(rating.rate(event, plans), event)
        charges = [17 * 3000 + 16 * 300 + 2 * 12000, 17 * 13 + 16 * 17 + 2 * 23,
                   17 * 29 + 16 * large_price + 2 * 37]
        self.assertEqual([row["charge_nano"] for row in book.rows()], charges)
        self.assertEqual(book.totals(tenant, 2000, 3000)["charge_nano"], charges[1])
        self.assertEqual([(row["request_id"], row["ts_ms"]) for row in book.audit(0, 4000, tenant)],
                         [("first", 1000), ("third", 3000)])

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

    def test_republish_replaces_usage_and_conflict_is_atomic(self):
        path = str(Path(self.directory.name) / "capacity.sqlite3")
        limited = store.Store(path, shared_capacity=3, measure_blocks=len)
        self.addCleanup(limited.db.close)
        limited.publish("first", "ab")
        limited.publish("second", "c")
        with self.assertRaises(store.SharedCapacityExceeded):
            limited.publish("first", "abc")
        self.assertEqual(limited.prompt("first")["version"], 1)
        limited.unpublish("second")
        version, _ = limited.publish("first", "abc")
        self.assertEqual(version["full_blocks"], 3)
        self.assertEqual(version["version"], 2)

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
