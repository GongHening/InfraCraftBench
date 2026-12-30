# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Unit tests of the Python services and the Python SDK helpers (no network, no device)."""
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "lanternfish"
for sub in ("billing", "control", "sdk/python"):
    sys.path.insert(0, str(ROOT / sub))

import keyd  # noqa: E402
import lanternfish  # noqa: E402
import ledger  # noqa: E402
import rating  # noqa: E402
import store  # noqa: E402

PRICES = {"input": 3000, "cached": 750, "shared_cached": 300, "output": 12000}
# Adjacent IDs that a binary64 number cannot tell apart.
TENANT, NEIGHBOR = 9007199254740993, 9007199254740992


def usage_event(event_id="e1", **fields):
    return dict(dict(event_id=event_id, request_id="r1", tenant_id=TENANT, prices_nano=PRICES, model="sim-7b-v1",
                     admitted_ms=5000, prompt_tokens=100, completion_tokens=10, cached_tokens=0,
                     shared_cached_tokens=0), **fields)


class RatingTest(unittest.TestCase):
    def test_charge_uses_the_prices_of_the_admission(self):
        row = rating.rate(usage_event(prompt_tokens=1000, completion_tokens=500, cached_tokens=100,
                                      shared_cached_tokens=200))
        self.assertEqual(row.charge_nano, 700 * 3000 + 100 * 750 + 200 * 300 + 500 * 12000)
        self.assertEqual(row.tenant_id, TENANT)

    def test_rejects_an_event_without_a_complete_price_table(self):
        for prices in (None, {"input": 1}, dict(PRICES, cached=-1), dict(PRICES, output=True), dict(PRICES, input=1.0)):
            with self.subTest(prices=prices), self.assertRaises(ValueError):
                rating.rate(usage_event(prices_nano=prices))

    def test_rejects_impossible_counts_and_missing_ids(self):
        for fields in (dict(prompt_tokens=-1), dict(cached_tokens=60, shared_cached_tokens=60), dict(event_id=""),
                       dict(request_id=None), dict(tenant_id=str(TENANT))):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                rating.rate(usage_event(**fields))


class LedgerTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name) / "ledger.sqlite3")
        self.book = ledger.Ledger(self.path)
        self.addCleanup(self.book.db.close)

    def record(self, event):
        self.book.append(rating.rate(event), event)

    def test_totals_and_export_rows(self):
        tenant = 2 ** 63 - 1
        self.record(usage_event(tenant_id=tenant, shared_cached_tokens=16, prompt_ref="guide", prompt_version=1))
        totals = self.book.totals(tenant, 0, 10000)
        self.assertEqual((totals["requests"], totals["prompt_tokens"]), (1, 100))
        self.assertEqual(self.book.totals(tenant, 0, 5000)["requests"], 0)
        # A valid window can end after the largest integer of SQLite.
        self.assertEqual(self.book.totals(tenant, 5000, 2 ** 70)["requests"], 1)
        self.assertEqual(len(self.book.audit(5000, 2 ** 70)), 1)
        exported = ledger.Ledger(self.path, read_only=True)
        self.addCleanup(exported.db.close)
        rows = list(exported.rows())
        self.assertEqual([tuple(row) for row in rows], [ledger.FIELDS])
        self.assertEqual(rows[0]["tenant_id"], tenant)
        self.assertEqual(exported.audit(0, 10000, tenant), [dict(
            ts_ms=5000, tenant_id=tenant, request_id="r1", prompt_id="guide", prompt_version=1, hit_tokens=16)])

    def test_a_repeated_report_changes_nothing(self):
        event = usage_event(shared_cached_tokens=16, prompt_ref="guide", prompt_version=1)
        self.record(event)
        self.record(event)
        self.assertEqual(self.book.totals(TENANT, 0, 10000)["requests"], 1)
        self.assertEqual(len(self.book.audit(0, 10000)), 1)
        with self.assertRaises(ValueError):
            self.record(dict(event, completion_tokens=11))

    def test_completions_with_one_request_id_are_separate(self):
        shared = dict(shared_cached_tokens=16, prompt_ref="guide", prompt_version=1)
        self.record(usage_event("e1", **shared))
        self.record(usage_event("e2", **shared))
        self.record(usage_event("e3", tenant_id=NEIGHBOR))
        self.assertEqual(self.book.totals(TENANT, 0, 10000)["requests"], 2)
        self.assertEqual([row["request_id"] for row in self.book.rows()], ["r1"] * 3)
        self.assertEqual([row["tenant_id"] for row in self.book.audit(0, 10000)], [TENANT] * 2)

    def test_charges_are_exact_beyond_64_bits(self):
        price = 2 ** 64 + 3
        self.record(usage_event(prices_nano=dict(PRICES, output=price)))
        self.assertEqual(self.book.totals(TENANT, 0, 10000)["charge_nano"], 100 * 3000 + 10 * price)


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.store = self.open("control.sqlite3")

    def open(self, name, **limits):
        opened = store.Store(str(Path(self.directory.name) / name), **limits)
        self.addCleanup(opened.db.close)
        return opened

    def test_keys_resolve_to_exact_tenants(self):
        self.store.create_tenant(TENANT, "acme", PRICES, 96, True)
        self.store.create_tenant(NEIGHBOR, "birch", PRICES, 96, False)
        issued = self.store.issue_key(TENANT, key="lf-secret", key_id="k1")
        record = self.store.key_record(store.key_hash("lf-secret"))
        self.assertEqual(record["tenant_id"], TENANT)
        self.assertEqual(record["status"], "active")
        self.assertEqual(record["prices_nano"], PRICES)
        self.assertEqual(issued["key_id"], "k1")

    def test_rejected_patch_changes_nothing(self):
        before = self.store.create_tenant(5, "acme", PRICES, 64, True)
        for fields in (dict(prices_nano=dict(PRICES, input=17), shared_opt_in="false"),
                       dict(shared_opt_in=False, cache_quota_blocks=8.0), dict(name="x", unknown=1)):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.store.update_tenant(5, fields)
        self.assertEqual(self.store.tenants(), [before])

    def test_delayed_usage_keeps_admission_prices_and_audit_time(self):
        self.store.create_tenant(TENANT, "acme", PRICES, 64, True)
        digest = store.key_hash(self.store.issue_key(TENANT)["key"])
        private = dict(input=13, cached=17, shared_cached=19, output=23)
        shared = dict(input=29, cached=31, shared_cached=37, output=41)

        def admit(event_id, stamp):
            record = self.store.key_record(digest)
            opted_in = record["shared_opt_in"]
            return usage_event(event_id, request_id=event_id, admitted_ms=stamp, prices_nano=record["prices_nano"],
                               prompt_tokens=33, completion_tokens=2, prompt_ref="guide", prompt_version=1,
                               cached_tokens=0 if opted_in else 16, shared_cached_tokens=16 if opted_in else 0)

        first = admit("first", 1000)
        self.store.update_tenant(TENANT, dict(shared_opt_in=False, prices_nano=private))
        second = admit("second", 2000)
        self.store.update_tenant(TENANT, dict(shared_opt_in=True, prices_nano=shared))
        third = admit("third", 3000)

        book = ledger.Ledger(str(Path(self.directory.name) / "ledger.sqlite3"))
        self.addCleanup(book.db.close)
        for event in (third, second, first):
            book.append(rating.rate(event), event)
        charges = [17 * 3000 + 16 * 300 + 2 * 12000, 17 * 13 + 16 * 17 + 2 * 23, 17 * 29 + 16 * 37 + 2 * 41]
        self.assertEqual([row["charge_nano"] for row in book.rows()], charges)
        self.assertEqual(book.totals(TENANT, 2000, 3000)["charge_nano"], charges[1])
        self.assertEqual([(row["request_id"], row["ts_ms"]) for row in book.audit(0, 4000, TENANT)],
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
        limited = self.open("capacity.sqlite3", shared_capacity=3, measure_blocks=len)
        limited.publish("first", "ab")
        limited.publish("second", "c")
        with self.assertRaises(store.SharedCapacityExceeded):
            limited.publish("first", "abc")
        self.assertEqual(limited.prompt("first")["version"], 1)
        limited.unpublish("second")
        version, _ = limited.publish("first", "abc")
        self.assertEqual(version["full_blocks"], 3)
        self.assertEqual(version["version"], 2)

    def test_engines_see_live_quotas_and_published_prompts(self):
        self.store.create_tenant(TENANT, "acme", PRICES, 96, True)
        self.store.create_tenant(NEIGHBOR, "birch", PRICES, 0, False)
        self.store.update_tenant(TENANT, dict(cache_quota_blocks=8))
        self.store.publish("guide", "Hello.")
        self.store.publish("retired", "Bye.")
        self.store.unpublish("retired")
        self.assertEqual(self.store.engine_policy(), {
            "prompts": [{"prompt_id": "guide", "version": 1, "text": "Hello."}],
            "quotas": {str(TENANT): 8, str(NEIGHBOR): 0}})

    def test_bootstrap_completes_an_interrupted_start_and_keeps_later_changes(self):
        config = {"tenants": [{"tenant_id": tenant, "name": "t", "prices_nano": PRICES, "cache_quota_blocks": 32,
                               "keys": [{"key_id": f"k-{tenant}", "key": f"lf-{tenant}"}]} for tenant in (5, 6)],
                  "prompts": [{"prompt_id": "guide", "text": "Hello."}, {"prompt_id": "faq", "text": "Hi."}]}
        self.store.create_tenant(5, "t", PRICES, 32, False)
        keyd.bootstrap(self.store, config)
        self.assertEqual([key["key_id"] for key in self.store.keys()], ["k-5", "k-6"])
        self.store.update_tenant(6, dict(cache_quota_blocks=8))
        self.store.revoke_key("k-5")
        self.store.unpublish("faq")
        before = (self.store.tenants(), self.store.keys(), self.store.prompts(), self.store.prompt("faq"))
        keyd.bootstrap(self.store, config)
        self.assertEqual((self.store.tenants(), self.store.keys(), self.store.prompts(), self.store.prompt("faq")), before)

    def test_rejects_bad_prices(self):
        with self.assertRaises(ValueError):
            self.store.create_tenant(9, "x", {"input": 1.5, "cached": 0, "shared_cached": 0, "output": 0}, 1, False)


class SdkHelpersTest(unittest.TestCase):
    def test_classify(self):
        self.assertEqual(lanternfish.classify(401), "authentication")
        self.assertEqual(lanternfish.classify(401, "key_revoked"), "key_revoked")
        self.assertEqual(lanternfish.classify(503, "auth_unavailable"), "auth_unavailable")
        self.assertEqual(lanternfish.classify(429), "rate_limited")
        self.assertEqual(lanternfish.classify(500), "internal")

    def test_fingerprint_vectors(self):
        self.assertEqual(lanternfish.fingerprint(""), "811c9dc5")
        self.assertEqual(lanternfish.fingerprint("a"), "e40c292c")


if __name__ == "__main__":
    unittest.main()
