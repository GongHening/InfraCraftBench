# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Unit tests of the usage ledger."""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fennel_control.ledger import Ledger, LedgerError  # noqa: E402


def record(rid, tenant="acme", admitted=1_700_000_000_000, prompt=10, completion=5, outcome="completed"):
    return {"request_id": rid, "tenant": tenant, "model": "sim-7b-v1", "admitted_ms": admitted,
            "prompt_tokens": prompt, "completion_tokens": completion, "outcome": outcome}


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = Ledger(Path(self.tmp.name) / "ledger.sqlite3")

    def tearDown(self):
        self.ledger.close()
        self.tmp.cleanup()

    def test_records_and_usage(self):
        self.ledger.add(record("a"))
        self.ledger.add(record("b", admitted=1_700_000_000_500, prompt=7, completion=0, outcome="cancelled"))
        self.ledger.add(record("c", tenant="globex"))
        rows = self.ledger.records(1_700_000_000_000, 1_700_000_001_000)
        self.assertEqual([r["request_id"] for r in rows], ["a", "c", "b"])
        usage = self.ledger.usage("acme", 1_700_000_000, 1_700_000_001)
        self.assertEqual(usage, [{"model": "sim-7b-v1", "requests": 2, "prompt_tokens": 17, "completion_tokens": 5,
                                  "total_tokens": 22}])

    def test_rejects_malformed(self):
        with self.assertRaises(LedgerError):
            self.ledger.add({"request_id": "x"})
        with self.assertRaises(LedgerError):
            self.ledger.add(record("y", outcome="maybe"))

    def test_repeated_delivery_is_recorded_once(self):
        self.ledger.add(record("a"))
        self.ledger.add(record("a"))
        self.ledger.add(record("a", admitted=1_700_000_000_500))
        self.assertEqual(len(self.ledger.records(0, 2**62)), 2)

    def test_survives_reopen(self):
        self.ledger.add(record("persisted"))
        self.ledger.close()
        self.ledger = Ledger(Path(self.tmp.name) / "ledger.sqlite3")
        self.assertEqual(len(self.ledger.records(0, 2**62)), 1)


if __name__ == "__main__":
    unittest.main()
