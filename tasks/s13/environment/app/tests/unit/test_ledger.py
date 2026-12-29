# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Ledger tests (no deployment needed)."""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "billing"))
from ledger import Ledger, UnitIds  # noqa: E402


class LedgerTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.ledger = Ledger(self.dir.name)

    def tearDown(self):
        self.ledger.close()
        self.dir.cleanup()

    def test_usage_groups_and_sums(self):
        self.ledger.append("acme", "k1", "sim-7b", 1000, 1, 10, 5)
        self.ledger.append("acme", "k2", "sim-7b", 2000, 1, 20, 7)
        self.ledger.append("globex", "k3", "sim-7b", 2000, 1, 99, 9)
        rows = self.ledger.usage("acme", 0, 10000)
        self.assertEqual(rows, [{"model": "sim-7b", "requests": 2, "prompt_tokens": 30, "completion_tokens": 12,
                                 "total_tokens": 42}])

    def test_records_paginate(self):
        for i in range(5):
            self.ledger.append("acme", "k%d" % i, "sim-7b", 1000 + i, 1, 1, 1)
        page, cursor = self.ledger.records("acme", 0, 10000, 2, 0)
        self.assertEqual(len(page), 2)
        rest, _ = self.ledger.records("acme", 0, 10000, 10, int(cursor))
        self.assertEqual(len(rest), 3)

    def test_unit_ids_are_unique_and_large(self):
        ids = UnitIds()
        values = [ids.next() for _ in range(5000)]
        self.assertEqual(len(set(values)), len(values))
        self.assertTrue(all(v > 2 ** 53 for v in values))


if __name__ == "__main__":
    unittest.main()
