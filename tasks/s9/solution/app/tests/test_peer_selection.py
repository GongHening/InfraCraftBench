# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Source selection with synthetic rate samples, no sockets or storage."""
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

APP = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(APP / "bramble"), str(APP / "loader")]

from controller import Controller
from node import Node, Transfer


class SourceSelectionTest(unittest.TestCase):
    def setUp(self):
        self.controller = Controller({"cluster_id": "unit", "controller": {},
                                      "nodes": [{"id": n} for n in ("client", "fast", "slow")]})
        self.node = Node.__new__(Node)
        self.node.blacklist = {}
        self.node.rates = {"slow": [(2, 300_000)], "fast": [(3, 100_000_000)]}
        self.job = Transfer({"root": "root", "rollout": "A"})

    def choose(self, known, digest="chunk", now=10):
        avoid, defer = self.node.source_preferences(self.job, now)
        self.controller.sources["root", digest].update(known)
        return self.controller.source({"node": "client", "digest": digest, "avoid": avoid, "defer": defer},
                                      {"id": "A", "root": "root"})["source"]

    def test_slow_peer_is_still_a_source(self):
        self.assertEqual(self.choose(["slow"]), "slow")
        self.assertEqual(self.choose(["fast", "slow"]), "fast")
        self.assertFalse(self.controller.claims)

    def test_do_not_retry_blacklisted_peer(self):
        self.node.blacklist["slow"] = 20
        self.assertEqual(self.choose(["slow"]), "origin")

    def test_transfer_preference_survives_sample_expiration(self):
        self.job.last_rate.update(slow=300_000, fast=100_000_000)
        self.controller.assigned["A", "fast"] = 5
        self.assertEqual(self.choose(["fast", "slow"], now=40), "fast")

    def test_stalled_assignment_yields_to_measured_alternative(self):
        with patch("controller.time.monotonic", return_value=3) as clock:
            self.assertEqual(self.choose(["busy"], "x", now=3), "busy")
            clock.return_value = 3.01
            self.assertEqual(self.choose(["busy", "slow"], "y", now=3.01), "busy")
            clock.return_value = 23
            # Retry y with x still outstanding. Even a full chunk on x
            # would average less than the verified 300 kB/s alternative.
            self.assertEqual(self.choose(["busy", "slow"], "y", now=23), "slow")
        self.assertFalse(self.controller.claims)

    def test_best_measured_rate_when_all_candidates_are_deferred(self):
        self.node.rates.update(medium=[(3, 2_000_000)], other=[(3, 100_000_000)])
        self.controller.assigned["A", "medium"] = 5
        self.assertEqual(self.choose(["slow", "medium"]), "medium")

    def test_spread_reads_and_release_assignment(self):
        self.node.rates = {}
        self.assertEqual(self.choose(["fast"], "x"), "fast")
        self.controller.assigned["A", "slow"] = 5
        self.assertEqual(self.choose(["fast", "slow"], "y"), "slow")
        self.controller.source({"node": "client", "digest": "x", "verified": True},
                               {"id": "A", "root": "root"})
        self.assertNotIn("x", self.controller.outstanding["root", "client"])
        self.assertEqual(self.choose(["fast", "slow"], "z"), "fast")


if __name__ == "__main__":
    unittest.main()
