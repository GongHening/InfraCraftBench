# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Source selection with synthetic rate samples, no sockets or storage."""
from pathlib import Path
import sys
import unittest

APP = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(APP / "bramble"), str(APP / "loader")]

from swarm import CLAIM_S, Swarm
from transfer import Rates


class SourceSelectionTest(unittest.TestCase):
    def setUp(self):
        self.swarm, self.rates = Swarm(), Rates()
        self.rates.add("slow", 300_000, now=2)
        self.rates.add("fast", 100_000_000, now=3)

    def choose(self, holders, digest="chunk", now=10, avoid=()):
        for peer in holders:
            self.swarm.have(peer, [digest])
        return self.swarm.source("client", digest, now, avoid, self.rates.slow(now))

    def test_slow_peer_is_still_a_source(self):
        self.assertEqual(self.choose(["slow"]), "slow")
        self.assertEqual(self.choose(["fast", "slow"]), "fast")
        self.assertFalse(self.swarm.claims)

    def test_quarantined_peer_is_no_source(self):
        self.assertEqual(self.choose(["slow"], avoid=["slow"]), "origin")

    def test_last_delivery_counts_after_the_samples_expired(self):
        self.swarm.served["fast"] = 5
        self.assertEqual(self.choose(["fast", "slow"], now=40), "fast")

    def test_stalled_assignment_yields_to_measured_alternative(self):
        self.assertEqual(self.choose(["busy"], "x", now=3), "busy")
        self.assertEqual(self.choose(["busy", "slow"], "y", now=3.01), "busy")
        # Retry y with x still outstanding. Even a full chunk on x
        # would average less than the verified 300 kB/s alternative.
        self.assertEqual(self.choose(["busy", "slow"], "y", now=23), "slow")
        self.assertFalse(self.swarm.claims)

    def test_best_measured_rate_when_all_candidates_are_deferred(self):
        self.rates.add("medium", 2_000_000, now=3)
        self.rates.add("other", 100_000_000, now=3)
        self.swarm.served["medium"] = 5
        self.assertEqual(self.choose(["slow", "medium"]), "medium")

    def test_spread_reads_and_release_assignment(self):
        self.rates = Rates()
        self.assertEqual(self.choose(["fast"], "x"), "fast")
        self.swarm.served["slow"] = 5
        self.assertEqual(self.choose(["fast", "slow"], "y"), "slow")
        self.swarm.have("client", ["x"])
        self.assertNotIn("x", self.swarm.assigned["client"])
        self.assertEqual(self.choose(["fast", "slow"], "z"), "fast")


class OriginClaimTest(unittest.TestCase):
    def setUp(self):
        self.swarm = Swarm()

    def test_one_node_at_a_time_fetches_from_the_origin(self):
        self.assertEqual(self.swarm.source("a", "chunk", 0), "origin")
        self.assertIsNone(self.swarm.source("b", "chunk", 1))
        self.swarm.fetching("a", ["chunk"], 4)
        self.assertIsNone(self.swarm.source("b", "chunk", 3.9 + CLAIM_S))
        self.assertEqual(self.swarm.source("b", "chunk", 4 + CLAIM_S), "origin")
        self.swarm.have("a", ["chunk"])
        self.assertEqual(self.swarm.source("c", "chunk", 5 + CLAIM_S), "a")

    def test_new_tracker_learns_claims_from_the_nodes(self):
        self.assertIsNone(self.swarm.source("b", "chunk", 0, origin=False))
        self.swarm.fetching("a", ["chunk"], 1)
        self.assertIsNone(self.swarm.source("b", "chunk", 2))

    def test_node_without_the_chunk_is_no_holder(self):
        self.swarm.have("a", ["chunk"])
        self.assertEqual(self.swarm.source("b", "chunk", 0, missing="a"), "origin")
        self.swarm.have("c", ["chunk"])
        self.assertEqual(self.swarm.source("c", "chunk", 1 + CLAIM_S), "origin")  # its copy is damaged


if __name__ == "__main__":
    unittest.main()
