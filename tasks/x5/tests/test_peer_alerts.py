# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline checks for the reference service's peer alert clock."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch


# The native reducer has a different module named telemetry.
SOURCE = Path(__file__).resolve().parents[1] / "solution/app/codebase/platform/telemetry.py"
SPEC = importlib.util.spec_from_file_location("reference_telemetry", SOURCE)
telemetry = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(telemetry)


class PeerAlertTests(unittest.TestCase):
    def setUp(self):
        self.replica = SimpleNamespace()
        self.status = {"peer": {"reachable": True}, "conflicts_open": 0, "rpo_bound_ms": 15000,
                       "replication": {"inbound": {"lag_ms": 0}}}
        app = SimpleNamespace(region="east", peer="west", replica=self.replica, status=lambda: self.status,
                              lease=SimpleNamespace(last_contact=0.0, detection_ms=3000))
        self.service = telemetry.Telemetry(app, None)

    def alerts(self, at):
        with patch.object(telemetry, "time", SimpleNamespace(monotonic=lambda: at)):
            return {item["name"]: item for item in self.service.alerts()["alerts"]}

    def test_silence_uses_the_last_exchange_even_if_reachability_is_stale(self):
        self.replica.on_peer_contact(20)
        self.replica.on_peer_contact(5)  # Late callback from a concurrent request.
        self.assertNotIn("GeoPeerUnreachable", self.alerts(49.999))
        self.assertEqual(self.alerts(50)["GeoPeerUnreachable"],
                         {"name": "GeoPeerUnreachable", "labels": {"peer": "west"}, "active_since_ms_ago": 0})
        self.assertEqual(self.alerts(110)["GeoPeerUnreachable"]["active_since_ms_ago"], 60000)

    def test_thaw_and_staggered_recovery_between_alert_reads(self):
        # The first successful exchange can precede the first read after thaw.
        self.assertFalse(self.alerts(9))
        self.replica.on_peer_contact(119.74)
        self.replica.on_peer_contact(120.45)
        self.assertIn("GeoPeerUnreachable", self.alerts(120.77))
        self.replica.on_peer_contact(122.5)
        self.assertIn("GeoPeerUnreachable", self.alerts(122.73))
        self.assertNotIn("GeoPeerUnreachable", self.alerts(122.75))
        for at in range(123, 245):
            self.replica.on_peer_contact(at)
        self.assertFalse(self.alerts(245))

    def test_short_gaps_and_independent_alerts(self):
        self.status["conflicts_open"] = 1
        self.status["replication"]["inbound"]["lag_ms"] = 7501
        self.assertEqual(set(self.alerts(0)), {"GeoConflictsPending"})
        for at in (29, 58, 87):
            self.replica.on_peer_contact(at)
        self.assertEqual(set(self.alerts(90)), {"GeoReplicationLagHigh", "GeoConflictsPending"})
        self.status["conflicts_open"] = 0
        self.status["replication"]["inbound"]["lag_ms"] = 0
        self.assertFalse(self.alerts(91))
        self.assertEqual(set(self.alerts(117)), {"GeoPeerUnreachable"})


if __name__ == "__main__":
    unittest.main()
