# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise restart and read ordering without starting either regional server."""
import sys
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "codebase" / "platform"))
try:
    import main as service
    from journal import Journal
    from lease import APIError, Lease
    from switchover import Switchovers
finally:
    sys.path.pop(0)


class SwitchoverTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = directory.name
        self.journal = Journal(self.path)
        self.addCleanup(lambda: self.journal.db.close())
        self.journal.remember_epoch(1, "east")

    def coordinator(self, region):
        lease = Lease(region, "east", "http://witness", "key", self.journal.lock,
                      self.journal.last_epoch(), self.journal.remember_epoch)
        replica = Mock(last_contact=time.monotonic())
        replica.unfit.return_value = None
        replica.lag_ms.return_value = 0
        replica.caught_up.return_value = True
        jobs = Mock()
        jobs.drained.return_value = True
        switches = Switchovers(self.journal, lease, replica, Mock(), jobs)
        lease.confirmed(time.monotonic(), lease.epoch)
        return switches

    def reopen(self):
        self.journal.db.close()
        self.journal = Journal(self.path)

    def assert_busy(self, func, *args):
        with self.assertRaises(APIError) as failure:
            func(*args)
        self.assertEqual(failure.exception.code, "SWITCHOVER_IN_PROGRESS")

    def test_restart_keeps_writes_paused_until_interrupted_drain_is_aborted(self):
        source = self.coordinator("east")
        first = source.request("switchover", "west", "1", 0)
        source.responded(first["id"])
        self.reopen()
        restarted = self.coordinator("east")
        self.assert_busy(restarted.lease.guard)
        self.assert_busy(restarted.request, "switchover", "west", "1", 0)
        restarted.step()
        outcome = restarted.find(first["id"])
        self.assertEqual(outcome["state"], "ABORTED")
        self.assertTrue(outcome["reason"])
        self.assertEqual(restarted.lease.guard(), 1)
        second = restarted.request("switchover", "west", "1", 0)
        self.assertNotEqual(second["id"], first["id"])

    def test_next_owner_cannot_mask_a_transfer_before_recording_its_outcome(self):
        source = self.coordinator("east")
        first = source.request("switchover", "west", "1", 0)
        source.step()
        self.assertEqual(source.latest()["state"], "DRAINING")
        source.responded(first["id"])
        source.step()
        self.assertEqual(source.latest()["state"], "TRANSFERRING")
        self.reopen()
        self.assert_busy(self.coordinator("east").lease.guard)
        self.journal.remember_epoch(2, "west")
        target = self.coordinator("west")
        self.assert_busy(target.request, "switchover", "east", "2", 0)
        target.step()
        self.assertEqual(target.find(first["id"])["state"], "COMPLETED")
        self.assertEqual(target.find(first["id"])["new_epoch"], "2")
        self.assertEqual(target.request("switchover", "east", "2", 0)["state"], "DRAINING")

    def test_forwarded_acceptance_precedes_replication_and_remains_queryable(self):
        target = service.Platform.__new__(service.Platform)
        target.region, target.peer = "west", "east"
        target.config = {"peer_admin": "http://east", "credentials": {"operator": "key"}}
        target.switchovers = self.coordinator("west")
        target.lease = target.switchovers.lease
        target.replica = target.switchovers.replica
        target.replica.batch_lock = threading.Lock()
        args = {"to": "west", "expected_epoch": "1", "max_lag_ms": 0}
        reply = {"id": "forwarded", "state": "DRAINING", "from": "east", "to": "west", "expected_epoch": "1"}
        with patch.object(service, "exchange", return_value=(202, reply)), ExitStack() as sent:
            self.assertEqual(target.switch("switchover", args, sent), reply)
            self.assertTrue(target.replica.batch_lock.locked())
        self.assertFalse(target.replica.batch_lock.locked())
        with patch.object(service, "exchange", side_effect=OSError):
            self.assertEqual(target.switchover_state(reply["id"], False)["state"], "DRAINING")
        with self.assertRaises(OSError), patch.object(service, "exchange", side_effect=OSError), ExitStack() as sent:
            target.switch("switchover", args, sent)
        self.assertFalse(target.replica.batch_lock.locked())

    def test_interleaved_requests_retain_peer_progress_across_restart(self):
        target = self.coordinator("west")
        reply = {"id": "first", "state": "DRAINING", "from": "east", "to": "west", "expected_epoch": "1"}
        target.observe_acceptance("switchover", reply)
        first = target.find("first")
        self.assertEqual(first["old_epoch"], "1")
        self.assertEqual(first["kind"], "switchover")
        aborted = {**first, "state": "ABORTED", "reason": "target unreachable"}
        target.furthest("first", aborted)
        target.observe_acceptance("switchover", {**reply, "id": "second"})
        self.reopen()
        target = self.coordinator("west")
        self.assertEqual(target.furthest("first", first), aborted)
        self.assertEqual(target.find("second")["state"], "DRAINING")
        self.assertIsNone(target.latest())  # Local views cannot publish or initiate a transfer.
        with self.assertRaises(APIError):
            target.furthest("unknown", first)
