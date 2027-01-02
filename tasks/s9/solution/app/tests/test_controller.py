# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The controller across restarts. Every controller here works on the same state directory, without sockets."""
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

APP = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(APP / "bramble"), str(APP / "loader")]

from common import ApiError
from controller import Controller

NODES = ["n1", "n2", "n3"]
OLD, NEW = "a" * 64, "b" * 64


class RestartTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.state_dir = directory.name
        self.process, self.accepting = 0, False
        self.received = []  # events that the webhook has accepted
        self.arrived = threading.Condition()
        webhook = patch("outbox.request", self.webhook)
        webhook.start()
        self.addCleanup(webhook.stop)

    def webhook(self, method, url, body, timeout):
        """A controller that was replaced by `start` is dead: nothing it still sends arrives."""
        with self.arrived:
            # A worker from an earlier test may retry while this test owns the mock.
            if not self.accepting or url != f"{self.state_dir}/{self.process}":
                return 503, b""
            self.received.append(json.loads(body))
            self.arrived.notify_all()
            return 204, b""

    def events(self, count):
        """Lets deliveries through, and returns what has arrived a moment after the last expected one."""
        with self.arrived:
            self.accepting = True
            self.arrived.wait_for(lambda: len(self.received) >= count, 10)
        time.sleep(.1)
        return sorted(self.received, key=lambda event: event["event_id"])

    def start(self):
        self.process += 1
        self.controller = Controller({
            "cluster_id": "unit", "nodes": [{"id": node} for node in NODES],
            "controller": {"origin_url": "", "state_dir": self.state_dir,
                           "event_webhook": f"{self.state_dir}/{self.process}"}})

    def accept(self, root, canary=()):
        """Accepts a rollout. The process may end before it has sent the event."""
        body, _ = self.controller.accept({
            "model": "m", "version": "v", "root": root, "strategy": "canary" if canary else "all",
            "canary": list(canary), "soak_seconds": 3600})
        return json.loads(body)

    def tell(self, node, active=None, rollout=None, **fields):
        self.controller.report({
            "node": node, "epoch": self.controller.epoch, "synced": True, "have": {}, "fetching": {}, "incidents": [],
            "cancelled": [], "active": {"m": active} if active else {}, "active_rollout": {"m": rollout},
            "states": {active: {"state": "published", "bytes": 1}} if active else {},
            "releases": [active] if active else [], **fields})

    def ask(self, node, rollout, digest):
        return self.controller.source({"node": node, "have": {}, "rollouts": [rollout], "digest": digest,
                                       "avoid": [], "defer": {}, "missing": None})["source"]

    def complete(self, root):
        ident = self.accept(root)["id"]
        for node in NODES:
            self.tell(node, root, ident)
        self.assertEqual(self.controller.rollouts[ident].state, "completed")
        return ident

    def test_acknowledged_rollout_and_its_event_survive(self):
        self.start()
        accepted = self.accept(NEW, ["n2"])
        self.start()
        self.assertEqual([r.status for r in self.controller.rollouts.values()], [accepted])
        event, = self.events(1)
        self.assertEqual((event["rollout"], event["type"]), (accepted["id"], "rollout.started"))

    def test_undelivered_events_are_sent_once_and_unchanged(self):
        self.start()
        self.complete(OLD)
        stored = [json.loads(body) for _, body in self.controller.ledger.undelivered()]
        self.assertEqual([event["type"] for event in stored], ["rollout.started", "rollout.completed"])
        self.start()
        self.assertEqual(self.events(2), sorted(stored, key=lambda event: event["event_id"]))

    def test_report_counts_after_a_restart_and_the_soak_starts_again(self):
        self.start()
        ident = self.accept(NEW, ["n1"])["id"]
        self.tell("n1", NEW, ident)
        rollout = self.controller.rollouts[ident]
        with self.controller.lock:
            self.controller.canary_report(rollout, {"node": "n1", "healthy": True})
        self.assertIsNotNone(rollout.soak_end)
        self.start()
        rollout = self.controller.rollouts[ident]
        self.assertEqual((rollout.state, rollout.healthy, rollout.soak_end), ("soaking", {"n1"}, None))
        self.tell("n1", NEW, ident)
        self.assertGreater(rollout.soak_end - time.monotonic(), 3590)
        self.assertEqual(self.controller.order(rollout, "n2")["action"], "announce")

    def test_abort_ends_in_a_rollback_after_a_restart(self):
        self.start()
        self.complete(OLD)
        ident = self.accept(NEW, ["n1"])["id"]
        self.tell("n1", NEW, ident)
        with self.controller.lock:
            self.controller.abort(self.controller.rollouts[ident])
        self.start()
        rollout = self.controller.rollouts[ident]
        self.assertEqual(self.controller.order(rollout, "n1"), {
            "rollout": ident, "model": "m", "version": "v", "root": NEW, "previous": OLD, "action": "abort"})
        self.tell("n1", NEW, ident)
        for node in NODES:
            self.assertEqual(rollout.state, "aborting")
            self.tell(node, OLD, cancelled=[ident])
        self.assertEqual(rollout.state, "rolled_back")

    def test_first_rollout_after_a_restart_knows_the_previous_roots(self):
        self.start()
        self.complete(OLD)
        self.start()
        accepted = self.accept(NEW)
        self.assertEqual((accepted["id"], accepted["previous_root"]), ("r-2", dict.fromkeys(NODES, OLD)))
        with self.assertRaises(ApiError) as refused:
            self.accept(OLD)
        self.assertEqual(refused.exception.code, "ROLLOUT_ACTIVE")

    def test_origin_is_no_source_until_every_node_told_what_it_holds(self):
        self.start()
        ident = self.accept(NEW)["id"]
        self.start()
        self.tell("n1", have={NEW: ["x"]})
        self.assertEqual(self.ask("n2", ident, "x"), "n1")
        self.assertIsNone(self.ask("n2", ident, "y"))
        for node in NODES:
            self.tell(node)
        self.assertEqual(self.ask("n2", ident, "y"), "origin")

    def test_repeated_incident_causes_one_event(self):
        self.start()
        ident = self.accept(NEW)["id"]
        incidents = [{"id": "incident", "peer": "n2", "rollouts": [ident]}]
        self.tell("n1", incidents=incidents)
        self.tell("n1", incidents=incidents)
        self.start()
        self.tell("n1", incidents=incidents)
        event, = [event for event in self.events(2) if event["type"] == "node.peer_blacklisted"]
        self.assertEqual((event["event_id"], event["node"], event["detail"]), ("incident", "n1", {"peer": "n2"}))


if __name__ == "__main__":
    unittest.main()
