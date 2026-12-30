# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Rollout state machine with a router and engines in memory. A new Controller on the same directory is a restart."""
from concurrent.futures import ThreadPoolExecutor
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "controller"))
from rollout import ROLLOUTS, ControlError, Controller, routing  # noqa: E402

V1, V2 = "sim-7b-v1", "sim-7b-v2"
REPLICAS = ("r1", "r2", "r3", "r4")
CATALOG = json.loads((ROOT / "task/interfaces/release-catalog.json").read_text())
CONFIG = dict(admin_token="secret", router_url="http://router", stable=V1,
              replicas=[dict(name=name, engine_url="http://" + name) for name in REPLICAS])


class Platform:
    """Stands in for Controller.request."""

    def __init__(self):
        self.routing = {"revision": 0}
        self.inflight = dict.fromkeys(REPLICAS, 0)
        self.serving = dict.fromkeys(REPLICAS, V1)
        self.loads = []
        self.down = set()
        self.cut = False  # The next engine that loads a release breaks off before it answers.

    def request(self, url, body=None, timeout=None):
        host, _, path = url.removeprefix("http://").partition("/")
        if host in self.down:
            raise ConnectionRefusedError(host)
        if host == "router":
            if body is not None and body["revision"] > self.routing["revision"]:
                self.routing = body
            return json.dumps({**self.routing, "inflight": self.inflight}).encode()
        if path == "metrics":
            return b'halyard_engine_resident_release{release="%s"} 1\n' % self.serving[host].encode()
        if self.serving[host] != body["release"]:
            self.serving[host] = body["release"]
            self.loads.append(body["release"])
            if self.cut:
                self.cut = False
                raise ConnectionResetError(host)
        return json.dumps({"release": self.serving[host]}).encode()


class RolloutTest(unittest.TestCase):
    def setUp(self):
        self.platform = Platform()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = directory.name

    def restart(self):
        controller = Controller(CONFIG, CATALOG, self.directory)
        controller.request = self.platform.request
        return controller

    def move(self, controller, limit=None):
        """Let the replicas take their steps in turn until none is left or the limit is reached."""
        taken = 0
        while limit is None or taken < limit:
            replicas = controller.state["replicas"]
            self.assertLessEqual(sum(r["state"] == "draining" for r in replicas.values()), 1)
            ready = [name for name in replicas if replicas[name]["state"] != "active" or controller.may_drain(name)]
            if not ready:
                break
            controller.step(ready[taken % len(ready)])
            taken += 1

    @staticmethod
    def send(controller, path, key, body):
        try:
            return controller.post(path, key, body)
        except ControlError as error:
            return error.status, error.body

    def create(self, controller, weight, key="create"):
        body = dict(family="sim-7b", to_release=V2, weight=weight)
        with ThreadPoolExecutor(1) as pool:
            answer = pool.submit(self.send, controller, ROLLOUTS, key, body)
            while not answer.done():
                self.move(controller)
                time.sleep(0.001)
        return answer.result()

    def test_split_and_placement(self):
        controller = self.restart()
        status, row = self.create(controller, 20)
        self.assertEqual((status, row["state"], row["from_release"], row["to_release"]), (201, "active", V1, V2))
        self.assertEqual(self.platform.routing["canary"], dict(release=V2, weight=20))
        self.assertEqual(sorted(self.platform.serving.values()), [V1, V1, V2, V2])
        self.platform.down.add("r1")
        rows = {row["name"]: row for row in controller.placement()["replicas"]}
        self.assertEqual(rows["r1"]["state"], "down")
        for name in REPLICAS[1:]:
            self.assertEqual((rows[name]["state"], rows[name]["serving"]), ("serving", [self.platform.serving[name]]))

    def test_transition_ends_after_a_crash_at_any_step(self):
        for verb, terminal, final in (("rollback", "rolled_back", V1), ("finalize", "finalized", V2)):
            for crash in range(7):
                with self.subTest(verb=verb, crash=crash):
                    self.setUp()
                    controller = self.restart()
                    _, row = self.create(controller, 100)
                    status, _ = self.send(controller, ROLLOUTS + "/ro-1/" + verb, verb, {})
                    self.assertEqual(status, 202)
                    self.platform.loads.clear()
                    self.move(controller, crash)
                    controller = self.restart()
                    self.move(controller)
                    self.assertEqual(controller.get("ro-1")["state"], terminal)
                    self.assertEqual(set(self.platform.serving.values()), {final})
                    self.assertEqual(self.platform.loads, [final, final])
                    controller.sync()
                    self.assertEqual(self.platform.routing, routing(controller.state))
                    self.assertEqual(self.platform.routing["stable"], final)
                    self.assertEqual(self.platform.routing["canary"], dict(release="", weight=0))

    def test_load_without_an_answer_is_not_repeated(self):
        controller = self.restart()
        self.create(controller, 100)
        self.send(controller, ROLLOUTS + "/ro-1/rollback", "rollback", {})
        self.platform.loads.clear()
        self.platform.cut = True
        with self.assertRaises(ConnectionResetError):
            self.move(controller)
        controller = self.restart()
        self.move(controller)
        self.assertEqual(controller.get("ro-1")["state"], "rolled_back")
        self.assertEqual(self.platform.loads, [V1, V1])

    def test_drain_waits_for_running_requests(self):
        controller = self.restart()
        self.create(controller, 100)
        self.send(controller, ROLLOUTS + "/ro-1/rollback", "rollback", {})
        self.platform.loads.clear()
        self.platform.inflight = dict.fromkeys(REPLICAS, 1)
        self.move(controller, 4)
        self.assertEqual(self.platform.loads, [])
        self.platform.inflight = dict.fromkeys(REPLICAS, 0)
        self.move(controller)
        self.assertEqual(controller.get("ro-1")["state"], "rolled_back")

    def test_repeated_commands_get_the_first_answer(self):
        controller = self.restart()
        body = dict(family="sim-7b", to_release=V2, weight=20)
        commands = [(ROLLOUTS, "conflict", body), (ROLLOUTS, "invalid", {**body, "to_release": "v2"}),
                    (ROLLOUTS + "/ro-1/finalize", "early", {}), (ROLLOUTS + "/ro-1/weight", "weight", {"weight": 100})]
        first = [self.create(controller, 20)] + [self.send(controller, *command) for command in commands]
        self.assertEqual([status for status, _ in first], [201, 409, 400, 409, 200])
        self.send(controller, ROLLOUTS + "/ro-1/rollback", "rollback", {})
        self.move(controller)
        controller = self.restart()
        again = [self.send(controller, *command) for command in [(ROLLOUTS, "create", body)] + commands]
        self.assertEqual(again, first)
        self.assertEqual([row["state"] for row in controller.list()], ["rolled_back"])

    def test_create_without_the_router_has_no_effect(self):
        controller = self.restart()
        self.platform.down.add("router")
        self.assertEqual(self.create(controller, 20)[0], 503)
        self.assertEqual((controller.list(), self.platform.loads), ([], []))
        self.platform.down.clear()
        self.assertEqual(self.create(controller, 20)[0], 201)

    def test_unfinished_create_has_no_effect(self):
        controller = self.restart()
        controller.commit(lambda state: state["desired"].update(r1=V2, r2=V2))
        self.move(controller, 3)
        self.assertIn(V2, {replica["release"] for replica in controller.state["replicas"].values()})
        controller = self.restart()
        self.move(controller)
        self.assertEqual(set(self.platform.serving.values()), {V1})
        self.assertEqual(controller.list(), [])

    def test_router_with_another_revision(self):
        controller = self.restart()
        self.create(controller, 20)
        for revision in (0, 99):
            with self.subTest(revision=revision):
                self.platform.routing = {"revision": revision}
                controller.sync()
                self.assertEqual(self.platform.routing, routing(controller.state))
                self.assertGreater(self.platform.routing["revision"], revision)


if __name__ == "__main__":
    unittest.main()
