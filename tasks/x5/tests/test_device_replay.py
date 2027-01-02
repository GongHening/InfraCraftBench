# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise the adapter's device mounts, private reply gate and recovery client without a container engine."""
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import regional
from recovery_case import CrashClients, Recovery
from simaccel import SimAccel
from toolkit.capture import Artifacts
from toolkit.device_replay import ReplyGate


class RelayTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.sink = Artifacts(self.root / "observations")
        self.driver = Mock(sim_tree=Path("/sim"), simulator=Path("/kit"), base="base")
        self.device = SimAccel(self.driver, self.root, 11)
        self.device.family = "recovery"

    def test_device_lifetime_and_private_control_directory(self):
        with patch.object(os, "sched_getaffinity", return_value={1}, create=True):
            self.device.start("west", "west-device", self.sink)
        command = self.driver.start.call_args
        self.assertIn("/device_replay.py", command.args)
        self.assertIn("/kit/simaccel-daemon", command.args)
        self.assertEqual(command.kwargs["env"]["X5_RELAY_AUDIT"], "1")
        self.assertIn((Path("/sim/client/python"), "/replay", "ro"), command.kwargs["mounts"])
        admin = self.device.region["west"]["admin"]
        public = self.device.public_mounts("west")
        self.assertEqual([(path, mode) for _, path, mode in public], [("/data", "rw"), ("/run/idd", "ro")])
        self.assertFalse(any(admin.is_relative_to(path) for path, _, _ in public))
        (admin / "failed.json").write_text('{"error":"no listener"}')
        with self.assertRaisesRegex(RuntimeError, "no listener"):
            self.device.wait_ready(self.sink)
        (admin / "failed.json").unlink()
        (admin / "ready.json").write_text('{"ready_ns":123}')
        self.device.wait_ready(self.sink)
        self.assertEqual(json.loads((self.sink.root / "device-ready.jsonl").read_text()),
                         {"uid": "west-device", "ready_ns": 123})

    def test_replay_workload_kills_before_release_and_restarts_before_retries(self):
        gate = ReplyGate(self.root)
        self.device.region["west"] = {"admin": self.root}
        sent, events, commands = [], [], []

        def call(region, endpoint, credential, method, path, *, payload, headers, **_):
            sent.append((region, endpoint, credential, method, path, headers, payload))
            index = len(sent)
            record = {"id": str(index), "status": 200, "transport": None, "send_ns": time.monotonic_ns()}
            if index == 1:
                record.update(status=429, response_headers={"retry-after-ms": "1"})
                return record, b'{"error":{"retryable":true}}'
            if index == 2:
                gate.before_reply({"tag": "beta/unrelated"})
                gate.before_reply({"tag": "alpha/" + headers["X-IDD-Request-Id"], "token": 5})
                record.update(status=None, transport="lost")
            elif index == 5:
                record.update(status=409)
            return record, b"{}"

        def docker(command, *_args, **_options):
            commands.append(command)
            self.assertTrue((self.root / "held.json").is_file())
            self.assertEqual((self.root / "released.json").exists(), command == "start")
            return SimpleNamespace(returncode=0, stdout="137")

        self.driver.docker.side_effect = docker
        self.driver.ip.return_value = "127.0.0.1"
        client = SimpleNamespace(origins={}, tenants={"alpha": "secret"}, call=call)
        case = SimpleNamespace(client=client, sink=self.sink, driver=self.driver, simulator=self.device, geo=None,
                               require=self.assertTrue, names={"west": "west-platform", "west-device": "west-device"},
                               timeline=lambda *args, **kwargs: events.append((args, kwargs)))
        clients = CrashClients.__new__(CrashClients)
        clients.name, clients.case, clients.client = "test", case, client
        clients.region, clients.dense = "west", threading.Event()
        recovery = Recovery(case, regional.wait_for, ())
        recovery.primary = "west"
        recovery.held_reply(clients)
        self.assertEqual(commands, ["kill", "wait", "start"])
        self.assertEqual(len(sent), 5)
        self.assertEqual(sent[:4], [sent[0]] * 4)
        self.assertEqual(sent[4][:-1], sent[0][:-1])
        self.assertNotEqual(sent[4][-1]["seed"], sent[0][-1]["seed"])
        held = json.loads((self.sink.root / "held_replies.jsonl").read_text())
        self.assertEqual(held["held_http_id"], "2")
        self.assertEqual(held["conflict_http_id"], "5")
        (_, _, detail), stamp = events[0]
        self.assertLessEqual(held["result"]["held_ns"], stamp["at_ns"])
        self.assertLessEqual(detail["ended_ns"], detail["released_ns"])
        self.assertLessEqual(detail["released_ns"], detail["started_ns"])
        self.assertFalse(detail["timed_out"])
        self.assertEqual(json.loads((self.sink.root / "requests.jsonl").read_text())["attempt_http_ids"],
                         ["1", "2", "3", "4"])


if __name__ == "__main__":
    unittest.main()
