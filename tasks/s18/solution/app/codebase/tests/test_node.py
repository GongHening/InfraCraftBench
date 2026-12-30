# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""deploy/node.py as a worker on this host."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest

DEPLOY = Path(__file__).resolve().parents[1] / "deploy"
sys.path.insert(0, str(DEPLOY))
import node


@unittest.skipUnless(Path(node.AGENT).is_file(), "bin/osprey-agent is not built")
class NodeTest(unittest.TestCase):
    def setUp(self):
        if any(node.platform_processes().values()):
            self.skipTest("a platform runs on this host, and stop would end it")
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        with socket.create_server(("127.0.0.1", 0)) as server:
            port = server.getsockname()[1]
        inventory = Path(tmp.name) / "inventory.json"
        inventory.write_text(json.dumps(dict(
            controller=dict(id="controller", address="127.0.0.1", api_port=port),
            workers=[dict(id="worker-0", address="127.0.0.1", agent_port=port)])))
        self.environment = dict(os.environ, OSPREY_ROLE="worker", OSPREY_NODE_ID="worker-0",
                                OSPREY_DATA_DIR=str(Path(tmp.name) / "data"), OSPREY_INVENTORY=str(inventory))
        self.addCleanup(self.run_node, "stop")

    def run_node(self, action):
        result = subprocess.run([sys.executable, "-B", str(DEPLOY / "node.py"), action], env=self.environment,
                                capture_output=True, text=True, timeout=120)
        return result.returncode, json.loads(result.stdout)

    def test_a_dead_agent_is_replaced_and_stop_ends_everything(self):
        code, started = self.run_node("start")
        self.assertEqual((code, started["ready"], started["writer_pid"]), (0, True, None))
        self.assertIn(started["agent_pid"], started["pids"])
        self.assertEqual(self.run_node("start"), (0, started))

        os.kill(started["agent_pid"], signal.SIGKILL)
        deadline = time.monotonic() + 15
        while (status := self.run_node("status")[1])["agent_pid"] in (None, started["agent_pid"]):
            self.assertLess(time.monotonic(), deadline, status)
        self.assertTrue(status["ready"])
        self.assertEqual(set(status["pids"]) - set(started["pids"]), {status["agent_pid"]})

        for _ in range(2):
            self.assertEqual(self.run_node("stop")[0], 0)
            code, status = self.run_node("status")
            self.assertEqual((code, status["ready"], status["pids"]), (1, False, []))
