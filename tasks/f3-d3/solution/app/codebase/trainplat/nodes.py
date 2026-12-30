# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The nodes of the deployment, as the topology file describes them, and the ports of the platform."""
from __future__ import annotations

import json
import os
from pathlib import Path

AGENT_PORT = 18720           # of the agent on every worker
CONTROL_PORT = 18721         # of the controller, for the ranks


def topology() -> dict:
    return json.loads(Path(os.environ["IDD_TOPOLOGY_FILE"]).read_text())


def here() -> dict:
    """The node this process runs on."""
    return next(node for node in topology()["nodes"] if node["id"] == os.environ["IDD_NODE_ID"])


def controller() -> dict:
    return next(node for node in topology()["nodes"] if node["role"] == "controller")


def slots() -> list[dict]:
    """The workers that can run a rank. Rank r of every cohort runs on the r-th of them."""
    return sorted((node for node in topology()["nodes"] if node["role"] == "worker" and node["slots"] > 0),
                  key=lambda node: node["id"])
