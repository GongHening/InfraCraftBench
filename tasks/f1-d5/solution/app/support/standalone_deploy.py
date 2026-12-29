"""Offline build and node-agent commands for the standalone D5 reference."""

from concurrent.futures import ThreadPoolExecutor
from ipaddress import IPv4Address
import os
import subprocess
from urllib.request import urlopen

from deploy import ROOT, main, request
from kvp import Schema, connect


def build_server(path):
    env = dict(os.environ, GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local")
    subprocess.run(
        ["go", "build", "-trimpath", "-ldflags", "-X main.releaseVersion=1",
         "-o", str(path), "./cmd/shardkv"],
        cwd=ROOT, env=env, check=True,
    )


def server_command(node, inventory, _config):
    return [
        ".idd-build/bin/server",
        "--inventory", str(inventory),
        "--kvp", ".idd-build/task/interfaces/kvp.json",
        "--node", node["id"],
        "--data-dir", node["data_dir"],
        "--wait-for-replay",
    ]


def validate_inventory(inventory):
    if inventory.get("schema_version") != "f1-d5-inventory-v1":
        raise ValueError("invalid D5 inventory version")
    nodes = inventory["nodes"]
    expected = {**{f"c{i}": "control" for i in range(1, 4)},
                **{f"n{i}": "data" for i in range(1, 6)}}
    if len(nodes) != len(expected) or {node["id"]: node["role"] for node in nodes} != expected:
        raise ValueError("inventory must include the eight D5 roles")
    if len({IPv4Address(node["address"]) for node in nodes}) != len(nodes):
        raise ValueError("inventory addresses must be distinct")
    if len({node["zone"] for node in nodes if node["role"] == "data"}) < 2:
        raise ValueError("data nodes must cover two zones")
    config = inventory["config"]
    active = config["active_nodes"]
    if len(active) != len(set(active)) or not set(active) <= {f"n{i}" for i in range(1, 6)}:
        raise ValueError("invalid initial data membership")


def observe_readiness(nodes):
    schema = Schema.load(ROOT / "task/interfaces/kvp.json")
    routers = {node["id"] for node in [n for n in nodes if n["role"] == "data"][:2]}

    def observe(node):
        address = node["address"]
        ready = False
        try:
            state = request(node, "GET", "/v1/services/storage", timeout=1)
            with urlopen(f"http://{address}:8000/readyz", timeout=1) as response:
                ready = state["state"] == "running" and response.status == 200
            ports = []
            if node["role"] == "data":
                ports.append(7001)
            if node["id"] in routers:
                ports.append(7000)
            for port in ports if ready else ():
                with connect(schema, f"{address}:{port}", timeout=0.5) as conn:
                    ready = conn.ping().ok
                if not ready:
                    break
        except (OSError, KeyError, ValueError):
            ready = False
        return {"name": "storage", "node": node["id"], "ready": ready}

    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        return list(pool.map(observe, nodes))


if __name__ == "__main__":
    main(build_server=build_server, server_command=server_command,
         validate_inventory=validate_inventory, observe_readiness=observe_readiness)
