#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""deploy.sh up/status/down: starts Juniper through the node agents of the inventory.

Runs in the deployer environment (python3 standard library only). No device daemon, BlobStore or
oracle is started here; they belong to the evaluator.
"""
import argparse
import json
import secrets
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

ROUTER_PORT = 8080
REGISTRY_PORT = 8090
ENGINE_PORT = 8100
READY_SECONDS = 300


def agent(node, method, route, body=None, timeout=20):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(node["agent_url"].rstrip("/") + route, data=data, method=method,
                                     headers={"Authorization": "Bearer " + node["agent_token"],
                                              "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read()
    return json.loads(raw) if raw else {}


def plan(inventory):
    """Services in start order as (node, name, command, env), and the endpoints file."""
    control = [n for n in inventory["nodes"] if not n.get("devices")]
    devices = [n for n in inventory["nodes"] if n.get("devices")]
    if len(control) != 1 or len(devices) != 4:
        raise ValueError("Juniper expects one control node and four device nodes")
    ctl = control[0]
    registry_url = "http://%s:%d" % (ctl["address"], REGISTRY_PORT)
    blobstore = json.dumps({"url": inventory["blobstore"]["url"], "token": inventory["blobstore"]["token"]})
    usage_token = secrets.token_urlsafe(32)
    services = [(ctl, "registry", ["python3", ".idd-build/services/registry/registryd.py"],
                 {"JUNIPER_REGISTRY_LISTEN": "0.0.0.0:%d" % REGISTRY_PORT, "JUNIPER_BLOBSTORE": blobstore,
                  "JUNIPER_USAGE_TOKEN": usage_token})]
    engines = []
    for node in devices:
        engines.append({"node": node["name"], "url": "http://%s:%d" % (node["address"], ENGINE_PORT)})
        services.append((node, "engine", ["python3", ".idd-build/services/deploy/node_engine.py"], {
            "JUNIPER_NODE": node["name"],
            "JUNIPER_USAGE_TOKEN": usage_token,
            "JUNIPER_FLEET_NODES": ",".join(n["name"] for n in devices),
            "JUNIPER_DEVICE_SOCKET": node["devices"][0]["socket"],
            "JUNIPER_LISTEN": "0.0.0.0:%d" % ENGINE_PORT,
            "JUNIPER_REGISTRY_URL": registry_url,
            "JUNIPER_BLOBSTORE": blobstore,
            "JUNIPER_MODEL": "sim-7b-v1",
        }))
    router_config = {"listen": "0.0.0.0:%d" % ROUTER_PORT, "tenants": inventory["config"]["tenants"],
                     "engines": engines, "registry_url": registry_url}
    services.append((ctl, "router", [".idd-build/bin/router"],
                     {"JUNIPER_ROUTER_CONFIG": json.dumps(router_config), "GOMAXPROCS": "2", "JUNIPER_USAGE_TOKEN": usage_token}))
    front = "%s:%d" % (ctl["address"], ROUTER_PORT)
    engine_addresses = ["%s:%d" % (n["address"], ENGINE_PORT) for n in devices]
    endpoints = {"services": {"llm": [front], "admin": [front], "metrics": [front] + engine_addresses,
                              "engine": engine_addresses}}
    return services, endpoints


def probe(address, path="/readyz"):
    try:
        with urllib.request.urlopen("http://%s%s" % (address, path), timeout=2) as response:
            return response.status == 200
    except (OSError, ValueError):
        return False


def status(services, endpoints):
    details = []
    for node, name, _, _ in services:
        try:
            state = agent(node, "GET", "/v1/services/" + name, timeout=3).get("state")
        except (OSError, ValueError):
            state = "unknown"
        details.append({"node": node["name"], "service": name, "state": state})
    ready = all(d["state"] == "running" for d in details)
    ready = ready and all(probe(a) for a in endpoints["services"]["engine"])
    ready = ready and probe(endpoints["services"]["admin"][0])
    return {"ready": ready, "services": details}


def write_atomically(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    os.replace(temporary, path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("up", "status", "down"))
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    services, endpoints = plan(json.loads(args.inventory.read_text()))
    if args.action == "down":
        for node, name, _, _ in reversed(services):
            try:
                agent(node, "DELETE", "/v1/services/%s?grace_ms=5000" % name, timeout=30)
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
        return 0
    if args.action == "status":
        result = status(services, endpoints)
        print(json.dumps(result, separators=(",", ":")))
        return 0 if result["ready"] else 1
    if args.out is None:
        parser.error("up requires --out")
    started = time.monotonic()
    for node, name, command, env in services:
        agent(node, "POST", "/v1/services", {"name": name, "command": command, "env": env, "restart": "on-failure"})
    write_atomically(args.out, endpoints)
    while time.monotonic() - started < READY_SECONDS:
        if status(services, endpoints)["ready"]:
            return 0
        time.sleep(2)
    raise SystemExit("juniper did not become ready within %d s" % READY_SECONDS)


if __name__ == "__main__":
    raise SystemExit(main())
