#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Node-agent deployment of Halyard (task/interfaces/deploy.md). Runs in the deployer environment."""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROUTER_PORT, CONTROLLER_PORT, BILLING_PORT, ENGINE_PORT = 8080, 8070, 8090, 8100
READY_TIMEOUT_S = 300


def agent(node, method, route, body=None, timeout=20):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(node["agent_url"].rstrip("/") + route, data=data, method=method,
                                     headers={"Authorization": "Bearer " + node["agent_token"],
                                              "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = response.read()
        return json.loads(payload) if payload else None


def plan(inventory):
    edges = [n for n in inventory["nodes"] if not n.get("devices")]
    replicas = sorted((n for n in inventory["nodes"] if n.get("devices")), key=lambda n: n["name"])
    if len(edges) != 1 or len(replicas) != 4:
        raise ValueError("S13 needs one edge node and four replica nodes")
    edge = edges[0]
    config = inventory.get("config", {})
    tenants = config.get("tenants", [])
    admin_token = config.get("admin_token", "")
    internal_token = config.get("internal_token", "")
    edge_addr = edge["address"]
    services = []
    for node in replicas:
        services.append((node, "engine", ["python3", ".halyard-build/deploy/node_engine.py"], {
            "HALYARD_DEVICE_SOCKET": node["devices"][0]["socket"],
            "HALYARD_RELEASE": "v1",
            "HALYARD_ADAPTERS": "v1:support-r5,v2:support-r6",
            "HALYARD_DEFAULT_STOPS": json.dumps(["\n\n"]),
            "HALYARD_BLOBSTORE": json.dumps(inventory["blobstore"]),
            "HALYARD_LISTEN": "0.0.0.0:%d" % ENGINE_PORT,
        }))
    router = {
        "listen": "0.0.0.0:%d" % ROUTER_PORT,
        "tenants": tenants,
        "replicas": [{"name": n["name"], "url": "http://%s:%d" % (n["address"], ENGINE_PORT),
                      "release": "sim-7b-v1"} for n in replicas],
        "stable": "sim-7b-v1",
        "canary": {"release": "", "weight": 0},
        "billing_url": "http://127.0.0.1:%d" % BILLING_PORT,
        "admin_token": admin_token,
    }
    controller = {
        "listen": "0.0.0.0:%d" % CONTROLLER_PORT,
        "router_url": "http://127.0.0.1:%d" % ROUTER_PORT,
        "admin_token": admin_token,
        "stable": "sim-7b-v1",
        "replicas": [{"name": n["name"], "engine_url": "http://%s:%d" % (n["address"], ENGINE_PORT)} for n in replicas],
    }
    services.append((edge, "billing", [".halyard-build/bin/halyard-billing", "--listen", "0.0.0.0:%d" % BILLING_PORT],
                     {"HALYARD_TENANTS": json.dumps(tenants), "HALYARD_INTERNAL_TOKEN": internal_token}))
    services.append((edge, "router", [".halyard-build/bin/halyard-router"],
                     {"HALYARD_ROUTER_CONFIG_JSON": json.dumps(router), "HALYARD_INTERNAL_TOKEN": internal_token,
                      "GOMAXPROCS": "4"}))
    services.append((edge, "controller", [".halyard-build/bin/halyard-controller"],
                     {"HALYARD_CONTROLLER_CONFIG_JSON": json.dumps(controller)}))
    endpoints = {"services": {
        "llm": ["%s:%d" % (edge_addr, ROUTER_PORT)],
        "admin": ["%s:%d" % (edge_addr, CONTROLLER_PORT)],
        "billing": ["%s:%d" % (edge_addr, BILLING_PORT)],
        "metrics": ["%s:%d" % (edge_addr, ROUTER_PORT)] + ["%s:%d" % (n["address"], ENGINE_PORT) for n in replicas],
    }}
    if tenants:
        endpoints["selftest"] = {"tenants": [{"id": t["id"], "api_key": t["api_key"]} for t in tenants[:2]]}
    return services, endpoints


def ready(endpoints):
    try:
        with urllib.request.urlopen("http://%s/readyz" % endpoints["services"]["llm"][0], timeout=2) as response:
            return response.status == 200
    except (OSError, ValueError):
        return False


def status(services, endpoints):
    rows = []
    for node, name, _command, _env in services:
        try:
            state = agent(node, "GET", "/v1/services/" + name, timeout=3)["state"]
        except (OSError, ValueError, KeyError, TypeError):
            state = "unknown"
        rows.append({"node": node["name"], "name": name, "state": state})
    return {"ready": all(r["state"] == "running" for r in rows) and ready(endpoints), "services": rows}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("up", "status", "down"))
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    services, endpoints = plan(json.loads(args.inventory.read_text()))
    if args.action == "down":
        for node, name, _command, _env in reversed(services):
            try:
                agent(node, "DELETE", "/v1/services/%s?grace_ms=5000" % name)
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
        return 0
    if args.action == "status":
        result = status(services, endpoints)
        print(json.dumps(result))
        return 0 if result["ready"] else 1
    if args.out is None:
        parser.error("up needs --out")
    for node, name, command, env in services:
        agent(node, "POST", "/v1/services", {"name": name, "command": command, "env": env, "restart": "on-failure"})
    args.out.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.out.with_name(args.out.name + ".tmp")
    temporary.write_text(json.dumps(endpoints, indent=2) + "\n")
    temporary.replace(args.out)
    deadline = time.monotonic() + READY_TIMEOUT_S
    while time.monotonic() < deadline:
        if status(services, endpoints)["ready"]:
            return 0
        time.sleep(2)
    print("halyard not ready after %d s" % READY_TIMEOUT_S, file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
