#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""deploy.sh up|status|down through the node agents (interfaces/deploy.md). Standard library only."""
import argparse
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

CONTROL_PORT = 7100
GATEWAY_PORT = 8080
ENGINE_PORT = 9100


def agent(node, method, route, body=None, timeout=20):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(node["agent_url"].rstrip("/") + route, data=data, method=method,
                                     headers={"Authorization": "Bearer " + node["agent_token"],
                                              "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read()
        return json.loads(raw) if raw else {}


def internal_token(inventory):
    seed = inventory["config"]["admin_token"] + ":" + inventory.get("deployment_id", "")
    return hashlib.sha256(seed.encode()).hexdigest()[:40]


def plan(inventory):
    """Every service as (node, name, command, env), in start order, plus the endpoints file."""
    nodes = inventory["nodes"]
    gateways = [n for n in nodes if not n.get("devices")]
    engines = sorted((n for n in nodes if n.get("devices")), key=lambda n: n["name"])
    if len(gateways) != 1 or not engines:
        raise ValueError("expected one node without devices and at least one engine node")
    gw = gateways[0]
    token = internal_token(inventory)
    tenants = json.dumps(inventory["config"]["tenants"])
    control_url = "http://%s:%d" % (gw["address"], CONTROL_PORT)
    services = [
        (gw, "fennel-control", [".fennel-build/bin/fennel-control"], {
            "FENNEL_CONTROL_LISTEN": "0.0.0.0:%d" % CONTROL_PORT,
            "FENNEL_ADMIN_TOKEN": inventory["config"]["admin_token"],
            "FENNEL_INTERNAL_TOKEN": token,
            "FENNEL_TENANTS": tenants,
            "FENNEL_ENGINES": json.dumps([n["name"] for n in engines]),
        }),
    ]
    for node in engines:
        services.append((node, "fennel-engine", [".fennel-build/bin/fennel-node"], {
            "FENNEL_NODE": node["name"],
            "FENNEL_DEVICE_SOCKET": node["devices"][0]["socket"],
            "FENNEL_LISTEN": "0.0.0.0:%d" % ENGINE_PORT,
            "FENNEL_ADVERTISE": "%s:%d" % (node["address"], ENGINE_PORT),
            "FENNEL_CONTROL_URL": control_url,
            "FENNEL_INTERNAL_TOKEN": token,
            "FENNEL_BLOBSTORE": json.dumps(inventory["blobstore"]),
        }))
    services.append((gw, "fennel-gateway", [".fennel-build/bin/fennel-gateway"], {
        "FENNEL_LISTEN": "0.0.0.0:%d" % GATEWAY_PORT,
        "FENNEL_CONTROL_URL": control_url,
        "FENNEL_INTERNAL_TOKEN": token,
        "FENNEL_TENANTS": tenants,
        "FENNEL_EXPECT_ENGINES": str(len(engines)),
        "GOMAXPROCS": str(gw.get("cpus", 2)),
    }))
    gateway = "%s:%d" % (gw["address"], GATEWAY_PORT)
    control = "%s:%d" % (gw["address"], CONTROL_PORT)
    endpoints = {"services": {
        "llm": [gateway],
        "admin": [control],
        "billing": [control],
        "metrics": [gateway] + ["%s:%d" % (n["address"], ENGINE_PORT) for n in engines],
    }}
    return services, endpoints


def http_ok(url, timeout=2):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return response.status == 200
    except (OSError, ValueError):
        return False


def status(services, endpoints):
    details = []
    for node, name, _, _ in services:
        try:
            state = agent(node, "GET", "/v1/services/" + name, timeout=3)
            details.append({"node": node["name"], "name": name, "state": state.get("state"),
                            "restarts": state.get("restarts", 0), "ready": state.get("state") == "running"})
        except (OSError, ValueError) as exc:
            details.append({"node": node["name"], "name": name, "state": "unknown", "error": str(exc), "ready": False})
    ready = all(d["ready"] for d in details)
    if ready:
        ready = all(http_ok("http://%s/readyz" % addr) for addr in endpoints["services"]["llm"])
    return {"ready": ready, "services": details}


def main():
    parser = argparse.ArgumentParser(description="Fennel deployment through node agents")
    parser.add_argument("action", choices=("up", "status", "down"))
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    inventory = json.loads(args.inventory.read_text())
    services, endpoints = plan(inventory)
    if args.action == "down":
        for node, name, _, _ in reversed(services):
            try:
                agent(node, "DELETE", "/v1/services/%s?grace_ms=5000" % name, timeout=30)
            except urllib.error.HTTPError as exc:
                if exc.code != 404:
                    raise
        return 0
    if args.action == "status":
        result = status(services, endpoints)
        print(json.dumps(result, separators=(",", ":")))
        return 0 if result["ready"] else 1
    if args.out is None:
        parser.error("up needs --out")
    started = time.monotonic()
    for node, name, command, env in services:
        agent(node, "POST", "/v1/services", {"name": name, "command": command, "env": env, "restart": "on-failure"})
    args.out.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.out.with_name(args.out.name + ".tmp")
    tmp.write_text(json.dumps(endpoints, indent=2) + "\n")
    tmp.replace(args.out)
    while time.monotonic() - started < 290:
        if status(services, endpoints)["ready"]:
            return 0
        time.sleep(2)
    print("deployment did not become ready within 290 s", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
