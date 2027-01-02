#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Lanternfish deployment through the F2 node agents (task/interfaces/deploy.md).

    deploy.py up --inventory FILE --out FILE
    deploy.py status --inventory FILE
    deploy.py down --inventory FILE

No daemon is started by this process itself: every service is a node-agent service with
`restart: on-failure`, so a killed process comes back with the same command and environment.
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

PORTS = {"gateway": 8080, "control": 8300, "billing": 8400, "engine": 8100}
READY_TIMEOUT_S = 300
FRONT_NODES = ("c1", "c2", "c3")


def agent(node, method, route, body=None, timeout=20):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(node["agent_url"].rstrip("/") + route, data=data, method=method,
                                     headers={"Authorization": "Bearer " + node["agent_token"],
                                              "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def address(node, service):
    return "%s:%d" % (node["address"], PORTS[service])


def tenant_bootstrap(tenant):
    return {
        "tenant_id": tenant["tenant_id"],
        "name": tenant["name"],
        "prices_nano": tenant["prices_nano"],
        "cache_quota_blocks": tenant["cache_quota_blocks"],
        "shared_opt_in": tenant["shared_opt_in"],
        "keys": tenant["keys"],
    }


def billing_plans(tenants):
    return {str(tenant["tenant_id"]): tenant["prices_nano"] for tenant in tenants}


def plan(inventory):
    """Returns [(node, service name, command, env, health URL)] and the endpoints document."""
    nodes = {node["name"]: node for node in inventory["nodes"]}
    missing = [name for name in FRONT_NODES if name not in nodes]
    devices = [node for node in inventory["nodes"] if node.get("role") == "device" and node.get("devices")]
    if missing or len(devices) < 1:
        raise ValueError("inventory needs front nodes c1, c2, c3 and at least one device node")
    config = inventory["config"]
    model = inventory["model"]
    control, billing = nodes["c1"], nodes["c2"]
    control_url = "http://" + address(control, "control")
    billing_url = "http://" + address(billing, "billing")
    # dispatch_address, when the inventory has one, is a mirror/capture hop in front of the engine.
    engines = [{"node": node["name"], "url": "http://" + node.get("dispatch_address", address(node, "engine"))}
               for node in devices]
    services = []
    services.append((control, "lf-control", ["python3", ".lf-build/services/control/keyd.py"], {
        "LF_CONTROL_CONFIG": json.dumps({
            "listen": "0.0.0.0:%d" % PORTS["control"],
            "admin_token": config["admin_token"],
            "internal_token": config["internal_token"],
            "shared_capacity_blocks": config["shared_capacity_blocks"],
            "bootstrap": {"tenants": [tenant_bootstrap(t) for t in config["tenants"]],
                          "prompts": config.get("prompts", [])},
        })}, control_url + "/healthz"))
    services.append((billing, "lf-billing", ["python3", ".lf-build/services/billing/service.py"], {
        "LF_BILLING_CONFIG": json.dumps({
            "listen": "0.0.0.0:%d" % PORTS["billing"],
            "admin_token": config["admin_token"],
            "internal_token": config["internal_token"],
            "plans": billing_plans(config["tenants"]),
        })}, billing_url + "/healthz"))
    for node in devices:
        services.append((node, "lf-engine", [".lf-build/bin/lf-engine"], {
            "LF_ENGINE_LISTEN": "0.0.0.0:%d" % PORTS["engine"],
            "LF_DEVICE_SOCKET": node["devices"][0]["socket"],
            "LF_MODEL_ID": model["model_id"],
            "LF_MODEL_VERSION": model["version"],
            "LF_MODEL_PATH": model["path"],
            "LF_CONTROL_URL": control_url,
            "LF_INTERNAL_TOKEN": config["internal_token"],
            "LF_SHARED_CAPACITY_BLOCKS": str(config["shared_capacity_blocks"]),
            "LF_CACHE_RESERVE": str(config["engine_reserve_blocks"]),
            "LF_MAX_RUNNING": "4",
            "LF_QUEUE_LIMIT": "12",
            "LF_CACHE_QUOTAS": json.dumps({str(t["tenant_id"]): t["cache_quota_blocks"] for t in config["tenants"]}),
        }, "http://" + address(node, "engine") + "/readyz"))
    for name in FRONT_NODES:
        node = nodes[name]
        services.append((node, "lf-gateway", [".lf-build/bin/lf-gateway"], {
            "LF_GATEWAY_CONFIG": json.dumps({
                "replica": name,
                "listen": "0.0.0.0:%d" % PORTS["gateway"],
                "control_url": control_url,
                "billing_url": billing_url,
                "internal_token": config["internal_token"],
                "engines": engines,
                "model": "%s-%s" % (model["model_id"], model["version"]),
            }),
            "GOMAXPROCS": "2",
        }, "http://" + address(node, "gateway") + "/readyz"))
    front = [nodes[name] for name in FRONT_NODES]
    endpoints = {"services": {
        "llm": [address(node, "gateway") for node in front],
        "admin": [address(control, "control")],
        "billing": [address(billing, "billing")],
        "metrics": [address(node, "gateway") for node in front] + [address(control, "control"), address(billing, "billing")]
                   + [address(node, "engine") for node in devices],
    }}
    return services, endpoints


def http_ok(url):
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            return response.status == 200
    except (OSError, ValueError):
        return False


def status(services):
    rows = []
    for node, name, _, _, health in services:
        ready = False
        try:
            service = agent(node, "GET", "/v1/services/" + name)
            ready = service.get("state") == "running" and http_ok(health)
        except (OSError, ValueError, urllib.error.HTTPError):
            ready = False
        rows.append({"name": name, "node": node["name"], "ready": ready})
    return {"ready": bool(rows) and all(row["ready"] for row in rows), "services": rows}


def up(services, endpoints, out):
    for node, name, command, env, _ in services:
        try:
            agent(node, "POST", "/v1/services", {"name": name, "command": command, "env": env, "restart": "on-failure"})
        except urllib.error.HTTPError as exc:
            if exc.code != 409:
                raise
    deadline = time.monotonic() + READY_TIMEOUT_S
    while not (state := status(services))["ready"]:
        if time.monotonic() >= deadline:
            print(json.dumps(state), file=sys.stderr)
            return 1
        time.sleep(1)
    # The endpoints are published only once every service answers.
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(endpoints, indent=2) + "\n")
    return 0


def down(services):
    for node, name, _, _, _ in reversed(services):
        try:
            agent(node, "DELETE", "/v1/services/" + name + "?grace_ms=5000", timeout=70)
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("up", "status", "down"))
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    services, endpoints = plan(json.loads(args.inventory.read_text()))
    if args.action == "up":
        if args.out is None:
            parser.error("up needs --out")
        return up(services, endpoints, args.out)
    if args.action == "down":
        return down(services)
    result = status(services)
    print(json.dumps(result))
    return 0 if result["ready"] else 1


if __name__ == "__main__":
    sys.exit(main())
