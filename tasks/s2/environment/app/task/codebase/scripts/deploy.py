#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""F2 node-agent deployment contract. No daemons or oracle run in this process."""
import argparse
import json
from pathlib import Path
import time
import urllib.error
import urllib.request


def agent(node, method, route, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(node["agent_url"] + route, data=data, method=method,
                                     headers={"Authorization": "Bearer " + node["agent_token"], "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response)


def services(inventory):
    gateway = [n for n in inventory["nodes"] if not n.get("devices")]
    devices = [n for n in inventory["nodes"] if n.get("devices")]
    if len(gateway) != 1 or len(devices) != 5:
        raise ValueError("S2 requires one gateway and five device nodes")
    front = gateway[0]
    replicas = []
    result = []
    for node in devices:
        release = node.get("release", "v1")
        replicas.append(dict(node=node["name"], url="http://" + node["address"] + ":8100", release="sim-7b-" + release))
        result.append((node, "engine", ["python3", ".idd-build/services/node.py"], {
            "S2_DEVICE_SOCKET": node["devices"][0]["socket"], "S2_RELEASE": release,
            "S2_BLOBSTORE": json.dumps(inventory["blobstore"]), "S2_LISTEN": "0.0.0.0:8100"}))
    tenants = inventory["config"]["tenants"]
    result.append((front, "billing", ["python3", ".idd-build/services/billing.py"], {"S2_TENANTS": json.dumps(tenants)}))
    config = dict(tenants=tenants, replicas=replicas, billing="http://" + front["address"] + ":8002")
    result.append((front, "gateway", [".idd-build/bin/gateway"], {"S2_CONFIG": json.dumps(config), "S2_LISTEN": "0.0.0.0:8000", "GOMAXPROCS": "2"}))
    endpoints = {"services": {"llm": [front["address"] + ":8000"], "admin": [front["address"] + ":8000"],
                              "metrics": [front["address"] + ":8000"] + [n["address"] + ":8100" for n in devices],
                              "billing": [front["address"] + ":8002"]}}
    return result, endpoints


def status(rows, endpoints):
    details = []
    for node, name, _, _ in rows:
        try:
            service = agent(node, "GET", "/v1/services/" + name)
            details.append(dict(name=name, node=node["name"], ready=service["state"] == "running"))
        except (OSError, ValueError):
            details.append(dict(name=name, node=node["name"], ready=False))
    ready = all(r["ready"] for r in details)
    if ready:
        try:
            with urllib.request.urlopen("http://" + endpoints["services"]["admin"][0] + "/readyz", timeout=2) as response:
                ready = response.status == 200
        except OSError:
            ready = False
    return dict(ready=ready, services=details)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("up", "down", "status"))
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    rows, endpoints = services(json.loads(args.inventory.read_text()))
    if args.action == "down":
        for node, name, _, _ in reversed(rows):
            try:
                agent(node, "DELETE", "/v1/services/" + name + "?grace_ms=1000")
            except urllib.error.HTTPError as exc:
                if exc.code != 404:
                    raise
        return 0
    if args.action == "up":
        if args.out is None:
            parser.error("up needs --out")
        for node, name, command, env in rows:
            agent(node, "POST", "/v1/services", dict(name=name, command=command, env=env, restart="on-failure"))
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(endpoints, indent=2) + "\n")
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            if status(rows, endpoints)["ready"]:
                return 0
            time.sleep(1)
        raise TimeoutError("deployment not ready in 240 seconds")
    result = status(rows, endpoints)
    print(json.dumps(result))
    return 0 if result["ready"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
