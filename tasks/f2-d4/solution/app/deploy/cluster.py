#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deploy a routing service and one independent worker per device through the node agents."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
import time

import deployctl


def layout(inventory):
    llm_port, admin_port = deployctl.pick_ports()
    gateways = [node for node in inventory["nodes"] if not node.get("devices")]
    workers = [node for node in inventory["nodes"] if node.get("devices")]
    if not gateways or not workers:
        raise ValueError("the inventory needs both a device-free gateway and replicas")
    replicas = [dict(node=n["name"], llm=f'{n["address"]}:{llm_port}', admin=f'{n["address"]}:{admin_port}')
                for n in workers]
    gateway = gateways[0]
    llm, admin = f'{gateway["address"]}:{llm_port}', f'{gateway["address"]}:{admin_port}'
    services = [(gateway, {
        "name": "gateway", "restart": "on-failure",
        "env": {"F2REF_TENANTS": json.dumps(inventory["config"]["tenants"]), "F2REF_WORKERS": json.dumps(replicas)},
        "command": [".idd-build/bin/f2ref-gateway", "--listen", llm, "--admin-listen", admin],
    })]
    template = deployctl.load_service()
    model = inventory["models"][0]
    for node in workers:
        argv = deployctl.render(template["argv"], addr=node["address"], llm_port=llm_port, admin_port=admin_port,
                                socket=node["devices"][0]["socket"], model_id=model["id"], model_path=model["path"])
        services.append((node, {"name": "replica", "restart": "on-failure", "env": {}, "command": argv + ["--prefill-chunk", "256"]}))
    return {"services": {"llm": [llm], "admin": [admin], "metrics": [admin]}}, services


def stop(item):
    node, service = item
    status, _ = deployctl.call(node, "DELETE", f"/v1/services/{service['name']}?grace_ms=60000", timeout=70)
    if status not in (200, 404):
        raise RuntimeError(f"stopping {node['name']}/{service['name']} returned {status}")


def start(item):
    node, service = item
    status, _ = deployctl.call(node, "POST", "/v1/services", service)
    if status == 409:
        obj = deployctl.service_object(node, service["name"])
        if obj and obj["state"] in ("running", "starting", "backoff"):
            return
        stop(item)
        status, _ = deployctl.call(node, "POST", "/v1/services", service)
    if status != 201:
        raise RuntimeError(f"starting {node['name']}/{service['name']} returned {status}")


def up(endpoints, services, path):
    start(services[0])
    admin = endpoints["services"]["admin"][0]
    deadline = time.monotonic() + deployctl.TCP_TIMEOUT
    while not all(deployctl.tcp_ok(a[0]) for a in endpoints["services"].values()):
        if time.monotonic() >= deadline:
            raise TimeoutError("gateway did not open its public listeners")
        time.sleep(.05)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        json.dump(endpoints, file)
        os.chmod(file.name, 0o644)
    os.replace(file.name, path)
    with ThreadPoolExecutor() as pool:
        list(pool.map(start, services[1:]))
    deadline = time.monotonic() + deployctl.READY_TIMEOUT
    while deployctl.get_status(admin, "/readyz") != 200:
        if time.monotonic() >= deadline:
            raise TimeoutError("some replica did not load its model")
        time.sleep(.1)


def status(endpoints, services):
    admin = endpoints["services"]["admin"][0]
    def observe(item):
        node, svc = item
        try:
            obj = deployctl.service_object(node, svc["name"])
            ready = bool(obj and obj["state"] == "running")
            detail = obj["state"] if obj else "absent"
        except OSError as exc:
            ready, detail = False, str(exc)
        return dict(node=node["name"], name=svc["name"], ready=ready, detail=detail)
    with ThreadPoolExecutor() as pool:
        observed = list(pool.map(observe, services))
    ready = all(s["ready"] for s in observed) and deployctl.get_status(admin, "/readyz") == 200
    print(json.dumps({"ready": ready, "services": observed}))
    return 0 if ready else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cmd", choices=["up", "down", "status"])
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    try:
        endpoints, services = layout(json.loads(args.inventory.read_text()))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        if args.cmd != "status":
            raise
        print(json.dumps({"ready": False, "detail": f"invalid inventory: {exc}"}))
        return 1
    if args.cmd == "status":
        return status(endpoints, services)
    if args.cmd == "up":
        if not args.out:
            parser.error("up requires --out")
        up(endpoints, services, args.out)
    else:
        with ThreadPoolExecutor() as pool:
            list(pool.map(stop, services))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
