#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""up / status / down for the reference server, through the node agents (stdlib only).

Single-node tasks (depth 2-3) run one server on the first node. Replicated tasks (depth 4+) run a
server on every node of the inventory, members and spares (interfaces/deploy.md Section 3); each
knows every node's addresses, so the servers find each other on their peer ports."""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SERVICE = "kv"


def ports() -> tuple[int, int]:
    """Two fixed ports, skipping the variant's reserved ones."""
    reserved = set(json.loads((ROOT / "params.json").read_text())["params"]["reserved"]["ports"])
    free = [p for p in range(7400, 7500) if p not in reserved]
    return free[0], free[1]


def peer_port() -> int:
    """The third port (replicated tasks): Raft messages and snapshots between nodes."""
    reserved = set(json.loads((ROOT / "params.json").read_text())["params"]["reserved"]["ports"])
    return [p for p in range(7400, 7500) if p not in reserved][2]


def depth() -> int:
    return int(json.loads((ROOT / "params.json").read_text())["depth"])


def call(node: dict, method: str, path: str, body: dict | None = None, timeout: float = 10) -> tuple[int, bytes]:
    req = urllib.request.Request(node["agent_url"].rstrip("/") + path, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + node["agent_token"],
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def ready(addr: str) -> bool:
    try:
        with urllib.request.urlopen(f"http://{addr}/readyz", timeout=2) as r:
            return r.status == 200
    except (OSError, urllib.error.URLError):
        return False


def cluster_view(addr: str) -> dict | None:
    try:
        with urllib.request.urlopen(f"http://{addr}/admin/v1/cluster", timeout=2) as r:
            return json.loads(r.read())
    except (OSError, urllib.error.URLError, ValueError):
        return None


def has_leader(inv: dict, admin_port: int) -> bool:
    """A leader exists when a member says it is the leader."""
    for n in inv["nodes"]:
        v = cluster_view(f"{n['address']}:{admin_port}")
        if v and v.get("role") == "leader":
            return True
    return False


def replicated(a: argparse.Namespace, inv: dict) -> int:
    """up / status / down of a replicated deployment: a server on every node."""
    kv_port, admin_port = ports()
    pport = peer_port()
    nodes = inv["nodes"]
    if a.cmd == "up":
        if not a.out:
            print("--out is required", file=sys.stderr)
            return 2
        cfg = inv["config"]
        members = cfg.get("members") or [nodes[0]["name"]]
        addrs = {svc: ",".join(f"{n['name']}={n['address']}:{port}" for n in nodes)
                 for svc, port in (("kv", kv_port), ("admin", admin_port), ("peer", pport))}
        for n in nodes:
            st, body = call(n, "POST", "/v1/services", {
                "name": SERVICE,
                "command": [".idd-build/kvserver", "--listen-kv", f"{n['address']}:{kv_port}",
                            "--listen-admin", f"{n['address']}:{admin_port}",
                            "--capacity-bytes", str(int(cfg["capacity_bytes"])),
                            "--sync", cfg.get("sync") or "always", "--node", n["name"],
                            "--kv-addrs", addrs["kv"], "--admin-addrs", addrs["admin"],
                            "--peer-addrs", addrs["peer"], "--members", ",".join(members)],
                "env": {},
                "restart": "on-failure",
            })
            if st != 201:
                print(f"starting {SERVICE} on {n['name']} failed: {st} {body!r}", file=sys.stderr)
                return 1
        deadline = time.monotonic() + 300
        while not (all(ready(f"{n['address']}:{admin_port}") for n in nodes) and has_leader(inv, admin_port)):
            if time.monotonic() > deadline:
                print("the cluster did not become ready", file=sys.stderr)
                return 1
            time.sleep(0.2)
        eps = {"services": {
            "kv": [f"{n['address']}:{kv_port}" for n in nodes],
            "admin": [f"{n['address']}:{admin_port}" for n in nodes],
            "metrics": [f"{n['address']}:{admin_port}" for n in nodes],
        }}
        Path(a.out).write_text(json.dumps(eps, indent=2) + "\n")
        return 0

    if a.cmd == "status":
        svcs = [{"name": SERVICE, "node": n["name"], "ready": ready(f"{n['address']}:{admin_port}")} for n in nodes]
        ok = all(s["ready"] for s in svcs) and has_leader(inv, admin_port)
        print(json.dumps({"ready": ok, "services": svcs}))
        return 0 if ok else 1

    failed = False
    for n in nodes:  # down
        try:
            st, body = call(n, "DELETE", f"/v1/services/{SERVICE}?grace_ms=10000", timeout=30)
        except (OSError, urllib.error.URLError) as e:  # a node that is down has nothing running
            print(f"stopping {SERVICE} on {n['name']}: {e}", file=sys.stderr)
            continue
        if st not in (200, 404):
            print(f"stopping {SERVICE} on {n['name']} failed: {st} {body!r}", file=sys.stderr)
            failed = True
    return 1 if failed else 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["up", "status", "down"])
    ap.add_argument("--inventory", required=True)
    ap.add_argument("--out")
    a = ap.parse_args()
    inv = json.loads(Path(a.inventory).read_text())
    if depth() >= 4:
        return replicated(a, inv)
    kv_port, admin_port = ports()
    nodes = inv["nodes"][:1]  # single-node service

    if a.cmd == "up":
        if not a.out:
            print("--out is required", file=sys.stderr)
            return 2
        cap = int(inv["config"]["capacity_bytes"])
        extra = ["--sync", inv["config"]["sync"]] if inv["config"].get("sync") else []
        for n in nodes:
            st, body = call(n, "POST", "/v1/services", {
                "name": SERVICE,
                "command": [".idd-build/kvserver", "--listen-kv", f"{n['address']}:{kv_port}",
                            "--listen-admin", f"{n['address']}:{admin_port}", "--capacity-bytes", str(cap),
                            *extra],
                "env": {},
                "restart": "never",
            })
            if st != 201:
                print(f"starting {SERVICE} on {n['name']} failed: {st} {body!r}", file=sys.stderr)
                return 1
        deadline = time.monotonic() + 120
        for n in nodes:
            while not ready(f"{n['address']}:{admin_port}"):
                if time.monotonic() > deadline:
                    print("server did not become ready", file=sys.stderr)
                    return 1
                time.sleep(0.2)
        eps = {"services": {
            "kv": [f"{n['address']}:{kv_port}" for n in nodes],
            "admin": [f"{n['address']}:{admin_port}" for n in nodes],
            "metrics": [f"{n['address']}:{admin_port}" for n in nodes],
        }}
        Path(a.out).write_text(json.dumps(eps, indent=2) + "\n")
        return 0

    if a.cmd == "status":
        svcs = [{"name": SERVICE, "node": n["name"], "ready": ready(f"{n['address']}:{admin_port}")} for n in nodes]
        ok = all(s["ready"] for s in svcs)
        print(json.dumps({"ready": ok, "services": svcs}))
        return 0 if ok else 1

    for n in nodes:  # down
        st, body = call(n, "DELETE", f"/v1/services/{SERVICE}?grace_ms=10000", timeout=30)
        if st not in (200, 404):
            print(f"stopping {SERVICE} on {n['name']} failed: {st} {body!r}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
