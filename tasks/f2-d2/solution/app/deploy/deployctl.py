#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""up / status / down of the F2 reference through the node agent (standard library only: the deployer has bash, coreutils, curl
and python3, no compiler).

One node (the first of the inventory) runs one node-agent service, "f2ref", which serves the three endpoints of deploy.md Section 6:
llm on one port, admin and metrics on the next. Its command line is the template in deploy/service.json; everything the template
needs comes from the inventory (the node's address, its first device's socket, its first model's id and path) and from params.json
(the reserved ports). status and down work from the inventory alone: the ports follow from the same rule as in up, and no file that
an earlier call wrote is read.

  deployctl.py up     --inventory FILE --out FILE   start the service; write the endpoints file as soon as both addresses accept TCP
                                                    connections (long before the model is loaded); then wait until /readyz answers 200
  deployctl.py status --inventory FILE              one JSON line on stdout; exit 0 if and only if the server is ready
  deployctl.py down   --inventory FILE              stop the service (SIGTERM to its process group, 60 s of grace)

Every log line goes to stderr; stdout carries the status line and nothing else."""
from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent                       # the work tree, $IDD_APP_DIR
FIRST_PORT = 8000
DEFAULT_RESERVED = (7070, 7071, 9464)
READY_TIMEOUT = 540.0                    # up: seconds from its start to a /readyz of 200 (the limit of up is 10 minutes)
TCP_TIMEOUT = 120.0                      # up: seconds until both addresses accept connections
DOWN_GRACE_MS = 60000                    # the largest grace period of the node agent (deploy.md Section 8)


# The node agent and the server are reached directly, whatever proxy variables the environment of the deployer carries.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def log(msg: str) -> None:
    print(f"deployctl: {msg}", file=sys.stderr, flush=True)


# ----------------------------------------------------------------------------------------------------- what the files say
def load_service() -> dict:
    return json.loads((HERE / "service.json").read_text())


def reserved_ports() -> set:
    """The ports the service must not listen on: params.json reserved.ports (a variant may change them)."""
    try:
        ports = json.loads((ROOT / "params.json").read_text())["reserved"]["ports"]
        return {int(p) for p in ports}
    except (OSError, ValueError, KeyError, TypeError):
        return set(DEFAULT_RESERVED)


def pick_ports() -> tuple:
    """(llm_port, admin_port): the first two ports from 8000 on that are not reserved. A pure function of params.json."""
    reserved = reserved_ports()
    free = [p for p in range(FIRST_PORT, FIRST_PORT + 100) if p not in reserved]
    return free[0], free[1]


def render(argv: list, **values) -> list:
    out = []
    for a in argv:
        for k, v in values.items():
            a = a.replace("{" + k + "}", str(v))
        out.append(a)
    return out


# ----------------------------------------------------------------------------------------------------- the node agent and the server
def call(node: dict, method: str, path: str, body: dict | None = None, timeout: float = 10.0) -> tuple:
    """One request to the node agent: (status, body bytes). A 4xx or 5xx answer is a result; a transport error is raised."""
    req = urllib.request.Request(node["agent_url"].rstrip("/") + path, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + node["agent_token"], "Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def get_status(addr: str, path: str, timeout: float = 2.0) -> int | None:
    """The status code of GET http://addr/path, None if nothing answers."""
    try:
        with OPENER.open(f"http://{addr}{path}", timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except (OSError, urllib.error.URLError, ValueError):
        return None


def tcp_ok(addr: str) -> bool:
    host, port = addr.rsplit(":", 1)
    try:
        socket.create_connection((host, int(port)), timeout=1).close()
        return True
    except OSError:
        return False


def service_object(node: dict, name: str, timeout: float = 3.0) -> dict | None:
    """The node agent's object for the service, None if it does not know it. Transport errors are raised."""
    st, body = call(node, "GET", f"/v1/services/{name}", timeout=timeout)
    if st == 200:
        return json.loads(body)
    if st == 404:
        return None
    raise RuntimeError(f"node agent answered {st} {body[:200]!r}")


def service_log_tail(node: dict, name: str, n: int = 50) -> str:
    try:
        st, body = call(node, "GET", f"/v1/services/{name}/logs?tail={n}", timeout=5)
        return body.decode("utf-8", "replace") if st == 200 else f"(no log: node agent answered {st})"
    except Exception as e:                                # a diagnostic, never a reason to fail differently
        return f"(no log: {e})"


def first_node(inv: dict) -> dict:
    node = inv["nodes"][0]
    for k in ("name", "address", "agent_url", "agent_token"):
        if not node.get(k):
            raise KeyError(f"nodes[0].{k}")
    return node


# ----------------------------------------------------------------------------------------------------- up
def cmd_up(inv: dict, out: str | None) -> int:
    if not out:
        log("--out is required")
        return 2
    svc = load_service()
    name = svc["name"]
    node = first_node(inv)
    addr = node["address"]
    devices = node.get("devices") or []
    models = inv.get("models") or []
    if not devices or not models:
        log("the inventory has no device on the first node or no model")
        return 1
    llm_port, admin_port = pick_ports()
    argv = render(svc["argv"], addr=addr, llm_port=llm_port, admin_port=admin_port, socket=devices[0]["socket"],
                  model_id=models[0]["id"], model_path=models[0]["path"])
    body = {"name": name, "command": argv, "env": svc.get("env", {}), "restart": svc.get("restart", "never")}
    t0 = time.monotonic()
    out_dir = os.path.dirname(os.path.abspath(out))
    os.makedirs(out_dir, exist_ok=True)
    try:
        os.unlink(out)                                    # no reader may take a file of an earlier deployment for ours
    except FileNotFoundError:
        pass
    st, resp = call(node, "POST", "/v1/services", body)
    if st == 409:                                         # a service of this name is left over on the node: stop it, start ours
        log(f"service {name} exists on {node['name']}; stopping it first")
        call(node, "DELETE", f"/v1/services/{name}?grace_ms=10000", timeout=30)
        st, resp = call(node, "POST", "/v1/services", body)
    if st != 201:
        log(f"starting {name} on {node['name']} failed: {st} {resp[:300]!r}")
        return 1

    llm_addr, admin_addr = f"{addr}:{llm_port}", f"{addr}:{admin_port}"

    def died() -> bool:
        s = service_object(node, name)
        if s is None or s.get("state") in ("exited", "failed"):
            log(f"service {name} is gone or has ended ({s}); its log:\n{service_log_tail(node, name)}")
            return True
        return False

    # deploy.md Section 1: the endpoints file exists, with addresses that accept connections, before LoadModel has returned
    next_check = time.monotonic() + 1.0
    while not (tcp_ok(llm_addr) and tcp_ok(admin_addr)):
        if time.monotonic() - t0 > TCP_TIMEOUT:
            log(f"{llm_addr} and {admin_addr} do not accept connections after {TCP_TIMEOUT:.0f} s; log:\n{service_log_tail(node, name)}")
            return 1
        if time.monotonic() >= next_check:
            next_check = time.monotonic() + 1.0
            if died():
                return 1
        time.sleep(0.05)
    eps = {"services": {"llm": [llm_addr], "admin": [admin_addr], "metrics": [admin_addr]}}
    fd, tmp = tempfile.mkstemp(prefix=".endpoints-", dir=out_dir)
    with os.fdopen(fd, "w") as f:
        json.dump(eps, f, indent=2)
        f.write("\n")
    os.chmod(tmp, 0o644)
    os.replace(tmp, out)                                  # no reader sees a partial file
    log(f"endpoints written after {time.monotonic() - t0:.2f} s: {json.dumps(eps['services'])}")

    next_check = time.monotonic() + 1.0
    while get_status(admin_addr, "/readyz") != 200:
        if time.monotonic() - t0 > READY_TIMEOUT:
            log(f"not ready after {READY_TIMEOUT:.0f} s; log:\n{service_log_tail(node, name)}")
            return 1
        if time.monotonic() >= next_check:
            next_check = time.monotonic() + 1.0
            if died():
                return 1
        time.sleep(0.2)
    log(f"ready after {time.monotonic() - t0:.2f} s")
    return 0


# ----------------------------------------------------------------------------------------------------- status
def cmd_status(inv: dict) -> int:
    """One JSON line on stdout, exit 0 iff ready. Never raises: a broken inventory or a node agent that does not answer is 'not ready'."""
    svc_name, node_name, ready, detail = "f2ref", "", False, ""
    try:
        svc = load_service()
        svc_name = svc["name"]
        node = first_node(inv)
        node_name = node["name"]
        _, admin_port = pick_ports()
        s = service_object(node, svc_name, timeout=3)
        if s is None:
            detail = "the node agent does not know the service"
        elif s.get("state") != "running":
            detail = f"service state {s.get('state')}, exit code {s.get('exit_code')}"
        else:
            code = get_status(f"{node['address']}:{admin_port}", "/readyz", timeout=2)
            ready = code == 200
            detail = "/readyz 200" if ready else f"/readyz {code if code is not None else 'does not answer'}"
    except Exception as e:                                # the line must be printed whatever went wrong
        detail = f"{type(e).__name__}: {e}"
    line = {"ready": ready, "services": [{"name": svc_name, "node": node_name, "ready": ready, "detail": detail}]}
    print(json.dumps(line), flush=True)
    return 0 if ready else 1


# ----------------------------------------------------------------------------------------------------- down
def cmd_down(inv: dict) -> int:
    name = load_service()["name"]
    node = first_node(inv)
    try:
        st, body = call(node, "DELETE", f"/v1/services/{name}?grace_ms={DOWN_GRACE_MS}", timeout=DOWN_GRACE_MS / 1000 + 10)
    except urllib.error.URLError as e:
        if isinstance(e.reason, ConnectionRefusedError):  # nothing listens at the agent's address: nothing it started is running
            log(f"the node agent of {node['name']} refuses connections; nothing to stop")
            return 0
        log(f"stopping {name} on {node['name']} failed: {e}")
        return 1
    if st == 404:                                         # stopped already
        return 0
    if st != 200:
        log(f"stopping {name} on {node['name']} failed: {st} {body[:300]!r}")
        return 1
    try:
        final = json.loads(body)
        log(f"{name} stopped: state {final.get('state')}, exit code {final.get('exit_code')}")
    except ValueError:
        pass
    return 0


def main(argv: list | None = None) -> int:
    ap = argparse.ArgumentParser(prog="deployctl.py", description=__doc__.split("\n\n")[0])
    ap.add_argument("cmd", choices=["up", "status", "down"])
    ap.add_argument("--inventory", required=True)
    ap.add_argument("--out")
    a = ap.parse_args(argv)
    try:
        inv = json.loads(Path(a.inventory).read_text())
    except (OSError, ValueError) as e:
        if a.cmd == "status":
            print(json.dumps({"ready": False, "detail": f"cannot read the inventory: {e}"}), flush=True)
        else:
            log(f"cannot read the inventory {a.inventory}: {e}")
        return 1
    if a.cmd == "status":
        return cmd_status(inv)
    try:
        return cmd_up(inv, a.out) if a.cmd == "up" else cmd_down(inv)
    except (KeyError, IndexError, TypeError) as e:
        log(f"the inventory lacks something this tool needs: {type(e).__name__}: {e}")
        return 1
    except (OSError, urllib.error.URLError) as e:
        log(f"{a.cmd}: {type(e).__name__}: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
