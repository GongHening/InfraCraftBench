#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""up / status / down of the F2 reference through the node agents (standard library only: the deployer has bash, coreutils, curl and
python3, no compiler).

Two kinds of node-agent services make up a deployment. "gateway", on the first node without a device, serves the three endpoints of
deploy.md Section 6 for all of it: llm on one port, admin and metrics on the next. "worker", on every node with a device, drives that
device for the gateway, on a third port. All they need comes from the inventory (addresses, sockets, model, tenants) and from params.json
(the reserved ports). status and down work out the same plan from the inventory; no file that an earlier call wrote is read.

  deployctl.py up     --inventory FILE --out FILE   start what does not run yet; write the endpoints file as soon as its addresses accept
                                                    connections, before any worker loads the model; then wait until /readyz answers 200
  deployctl.py status --inventory FILE              one JSON line on stdout; exit 0 if and only if the server is ready
  deployctl.py down   --inventory FILE              stop every service (SIGTERM to its process group, 60 s of grace)

Every log line goes to stderr; stdout carries the status line and nothing else."""
from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable, NamedTuple

ROOT = Path(__file__).resolve().parent.parent   # the work tree, $IDD_APP_DIR
BIN = ".idd-build/bin/"                         # the node agent resolves it against $IDD_APP_DIR
FIRST_PORT = 8000
PREFILL_CHUNK = 256                             # tokens in a Step: it then takes 24 to 35 ms, and no stream waits longer for its next token
TCP_TIMEOUT = 120.0                             # up: seconds until the gateway accepts connections
READY_TIMEOUT = 540.0                           # up: seconds until /readyz is 200 (the limit of up is 10 minutes)
MAX_CRASHES = 3                                 # up gives up on a service that the node agent has restarted so often meanwhile
GRACE_MS = 60000                                # the largest grace period of the node agent (deploy.md Section 8)
ALIVE = ("running", "backoff")                  # the states of a service that the node agent looks after

# The node agents and the server are reached directly, whatever proxy variables the environment of the deployer carries.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Failed(Exception):
    """The command cannot do what it should; the message says why."""


TROUBLE = (OSError, ValueError, LookupError, TypeError, http.client.HTTPException, Failed)  # what a bad inventory or network can raise


def log(msg: str) -> None:
    print(f"deployctl: {msg}", file=sys.stderr, flush=True)


# ----------------------------------------------------------------------------------------------------- what runs where
class Service(NamedTuple):
    node: dict
    name: str
    command: list
    env: dict

    def __str__(self) -> str:
        return f"{self.name} on {self.node['name']}"


class Plan(NamedTuple):
    gateway: Service
    workers: list
    llm: str            # the address of the chat completion API
    admin: str          # the address of the admin API and of /metrics

    @property
    def services(self) -> list:
        return [self.gateway, *self.workers]


def pick_ports(n: int) -> list:
    """The first n ports from 8000 on that params.json does not reserve."""
    reserved = json.loads((ROOT / "params.json").read_text())["reserved"]["ports"]
    return [p for p in range(FIRST_PORT, FIRST_PORT + n + len(reserved)) if p not in reserved][:n]


def make_plan(inv: dict) -> Plan:
    nodes, model = inv["nodes"], inv["models"][0]
    llm_port, admin_port, worker_port = pick_ports(3)
    hosts = [n for n in nodes if n.get("devices")]
    if not hosts:
        raise Failed("no node of the inventory has a device")
    front = next((n for n in nodes if not n.get("devices")), nodes[0])
    llm, admin = f"{front['address']}:{llm_port}", f"{front['address']}:{admin_port}"
    workers = [{"node": n["name"], "addr": f"{n['address']}:{worker_port}"} for n in hosts]
    # Leave room for native tokenizer buffers, stacks and other RSS outside
    # Go's soft memory limit, even if a local deployment co-locates services.
    budget = json.loads((ROOT / "params.json").read_text())["limits"]["rss_budget_bytes"]

    def runtime_env(node: dict) -> dict:
        processes = 2 if node is front and node.get("devices") else 1
        env = {"GOMEMLIMIT": f"{(budget * 2 // (3 * processes)) >> 20}MiB"}
        if node.get("cpus"):
            env["GOMAXPROCS"] = str(node["cpus"])
        return env

    return Plan(
        gateway=Service(front, "gateway",
                        [BIN + "f2ref-gateway", "--listen", llm, "--admin-listen", admin, "--model-id", model["id"]],
                        {**runtime_env(front), "F2REF_WORKERS": json.dumps(workers),
                         "F2REF_TENANTS": json.dumps(inv["config"]["tenants"])}),
        workers=[Service(n, "worker",
                         [BIN + "f2ref-worker", "--listen", w["addr"], "--device-socket", n["devices"][0]["socket"],
                          "--model-id", model["id"], "--model-path", model["path"], "--prefill-chunk", str(PREFILL_CHUNK)],
                         runtime_env(n))
                 for n, w in zip(hosts, workers)],
        llm=llm, admin=admin)


# ----------------------------------------------------------------------------------------------------- the node agents and the server
def call(node: dict, method: str, path: str, body: dict | None = None, timeout: float = 10.0) -> tuple:
    """One request to the agent of a node: (status, body bytes). A 4xx or 5xx answer is a result; a transport error is raised."""
    req = urllib.request.Request(node["agent_url"].rstrip("/") + path, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + node["agent_token"], "Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def look_up(s: Service) -> dict | None:
    """What the node agent says about the service, None if it does not know it."""
    st, body = call(s.node, "GET", f"/v1/services/{s.name}", timeout=3)
    if st == 404:
        return None
    if st != 200:
        raise Failed(f"asking for {s} failed: {st} {body[:300]!r}")
    return json.loads(body)


def log_tail(s: Service, lines: int = 50) -> str:
    try:
        st, body = call(s.node, "GET", f"/v1/services/{s.name}/logs?tail={lines}", timeout=5)
        return body.decode("utf-8", "replace") if st == 200 else f"(no log: the node agent answered {st})"
    except TROUBLE as e:                                  # a diagnostic, never a reason to fail differently
        return f"(no log: {e})"


def start(s: Service) -> int:
    """Start the service unless it runs already; returns how often the node agent has restarted it so far."""
    body = {"name": s.name, "command": s.command, "env": s.env, "restart": "on-failure"}
    st, resp = call(s.node, "POST", "/v1/services", body)
    if st == 409:                                         # the name exists, also when the service has ended
        known = look_up(s)
        if known and known["state"] in ALIVE:
            return known["restarts"]
        stop(s)
        st, resp = call(s.node, "POST", "/v1/services", body)
    if st != 201:
        raise Failed(f"starting {s} failed: {st} {resp[:300]!r}")
    log(f"{s} started")
    return 0


def stop(s: Service) -> None:
    try:
        st, body = call(s.node, "DELETE", f"/v1/services/{s.name}?grace_ms={GRACE_MS}", timeout=GRACE_MS / 1000 + 10)
    except urllib.error.URLError as e:
        if isinstance(e.reason, ConnectionRefusedError):  # the node is down, and nothing runs there
            log(f"the agent of {s.node['name']} refuses connections; nothing to stop")
            return
        raise
    if st not in (200, 404):
        raise Failed(f"stopping {s} failed: {st} {body[:300]!r}")


def get_status(addr: str, path: str, timeout: float = 2.0) -> int | None:
    """The status code of GET http://addr/path, None if nothing answers."""
    try:
        with OPENER.open(f"http://{addr}{path}", timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except (OSError, http.client.HTTPException):
        return None


def tcp_ok(addr: str) -> bool:
    host, port = addr.rsplit(":", 1)
    try:
        socket.create_connection((host, int(port)), timeout=1).close()
        return True
    except OSError:
        return False


# ----------------------------------------------------------------------------------------------------- up, status, down
def up(plan: Plan, out: Path) -> None:
    begin = time.monotonic()
    endpoints = {"services": {"llm": [plan.llm], "admin": [plan.admin], "metrics": [plan.admin]}}
    text = json.dumps(endpoints, indent=2) + "\n"
    out.parent.mkdir(parents=True, exist_ok=True)
    if not (out.exists() and out.read_text() == text):
        out.unlink(missing_ok=True)                       # no reader may take the file of another deployment for ours
    started = [(plan.gateway, start(plan.gateway))]
    wait_until(lambda: tcp_ok(plan.llm) and tcp_ok(plan.admin), TCP_TIMEOUT, "the gateway does not accept connections", started)
    write_file(out, text)
    log(f"endpoints written after {time.monotonic() - begin:.2f} s")
    with ThreadPoolExecutor() as pool:
        started += zip(plan.workers, pool.map(start, plan.workers))
    wait_until(lambda: get_status(plan.admin, "/readyz") == 200, READY_TIMEOUT, "the server is not ready", started)
    log(f"ready after {time.monotonic() - begin:.2f} s")


def wait_until(reached: Callable[[], bool], timeout: float, trouble: str, started: list) -> None:
    """Wait for reached(). started has the services that this depends on, each with its number of restarts at the beginning: when one of
    them has ended or crashes again and again, there is nothing to wait for."""
    deadline = time.monotonic() + timeout
    next_look = time.monotonic() + 1.0
    while not reached():
        if time.monotonic() > deadline:
            raise Failed(f"{trouble} after {timeout:.0f} s; the logs:\n" + "\n".join(f"{s}:\n{log_tail(s)}" for s, _ in started))
        if time.monotonic() >= next_look:
            next_look = time.monotonic() + 1.0
            for s, restarts in started:
                known = look_up(s)
                if not known or known["state"] not in ALIVE or known["restarts"] - restarts >= MAX_CRASHES:
                    raise Failed(f"{trouble}: {s} has ended or keeps crashing ({known}); its log:\n{log_tail(s)}")
        time.sleep(0.05)


def write_file(path: Path, text: str) -> None:
    """Write the file so that no reader sees a part of it."""
    fd, tmp = tempfile.mkstemp(prefix=".endpoints-", dir=path.parent)
    with os.fdopen(fd, "w") as f:
        f.write(text)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def status(plan: Plan) -> dict:
    """The status line: ready if every service runs and the gateway says that every replica has the model on its device."""
    def look(s: Service) -> dict:
        try:
            known = look_up(s)
            detail = known["state"] if known else "unknown to the node agent"
        except TROUBLE as e:
            detail = f"{type(e).__name__}: {e}"
        return {"name": s.name, "node": s.node["name"], "ready": detail == "running", "detail": detail}

    with ThreadPoolExecutor() as pool:
        services = list(pool.map(look, plan.services))
    code = get_status(plan.admin, "/readyz")
    return {"ready": code == 200 and all(s["ready"] for s in services), "services": services,
            "detail": f"/readyz {'does not answer' if code is None else code}"}


def down(plan: Plan) -> None:
    with ThreadPoolExecutor() as pool:                    # the gateway needs the workers until its last request is answered
        list(pool.map(stop, plan.services))


def main(argv: list | None = None) -> int:
    ap = argparse.ArgumentParser(prog="deployctl.py", allow_abbrev=False, description=(__doc__ or "").split("\n\n")[0])
    ap.add_argument("cmd", choices=["up", "status", "down"])
    ap.add_argument("--inventory", type=Path, required=True)
    ap.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    if a.cmd == "up" and a.out is None:
        ap.error("up needs --out")
    if a.cmd != "up" and a.out is not None:
        ap.error("--out is only valid for up")
    try:
        plan = make_plan(json.loads(a.inventory.read_text()))
        if a.cmd == "status":
            line = status(plan)
            print(json.dumps(line), flush=True)
            return 0 if line["ready"] else 1
        up(plan, a.out) if a.cmd == "up" else down(plan)
        return 0
    except TROUBLE as e:
        reason = f"{type(e).__name__}: {e}"
        log(f"{a.cmd}: {reason}")
        if a.cmd == "status":                             # the line is there whatever went wrong
            print(json.dumps({"ready": False, "detail": reason}), flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
