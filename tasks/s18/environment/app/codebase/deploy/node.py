#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Per-node lifecycle for Osprey: start | stop | status.

Role and identity come from OSPREY_ROLE (controller|worker) and OSPREY_NODE_ID.
Daemons run in their own sessions; pid files live in /data/osprey/run.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
BIN = ROOT / "bin"
DATA = Path(os.environ.get("OSPREY_DATA_DIR", "/data/osprey"))
RUN = DATA / "run"
LOGS = DATA / "logs"
INVENTORY = os.environ.get("OSPREY_INVENTORY", "/etc/osprey/inventory.json")
CKPT_ROOT = os.environ.get("OSPREY_CKPT_ROOT", "/shared/osprey/ckpt")
CKPTD_SOCKET = "/tmp/osprey/ckptd.sock"


def role() -> str:
    value = os.environ.get("OSPREY_ROLE", "")
    if value not in ("controller", "worker"):
        raise SystemExit("set OSPREY_ROLE=controller|worker")
    return value


def node_id() -> str:
    return os.environ.get("OSPREY_NODE_ID") or socket.gethostname()


def components() -> dict[str, list[str]]:
    if role() == "controller":
        return {"ospreyd": [str(BIN / "ospreyd"), "-mode", "controller", "-listen", ":8080",
                            "-inventory", INVENTORY, "-state-dir", str(DATA / "controller"),
                            "-ckpt-root", CKPT_ROOT]}
    return {"ckptd": [str(BIN / "ckptd"), "--config", str(ROOT / "codebase/ckptd/ckptd.conf")],
            "agent": [str(BIN / "ospreyd"), "-mode", "agent", "-listen", ":8081", "-node-id", node_id(),
                      "-inventory", INVENTORY, "-ckpt-root", CKPT_ROOT, "-app-root", str(ROOT),
                      "-data-dir", str(DATA)]}


def pid_of(name: str) -> int | None:
    try:
        pid = int((RUN / f"{name}.pid").read_text())
    except (OSError, ValueError):
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None
    except PermissionError:
        pass
    return pid


def http_ok(url: str) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            return response.status == 200
    except OSError:
        return False


def ckptd_ok() -> bool:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(2)
            sock.connect(CKPTD_SOCKET)
            sock.sendall(struct.pack("<IBBHII", 0x5753504F, 4, 0, 0, 1, 0))
            header = sock.recv(16)
            return len(header) == 16 and header[4] == 0x84
    except OSError:
        return False


def probes() -> dict[str, bool]:
    if role() == "controller":
        return {"ospreyd": http_ok("http://127.0.0.1:8080/readyz")}
    return {"ckptd": ckptd_ok(), "agent": http_ok("http://127.0.0.1:8081/healthz")}


def start() -> int:
    RUN.mkdir(parents=True, exist_ok=True)
    LOGS.mkdir(parents=True, exist_ok=True)
    for name, command in components().items():
        if pid_of(name) is not None:
            continue
        with (LOGS / f"{name}.log").open("ab") as log:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                       start_new_session=True, cwd=str(DATA))
        (RUN / f"{name}.pid").write_text(str(process.pid))
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if all(probes().values()):
            return status()
        time.sleep(0.5)
    print(json.dumps({"node_id": node_id(), "ready": False, "probes": probes()}))
    return 1


def stop() -> int:
    for name in components():
        pid = pid_of(name)
        if pid is None:
            continue
        try:
            os.killpg(pid, signal.SIGTERM)
        except ProcessLookupError:
            continue
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and pid_of(name) is not None:
            time.sleep(0.2)
        if pid_of(name) is not None:
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        (RUN / f"{name}.pid").unlink(missing_ok=True)
    print(json.dumps({"node_id": node_id(), "stopped": True}))
    return 0


def status() -> int:
    checks = probes()
    pids = {name: pid_of(name) for name in components()}
    ready = all(checks.values()) and all(pid is not None for pid in pids.values())
    print(json.dumps({"node_id": node_id(), "role": role(), "ready": ready, "probes": checks,
                      "pids": sorted(pid for pid in pids.values() if pid is not None),
                      "writer_pid": pids.get("ckptd"), "agent_pid": pids.get("agent")}))
    return 0 if ready else 1


if __name__ == "__main__":
    actions = {"start": start, "stop": stop, "status": status}
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        raise SystemExit("usage: node.py start|stop|status")
    sys.exit(actions[sys.argv[1]]())
