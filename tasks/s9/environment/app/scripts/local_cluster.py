#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Development launcher: start/stop every inventory component on this host."""
import argparse
import json
import os
import secrets
import signal
import subprocess
import sys
import time
import urllib.request


def components(inv):
    yield "origin", "origin", None, inv["origin"]["listen"]
    yield "controller", "controller", None, inv["controller"]["listen"]
    for node in inv["nodes"]:
        yield node["id"], "node", node["id"], node["listen"]


def ready(address):
    try:
        with urllib.request.urlopen("http://{}/healthz".format(address), timeout=1) as response:
            return response.status == 200 and json.load(response).get("ready") is True
    except (OSError, ValueError):
        return False


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def up(args):
    with open(args.inventory, encoding="utf-8") as handle:
        inv = json.load(handle)
    state = os.path.abspath(args.state_dir)
    os.makedirs(os.path.join(state, "pids"), exist_ok=True)
    os.makedirs(os.path.join(state, "logs"), exist_ok=True)
    deploy = os.path.join(args.base, "deploy.sh")
    started = []
    for ident, role, node, address in components(inv):
        command = ["bash", deploy, "--inventory", os.path.abspath(args.inventory), "--role", role]
        if node:
            command += ["--node", node]
        log = open(os.path.join(state, "logs", ident + ".log"), "ab")
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        log.close()
        with open(os.path.join(state, "pids", ident + ".pid"), "w", encoding="utf-8") as handle:
            handle.write(str(process.pid) + "\n")
        started.append((ident, address, process))
    deadline = time.monotonic() + 28
    pending = {ident: address for ident, address, _ in started}
    while pending and time.monotonic() < deadline:
        for ident, address in list(pending.items()):
            if ready(address):
                del pending[ident]
        failed = [ident for ident, _, process in started if process.poll() is not None]
        if failed:
            print("local_cluster: exited during startup: " + ", ".join(failed), file=sys.stderr)
            down(argparse.Namespace(state_dir=state))
            return 1
        time.sleep(0.2)
    if pending:
        print("local_cluster: not ready: " + ", ".join(sorted(pending)), file=sys.stderr)
        down(argparse.Namespace(state_dir=state))
        return 1
    endpoints = {"origin": "http://" + inv["origin"]["listen"],
                 "controller": "http://" + inv["controller"]["listen"],
                 "nodes": {n["id"]: "http://" + n["listen"] for n in inv["nodes"]}}
    with open(os.path.join(state, "endpoints.json"), "w", encoding="utf-8") as handle:
        json.dump(endpoints, handle, indent=2)
    return 0


def down(args):
    pid_dir = os.path.join(args.state_dir, "pids")
    if not os.path.isdir(pid_dir):
        return 0
    pids = {}
    for name in os.listdir(pid_dir):
        try:
            with open(os.path.join(pid_dir, name), encoding="utf-8") as handle:
                pids[name] = int(handle.read().strip())
        except (OSError, ValueError):
            continue
    for pid in pids.values():
        for target in (lambda: os.killpg(pid, signal.SIGTERM), lambda: os.kill(pid, signal.SIGTERM)):
            try:
                target()
                break
            except (ProcessLookupError, PermissionError):
                continue
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and any(alive(pid) for pid in pids.values()):
        time.sleep(0.2)
    for pid in pids.values():
        if alive(pid):
            try:
                os.killpg(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
    for name in pids:
        try:
            os.remove(os.path.join(pid_dir, name))
        except OSError:
            pass
    return 1 if any(alive(pid) for pid in pids.values()) else 0


def make_inventory(args):
    root = os.path.abspath(args.dir)
    os.makedirs(root, exist_ok=True)
    token_file = os.path.join(root, "admin.token")
    with open(token_file, "w", encoding="utf-8") as handle:
        handle.write(secrets.token_hex(16) + "\n")
    port = args.base_port
    nodes = []
    ids = ["n{:02d}".format(i + 1) for i in range(args.nodes)]
    for index, ident in enumerate(ids):
        nodes.append({"id": ident, "listen": "127.0.0.1:{}".format(port + 100 + index),
                      "peer_listen": "127.0.0.1:{}".format(port + 200 + index),
                      "cache_dir": os.path.join(root, "cache", ident), "capacity_bytes": 2 * 1024 ** 3,
                      "origin_url": "http://127.0.0.1:{}".format(port),
                      "controller_url": "http://127.0.0.1:{}".format(port + 1)})
    for node in nodes:
        node["peers"] = {other["id"]: "http://" + other["peer_listen"] for other in nodes if other is not node}
    inventory = {"schema": "bramble-inventory-v1", "cluster_id": "dev-" + secrets.token_hex(4),
                 "admin_token_file": token_file,
                 "origin": {"id": "origin", "listen": "127.0.0.1:{}".format(port),
                            "data_dir": os.path.join(root, "origin"), "egress_bytes_per_second": 0},
                 "controller": {"id": "controller", "listen": "127.0.0.1:{}".format(port + 1),
                                "state_dir": os.path.join(root, "controller"),
                                "origin_url": "http://127.0.0.1:{}".format(port), "event_webhook": ""},
                 "nodes": nodes}
    path = os.path.join(root, "inventory.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(inventory, handle, indent=2)
    print(path)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    p_up = sub.add_parser("up")
    p_up.add_argument("--inventory", required=True)
    p_up.add_argument("--state-dir", required=True)
    p_up.add_argument("--base", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    p_down = sub.add_parser("down")
    p_down.add_argument("--state-dir", required=True)
    p_inv = sub.add_parser("make-inventory")
    p_inv.add_argument("--dir", required=True)
    p_inv.add_argument("--nodes", type=int, default=4)
    p_inv.add_argument("--base-port", type=int, default=17000)
    args = parser.parse_args(argv)
    return {"up": up, "down": down, "make-inventory": make_inventory}[args.action](args)


if __name__ == "__main__":
    sys.exit(main())
