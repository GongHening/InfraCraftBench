#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exec one inventory process: deploy.sh --inventory FILE --process ID."""
import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def command_for(inventory_path, inventory, proc):
    role = proc["role"]
    address = f"{proc['host']}:{proc.get('port', 0)}"
    http = f"{proc['host']}:{proc['http_port']}"
    if role == "kv":
        peers = ",".join(f"{p['replica']}={p['host']}:{p['port']}" for p in inventory["processes"]
                         if p["role"] == "kv" and p["shard"] == proc["shard"])
        return [str(ROOT / "bin/latkv"), "--shard", str(proc["shard"]), "--replica", str(proc["replica"]),
                "--listen", address, "--http", http, "--data", proc["data_dir"], "--peers", peers]
    if role == "meta":
        return [str(ROOT / "bin/latmeta"), "--inventory", str(inventory_path), "--id", proc["id"]]
    if role == "chunk":
        return [str(ROOT / "bin/chunkd"), "--id", proc["id"], "--listen", address, "--http", http,
                "--volume", proc["volume"]]
    if role == "gc":
        return [sys.executable, str(ROOT / "ops/latgc/latgc"), "daemon", "--inventory", str(inventory_path),
                "--process", proc["id"]]
    raise SystemExit(f"launch: unknown role {role}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--process", required=True)
    args = parser.parse_args()
    inventory_path = args.inventory.resolve()
    inventory = json.loads(inventory_path.read_text())
    proc = next((p for p in inventory["processes"] if p["id"] == args.process), None)
    if proc is None:
        raise SystemExit(f"launch: no process {args.process} in {inventory_path}")
    for key in ("data_dir", "volume"):
        if proc.get(key):
            os.makedirs(proc[key], exist_ok=True)
    argv = command_for(inventory_path, inventory, proc)
    os.execv(argv[0], argv)


if __name__ == "__main__":
    main()
