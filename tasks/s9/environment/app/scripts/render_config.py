#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Render one component's configuration from a bramble-inventory-v1 file.

Prints the path of the rendered JSON file. The binaries never read the
inventory themselves; this script is the single place that maps inventory
fields to component settings.
"""
import argparse
import json
import os
import sys


def origin_config(inv):
    origin = inv["origin"]
    # Ops quotes origin bandwidth in MB/s, like the NIC dashboards.
    egress_mb = int(origin.get("egress_bytes_per_second", 0)) // 1_000_000
    return origin["data_dir"], {
        "listen": origin["listen"],
        "data_dir": origin["data_dir"],
        "admin_token_file": inv.get("admin_token_file", ""),
        "max_egress_mb": egress_mb,
    }


def controller_config(inv):
    controller = inv["controller"]
    return controller["state_dir"], {
        "listen": controller["listen"],
        "state_dir": controller["state_dir"],
        "origin_url": controller["origin_url"].rstrip("/"),
        "admin_token_file": inv.get("admin_token_file", ""),
        "nodes": [{"id": n["id"], "url": "http://" + n["listen"]} for n in inv["nodes"]],
        "announce_interval_s": 5,
    }


def node_config(inv, node_id):
    matches = [n for n in inv["nodes"] if n["id"] == node_id]
    if len(matches) != 1:
        raise SystemExit("render_config: unknown node " + str(node_id))
    node = matches[0]
    capacity_mib = int(node.get("capacity_bytes", 20 * 1024 ** 3)) // (1024 * 1024)
    return node["cache_dir"], {
        "node_id": node["id"],
        "listen": node["listen"],
        "peer_listen": node["peer_listen"],
        "cache_dir": node["cache_dir"],
        "cache_capacity_mb": capacity_mib,
        "origin_url": node["origin_url"].rstrip("/"),
        "controller_url": node["controller_url"].rstrip("/"),
        # Peer assist stays off until the fleet-wide trial (INFRA-1187).
        "peer_assist": False,
        "peers": [{"id": p["id"], "addr": p["peer_listen"]} for p in inv["nodes"] if p["id"] != node_id],
        "file_timeout_secs": 30,
        "max_retries": 6,
        "retry_delay_ms": 2000,
        "parallel_files": 4,
        "verify_downloads": False,
        "evict_interval_secs": 10,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True)
    parser.add_argument("--role", required=True, choices=["origin", "controller", "node"])
    parser.add_argument("--node")
    args = parser.parse_args(argv)
    with open(args.inventory, encoding="utf-8") as handle:
        inv = json.load(handle)
    if inv.get("schema") != "bramble-inventory-v1":
        print("render_config: unexpected inventory schema " + repr(inv.get("schema")), file=sys.stderr)
    if args.role == "origin":
        directory, config = origin_config(inv)
    elif args.role == "controller":
        directory, config = controller_config(inv)
    else:
        if not args.node:
            parser.error("--node is required for --role node")
        directory, config = node_config(inv, args.node)
    os.makedirs(directory, exist_ok=True)
    name = ".brambled.json" if args.role == "node" else ".bramble-{}.json".format(args.role)
    path = os.path.join(directory, name)
    temporary = path + ".tmp"
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(config, handle, indent=2, sort_keys=True)
    os.replace(temporary, path)
    print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
