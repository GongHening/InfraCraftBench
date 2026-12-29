#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""tidectl: operator CLI for Tidewater 1.4."""
import argparse
import json
import sys
import urllib.error
import urllib.request


def call(base, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"} if data else {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        try:
            return error.code, json.load(error)
        except ValueError:
            return error.code, {"code": "UNKNOWN", "message": str(error)}


def primary(endpoints):
    for base in endpoints["meta"]:
        try:
            status, doc = call(base, "GET", "/admin/v1/cluster")
        except OSError:
            continue
        if status == 200 and doc.get("role") == "primary":
            return base
    return endpoints["meta"][0]


def show(args, status, doc):
    if args.json:
        print(json.dumps(doc))
    elif status >= 400:
        print(f"error {status}: {doc.get('code')} {doc.get('message', '')}")
    else:
        print(json.dumps(doc, indent=2, sort_keys=True))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(prog="tidectl")
    parser.add_argument("--endpoints", required=True)
    parser.add_argument("--json", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    sub.add_parser("space")
    layout = sub.add_parser("layout")
    layout.add_argument("--object", required=True)
    migration = sub.add_parser("migration")
    migration.add_argument("action", choices=["status", "enable", "disable"])
    args = parser.parse_args(argv)
    with open(args.endpoints) as stream:
        endpoints = json.load(stream)
    base = primary(endpoints)
    if args.command == "status":
        return show(args, *call(base, "GET", "/admin/v1/cluster"))
    if args.command == "space":
        return show(args, *call(base, "GET", "/admin/v1/space"))
    if args.command == "layout":
        return show(args, *call(base, "GET", f"/admin/v1/objects/{args.object}/layout"))
    if args.action == "status":
        return show(args, *call(base, "GET", "/admin/v1/migration"))
    # 1.4 reads the ec-migrate switch from each metadata member's inventory entry.
    print("set nodes[].features.ec_migrate in the inventory and restart the metadata members", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
