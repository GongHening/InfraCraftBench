#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""tidectl: operator CLI for Tidewater 1.5."""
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
            return response.status, json.load(response), None
    except urllib.error.HTTPError as error:
        try:
            doc = json.load(error)
            return error.code, doc, error.headers.get("x-tide-primary")
        except ValueError:
            return error.code, {"code": "UNKNOWN", "message": str(error)}, None


def route(endpoints, method, path, body=None):
    pending = list(endpoints["meta"])
    known = set(pending)
    tried = set()
    for _ in range(2 * len(pending)):
        if not pending:
            break
        base = pending.pop(0)
        tried.add(base)
        try:
            status, doc, hint = call(base, method, path, body)
        except OSError:
            continue
        if doc.get("code") == "NOT_PRIMARY" or (
                path == "/admin/v1/cluster" and status == 200 and doc.get("role") != "primary"):
            if hint in known and hint not in tried:
                pending.insert(0, hint)
            continue
        return status, doc
    return None, {"code": "NO_PRIMARY", "message": "no reachable metadata primary"}


def show(args, status, doc):
    if args.json:
        print(json.dumps(doc))
    elif status is None:
        print(doc["message"], file=sys.stderr)
    elif status >= 400:
        print(f"error {status}: {doc.get('code')} {doc.get('message', '')}")
    else:
        print(json.dumps(doc, indent=2, sort_keys=True))
    return 4 if status is None else 3 if status >= 400 else 0


def object_id(value):
    if not value.isascii() or not value.isdecimal() or int(value) >= 1 << 64:
        raise argparse.ArgumentTypeError("expected an unsigned 64-bit object id")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(prog="tidectl")
    parser.add_argument("--endpoints", required=True)
    parser.add_argument("--json", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    sub.add_parser("space")
    layout = sub.add_parser("layout")
    layout.add_argument("--object", required=True, type=object_id)
    migration = sub.add_parser("migration")
    migration.add_argument("action", choices=["status", "pause", "resume"])
    migrate = sub.add_parser("migrate")
    migrate.add_argument("--object", required=True, type=object_id)
    migrate.add_argument("--force-cold", action="store_true")
    rollback = sub.add_parser("rollback")
    rollback.add_argument("--object", required=True, type=object_id)
    args = parser.parse_args(argv)
    with open(args.endpoints) as stream:
        endpoints = json.load(stream)
    method, body = "GET", None
    if args.command == "status":
        path = "/admin/v1/cluster"
    elif args.command == "space":
        path = "/admin/v1/space"
    elif args.command == "migration":
        path = "/admin/v1/migration"
        if args.action != "status":
            method = "POST"
            body = {"state": {"pause": "paused", "resume": "running"}[args.action]}
    else:
        path = f"/admin/v1/objects/{args.object}/{args.command}"
        if args.command != "layout":
            method, body = "POST", {}
            if args.command == "migrate" and args.force_cold:
                body["force_cold"] = True
    return show(args, *route(endpoints, method, path, body))


if __name__ == "__main__":
    sys.exit(main())
