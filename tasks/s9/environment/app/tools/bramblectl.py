#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Operator CLI: publish a weights directory and drive rollouts.

  bramblectl.py publish --origin URL --token-file F --model M --version V DIR
  bramblectl.py rollout --controller URL --model M --version V [--wait]
  bramblectl.py status  --controller URL [ROLLOUT]
  bramblectl.py nodes   --controller URL
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request


def request(method, url, body=None, headers=None, timeout=600):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            return error.code, json.loads(raw) if raw else None
        except ValueError:
            return error.code, {"code": "HTTP", "message": raw[:200].decode(errors="replace")}


def publish(args):
    with open(args.token_file, encoding="utf-8") as handle:
        token = handle.read().rstrip("\r\n")
    headers = {"X-Bramble-Admin-Token": token}
    names = sorted(n for n in os.listdir(args.directory) if os.path.isfile(os.path.join(args.directory, n)))
    for name in names:
        if name == "MANIFEST.json":
            continue
        with open(os.path.join(args.directory, name), "rb") as handle:
            data = handle.read()
        url = "{}/v1/models/{}/versions/{}/files/{}".format(args.origin.rstrip("/"), args.model, args.version, name)
        status, body = request("PUT", url, data, headers)
        if status != 201:
            print("upload {} failed: {} {}".format(name, status, body), file=sys.stderr)
            return 1
        print("uploaded {} ({} bytes)".format(name, body["bytes"]))
    url = "{}/v1/models/{}/versions/{}/seal".format(args.origin.rstrip("/"), args.model, args.version)
    status, body = request("POST", url, b"", headers)
    print(json.dumps(body, indent=2))
    return 0 if status == 200 else 1


def rollout(args):
    url = args.controller.rstrip("/") + "/v1/rollouts"
    payload = json.dumps({"model": args.model, "version": args.version}).encode()
    status, body = request("POST", url, payload, {"Content-Type": "application/json"})
    print(json.dumps(body, indent=2))
    if status != 201:
        return 1
    if not args.wait:
        return 0
    while True:
        time.sleep(2)
        status, body = request("GET", "{}/{}".format(url, body["id"]))
        states = {}
        for node in body.get("nodes", []):
            states[node["state"]] = states.get(node["state"], 0) + 1
        print("{} {}".format(body.get("state"), json.dumps(states, sort_keys=True)))
        if body.get("state") in ("completed", "failed", "rolled_back"):
            return 0 if body["state"] == "completed" else 1


def status(args):
    base = args.controller.rstrip("/") + "/v1/rollouts"
    code, body = request("GET", base + ("/" + args.rollout if args.rollout else ""))
    print(json.dumps(body, indent=2))
    return 0 if code == 200 else 1


def nodes(args):
    code, body = request("GET", args.controller.rstrip("/") + "/v1/nodes")
    print(json.dumps(body, indent=2))
    return 0 if code == 200 else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("publish")
    p.add_argument("--origin", required=True)
    p.add_argument("--token-file", required=True)
    p.add_argument("--model", required=True)
    p.add_argument("--version", required=True)
    p.add_argument("directory")
    p = sub.add_parser("rollout")
    p.add_argument("--controller", required=True)
    p.add_argument("--model", required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--wait", action="store_true")
    p = sub.add_parser("status")
    p.add_argument("--controller", required=True)
    p.add_argument("rollout", nargs="?")
    p = sub.add_parser("nodes")
    p.add_argument("--controller", required=True)
    args = parser.parse_args(argv)
    return {"publish": publish, "rollout": rollout, "status": status, "nodes": nodes}[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
