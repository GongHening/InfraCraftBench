#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""rlpostctl starter (v0 command set). task/interfaces/sdk.md defines the v1 CLI contract."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
for candidate in (HERE, HERE.parent / "sdk" / "python"):
    if (candidate / "rlpost_sdk.py").is_file():
        sys.path.insert(0, str(candidate))
        break
import rlpost_sdk  # noqa: E402


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="rlpostctl")
    parser.add_argument("--endpoint", required=True, help="platform API base URL")
    parser.add_argument("--token-file", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    submit = commands.add_parser("submit")
    submit.add_argument("spec", type=Path)
    submit.add_argument("--idempotency-key")
    for name in ("get", "cancel", "resume"):
        commands.add_parser(name).add_argument("job_id")
    listing = commands.add_parser("list")
    listing.add_argument("--limit", type=int)
    try:
        args = parser.parse_args(argv)
    except SystemExit as exit_request:
        return 2 if exit_request.code else 0
    client = rlpost_sdk.Client({"base_url": args.endpoint, "token": args.token_file.read_text().strip()})
    try:
        if args.command == "submit":
            call = {"job": json.loads(args.spec.read_text())}
            if args.idempotency_key:
                call["idempotency_key"] = args.idempotency_key
            value, _, _ = client.call("submit", call)
        elif args.command == "get":
            value, _, _ = client.call("get_job", {"job_id": args.job_id})
        elif args.command in ("cancel", "resume"):
            value, _, _ = client.call(args.command, {"job_id": args.job_id})
        else:
            value, _, _ = client.call("list_jobs", {"limit": str(args.limit)} if args.limit else {})
    except rlpost_sdk.SDKError as error:
        print(json.dumps({"code": error.code, "retryable": error.retryable}), file=sys.stderr)
        return 1
    print(json.dumps(value))
    return 0


if __name__ == "__main__":
    sys.exit(main())
