#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Command-line client for the rlpost v1 HTTP API."""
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
    for name in ("list", "versions", "events"):
        listing = commands.add_parser(name)
        if name != "list":
            listing.add_argument("job_id")
        if name == "list":
            listing.add_argument("--cursor")
        elif name == "events":
            listing.add_argument("--after-seq", type=int)
        else:
            listing.add_argument("--after", type=int)
        listing.add_argument("--all", action="store_true", dest="all_pages", default=None)
        listing.add_argument("--limit", type=int)
    generate = commands.add_parser("generate")
    generate.add_argument("job_id")
    generate.add_argument("--version", required=True)
    generate.add_argument("--prompt-id", required=True, type=int)
    generate.add_argument("--sample-index", required=True, type=int)
    args = vars(parser.parse_args(argv))
    command = args.pop("command")
    endpoint = args.pop("endpoint")
    try:
        token = args.pop("token_file").read_text().strip()
        if command == "submit":
            args["job"] = json.loads(args.pop("spec").read_text())
        if command == "generate" and args["version"] != "latest":
            args["version"] = int(args["version"])
        client = rlpost_sdk.Client({"base_url": endpoint, "token": token})
        operation = {"get": "get_job", "list": "list_jobs"}.get(command, command)
        value, _, _ = client.call(operation, {k: v for k, v in args.items() if v is not None})
    except (OSError, ValueError):
        parser.error("invalid file or command argument")
    except rlpost_sdk.SDKError as error:
        print(json.dumps({"code": error.code, "retryable": error.retryable, "http_status": error.http_status}), file=sys.stderr)
        if error.http_status == 0:
            return 3 if error.code in {"CONNECTION", "TIMEOUT"} else 2
        return 1
    print(json.dumps(value))
    return 0


if __name__ == "__main__":
    sys.exit(main())
