#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""sdk-load for the Python client: JSON lines in, completions out, one shared client."""
import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import juniper  # noqa: E402
from testee import run_op  # noqa: E402
from juniper import JuniperError  # noqa: E402

LOCK = threading.Lock()


def emit(value):
    line = json.dumps(value, ensure_ascii=False)
    with LOCK:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()


def call(client, identifier, op, args):
    try:
        attempts, value = run_op(client, op, args)
        result = {"id": identifier, "result": "ok", "attempts": attempts, "value": value}
    except JuniperError as error:
        result = {"id": identifier, "result": "error", "code": error.code, "http_status": error.http_status,
                  "retryable": error.retryable, "attempts": error.attempts}
    emit({"id": identifier, "sdk_result": result})


def main():
    client = None
    pool = ThreadPoolExecutor(max_workers=96)
    pending = []
    for line in sys.stdin:
        if not line.strip():
            continue
        command = json.loads(line)
        if command["cmd"] == "connect":
            config = command["config"]
            client = juniper.Client(config["base_url"], config["api_key"], timeout_ms=int(config.get("timeout_ms", 30000)),
                                    max_retries=int(config.get("max_retries", 2)))
        elif command["cmd"] == "submit":
            pending.append(pool.submit(call, client, command["id"], command["op"], command.get("args", {})))
        elif command["cmd"] == "drain":
            for future in pending:
                future.result()
            emit({"drained": len(pending)})
            pending = []
    pool.shutdown(wait=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
