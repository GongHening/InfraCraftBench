#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""End-to-end smoke test against a running Heron deployment.

Submits a short legacy job (eight micro-batches of four samples) and waits for
it to finish. Prints a JSON list of {name, ok, message, seconds}.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import time
import urllib.error
import urllib.request


def call(base: str, method: str, path: str, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(base.rstrip("/") + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoints", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=1500.0)
    args = parser.parse_args()
    base = json.loads(args.endpoints.read_text())["controller_api"]
    rows = []

    def record(name, ok, message="", started=None):
        rows.append({"name": name, "ok": bool(ok), "message": message,
                     "seconds": 0.0 if started is None else time.monotonic() - started})

    started = time.monotonic()
    status, body = call(base, "POST", "/v1/jobs", {"name": "smoke-legacy", "seed": 11, "max_steps": 4,
                                                   "micro_batch_size": 4, "seq_len": 128, "keep_last": 2})
    record("submit_legacy_job", status == 201 and isinstance(body, dict) and body.get("job_id"),
           json.dumps(body), started)
    job_id = body.get("job_id") if isinstance(body, dict) else None
    status, body = call(base, "POST", "/v1/jobs", {"name": "smoke-bad", "seed": 1, "max_steps": 0,
                                                   "micro_batch_size": 4})
    record("reject_invalid_job", status == 400 and body.get("error", {}).get("code") == "INVALID_SPEC",
           json.dumps(body))
    if job_id:
        started = time.monotonic()
        state = None
        while time.monotonic() - started < args.timeout:
            status, body = call(base, "GET", "/v1/jobs/" + job_id)
            state = body.get("state") if status == 200 else None
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(2)
        record("legacy_job_succeeds", state == "SUCCEEDED", "final state %s" % state, started)
        status, body = call(base, "GET", "/v1/jobs/" + job_id + "/events")
        record("events_listed", status == 200 and len(body.get("events", [])) > 0, "status %d" % status)
    status, body = call(base, "GET", "/v1/jobs/j-000000000000")
    record("unknown_job_404", status == 404, "status %d" % status)
    print(json.dumps(rows))
    return 0 if all(row["ok"] for row in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
