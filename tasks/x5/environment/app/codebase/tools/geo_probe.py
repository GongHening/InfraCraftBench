#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Development probe: a route-following writer plus region-direct writers, printing gaps and refusals.

It imitates the shape of the evaluator's writers (task/workload/README.md) for local experiments with
switchover and failover. It is a development aid: its output is not evidence and its algorithm is not the
evaluator's implementation.

    python3 codebase/tools/geo_probe.py --endpoints endpoints.json --tenant-key KEY --seconds 120
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request


def call(method: str, url: str, key: str, body: bytes | None = None, headers: dict | None = None, timeout=2.0):
    request = urllib.request.Request(url, data=body, method=method)
    request.add_header("Authorization", "Bearer " + key)
    for name, value in (headers or {}).items():
        request.add_header(name, value)
    started = time.monotonic()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers), response.read(), started, time.monotonic()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers), error.read(), started, time.monotonic()
    except OSError as error:
        return None, {}, str(error).encode(), started, time.monotonic()


class Writer(threading.Thread):
    def __init__(self, name: str, endpoints: dict, key: str, rate: float, fixed_region: str | None, stop: threading.Event):
        super().__init__(daemon=True)
        self.name_, self.endpoints, self.key, self.rate, self.fixed, self.stop = name, endpoints, key, rate, fixed_region, stop
        self.primary = "east"
        self.acks: list[tuple[float, str, str]] = []
        self.refusals: dict[str, int] = {}

    def refresh(self) -> None:
        for region in ("east", "west"):
            status, _, body, _, _ = call("GET", self.endpoints[region]["api"][0] + "/geo/v1/routes", self.key)
            if status == 200:
                try:
                    self.primary = json.loads(body)["primary"]
                    return
                except (ValueError, KeyError):
                    continue

    def run(self) -> None:
        seq = 0
        self.refresh()
        while not self.stop.is_set():
            region = self.fixed or self.primary
            payload = ("geo-probe %s %d %s\n" % (self.name_, seq, os.urandom(8).hex())).encode()
            url = "%s/api/v1/objects/probe/geo-probe/%s/%08d" % (self.endpoints[region]["api"][0], self.name_, seq)
            status, headers, body, _, ended = call("PUT", url, self.key, payload, {
                "X-Content-SHA256": hashlib.sha256(payload).hexdigest(), "Idempotency-Key": "%s-%d" % (self.name_, seq)})
            if status is not None and 200 <= status < 300:
                self.acks.append((ended, region, headers.get("X-Geo-Epoch", "?")))
            else:
                code = str(status)
                try:
                    code = json.loads(body)["error"]["code"]
                except (ValueError, KeyError, TypeError):
                    pass
                self.refusals[code] = self.refusals.get(code, 0) + 1
                if self.fixed is None:
                    self.refresh()
            seq += 1
            time.sleep(1.0 / self.rate)

    def report(self) -> dict:
        gaps = [b[0] - a[0] for a, b in zip(self.acks, self.acks[1:])]
        epochs = sorted({(region, epoch) for _, region, epoch in self.acks})
        return {"writer": self.name_, "acknowledged": len(self.acks), "max_gap_s": round(max(gaps), 3) if gaps else None,
                "epochs_by_region": epochs, "refusals": self.refusals}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--endpoints", required=True, help="endpoints document written by deploy.sh up")
    parser.add_argument("--tenant-key", required=True)
    parser.add_argument("--seconds", type=float, default=60.0)
    args = parser.parse_args(argv)
    endpoints = json.loads(open(args.endpoints, encoding="utf-8").read())["regions"]
    stop = threading.Event()
    writers = [Writer("routed", endpoints, args.tenant_key, 4.0, None, stop),
               Writer("direct-east", endpoints, args.tenant_key, 1.0, "east", stop),
               Writer("direct-west", endpoints, args.tenant_key, 1.0, "west", stop)]
    for writer in writers:
        writer.start()
    try:
        time.sleep(args.seconds)
    except KeyboardInterrupt:
        pass
    stop.set()
    for writer in writers:
        writer.join(timeout=5)
    json.dump([writer.report() for writer in writers], sys.stdout, indent=2)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
