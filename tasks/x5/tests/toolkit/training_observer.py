#!/usr/bin/env python3
"""Submit the plan's W2 job and observe both regional attempts and checkpoint groups."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import time
from urllib.parse import urlencode

from capture import Artifacts
from case_clients import Client, ObservationUnavailable, REGIONS
from inventory import write_private


class TrainingObserver:
    def __init__(self, client, tenant):
        self.client, self.sink = client, client.sink
        self.tenant, self.token = tenant, client.tenants[tenant]
        self.first = {region: {} for region in REGIONS}
        self.seen = {region: set() for region in REGIONS}

    def call(self, region, method, path, *, payload=None, headers=None, name="job-observer", timeout_s=3):
        return self.client.call(region, "api", self.token, method, path, payload=payload, headers=headers,
                                name=name, timeout_s=timeout_s)

    def start(self, region, seed, training, dataset):
        request = {
            "dataset": dataset, "seed": str(seed), "max_steps": training["max_steps"],
            "world_size": training["world_size"],
            "checkpoint": {"interval_steps": training["checkpoint_interval_steps"],
                           "keep_last": training["keep_last"]},
        }
        record, response = self.call(region, "POST", "/api/v1/jobs", payload=request,
                                     headers={"Idempotency-Key": f"x5-job-{seed}"}, timeout_s=30)
        if record["status"] != 201 or record["transport"] is not None:
            raise ObservationUnavailable(f"job submission did not succeed: {record['id']}")
        result = json.loads(response)
        row = {"id": result["id"], "tenant": self.tenant, "seed": seed, "world_size": request["world_size"],
               "max_steps": request["max_steps"], **request["checkpoint"], "submit_http_id": record["id"]}
        destination = self.sink.root / "job.json"
        pending = destination.with_suffix(".pending")
        write_private(pending, row)
        try:
            os.link(pending, destination)
        finally:
            pending.unlink()
        return row

    def observe_state(self, region, identity):
        record, response = self.call(region, "GET", "/api/v1/jobs/" + identity, name="job-state")
        self.sink.append("state_polls.jsonl", {"region": region, "http_id": record["id"]})
        if record["status"] == 200 and record["transport"] is None:
            return json.loads(response)
        return None

    def observe_groups(self, region, identity):
        record, response = self.call(region, "GET", f"/api/v1/jobs/{identity}/checkpoints", name="checkpoint-list")
        if record["status"] != 200 or record["transport"] is not None:
            return
        for group in json.loads(response)["checkpoints"]:
            generation = group["generation"]
            if generation in self.seen[region]:
                continue
            listed = self.first[region].setdefault(generation, record)
            members = {}
            missing = []
            for name, reference in group["members"].items():
                query = urlencode({"version_id": reference["version_id"]})
                path = "/api/v1/objects/checkpoints/" + reference["key"] + "?" + query
                fetched, data = self.call(region, "GET", path, name="checkpoint-member", timeout_s=60)
                if fetched["status"] != 200 or fetched["transport"] is not None:
                    missing.append({"name": name, "http_id": fetched["id"]})
                else:
                    members[name] = {**reference, "artifact": self.sink.put(data), "get_http_id": fetched["id"]}
            if missing:
                self.sink.append("incomplete-groups.jsonl", {"region": region, "generation": generation,
                                                            "list_http_id": record["id"], "members": missing})
                continue
            self.sink.append("checkpoints.jsonl", {"region": region, "generation": generation,
                                                  "step": group["step"], "attempt_id": group["attempt_id"],
                                                  "first_listed_ns": listed["end_ns"], "list_http_id": listed["id"],
                                                  "members": members})
            self.seen[region].add(generation)

    def watch(self, identity, deadline):
        pending = {}
        next_state = 0.
        with ThreadPoolExecutor(4) as pool:
            while time.monotonic() < deadline:
                start = time.monotonic()
                poll_states = start >= next_state
                for region in REGIONS:
                    if poll_states:
                        run = pending.get((region, "state"))
                        if run is None or run.done():
                            if run is not None:
                                run.result()
                            pending[(region, "state")] = pool.submit(self.observe_state, region, identity)
                    run = pending.get((region, "groups"))
                    if run is None or run.done():
                        if run is not None:
                            run.result()
                        pending[(region, "groups")] = pool.submit(self.observe_groups, region, identity)
                if poll_states:
                    next_state = start + 5
                time.sleep(max(0., min(start + .5, deadline) - time.monotonic()))
            for run in pending.values():
                run.result()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--tenant", default="alpha")
    modes = parser.add_subparsers(dest="action", required=True)
    submit = modes.add_parser("submit")
    submit.add_argument("--plan", type=Path, required=True)
    submit.add_argument("--region", choices=REGIONS, required=True)
    submit.add_argument("--seed", type=int, required=True)
    watch = modes.add_parser("watch")
    watch.add_argument("--job", required=True)
    watch.add_argument("--duration", required=True, type=float)
    args = parser.parse_args()
    args.out.mkdir(mode=0o700, exist_ok=True)
    observer = TrainingObserver(Client(Artifacts(args.out), json.loads(args.inventory.read_text())), args.tenant)
    if args.action == "submit":
        plan = json.loads(args.plan.read_text())
        if args.seed not in plan["seeds"]:
            parser.error("seed must be selected by the bound plan")
        row = observer.start(args.region, args.seed, plan["training"], {"namespace": "datasets", "prefix": "corpus-v1"})
        print(row["id"])
    else:
        observer.watch(args.job, time.monotonic() + args.duration)


if __name__ == "__main__":
    main()
