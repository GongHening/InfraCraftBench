"""Submit a two-rank job and keep the members of every checkpoint group that a region lists."""
from __future__ import annotations

import json
import os
from urllib.parse import urlencode

from case_clients import REGIONS, expect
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
        expect(record, 201, "the submission of a job")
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

    def observe_groups(self, region, identity):
        record, response = self.call(region, "GET", f"/api/v1/jobs/{identity}/checkpoints", name="checkpoint-list")
        if record["status"] != 200 or record["transport"] is not None:
            return
        for group in sorted(json.loads(response)["checkpoints"], key=lambda group: group["step"], reverse=True):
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
