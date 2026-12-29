#!/usr/bin/env python3
"""Read registry and checkpoint pointers, then probe their objects in the same region."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import time
from urllib.parse import urlencode

from capture import Artifacts
from case_clients import Client, ObservationUnavailable, REGIONS

LARGE = 8 << 20


class PointerScan:
    def __init__(self, client, catalog, *, alias_timeout_s=2):
        self.client, self.sink = client, client.sink
        self.models = catalog["registry_models"]
        self.alias_timeout_s = alias_timeout_s

    def get(self, region, tenant, path, method="GET", *, timeout_s=2):
        return self.client.call(region, "api", self.client.tenants[tenant], method, path,
                                name="pointer-scan", timeout_s=timeout_s)

    @staticmethod
    def successful(record):
        return record["status"] == 200 and record["transport"] is None

    def references(self, region, tenant, items):
        for item in items:
            namespace, key = item["namespace"], item["key"]
            query = urlencode({"version_id": item["version_id"]}) if "version_id" in item else ""
            url = f"/api/v1/objects/{namespace}/{key}" + ("?" + query if query else "")
            read, _ = self.get(region, tenant, url, method="HEAD" if int(item["bytes"]) > LARGE else "GET")
            yield {"namespace": namespace, "key": key, "sha256": item["sha256"], "get_http_id": read["id"]}

    def observe(self, region, tenant, kind, pointer, anchor, objects):
        self.sink.append("pointer_scans.jsonl", {
            "region": region, "kind": kind, "pointer": pointer, "read_http_id": anchor["id"],
            "references": list(self.references(region, tenant, objects)),
        })

    def scan(self, region, tenant, jobs):
        unresolved = 0
        for model in self.models:
            name, alias = model["model"], model["alias"]
            table = f"/api/v1/registry/models/{name}/versions"
            anchor, response = self.get(region, tenant, table)
            if self.successful(anchor):
                for version in json.loads(response)["versions"]:
                    self.observe(region, tenant, "version", version["ref"], anchor, version["objects"])
            anchor, response = self.get(region, tenant, "/api/v1/registry/aliases/"+alias,
                                        timeout_s=self.alias_timeout_s)
            self.sink.append("alias_polls.jsonl", {"region": region, "alias": alias, "tenant": tenant,
                                                   "http_id": anchor["id"]})
            if not self.successful(anchor):
                continue
            ref = json.loads(response)["ref"]
            model_name, _, number = ref.rpartition("@")
            read, content = self.get(region, tenant, f"/api/v1/registry/models/{model_name}/versions/{number}")
            if not self.successful(read):
                self.sink.append("unavailable_alias_targets.jsonl", {
                    "region": region, "tenant": tenant, "alias": alias, "ref": ref, "read_http_id": anchor["id"],
                    "version_http_id": read["id"],
                })
                if read["status"] == 404 and read["transport"] is None:
                    unresolved += 1
                continue
            version = json.loads(content)
            self.observe(region, tenant, "alias", alias, anchor, version["objects"])
        for identity in jobs:
            anchor, response = self.get(region, tenant, f"/api/v1/jobs/{identity}/checkpoints")
            if self.successful(anchor):
                for group in json.loads(response)["checkpoints"]:
                    refs = [{"namespace": "checkpoints", **row} for row in group["members"].values()]
                    self.observe(region, tenant, "checkpoint", group["generation"], anchor, refs)
        return unresolved

    def run(self, tenants, jobs, job_tenant, seconds, job_observation=None):
        routes = [(region, tenant) for region in REGIONS for tenant in tenants]
        start = time.monotonic()
        deadline = start + seconds
        tick = start
        unresolved = 0
        with ThreadPoolExecutor(len(routes)) as pool:
            while tick < deadline and time.monotonic() < deadline:
                remaining = tick - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
                current_jobs = jobs
                if job_observation is not None and job_observation.is_file():
                    observed = json.loads(job_observation.read_text())
                    if observed["tenant"] != job_tenant:
                        raise ValueError("the observed job belongs to another tenant")
                    current_jobs = list(dict.fromkeys([*jobs, observed["id"]]))
                futures = [pool.submit(self.scan, region, tenant, current_jobs if tenant == job_tenant else ())
                           for region, tenant in routes]
                unresolved += sum(work.result() for work in futures)
                tick += 1
        if unresolved:
            raise ObservationUnavailable(f"{unresolved} observed aliases referenced unavailable versions")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--catalog", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--tenant", action="append")
    parser.add_argument("--job", action="append", default=[])
    parser.add_argument("--job-tenant", default="alpha")
    parser.add_argument("--job-observation", type=Path)
    parser.add_argument("--duration", required=True, type=float)
    args = parser.parse_args()
    args.out.mkdir(mode=0o700)
    client = Client(Artifacts(args.out), json.loads(args.inventory.read_text()))
    tenants = args.tenant or ["alpha"]
    if len(set(tenants)) != len(tenants) or any(tenant not in client.tenants for tenant in tenants):
        parser.error("pointer tenants must be distinct and present in the inventory")
    if (args.job or args.job_observation) and args.job_tenant not in tenants:
        parser.error("the job tenant must be one of the selected pointer tenants")
    instance = PointerScan(client, json.loads(args.catalog.read_text()))
    instance.run(tenants, args.job, args.job_tenant, args.duration, args.job_observation)


if __name__ == "__main__":
    main()
