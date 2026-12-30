"""Read registry and checkpoint pointers, then probe their objects in the same region."""
from __future__ import annotations

import json
from urllib.parse import urlencode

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

    def observe(self, region, kind, pointer, anchor, references):
        self.sink.append("pointer_scans.jsonl", {
            "region": region, "kind": kind, "pointer": pointer, "read_http_id": anchor["id"],
            "references": list(references),
        })

    def scan(self, region, tenant, jobs):
        for model in self.models:
            name, alias = model["model"], model["alias"]
            anchor, response = self.get(region, tenant, f"/api/v1/registry/models/{name}/versions")
            if self.successful(anchor):
                for version in json.loads(response)["versions"]:
                    self.observe(region, "version", version["ref"], anchor,
                                 self.references(region, tenant, version["objects"]))
            anchor, response = self.get(region, tenant, "/api/v1/registry/aliases/"+alias,
                                        timeout_s=self.alias_timeout_s)
            self.sink.append("alias_polls.jsonl", {"region": region, "alias": alias, "tenant": tenant,
                                                   "http_id": anchor["id"]})
            if not self.successful(anchor):
                continue
            ref = json.loads(response)["ref"]
            model_name, _, number = ref.rpartition("@")
            read, content = self.get(region, tenant, f"/api/v1/registry/models/{model_name}/versions/{number}")
            if read["transport"] is not None:
                continue
            # The pointer is the alias with its target: an alias that has moved on no longer names this version.
            objects = json.loads(content)["objects"] if self.successful(read) else []
            self.observe(region, "alias", f"{alias} -> {ref}", anchor,
                         [{"namespace": None, "key": ref, "sha256": None, "get_http_id": read["id"]},
                          *self.references(region, tenant, objects)])
        for identity in jobs:
            anchor, response = self.get(region, tenant, f"/api/v1/jobs/{identity}/checkpoints")
            if self.successful(anchor):
                for group in json.loads(response)["checkpoints"]:
                    members = [{"namespace": "checkpoints", **row} for row in group["members"].values()]
                    self.observe(region, "checkpoint", group["generation"], anchor,
                                 self.references(region, tenant, members))
