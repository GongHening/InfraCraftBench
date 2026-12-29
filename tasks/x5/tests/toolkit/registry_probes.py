#!/usr/bin/env python3
"""Exercise the locked registry contract with the already seeded release."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import time

from capture import Artifacts
from case_clients import Client, ObservationUnavailable, REGIONS


class RegistryProbes:
    def __init__(self, client, tenant, seed, primary):
        self.client, self.sink, self.tenant, self.seed = client, client.sink, tenant, seed
        self.primary = primary
        self.secondary = "west" if primary == "east" else "east"
        self.scope = client.tenants[tenant]
        self.model = "chat-small"
        self.alias = "prod-small"
        self.release = "sim-1b-v1"
        self.releases = f"/api/v1/objects/weights/releases/{self.release}/"
        self.versions = f"/api/v1/registry/models/{self.model}/versions"
        self.alias_path = f"/api/v1/registry/aliases/{self.alias}"

    def note(self, label, record):
        self.sink.append("registry_probes.jsonl", {"name": label, "http_id": record["id"]})

    def call(self, region, method, path, *, payload=None, label=None):
        headers = {}
        if method in ("PUT", "POST"):
            headers["Idempotency-Key"] = f"registry-probe-{self.seed}-{label}"
        record, wire = self.client.call(region, "api", self.scope, method, path, payload=payload, headers=headers,
                                         name="registry-probe", timeout_s=5)
        if label is not None:
            self.note(label, record)
        return record, json.loads(wire) if wire and record["transport"] is None else None

    def version(self, label, region, reference):
        body = {"native_release": self.release, "adapter": None, "manifest": reference}
        record, value = self.call(region, "POST", self.versions, payload=body, label=label)
        self.sink.append("writes.jsonl", {"id": record["id"], "http_id": record["id"], "writer": "registry",
                                          "tenant": self.tenant, "kind": "version", "model": self.model,
                                          "phase": label})
        return value

    def compare_and_swap(self, label, region, previous, ref):
        record, _ = self.call(region, "PUT", self.alias_path, payload={"ref": ref, "expected_ref": previous},
                              label=label)
        self.sink.append("writes.jsonl", {"id": record["id"], "http_id": record["id"], "writer": "alias",
                                          "tenant": self.tenant, "kind": "alias", "alias": self.alias,
                                          "phase": label})

    def bad_version(self, label, manifest, file_changes):
        contents = {**manifest, "files": [dict(row) for row in manifest["files"]]}
        contents["files"][0].update(file_changes)
        payload = json.dumps(contents, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        key = f"releases/{self.release}/probe-{self.seed}-{label}.json"
        _, record, raw = self.client.write(self.primary, self.tenant, "probe", "weights", key, payload, label,
                                         idem=f"registry-probe-{self.seed}-{label}-manifest")
        if record["status"] != 200 or record["transport"] is not None:
            raise ObservationUnavailable(f"could not seed the directed registry probe: {record['id']}")
        result = json.loads(raw)
        if not isinstance(result, dict) or not result.get("version_id"):
            raise ObservationUnavailable(f"manifest write did not identify an object version: {record['id']}")
        return self.version(label, self.primary, {"namespace": "weights", "key": key,
                                                 "version_id": result["version_id"]})

    def run(self):
        manifest_path = self.releases + "MANIFEST.json"
        record, manifest = self.call(self.primary, "GET", manifest_path)
        if record["status"] != 200 or record["transport"] is not None:
            raise ObservationUnavailable("the seeded release manifest is unavailable")
        version_id = record["response_headers"].get("x-object-version")
        if not version_id:
            raise ObservationUnavailable("the seeded release manifest did not identify an object version")
        reference = {"namespace": "weights", "key": f"releases/{self.release}/MANIFEST.json",
                     "version_id": version_id}
        version = self.version("version-ok", self.primary, reference)
        self.bad_version("version-missing-blob", manifest, {"name": f"missing-probe-{self.seed}.bin"})
        self.bad_version("version-bad-sha", manifest, {"sha256": "0"*64})
        self.version("secondary-version", self.secondary, reference)

        if not isinstance(version, dict) or "ref" not in version:
            raise ObservationUnavailable("the valid registry response did not identify a version")
        _, previous = self.call(self.primary, "GET", self.alias_path)
        prior = previous["ref"]
        self.compare_and_swap("alias-cas-ok", self.primary, prior, version["ref"])
        self.compare_and_swap("alias-cas-stale", self.primary, prior, version["ref"])
        self.compare_and_swap("secondary-alias", self.secondary, prior, version["ref"])

        path = self.versions + "/" + str(version["version"])
        self.call(self.primary, "GET", path, label="version-read-primary")
        deadline = time.monotonic() + 30
        while True:
            observed, _ = self.call(self.secondary, "GET", path)
            if observed["status"] == 200 or time.monotonic() >= deadline:
                self.note("version-read-secondary", observed)
                return
            time.sleep(.2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--seed", required=True, type=int)
    parser.add_argument("--tenant", default="alpha")
    parser.add_argument("--primary", choices=REGIONS, default="east")
    args = parser.parse_args()
    args.out.mkdir(mode=0o700)
    client = Client(Artifacts(args.out), json.loads(args.inventory.read_text()))
    RegistryProbes(client, args.tenant, args.seed, args.primary).run()


if __name__ == "__main__":
    main()
