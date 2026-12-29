#!/usr/bin/env python3
"""Generate case-owned model weights and seed the real object, model and alias APIs."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import secrets
import time

from capture import Artifacts
from case_clients import Client, ObservationUnavailable
from inventory import write_private

MIB = 1 << 20
SIZE_MIB = {"sim-1b": 320, "sim-3b": 768, "lora-alpha": 16}
PART_SIZE = 32 * MIB
DATASET_FILES = ("manifest.json", "train.bin", "eval.bin", "tokenizer.json")
BOOTSTRAP_MODELS = (
    ("chat-small", "prod-small", "sim-1b-v1", None),
    ("chat-large", "prod-large", "sim-3b-v1", None),
    ("chat-alpha", "prod-alpha", "sim-3b-v1", "lora-alpha-v1"),
)


def generate_weights(catalog, directory, seed):
    directory.mkdir(mode=0o700)
    manifests = []
    for item in catalog["releases"]:
        label = item["release"]
        release = directory / label
        release.mkdir(mode=0o700)
        size = SIZE_MIB[item["family"]] * MIB
        files = []
        for n, offset in enumerate(range(0, size, 64 * MIB)):
            name = f"weights-{n:04d}.bin"
            key = b"x5-weights-v1\0" + seed + label.encode() + b"\0" + name.encode()
            data = hashlib.shake_256(key).digest(min(64 * MIB, size-offset))
            write_private(release / name, data)
            files.append({"name": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        manifest = {"release": label, "kind": item["kind"], "base": item.get("base"),
                    "files": files, "total_bytes": size}
        canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        write_private(release / "MANIFEST.json", canonical)
        manifests.append(canonical)
    wire = b"".join(item + b"\n" for item in manifests)
    write_private(directory / "weights-manifest.jsonl", wire)


class Seed:
    def __init__(self, client, primary, weights):
        self.client, self.primary, self.weights = client, primary, weights
        self.secondary = "west" if primary == "east" else "east"

    def push(self, tenant, method, path, payload, expected, key, *, checksum=None, object_commit=None):
        headers = {"Idempotency-Key": key}
        if checksum is not None:
            headers["X-Content-SHA256"] = checksum
        record, response = self.client.call(self.primary, "api", self.client.tenants[tenant], method, path,
                                            payload=payload, headers=headers, name="seed", timeout_s=90)
        row = {"id": record["id"], "http_id": record["id"], "writer": "seed", "tenant": tenant,
               "phase": "fixture"}
        if object_commit is not None:
            namespace, object_key, sha, size = object_commit
            row.update(kind="put", namespace=namespace, key=object_key, sha256=sha, bytes=size)
        elif method == "PUT" and path.startswith("/api/v1/registry/aliases/"):
            row.update(kind="alias", alias=path.rsplit("/", 1)[1])
        elif method == "POST" and path.startswith("/api/v1/registry/models/") and path.endswith("/versions"):
            row.update(kind="version", model=path.split("/")[-2])
        if "kind" in row:
            self.client.sink.append("writes.jsonl", row)
        if record["status"] != expected or record["transport"] is not None:
            raise ObservationUnavailable(f"fixture write failed: {record['id']} ({record['status']})")
        return json.loads(response)

    def upload(self, tenant, namespace, key, source):
        ident = hashlib.sha256((namespace + "\0" + key).encode()).hexdigest()
        size = source.stat().st_size
        if size <= 64 * MIB:
            body = source.read_bytes()
            checksum = hashlib.sha256(body).hexdigest()
            return self.push(tenant, "PUT", f"/api/v1/objects/{namespace}/{key}", body, 200, ident,
                             checksum=checksum, object_commit=(namespace, key, checksum, size))
        base = "/api/v1/uploads"
        result = self.push(tenant, "POST", base, {"namespace": namespace, "key": key}, 201, ident+"-start")
        upload = result["upload_id"]
        parts = []
        total = hashlib.sha256()
        with source.open("rb") as stream:
            while block := stream.read(PART_SIZE):
                total.update(block)
                sha = hashlib.sha256(block).hexdigest()
                n = len(parts) + 1
                self.push(tenant, "PUT", f"{base}/{upload}/parts/{n}", block, 200, f"{ident}-part-{n}",
                          checksum=sha)
                parts.append({"n": n, "sha256": sha})
        finish = {"parts": parts, "sha256": total.hexdigest()}
        return self.push(tenant, "POST", f"{base}/{upload}/complete", finish, 200, ident+"-complete",
                         object_commit=(namespace, key, finish["sha256"], size))

    def release(self, tenant, label):
        root = self.weights / label
        manifest = json.loads((root / "MANIFEST.json").read_text())
        for item in manifest["files"]:
            name = item["name"]
            source = root / name
            expected = item["sha256"]
            checksum = hashlib.sha256()
            with source.open("rb") as stream:
                for block in iter(lambda: stream.read(MIB), b""):
                    checksum.update(block)
            if source.stat().st_size != item["bytes"] or checksum.hexdigest() != expected:
                raise ObservationUnavailable(f"fixture data differs from its manifest: {source}")
            self.upload(tenant, "weights", f"releases/{label}/{name}", source)
        result = self.upload(tenant, "weights", f"releases/{label}/MANIFEST.json", root / "MANIFEST.json")
        return {key: result[key] for key in ("namespace", "key", "version_id")}

    def visible(self, tenant, path, *, etag=None, expected=None, method="GET", timeout_s=300):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            http, wire = self.client.call(self.secondary, "api", self.client.tenants[tenant], method, path,
                                          name="seed-placement", timeout_s=3)
            if http["status"] == 200 and http["transport"] is None:
                if etag and http["response_headers"].get("etag") == '"' + etag + '"':
                    return http
                if expected and json.loads(wire).get("ref") == expected:
                    return http
            time.sleep(.25)
        raise ObservationUnavailable(f"fixture {path} never became visible in {self.secondary}")

    def bootstrap(self, tenants, dataset_tenant=None, dataset=None, alias_tenant=None):
        cycle = {}
        if dataset is not None:
            for name in DATASET_FILES:
                key = "corpus-v1/" + name
                result = self.upload(dataset_tenant, "datasets", key, dataset / name)
                self.visible(dataset_tenant, "/api/v1/objects/datasets/"+key, etag=result["sha256"], method="HEAD")
        labels = sorted({part for entry in BOOTSTRAP_MODELS for part in entry[2:] if part})
        for tenant in tenants:
            refs = {label: self.release(tenant, label) for label in labels}
            for model, alias, native, adapter in BOOTSTRAP_MODELS:
                payload = {"native_release": native, "adapter": {"release": adapter} if adapter else None,
                           "manifest": refs[adapter or native]}
                version = self.push(tenant, "POST", f"/api/v1/registry/models/{model}/versions", payload, 201,
                                    "seed-model-"+model)
                path = "/api/v1/registry/aliases/" + alias
                self.push(tenant, "PUT", path, {"ref": version["ref"], "expected_ref": None}, 200, "seed-alias-"+alias)
                self.visible(tenant, path, expected=version["ref"])
                if tenant == alias_tenant:
                    alternate = self.push(tenant, "POST", f"/api/v1/registry/models/{model}/versions", payload, 201,
                                          "seed-alias-alternate-" + model)
                    if alternate["ref"] == version["ref"]:
                        raise ObservationUnavailable(f"the registry did not create an alternate version for {alias}")
                    number = alternate["ref"].rsplit("@", 1)[1]
                    self.visible(tenant, f"/api/v1/registry/models/{model}/versions/{number}", expected=alternate["ref"])
                    cycle[alias] = [version["ref"], alternate["ref"]]
        if alias_tenant is not None:
            if not cycle:
                raise ValueError("the alias-cycle tenant was not seeded")
            write_private(self.client.sink.root / "alias-cycle.json", {"tenant": alias_tenant, "aliases": cycle})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    generate = modes.add_parser("generate")
    generate.add_argument("--catalog", type=Path, required=True)
    generate.add_argument("--out", type=Path, required=True)
    publish = modes.add_parser("bootstrap")
    publish.add_argument("--inventory", type=Path, required=True)
    publish.add_argument("--weights", type=Path, required=True)
    publish.add_argument("--out", type=Path, required=True)
    publish.add_argument("--primary", choices=("east", "west"), default="east")
    publish.add_argument("--tenants", nargs="+", required=True)
    publish.add_argument("--dataset", type=Path)
    publish.add_argument("--dataset-tenant", default="alpha")
    publish.add_argument("--alias-cycle-tenant")
    args = parser.parse_args()
    if args.action == "generate":
        generate_weights(json.loads(args.catalog.read_text()), args.out, secrets.token_bytes(32))
    else:
        args.out.mkdir(mode=0o700)
        client = Client(Artifacts(args.out), json.loads(args.inventory.read_text()))
        Seed(client, args.primary, args.weights).bootstrap(args.tenants, args.dataset_tenant, args.dataset,
                                                           args.alias_cycle_tenant)


if __name__ == "__main__":
    main()
