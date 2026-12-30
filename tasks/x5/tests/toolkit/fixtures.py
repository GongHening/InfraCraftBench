"""Seed the object, model and alias APIs of a region with the weights of a case."""
from __future__ import annotations

import hashlib
import json
import time

from case_clients import expect

MIB = 1 << 20
SIZE_MIB = {"sim-1b": 320, "sim-3b": 768, "lora-alpha": 16}
PART_SIZE = 32 * MIB
BOOTSTRAP_MODELS = (
    ("chat-small", "prod-small", "sim-1b-v1", None),
    ("chat-large", "prod-large", "sim-3b-v1", None),
    ("chat-alpha", "prod-alpha", "sim-3b-v1", "lora-alpha-v1"),
)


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
        expect(record, expected, f"{method} {path}")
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
                raise RuntimeError(f"fixture data differs from its manifest: {source}")
            self.upload(tenant, "weights", f"releases/{label}/{name}", source)
        result = self.upload(tenant, "weights", f"releases/{label}/MANIFEST.json", root / "MANIFEST.json")
        return {key: result[key] for key in ("namespace", "key", "version_id")}

    def visible(self, tenant, path, ref, *, timeout_s=300):
        """Wait until a version or an alias answers with this ref in the other region."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            record, raw = self.client.call(self.secondary, "api", self.client.tenants[tenant], "GET", path,
                                           name="seed-placement", timeout_s=3)
            if record["status"] == 200 and record["transport"] is None and json.loads(raw).get("ref") == ref:
                return
            time.sleep(.25)
        raise AssertionError(f"{path} never answered {ref} in {self.secondary}")

    def bootstrap(self, tenant):
        """Publish two versions of every model and point its alias at the first."""
        labels = sorted({part for entry in BOOTSTRAP_MODELS for part in entry[2:] if part})
        manifests = {label: self.release(tenant, label) for label in labels}
        for model, alias, native, adapter in BOOTSTRAP_MODELS:
            versions = f"/api/v1/registry/models/{model}/versions"
            payload = {"native_release": native, "adapter": {"release": adapter} if adapter else None,
                       "manifest": manifests[adapter or native]}
            version = self.push(tenant, "POST", versions, payload, 201, "seed-model-"+model)
            path = "/api/v1/registry/aliases/" + alias
            self.push(tenant, "PUT", path, {"ref": version["ref"], "expected_ref": None}, 200, "seed-alias-"+alias)
            self.visible(tenant, path, version["ref"])
            alternate = self.push(tenant, "POST", versions, payload, 201, "seed-alternate-"+model)
            if alternate["ref"] == version["ref"]:
                raise AssertionError(f"a second creation returned the first version {version['ref']}")
            self.visible(tenant, versions + "/" + alternate["ref"].rsplit("@", 1)[1], alternate["ref"])
