"""Independent X5 socket clients and observer-side regional snapshots."""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import hashlib
import json
import math
import time
from urllib.parse import urlencode, urlsplit
import uuid

from capture import observe

REGIONS = ("east", "west")
PORTS = {"api": 30080, "admin": 30081, "metrics": 30082, "replication": 30083}


class ObservationUnavailable(RuntimeError):
    """There is no answer to judge. A poll goes on; a step that ends with it was not observed."""


class Refused(ObservationUnavailable):
    """The platform answered a valid request otherwise than documented. A poll goes on; a step that ends with it failed."""


def expect(record, status, request):
    if record["transport"] is not None:
        raise ObservationUnavailable(f"no answer to {request}: exchange {record['id']}")
    if record["status"] != status:
        raise Refused(f"{request} answered {record['status']} instead of {status}: exchange {record['id']}")


def action_url(base, endpoint):
    addr = urlsplit(base)
    if addr.scheme != "http" or addr.path not in ("", "/") or addr.hostname is None:
        raise ValueError("case inventory endpoint must be an HTTP origin")
    port = PORTS[endpoint]
    if addr.port is not None:
        port += addr.port - PORTS["api"]
    hostname = "[" + addr.hostname + "]" if ":" in addr.hostname else addr.hostname
    return f"http://{hostname}:{port}"


class Client:
    def __init__(self, sink, inventory):
        self.sink, self.inventory = sink, inventory
        self.origins = {region: {key: action_url(reg["client_base"], key) for key in PORTS}
                        for region, reg in inventory["regions"].items()}
        self.keys = inventory["credentials"]
        self.tenants = {name: row["key"] for name, row in inventory["tenants"].items()}

    def call(self, region, endpoint, credential, method, path, *, payload=None, headers=None, name="case",
             timeout_s=30):
        if isinstance(payload, dict):
            payload = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()
        authorization = {"Authorization": "Bearer " + credential} if credential else {}
        return observe(self.sink, base=self.origins[region][endpoint], client=name, region=region, method=method,
                       path=path, headers={**authorization, **(headers or {})}, body=payload, timeout_s=timeout_s)

    def json(self, region, endpoint, credential, path, *, name):
        record, raw = self.call(region, endpoint, credential, "GET", path, name=name)
        expect(record, 200, f"GET {path} in {region}")
        try:
            return record, json.loads(raw)
        except ValueError as error:
            raise Refused(f"invalid JSON in exchange {record['id']}") from error

    def write(self, region, tenant, writer, namespace, key, payload, phase, *, idem, traceparent=None):
        checksum = hashlib.sha256(payload).hexdigest()
        headers = {"Idempotency-Key": idem, "X-Content-SHA256": checksum}
        if traceparent:
            headers["Traceparent"] = traceparent
        observation, reply = self.call(region, "api", self.tenants[tenant], "PUT",
                                       f"/api/v1/objects/{namespace}/{key}", payload=payload,
                                       headers=headers, name=writer)
        record = {"id": uuid.uuid4().hex, "http_id": observation["id"], "writer": writer, "kind": "put",
                  "tenant": tenant, "namespace": namespace, "key": key, "sha256": checksum, "bytes": len(payload),
                  "alias": None, "model": None, "phase": phase}
        self.sink.append("writes.jsonl", record)
        return record, observation, reply

    def marker_until(self, secondary, tenant, namespace, key, timeout_s=30, poll_s=0.2):
        """The `visible` list of a marker: its first appearance, or nothing if it is still absent at the end."""
        started = time.monotonic()
        deadline = started + timeout_s
        deadline_ns = int(deadline * 1_000_000_000)
        path = f"/api/v1/objects/{namespace}/{key}"
        slots = math.ceil(.8 / poll_s) + 1
        observed = []
        pending = set()
        next_poll = started
        done = False

        def poll():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            http, _ = self.call(secondary, "api", self.tenants[tenant], "GET", path,
                                name="marker-poll", timeout_s=min(.8, remaining))
            return http

        def record(completed):
            for future in completed:
                http = future.result()
                if (http is not None and http["transport"] is None and http["status"] in (200, 404)
                        and http["first_byte_ns"] <= deadline_ns):
                    observed.append(http)
            return any(row["status"] == 200 for row in observed)

        with ThreadPoolExecutor(slots) as pool:
            while not done and (now := time.monotonic()) < deadline:
                if now >= next_poll and len(pending) < slots:
                    pending.add(pool.submit(poll))
                    next_poll += (math.floor((now - next_poll) / poll_s) + 1) * poll_s
                until = deadline if len(pending) == slots else min(deadline, next_poll)
                remaining = max(0, until - time.monotonic())
                if pending:
                    complete, pending = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
                    done = record(complete)
                else:
                    time.sleep(remaining)
            if pending:
                finished, _ = wait(pending)
                record(finished)
        visible = [row for row in observed if row["status"] == 200]
        if not visible:
            if not any(row["end_ns"] >= deadline_ns - 10 * 10**9 for row in observed):
                raise ObservationUnavailable(f"{secondary} did not answer the last reads of the marker {key}")
            return []
        first = min(visible, key=lambda row: row["first_byte_ns"])
        at = first["first_byte_ns"]
        missing = [row for row in observed if row["status"] == 404 and row["first_byte_ns"] <= at]
        result = {"region": secondary, "first_visible_ns": at, "http_id": first["id"]}
        if missing:
            result["last_absent_http_id"] = max(missing, key=lambda row: row["send_ns"])["id"]
        return [result]

    def listing(self, region, tenant, namespace, http_ids):
        cursor = ""
        used = set()
        while cursor not in used:
            used.add(cursor)
            path = f"/api/v1/objects/{namespace}?" + urlencode({"cursor": cursor, "limit": 1000})
            record, data = self.json(region, "api", self.tenants[tenant], path, name="snapshot")
            http_ids.append(record["id"])
            for row in data["objects"]:
                yield {"tenant": tenant, "namespace": namespace,
                       **{k: row[k] for k in ("key", "version_id", "sha256", "bytes")}}
            cursor = data["next_cursor"]
            if cursor is None:
                return
        raise Refused(f"listing {namespace} repeated cursor {cursor!r}")

    def readbacks(self, region, keys):
        """Read current objects independently of LIST metadata, including expected absences."""
        def read(item):
            tenant, namespace, key = item
            path = f"/api/v1/objects/{namespace}/{key}"
            wire, _ = self.call(region, "api", self.tenants[tenant], "GET", path, name="object-readback")
            return {"tenant": tenant, "namespace": namespace, "key": key, "http_id": wire["id"]}

        with ThreadPoolExecutor(6) as pool:
            return list(pool.map(read, keys))

    def snapshot(self, region, purpose, regions_objects, catalogue, job_ids, known_groups):
        result = {"id": uuid.uuid4().hex, "region": region, "purpose": purpose, "start_ns": time.monotonic_ns(),
                  "http_ids": [], "objects": [], "aliases": [], "versions": [], "jobs": [], "checkpoints": []}
        http_ids = result["http_ids"]
        visible = {}
        # Read the handoff before the slower object and registry scans. The resumed job
        # may retire the source generation after publishing its next keep_last groups.
        for tenant, identity in job_ids:
            association = f"/api/v1/jobs/{identity}"
            scope = self.tenants[tenant]
            record, data = self.json(region, "api", scope, association, name="snapshot")
            http_ids.append(record["id"])
            result["jobs"].append({k: data[k] for k in ("id", "state", "region", "attempt_id")})
            record, checkpoints = self.json(region, "api", scope, association+"/checkpoints", name="snapshot")
            http_ids.append(record["id"])
            for checkpoint in sorted(checkpoints["checkpoints"], key=lambda item: item["step"], reverse=True):
                generation = checkpoint["generation"]
                visible[(tenant, identity, generation)] = {**checkpoint, "list_http_id": record["id"],
                                                           "first_listed_ns": record["end_ns"]}
        for (tenant, identity, generation), expected in (known_groups | visible).items():
            scope = self.tenants[tenant]
            members = {}
            for name, member in expected["members"].items():
                query = urlencode({"version_id": member["version_id"]})
                path = "/api/v1/objects/checkpoints/" + member["key"] + "?" + query
                record, body = self.call(region, "api", scope, "GET", path, name="snapshot")
                present = record["status"] != 404
                if present:
                    expect(record, 200, f"the checkpoint member {name} in {region}")
                members[name] = {"key": member["key"], "expected_sha256": member["sha256"],
                                 "present": present, "sha256": hashlib.sha256(body).hexdigest() if present else None,
                                 "get_http_id": record["id"], "artifact": record["response_body"]}
            if (purpose in ("promotion", "post-switchover", "retention")
                    and (tenant, identity, generation) in visible and all(m["present"] for m in members.values())):
                self.sink.append("checkpoints.jsonl", {
                    "region": region, "generation": generation, "step": expected["step"],
                    "attempt_id": expected["attempt_id"], "list_http_id": expected["list_http_id"],
                    "first_listed_ns": expected["first_listed_ns"],
                    "members": {name: {**expected["members"][name], "artifact": value["artifact"],
                                       "get_http_id": value["get_http_id"]} for name, value in members.items()}})
            result["checkpoints"].append({"job_id": identity, "generation": generation, "step": expected["step"],
                                          "attempt_id": expected["attempt_id"], "members": members,
                                          "listed": (tenant, identity, generation) in visible})
            if purpose == "post-switchover" and any(not m["present"] for m in members.values()):
                # A restore source can retire between the LIST and a pinned GET.
                record, latest = self.json(region, "api", scope, f"/api/v1/jobs/{identity}/checkpoints",
                                           name="checkpoint-recheck")
                http_ids.append(record["id"])
                result.setdefault("checkpoint_rechecks", []).append({
                    "job_id": identity, "generation": generation, "http_id": record["id"],
                    "current": {item["generation"]: item["step"] for item in latest["checkpoints"]}})
        for tenant, names in regions_objects.items():
            for namespace in names:
                result["objects"].extend(self.listing(region, tenant, namespace, http_ids))
        for tenant, entries in catalogue.items():
            for model, alias in entries:
                scope = self.tenants[tenant]
                record, data = self.json(region, "api", scope, f"/api/v1/registry/models/{model}/versions", name="snapshot")
                http_ids.append(record["id"])
                for version in data["versions"]:
                    adapter = version["adapter"]
                    result["versions"].append({"tenant": tenant, "model": model, "version": version["version"],
                                               "native_release": version["native_release"],
                                               "adapter": adapter["release"] if isinstance(adapter, dict) else adapter,
                                               "manifest_sha256": version["manifest_sha256"]})
                http, raw = self.call(region, "api", scope, "GET", f"/api/v1/registry/aliases/{alias}", name="snapshot")
                http_ids.append(http["id"])
                if http["status"] != 404:
                    expect(http, 200, f"the alias {alias} in {region}")
                    row = json.loads(raw)
                    result["aliases"].append({"tenant": tenant, **{k: row[k] for k in ("alias", "ref", "seq", "epoch")}})
        if purpose in ("promotion", "post-switchover", "post-drill", "post-failback", "after-interruption",
                       "witness-loss"):
            result["readbacks"] = self.readbacks(region, (
                (row["tenant"], row["namespace"], row["key"]) for row in result["objects"]
                if row["namespace"] in ("objects", "markers")))
        result["end_ns"] = time.monotonic_ns()
        self.sink.append("snapshots.jsonl", result)
        return result
