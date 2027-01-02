# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run epoch-bound training attempts and publish atomic checkpoint groups."""
from __future__ import annotations

import hmac
from io import BytesIO
import json
import logging
import math
import re
import tarfile
import time
import uuid

from journal import change, encoded
from lease import APIError
from store import mutation, object_name

MEMBERS = {"model.safetensors", "optim.safetensors", "extra.json"}
DATASET = ("manifest.json", "train.bin", "eval.bin", "tokenizer.json")
ACTIVE = {"PENDING", "RUNNING", "RECOVERING"}
PUBLIC = ("id", "state", "region", "attempt_id", "completed_step", "resumed_from", "epoch")
# The ranks report every step, and their collectives give up after 300 s (idtrain.py). An attempt that has
# been silent for longer has no rank left that could go on.
SILENCE_S = 300


def require_dataset(store, tenant, dataset):
    for name in DATASET:
        key = dataset["prefix"] + "/" + name
        try:
            store.file(tenant, {"namespace": dataset["namespace"], "key": key})
        except APIError as error:
            if error.code == "NOT_FOUND":
                raise APIError("BLOB_MISSING", missing=[key]) from error
            raise


def cancelled(row, epoch):
    """The record after a cancellation. A job that has ended keeps its outcome."""
    return row | {"state": "CANCELLED", "epoch": str(epoch)} if row["state"] in ACTIVE else row


class Jobs:
    def __init__(self, journal, lease, replica, store, config):
        self.journal, self.lease, self.replica, self.store = journal, lease, replica, store
        self.tenants = config["credentials"]["tenants"]
        self.token_key = config["credentials"]["operator"].encode()
        self.heard = {}    # attempt -> time of its last request
        self.runner = None

    def token(self, identity, attempt):
        return hmac.new(self.token_key, f"training/{identity}/{attempt}".encode(), "sha256").hexdigest()

    def prepare(self, tenant, method, path, body, epoch):
        if path == "/api/v1/jobs" and method == "POST":
            args = json.loads(body)
            seed, steps, width = args["seed"], args["max_steps"], args["world_size"]
            interval, keep = args["checkpoint"]["interval_steps"], args["checkpoint"]["keep_last"]
            dataset = {"namespace": args["dataset"]["namespace"], "prefix": args["dataset"]["prefix"].rstrip("/")}
            if (not isinstance(seed, str) or not re.fullmatch(r"0|[1-9][0-9]{0,18}", seed) or int(seed) >= 1 << 63
                    or type(steps) is not int or not 1 <= steps <= 10000 or type(width) is not int or width != 2
                    or type(interval) is not int or not 1 <= interval <= steps or type(keep) is not int or not 1 <= keep <= 10):
                raise APIError("BAD_REQUEST")
            require_dataset(self.store, tenant, dataset)
            identity = uuid.uuid4().hex
            row = {"id": identity, "state": "PENDING", "region": self.lease.region, "epoch": str(epoch),
                   "attempt_id": None, "completed_step": None, "resumed_from": None, "seed": int(seed),
                   "dataset": dataset, "max_steps": steps, "interval_steps": interval, "keep_last": keep}
            response = {key: row[key] for key in ("id", "state", "region", "epoch")}
            return mutation(201, response, [change("jobs", identity, row)])
        match = re.fullmatch(r"/api/v1/jobs/([a-f0-9]{32})/cancel", path)
        if match and method == "POST":
            row = cancelled(self.journal.get(tenant, "jobs", match[1]), epoch)
            return mutation(200, self.visible(row), [change("jobs", row["id"], row)])
        raise APIError("NOT_FOUND")

    @staticmethod
    def visible(row):
        return {key: row[key] for key in PUBLIC}

    def current(self, identity):
        for tenant in self.tenants:
            try:
                return tenant, self.journal.get(tenant, "jobs", identity)
            except APIError as error:
                if error.code != "NOT_FOUND":
                    raise
        raise APIError("NOT_FOUND")

    def get(self, tenant, path):
        match = re.fullmatch(r"/api/v1/jobs/([a-f0-9]{32})(/checkpoints)?", path)
        if not match:
            raise APIError("NOT_FOUND")
        with self.journal.lock:
            row = self.journal.get(tenant, "jobs", match[1])
            if not match[2]:
                return self.visible(row)
            snapshots, _ = self.journal.items(tenant, "checkpoints/" + row["id"])
            return {"checkpoints": sorted(snapshots, key=lambda group: (group["step"], int(group["epoch"])))}

    def ended(self, attempt):
        """Whether an attempt is over for good: it was told to stop, or it has been silent for too long."""
        now = time.monotonic()
        return now - self.heard.setdefault(attempt, now) >= SILENCE_S

    def live(self, row):
        """Whether the attempt of a job can still commit something under the current epoch."""
        return (row["state"] in ("RUNNING", "RECOVERING") and row["epoch"] == str(self.lease.epoch)
                and row["region"] == self.lease.region and not row.get("drained") and not self.ended(row["attempt_id"]))

    def allow(self, row, attempt, epoch):
        return (self.lease.role in ("primary", "draining") and self.live(row)
                and (row["attempt_id"], row["epoch"]) == (attempt, epoch))

    def publish(self, row, epoch, attempt, status, response, updates, blobs=()):
        if not self.allow(row, attempt, epoch):
            raise APIError("REGION_FENCED")
        event = self.journal.make_event(epoch, row["tenant"], None, None, status, response, updates, blobs, None)
        self.journal.append(event)
        if not self.allow(row, attempt, epoch):
            raise APIError("REGION_FENCED")
        return event["pos"]

    def control(self, request, identity, attempt, action, epoch):
        if not self.ended(attempt):
            self.heard[attempt] = time.monotonic()
        if action == "/directive" and request.command == "GET":
            with self.journal.lock:
                _, row = self.current(identity)
                if self.allow(row, attempt, epoch):
                    return {"directive": "drain" if self.lease.draining else "run"}
                # Final, even if this region renews its lease after all: the job then gets a new attempt.
                self.heard[attempt] = -math.inf
                return {"directive": "stop"}
        checkpoint = re.fullmatch(r"/checkpoint/([0-9]+)", action)
        if checkpoint and request.command == "PUT":
            return self.checkpoint(request, identity, attempt, epoch, int(checkpoint[1]))
        if action in ("/progress", "/finished") and request.command == "POST":
            body = json.loads(request.body(8192))
            with self.journal.transaction():
                tenant, row = self.current(identity)
                if not self.allow(row, attempt, epoch):
                    raise APIError("REGION_FENCED")
                step = body["step"]
                if step is not None and (type(step) is not int or not 0 <= step < row["max_steps"]):
                    raise APIError("BAD_REQUEST")
                updated = {**row, "completed_step": step, "state": "RUNNING"}
                if action == "/finished":
                    groups, _ = self.journal.items(tenant, "checkpoints/" + identity)
                    # It may be the checkpoint that this attempt resumed from.
                    if step is not None and all(group["step"] != step for group in groups):
                        raise APIError("BLOB_MISSING")
                    drained = body["drained"]
                    if type(drained) is not bool:
                        raise APIError("BAD_REQUEST")
                    if step == row["max_steps"] - 1:
                        updated["state"] = "SUCCEEDED"
                    elif drained:
                        updated.update(state="RECOVERING", drained=True)
                    else:
                        raise APIError("CONFLICT")
                row["tenant"] = tenant
                self.publish(row, epoch, attempt, 200, {}, [change("jobs", identity, updated)])
                return {"step": step}
        raise APIError("NOT_FOUND")

    def checkpoint(self, request, identity, attempt, epoch, step):
        with self.journal.lock:
            _, current = self.current(identity)
            if not self.allow(current, attempt, epoch):
                raise APIError("REGION_FENCED")
            if step >= current["max_steps"]:
                raise APIError("BAD_REQUEST")
        try:
            body = request.body(128 * 1024 * 1024)
            with tarfile.open(fileobj=BytesIO(body), mode="r:") as archive:
                files = archive.getmembers()
                if len(files) != len(MEMBERS) or {item.name for item in files} != MEMBERS:
                    raise APIError("BAD_REQUEST")
                staged = []
                for item in files:
                    if not item.isfile() or item.size <= 0:
                        raise APIError("BAD_REQUEST")
                    with archive.extractfile(item) as file:
                        sha, size = self.journal.publish_blob(iter(lambda: file.read(1024 * 1024), b""))
                    staged.append({"path": item.name, "sha256": sha, "bytes": size})
        except (tarfile.TarError, EOFError) as error:
            raise APIError("BAD_REQUEST") from error
        staged.sort(key=lambda member: member["path"])
        generation = f"e{epoch}-{step}-{attempt[:12]}"
        manifest = {"format": "twl-checkpoint-v1", "job_id": identity, "attempt_id": attempt, "generation": generation,
                    "step": step, "world_size": 2, "epoch": epoch, "region": self.lease.region, "files": staged.copy()}
        sha, size = self.journal.publish_blob([encoded(manifest)])
        staged.append({"path": "manifest.json", "sha256": sha, "bytes": size})
        with self.journal.transaction():
            tenant, row = self.current(identity)
            row["tenant"] = tenant
            if not self.allow(row, attempt, epoch):
                raise APIError("REGION_FENCED")
            space = "checkpoints/" + identity
            try:
                existing = self.journal.get(tenant, space, generation)
            except APIError as error:
                if error.code != "NOT_FOUND":
                    raise
            else:
                if existing["members"]["manifest.json"]["sha256"] != sha:
                    raise APIError("CONFLICT")
                return existing
            updates, members = [], {}
            for entry in staged:
                name = entry["path"]
                key = f"{identity}/{generation}/{name}"
                record = self.store.object_record("checkpoints", key, entry["sha256"], entry["bytes"], epoch)
                updates.append(change(*object_name("checkpoints", key), record))
                members[name] = {k: record[k] for k in ("key", "version_id", "sha256", "bytes")}
            listing = {"generation": generation, "step": step, "attempt_id": attempt, "epoch": epoch, "members": members}
            changes = [*updates, change(space, generation, listing)]
            self.publish(row, epoch, attempt, 200, listing, changes, [c["sha256"] for c in staged])
            return listing

    def rows(self):
        return [(tenant, row) for tenant in self.tenants
                for row in self.journal.items(tenant, "jobs", limit=1_000_000)[0]]

    def drained(self):
        return not any(self.live(row) for _, row in self.rows())

    def needs_attempt(self, row):
        return row["state"] in ACTIVE and not self.live(row)

    def assign(self, tenant, identity):
        with self.journal.transaction():
            epoch = self.lease.guard()
            row = self.journal.get(tenant, "jobs", identity)
            if not self.needs_attempt(row):
                return row    # it was cancelled or has finished meanwhile
            groups, _ = self.journal.items(tenant, "checkpoints/" + row["id"])
            best = max(groups, key=lambda g: (g["step"], int(g["epoch"])), default=None)
            attempt = uuid.uuid4().hex
            updated = row | {"attempt_id": attempt, "region": self.lease.region, "epoch": str(epoch),
                             "state": "RECOVERING" if row["attempt_id"] else "RUNNING",
                             "resumed_from": {k: best[k] for k in ("generation", "step")} if best else None,
                             "completed_step": best["step"] if best else None, "drained": False}
            event = self.journal.make_event(epoch, tenant, None, None, 200, {},
                                            [change("jobs", row["id"], updated)], [], None)
            self.journal.append(event)
            self.lease.guard(epoch)
            return updated

    def retain(self, tenant, job):
        identity = job["id"]
        space = "checkpoints/" + identity
        with self.journal.transaction():
            epoch = self.lease.guard()
            groups, _ = self.journal.items(tenant, space)
            groups.sort(key=lambda group: (group["step"], int(group["epoch"])), reverse=True)
            if len(groups) <= job["keep_last"]:
                return
            newest = groups[0]["generation"]
            row = self.journal.db.execute("""
                SELECT pos FROM changes WHERE tenant=? AND space=? AND key=? ORDER BY pos DESC LIMIT 1
            """, (tenant, space, newest)).fetchone()
            if row is None or self.replica.confirmed < row[0]:
                return
            retained = job["resumed_from"] if job["state"] in ACTIVE else None
            if retained and job["completed_step"] is not None and job["completed_step"] > retained["step"]:
                retained = None    # the resumed ranks have already finished restoring
            deleting = [group for group in groups[job["keep_last"]:]
                        if retained is None or group["generation"] != retained["generation"]]
            updates = []
            for group in deleting:
                updates.append(change(space, group["generation"], None))
                for member in group["members"].values():
                    updates.append(change("objects/checkpoints", member["key"], None))
            if updates:
                event = self.journal.make_event(epoch, tenant, None, None, 200, {}, updates, [], None)
                self.journal.append(event)
                self.lease.guard(epoch)

    def run(self):
        while not self.lease.stop.wait(0.5):
            if self.lease.role != "primary":
                continue
            with self.journal.lock:
                rows = self.rows()
            for tenant, row in rows:
                try:
                    if self.needs_attempt(row):
                        row = self.assign(tenant, row["id"])
                    if row["state"] in ACTIVE:
                        self.runner.ensure(tenant, row)
                    self.retain(tenant, row)
                except (APIError, OSError, ValueError, RuntimeError) as error:
                    logging.error("training attempt could not be reconciled: %s", error)
