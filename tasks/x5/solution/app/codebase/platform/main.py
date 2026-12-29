#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Serve the regional journal and coordinate witness-backed ownership."""
from __future__ import annotations

import argparse
import hmac
import http.client
import json
import logging
import re
import shutil
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

from conflicts import Conflicts
from jobs import Jobs
from ledger import Ledger
from journal import HEX, Journal, change, digest, encoded
from lease import APIError, Lease, exchange
from replica import CHUNK, PREFIX, Replica
from store import Store
from telemetry import Telemetry

STATUS = {
    "BAD_REQUEST": 400, "BAD_BATCH": 400, "UNSUPPORTED_FORMAT": 400,
    "UNAUTHENTICATED": 401, "PERMISSION_DENIED": 403, "NOT_FOUND": 404,
    "CONFLICT": 409, "DIVERGED": 409, "EPOCH_MISMATCH": 409,
    "SWITCHOVER_PRECONDITION": 409, "RESYNC_INCOMPLETE": 409, "PRIMARY_ALIVE": 409,
    "PAYLOAD_TOO_LARGE": 413, "REGION_NOT_PRIMARY": 421,
    "CHECKSUM_MISMATCH": 422, "BLOB_MISSING": 422,
    "VERSION_NOT_IN_REGION": 404, "QUOTA_EXCEEDED": 429,
    "SWITCHOVER_IN_PROGRESS": 503, "REGION_FENCED": 503,
    "UNAVAILABLE": 503, "NOT_SERVING": 503, "TIMEOUT": 504,
}
RETRYABLE = {"VERSION_NOT_IN_REGION", "REGION_NOT_PRIMARY", "SWITCHOVER_PRECONDITION", "RESYNC_INCOMPLETE",
             "SWITCHOVER_IN_PROGRESS", "REGION_FENCED", "NOT_SERVING", "UNAVAILABLE", "TIMEOUT"}
HEALTH = {"/readyz", "/livez", "/geo/v1/status", "/geo/v1/policy", "/geo/v1/alerts", "/geo/v1/dashboard", "/metrics"}
TRACEPARENT = re.compile(r"00-(?!0{32}-)[0-9a-f]{32}-(?!0{16}-)[0-9a-f]{16}-[0-9a-f]{2}")


class Platform:
    route_ttl_ms = 1000
    rpo_bound_ms = 15000

    def __init__(self, config, data):
        self.config = config
        self.region = config["region"]
        self.peer = "west" if self.region == "east" else "east"
        keys = config["credentials"]
        self.principals = {token: ("tenant", tenant) for tenant, token in keys["tenants"].items()}
        self.principals.update({keys["operator"]: ("operator", None), keys["health"]: ("health", None)})
        self.principals.update({token: (direction, None) for direction, token in keys["replication"].items()})
        self.principals.update({token: ("witness", None) for token in keys["witness"].values()})
        self.inbound = self.peer + "_to_" + self.region
        self.journal = Journal(data)
        self.store = Store(self.journal, config["catalog"])
        self.lease = Lease(self.region, config["initial_primary"], config["witness_url"],
                           keys["witness"][self.region], self.journal.lock, self.journal.remember_epoch)
        self.replica = Replica(self.journal, self.lease, config["peer_replication"],
                               keys["replication"][self.region + "_to_" + self.peer], config["geo_format_max"])
        self.conflicts = self.replica.conflicts = Conflicts(self.journal, self.lease, self.replica, self.store)
        self.replica.local_open_conflicts = self.conflicts.open_count
        self.switchovers = {}
        self.inference = None
        self.ledger = Ledger(self.journal, config, self.replica) if "quotas" in config else None
        if config.get("simaccel_socket"):
            from inference import Inference
            self.inference = Inference(self.journal, self.store, config)
            self.replica.serving = lambda: self.inference.ready
        self.jobs = Jobs(self.journal, self.lease, self.replica, self.store, config)
        if config.get("training_image"):
            from kube_runner import KubeRunner
            self.jobs.runner = KubeRunner(self.jobs, config)
        self.telemetry = Telemetry(self, config.get("otlp_endpoint"))
        self.replica.applied = self.telemetry.replication_applied
        self.forwarding_key = hmac.new(keys["operator"].encode(), b"twinlake forwarding", "sha256").hexdigest()

    def follow_format_config(self, source, stopped):
        fixed = {name: value for name, value in self.config.items() if name != "geo_format_max"}
        while not stopped.wait(.25):
            try:
                updated = json.loads(source.read_text())
                maximum = updated.pop("geo_format_max")
            except (OSError, ValueError, KeyError, AttributeError):
                continue
            if updated == fixed and type(maximum) is int and self.replica.maximum < maximum <= 2:
                self.replica.maximum = maximum
                self.replica.format_observed = 0.

    def auth(self, kind, path, method, value):
        internal = re.fullmatch(r"/api/v1/_training/([0-9a-f]{32})/([0-9a-f]{32})(/.*)", path)
        if kind == "api" and internal:
            if not hmac.compare_digest(value, "Bearer " + self.jobs.token(internal[1], internal[2])):
                raise APIError("UNAUTHENTICATED")
            return "training", None
        principal, tenant = self.principals.get(value.removeprefix("Bearer ") if value.startswith("Bearer ") else "",
                                                (None, None))
        if principal is None:
            raise APIError("UNAUTHENTICATED")
        route = path == "/geo/v1/routes"
        if kind == "replication":
            permitted = path.startswith(PREFIX) and principal == self.inbound
        elif kind == "metrics":
            permitted = path == "/metrics" and method == "GET" and principal == "health"
        elif kind == "admin":
            permitted = path.startswith("/geo/v1/") and (
                principal == "operator" or principal == "health" and path in HEALTH and method == "GET")
        else:
            permitted = ((path.startswith("/api/v1/") or path == "/v1/chat/completions") and principal == "tenant"
                         or path in ("/readyz", "/livez") and principal == "health" and method == "GET"
                         or route and principal in ("tenant", "operator"))
        if not permitted:
            raise APIError("PERMISSION_DENIED")
        return principal, tenant

    def status(self):
        with self.journal.lock:
            lease = self.lease
            pos, _ = self.journal.head()
            ago = int((time.monotonic() - lease.last_contact) * 1000)
            local_primary = lease.holder == self.region
            role, remaining_ms = lease.snapshot()
            return {"format": "twl-status-v1", "region": self.region, "role": role,
                    "epoch": str(lease.epoch), "primary": lease.holder,
                    "lease": {"valid": role in ("primary", "draining"), "remaining_ms": remaining_ms},
                    "peer": {"region": self.peer, "reachable": self.replica.connected,
                             "last_contact_ms_ago": ago if self.replica.connected else None},
                    "replication": {"negotiated_format": self.replica.negotiated,
                                    "inbound": {"lag_ms": 0 if local_primary else self.replica.lag_ms(),
                                                "applied_position": str(pos)},
                                    "outbound": {"committed_position": str(pos),
                                                 "acked_position": str(self.replica.confirmed)}},
                    "rpo_bound_ms": self.rpo_bound_ms,
                    "conflicts_open": self.replica.known_open_conflicts(),
                    "version": "reference-dev"}

    def routes(self, tenant):
        if self.inference is not None:
            self.inference.healthy()
        with self.journal.lock:
            lease = self.lease
            regions = {}
            for region, addresses in self.config["api_endpoints"].items():
                local = region == self.region
                healthy = self.replica.connected if not local else lease.epoch > 0
                peer_status = self.replica.remote_state or {}
                mutable = (lease.role == "primary") if local else (healthy and peer_status.get("role") == "primary")
                regions[region] = {"api": addresses, "healthy": healthy, "accepting_writes": mutable}
            visible = {}
            names = (tenant,) if tenant else tuple(self.config["credentials"]["tenants"])
            for name in names:
                aliases, _ = self.journal.items(name, "aliases")
                for row in aliases:
                    alias = row["alias"]
                    try:
                        weights = self.journal.get("__operator", "traffic", alias)["weights"]
                    except APIError as error:
                        if error.code != "NOT_FOUND":
                            raise
                        weights = {"east": 50, "west": 50}
                    availability = {self.region: self.replica.serving(),
                                    self.peer: self.replica.connected and bool(peer_status.get("serving"))}
                    visible[alias] = {region: {"ref": row["ref"], "weight": weights[region],
                                                "serving": availability[region]} for region in regions}
            return {"format": "twl-routes-v1", "epoch": str(lease.epoch), "primary": lease.holder,
                    "issued_by": self.region, "ttl_ms": self.route_ttl_ms, "regions": regions, "aliases": visible}

    def switch(self, kind, args):
        lease = self.lease
        expected, target = args["expected_epoch"], args["to"]
        if not isinstance(expected, str) or not re.fullmatch(r"[1-9][0-9]{0,19}", expected):
            raise APIError("BAD_REQUEST")
        if target != self.peer:
            if target != self.region or lease.holder == self.region:
                raise APIError("BAD_REQUEST")
            url = self.config["peer_admin"].rstrip("/") + "/geo/v1/" + kind
            status, response = exchange(url, self.config["credentials"]["operator"], args, timeout=1.5)
            if status == 202:
                return response
            error = response["error"]
            raise APIError(error["code"], **{k: v for k, v in error.items()
                                            if k not in ("code", "message", "definite", "retryable", "region", "epoch")})
        with self.journal.lock:
            if str(lease.epoch) != expected:
                raise APIError("EPOCH_MISMATCH")
            lease.guard()
            if kind == "failback":
                if self.status()["conflicts_open"] or self.journal.head()[0] != self.replica.confirmed:
                    raise APIError("RESYNC_INCOMPLETE")
            else:
                limit = args["max_lag_ms"]
                if type(limit) is not int or limit < 0:
                    raise APIError("BAD_REQUEST")
                if not self.replica.connected or self.replica.lag_ms() > limit:
                    raise APIError("SWITCHOVER_PRECONDITION", reason="peer is unreachable or exceeds lag bound")
            identity = uuid.uuid4().hex
            row = {"id": identity, "kind": kind, "state": "DRAINING", "from": self.region, "to": target,
                   "old_epoch": expected, "new_epoch": None, "reason": None}
            self.switchovers[identity] = row
            lease.draining = True
        threading.Thread(target=self.complete_switch, args=(row,), daemon=True).start()
        return {key: row[key] for key in ("id", "from", "to")} | {"state": "DRAINING", "expected_epoch": expected}

    def complete_switch(self, row):
        limit = time.monotonic() + 30
        try:
            while time.monotonic() < limit:
                with self.journal.lock:
                    if self.lease.role != "draining":
                        raise APIError("REGION_FENCED")
                    if self.jobs.drained() and self.journal.head()[0] == self.replica.confirmed:
                        row["state"] = "TRANSFERRING"
                        break
                time.sleep(0.1)
            else:
                raise APIError("TIMEOUT")
            epoch = self.lease.transfer(row["to"])
            with self.journal.lock:
                row.update(state="COMPLETED", new_epoch=str(epoch))
        except (OSError, ValueError, http.client.HTTPException, APIError) as error:
            if row["state"] == "TRANSFERRING":
                self.confirm_transfer(row, error)
            else:
                with self.journal.lock:
                    row.update(state="ABORTED", reason=str(error))
                    self.lease.draining = False

    def confirm_transfer(self, row, error):
        while not self.lease.stop.wait(0.25):
            try:
                _, status, report = self.lease.call()
            except (OSError, ValueError, http.client.HTTPException):
                continue
            if status != 200:
                continue
            holder, epoch = report["holder"], report["epoch"]
            with self.journal.lock:
                if holder == row["to"] and int(epoch) == int(row["old_epoch"]) + 1:
                    self.lease.observe(epoch, holder)
                    row.update(state="COMPLETED", new_epoch=epoch)
                else:
                    row.update(state="ABORTED", reason=str(error))
                    self.lease.draining = False
            return

    def update_device_health(self):
        while not self.lease.stop.wait(0.35):
            if self.inference.healthy():
                self.inference.probe_idle_device()

    def forward_inference(self, headers, raw, gateway):
        if hmac.compare_digest(headers.get("x-twl-forwarded", ""), self.forwarding_key):
            raise APIError("NOT_SERVING")
        peer = self.replica.remote_state or {}
        if not self.replica.connected or not peer.get("serving"):
            raise APIError("NOT_SERVING")
        url = urlsplit(self.config["peer_api"])
        kind = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
        conn = kind(url.hostname, url.port, timeout=25)
        forwarded = {name: value for name, value in headers.items()
                     if name not in ("host", "connection", "transfer-encoding", "x-twl-forwarded")}
        forwarded["X-Twl-Forwarded"] = self.forwarding_key
        span = self.telemetry.open("twl.inference.forward", self.telemetry.context(gateway))
        if span is not None:
            forwarded["traceparent"] = self.telemetry.context(span)
        try:
            conn.request("POST", "/v1/chat/completions", raw, forwarded)
            response = conn.getresponse()
            body = json.loads(response.read())
            outgoing = {name: value for name, value in response.getheaders()
                        if name.lower().startswith(("x-geo-", "x-idd-", "retry-after"))}
            return response.status, body, outgoing
        except (OSError, ValueError, http.client.HTTPException) as error:
            raise APIError("UNAVAILABLE") from error
        finally:
            conn.close()
            self.telemetry.close(span)

    def infer(self, tenant, headers, raw, gateway):
        if self.inference is None:
            raise APIError("NOT_SERVING")
        rid = headers.get("x-idd-request-id")
        parsed = self.inference.request(raw, rid)
        unit = headers.get("idempotency-key", rid)
        if not re.fullmatch(r"[ -~]{1,128}", unit):
            raise APIError("BAD_REQUEST")
        fingerprint = digest(raw)
        if self.ledger is not None:
            with self.journal.lock:
                replay = self.ledger.replay(tenant, unit, fingerprint)
            if replay is not None:
                return self.completion(replay)
        try:
            version = self.inference.version(tenant, parsed[0]["model"])
            if not self.inference.healthy():
                raise APIError("NOT_SERVING")
        except APIError as error:
            if error.code not in ("NOT_SERVING", "VERSION_NOT_IN_REGION"):
                raise
            if hmac.compare_digest(headers.get("x-twl-forwarded", ""), self.forwarding_key):
                raise
            if not self.replica.connected or not (self.replica.remote_state or {}).get("serving"):
                raise
            return self.forward_inference(headers, raw, gateway)
        if self.ledger is not None:
            replay = self.ledger.reserve(tenant, unit, fingerprint, len(parsed[1]) + parsed[3])
            if replay is not None:
                return self.completion(replay)
        forwarded = hmac.compare_digest(headers.get("x-twl-forwarded", ""), self.forwarding_key)
        parent = headers.get("traceparent") if forwarded else self.telemetry.context(gateway)
        serve_span = self.telemetry.open("twl.inference.serve", parent)
        try:
            result = self.inference.complete(tenant, rid, parsed, version)
            if self.ledger is not None:
                self.ledger.complete(tenant, unit, fingerprint, result)
        except BaseException as error:
            if self.ledger is not None:
                self.ledger.abort(tenant, unit)
            if isinstance(error, APIError) and error.code == "NOT_SERVING" and not forwarded:
                return self.forward_inference(headers, raw, gateway)
            raise
        finally:
            self.telemetry.close(serve_span)
        return self.completion(result)

    def completion(self, result):
        return 200, result, {"X-IDD-Served-Region": self.region, "X-IDD-Served-Model-Version": result["model"]}

    def internal(self, request, path, query, headers):
        method = request.command
        if path == PREFIX + "hello" and method == "GET":
            return 200, self.replica.hello(), {}
        if self.ledger is not None and method == "POST":
            if path == PREFIX + "ledger/sync":
                return 200, self.ledger.sync(json.loads(request.body(8 * CHUNK))), {}
            if path == PREFIX + "ledger/grant":
                return 200, self.ledger.grant(json.loads(request.body(CHUNK))), {}
        if path == PREFIX + "heartbeat" and method == "POST":
            return 200, self.replica.accept_heartbeat(json.loads(request.body(CHUNK))), {}
        if path == PREFIX + "batches" and method == "POST":
            return 200, self.replica.accept_batch(headers, request.body(16 * CHUNK)), {}
        if path == PREFIX + "alias-receipts" and method == "POST":
            return 200, self.replica.accept_aliases(headers, request.body(CHUNK)), {}
        if path == PREFIX + "branch" and method == "GET":
            position = int(query["position"])
            if position < 0:
                raise APIError("BAD_BATCH")
            return 200, self.replica.branch(query["epoch"], position, query.get("records") == "1"), {}
        if path == PREFIX + "rewind" and method == "POST":
            args = json.loads(request.body(CHUNK))
            if type(args["common"]) is not int or args["common"] < 0:
                raise APIError("BAD_BATCH")
            return 200, self.replica.rewind(args["epoch"], args["common"], args["expected"], args["old_head"]), {}
        if path.startswith(PREFIX + "blobs/"):
            sha = path.removeprefix(PREFIX + "blobs/")
            if not HEX.fullmatch(sha):
                raise APIError("BAD_BATCH")
            if method == "PUT":
                _, size = self.journal.publish_blob(request.blocks(2 * 1024 * CHUNK), sha)
                return 200, {"bytes": str(size)}, {}
            if method == "GET":
                blob = self.journal.blob(sha)
                if not blob.is_file():
                    raise APIError("NOT_FOUND")
                return 200, blob, {}
        raise APIError("NOT_FOUND")

    def dispatch(self, request, path, query, headers, tenant):
        kind = request.server.kind
        method = request.command
        if tenant is not None and query.get("tenant", tenant) != tenant:
            raise APIError("PERMISSION_DENIED")
        if kind == "api" and path.startswith("/api/v1/_training/"):
            _, _, _, _, identity, attempt, action = path.split("/", 6)
            return 200, self.jobs.control(request, identity, attempt, "/" + action, headers.get("x-geo-epoch")), {}
        if kind == "metrics":
            return 200, self.telemetry.metrics(), {"Content-Type": "text/plain; version=0.0.4"}
        if kind == "replication":
            return self.internal(request, path, query, headers)
        if path in ("/readyz", "/livez") and method == "GET":
            if self.lease.epoch == 0 or self.inference is None:
                raise APIError("NOT_SERVING")
            # A device fault can be served through the healthy peer while its route converges.
            if not self.inference.healthy() and not (self.replica.remote_state or {}).get("serving"):
                raise APIError("NOT_SERVING")
            return 200, {"ready": True}, {}
        if path == "/geo/v1/routes" and method == "GET":
            return 200, self.routes(tenant), {}
        if path == "/geo/v1/status" and method == "GET":
            return 200, self.status(), {}
        if path == "/geo/v1/alerts" and method == "GET":
            return 200, self.telemetry.alerts(), {}
        if path == "/geo/v1/dashboard" and method == "GET":
            return 200, {"format": "twl-dashboard-v1", "panels": [
                {"title": "Replication lag", "expr": "twl_replication_lag_seconds", "unit": "seconds"},
                {"title": "Active epoch", "expr": "twl_geo_epoch", "unit": "count"},
                {"title": "Unresolved conflicts", "expr": "twl_conflicts_open", "unit": "count"},
                {"title": "Quota usage", "expr": "twl_quota_used_tokens", "unit": "tokens"}]}, {}
        if path == "/geo/v1/policy" and method == "GET":
            return 200, {"rpo_bound_ms": self.rpo_bound_ms, "lease_ttl_ms": self.lease.ttl_ms,
                         "route_ttl_ms": self.route_ttl_ms, "detection_ms": self.lease.detection_ms}, {}
        if path in ("/geo/v1/switchover", "/geo/v1/failback") and method == "POST":
            return 202, self.switch(path.rsplit("/", 1)[1], json.loads(request.body(CHUNK))), {}
        if path.startswith("/geo/v1/switchovers/") and method == "GET":
            identity = path.rsplit("/", 1)[1]
            with self.journal.lock:
                row = self.switchovers.get(identity)
                if row is not None:
                    return 200, row.copy(), {}
            if query.get("regional") == "1":
                raise APIError("NOT_FOUND")
            url = self.config["peer_admin"].rstrip("/") + path + "?regional=1"
            status, response = exchange(url, self.config["credentials"]["operator"], timeout=1.5)
            if status != 200:
                raise APIError("NOT_FOUND")
            return 200, response, {}
        if path == "/geo/v1/conflicts" and method == "GET":
            if self.lease.holder == self.peer and query.get("regional") != "1":
                url = self.config["peer_admin"].rstrip("/") + path + "?regional=1"
                try:
                    code, response = exchange(url, self.config["credentials"]["operator"], timeout=1.5)
                except (OSError, ValueError, http.client.HTTPException):
                    pass
                else:
                    if code == 200:
                        return code, response, {}
            return 200, {"conflicts": self.conflicts.documents()}, {}
        if path.startswith("/geo/v1/conflicts/") and path.endswith("/resolve") and method == "POST":
            identity = path.split("/")[4]
            return 200, self.conflicts.resolve(identity, json.loads(request.body(CHUNK))["action"]), {}
        if path == "/geo/v1/failover" and method == "POST":
            args = json.loads(request.body(CHUNK))
            if args["to"] != self.region or args["force"] is not True:
                raise APIError("BAD_REQUEST")
            expected = int(args["expected_epoch"])
            with self.journal.lock:
                already_promoted = self.lease.role == "primary" and self.lease.epoch > expected
                if not already_promoted and self.lease.epoch != expected:
                    raise APIError("EPOCH_MISMATCH")
            if not already_promoted:
                self.lease.update(forced=True)
            if self.lease.role != "primary":
                raise APIError("UNAVAILABLE")
            return 200, {"epoch": str(self.lease.epoch), "primary": self.region}, {}
        if path.startswith("/geo/v1/traffic/") and method == "PUT":
            alias = path.rsplit("/", 1)[1]
            args = json.loads(request.body(CHUNK))
            weights = args["weights"]
            if (not re.fullmatch(r"[a-z0-9-]{1,32}", alias) or set(weights) != {"east", "west"}
                    or not all(type(v) is int and 0 <= v <= 100 for v in weights.values()) or sum(weights.values()) != 100):
                raise APIError("BAD_REQUEST")
            row = {"alias": alias, "weights": weights}
            if self.lease.holder == self.peer:
                url = self.config["peer_admin"].rstrip("/") + path
                target = urlsplit(url)
                connection = http.client.HTTPConnection(target.hostname, target.port, timeout=2)
                token = self.config["credentials"]["operator"]
                try:
                    connection.request("PUT", target.path, encoded(args), {"Authorization": "Bearer " + token})
                    response = connection.getresponse()
                    return response.status, json.loads(response.read()), {}
                finally:
                    connection.close()
            self.journal.commit(self.lease, "__operator", None, None, None,
                                lambda _: (200, row, [change("traffic", alias, row)], []))
            return 200, row, {}
        if path == "/v1/chat/completions" and method == "POST":
            if headers.get("traceparent") and not TRACEPARENT.fullmatch(headers["traceparent"]):
                raise APIError("BAD_REQUEST")
            raw = request.body(CHUNK)
            forwarded = hmac.compare_digest(headers.get("x-twl-forwarded", ""), self.forwarding_key)
            span = None if forwarded else self.telemetry.open("twl.inference.gateway", headers.get("traceparent"))
            model = json.loads(raw).get("model", "")
            alias = model if isinstance(model, str) and re.fullmatch(r"[a-z0-9-]{1,32}", model) else ""
            try:
                status, result, outgoing = self.infer(tenant, headers, raw, span)
            except APIError as error:
                self.telemetry.inference(alias, self.region, STATUS.get(error.code, 503))
                raise
            finally:
                self.telemetry.close(span)
            self.telemetry.inference(alias, outgoing.get("X-IDD-Served-Region", self.region), status)
            return status, result, outgoing
        if self.ledger is not None and method == "GET" and path in (
                "/api/v1/usage", "/api/v1/billing/balance", "/api/v1/quota"):
            return 200, self.ledger.get(tenant, path), {}
        if not path.startswith("/api/v1/") or tenant is None:
            raise APIError("NOT_FOUND")
        if method == "GET" and path.startswith("/api/v1/jobs/"):
            return 200, self.jobs.get(tenant, path), {}
        if method in ("GET", "HEAD"):
            with self.journal.lock:
                result, response_headers = self.store.get(tenant, path, query, method)
            return 200, result, response_headers
        trace = headers.get("traceparent")
        idem = headers.get("idempotency-key")
        if trace is not None and not TRACEPARENT.fullmatch(trace):
            raise APIError("BAD_REQUEST")
        if not idem or not re.fullmatch(r"[ -~]{1,128}", idem):
            raise APIError("BAD_REQUEST")
        with self.journal.lock:
            expected_epoch = self.lease.guard()
        checksum = self.store.incoming_blob(method, path, headers)
        if checksum is not None:
            stored = self.journal.publish_blob(request.blocks(64 * CHUNK), checksum)
            body = b""
            body_digest = stored[0]
        else:
            body = request.body(64 * CHUNK)
            stored = None
            body_digest = digest(body)
        fingerprint = digest(encoded([method, path, body_digest]))
        if self.store.completes_upload(method, path):
            # Replays must still work after completion has removed the upload metadata.
            # Commit checks the original epoch, key and part snapshot again after assembly.
            with self.journal.lock:
                self.lease.guard(expected_epoch)
                prior = self.journal.replay(tenant, idem, fingerprint)
                if prior is None:
                    plan = self.store.upload_plan(tenant, path, body)
            if prior is None:
                stored = self.store.assemble_uploads(plan)
        if path == "/api/v1/jobs" or path.startswith("/api/v1/jobs/"):
            def prepare(epoch):
                return self.jobs.prepare(tenant, method, path, body, epoch)
        else:
            def prepare(epoch):
                return self.store.prepare(tenant, method, path, body, headers, epoch, stored)
        span = self.telemetry.open("twl.mutation.commit", trace)
        event, replay = self.journal.commit(self.lease, tenant, idem, fingerprint,
                                            self.telemetry.context(span), prepare, expected_epoch)
        if not replay:
            self.telemetry.close(span)
        with self.journal.lock:
            try:
                self.lease.guard(expected_epoch)
            except APIError as error:
                # The mutation is committed. A planned switchover that began draining after the commit
                # carries it to the new primary, so it is acknowledged. After any other change of the
                # lease this region cannot tell what became of it.
                if error.code != "SWITCHOVER_IN_PROGRESS":
                    raise APIError("UNAVAILABLE") from error
        outgoing = {"X-Geo-Epoch": event["epoch"]}
        if replay:
            outgoing["Idempotent-Replay"] = "true"
        return event["status"], event["response"], outgoing


class Request(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def blocks(self, max_size):
        size = int(self.headers.get("Content-Length", "0"))
        if size < 0 or self.headers.get("Transfer-Encoding"):
            raise APIError("BAD_REQUEST")
        if size > max_size:
            raise APIError("PAYLOAD_TOO_LARGE")
        while size:
            block = self.rfile.read(min(CHUNK, size))
            if not block:
                raise APIError("BAD_REQUEST")
            size -= len(block)
            yield block

    def body(self, max_size):
        return b"".join(self.blocks(max_size))

    def handle_expect_100(self):
        # Authentication is checked before reading the body. Clients may send the body
        # only after the server authorizes their request headers.
        try:
            self.server.application.auth(self.server.kind, urlsplit(self.path).path, self.command,
                                         self.headers.get("Authorization", ""))
        except APIError as error:
            self.failure(error)
            return False
        return super().handle_expect_100()

    def failure(self, error):
        app = self.server.application
        app.telemetry.capture_failure(error)
        result = {"code": error.code, "message": error.code.replace("_", " ").capitalize(),
                  "definite": error.code not in ("TIMEOUT", "UNAVAILABLE"), "retryable": error.code in RETRYABLE,
                  "region": app.region, "epoch": str(app.lease.epoch), **error.detail}
        extra = {"Retry-After-Ms": "200"} if error.code == "SWITCHOVER_IN_PROGRESS" else {}
        self.send(STATUS.get(error.code, 503), {"error": result}, extra)

    def serve(self):
        self.close_connection = True
        app = self.server.application
        try:
            uri = urlsplit(self.path)
            headers = {key.lower(): value for key, value in self.headers.items()}
            _, tenant = app.auth(self.server.kind, uri.path, self.command, headers.get("authorization", ""))
            status, body, extra = app.dispatch(self, uri.path, dict(parse_qsl(uri.query)), headers, tenant)
            self.send(status, body, extra)
        except APIError as error:
            self.failure(error)
        except (ValueError, KeyError, TypeError, AttributeError):
            self.failure(APIError("BAD_REQUEST"))
        except (BrokenPipeError, ConnectionResetError):
            pass
        except (OSError, http.client.HTTPException):
            self.failure(APIError("UNAVAILABLE"))

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = serve

    def send(self, status, body, headers):
        platform = self.server.application
        is_file = isinstance(body, Path)
        if is_file:
            size = body.stat().st_size
            content_type = "application/octet-stream"
        else:
            if not isinstance(body, bytes):
                body = encoded(body)
            size = len(body)
            content_type = "application/json"
        self.send_response(status)
        combined = {"Connection": "close", "Content-Type": content_type, "Content-Length": str(size),
                    "X-Geo-Region": platform.region, "X-Geo-Epoch": str(platform.lease.epoch),
                    "X-Geo-Role": platform.lease.role, **headers}
        for key, value in combined.items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            if is_file:
                with body.open("rb") as file:
                    shutil.copyfileobj(file, self.wfile, CHUNK)
            else:
                self.wfile.write(body)

    def log_message(self, _format, *args):
        return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--ports", default="8080,8081,9090,8083")
    args = parser.parse_args()
    app = Platform(json.loads(args.config.read_text()), args.data)
    services = []
    for kind, port in zip(("api", "admin", "metrics", "replication"), map(int, args.ports.split(",")), strict=True):
        server = ThreadingHTTPServer((args.bind, port), Request)
        server.application = app
        server.kind = kind
        services.append(server)
    workers = [app.lease.run, app.replica.heartbeat, app.replica.publish, app.replica.publish_aliases, app.telemetry.run,
               lambda: app.follow_format_config(args.config, app.replica.stop),
               *(s.serve_forever for s in services)]
    if app.inference is not None:
        workers.append(app.update_device_health)
    if app.ledger is not None:
        workers.append(app.ledger.run)
    if app.jobs.runner is not None:
        workers.append(app.jobs.run)
    for worker in workers:
        threading.Thread(target=worker, daemon=True).start()
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        logging.info("shutting down")
        app.lease.stop.set()
        app.replica.stop.set()
        app.telemetry.stop.set()
        if app.ledger is not None:
            app.ledger.stop.set()
        for service in services:
            service.shutdown()


if __name__ == "__main__":
    main()
