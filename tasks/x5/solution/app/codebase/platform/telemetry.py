# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Expose measured regional status and export trace spans asynchronously."""
from __future__ import annotations

from collections import Counter
import json
from queue import Empty, Full, Queue
import secrets
import threading
import time
from urllib.request import Request, urlopen

GAUGES = ("twl_geo_epoch", "twl_geo_role", "twl_geo_lease_remaining_seconds", "twl_replication_lag_seconds",
          "twl_replication_negotiated_format", "twl_conflicts_open", "twl_quota_used_tokens",
          "twl_route_document_epoch", "twl_replication_backlog_records", "twl_replication_backlog_bytes")
COUNTERS = ("twl_replication_applied_records_total", "twl_fenced_writes_total", "twl_inference_requests_total")
FENCES = {"REGION_NOT_PRIMARY": "not_primary", "REGION_FENCED": "fenced", "SWITCHOVER_IN_PROGRESS": "draining"}


class PeerAlert:
    """Measure silence between successful exchanges, including while a region was frozen."""
    silence_s = 30

    def __init__(self, started, recovery_s):
        self.last = started
        self.recovery_s = recovery_s
        self.recovered = None
        self.lock = threading.Lock()

    def contact(self, at):
        # Heartbeats and batch handlers can finish concurrently. This lock only
        # protects timestamps and never encloses a journal read or network call.
        with self.lock:
            if at <= self.last:
                return
            if at - self.last >= self.silence_s:
                self.recovered = (self.last + self.silence_s, at)
            self.last = at

    def age_ms(self):
        with self.lock:
            now = time.monotonic()
            if now - self.last >= self.silence_s:
                since = self.last + self.silence_s
            elif self.recovered and now - self.recovered[1] < self.recovery_s:
                # Allow one failure-detection interval for connectivity to settle.
                # Further successful exchanges must not postpone clearing.
                since = self.recovered[0]
            else:
                return None
            return int((now - since) * 1000)


class Telemetry:
    def __init__(self, app, endpoint):
        self.app = app
        self.region = app.region
        self.endpoint = endpoint.rstrip("/") + "/v1/traces" if endpoint else None
        self.peer_alert = PeerAlert(app.lease.last_contact, app.lease.detection_ms / 1000)
        app.replica.on_peer_contact = self.peer_alert.contact
        self.counts = Counter()
        self.since = {}
        self.lock = threading.Lock()
        self.queue = Queue(8192)
        self.stop = threading.Event()

    def inc(self, name, **labels):
        with self.lock:
            self.counts[(name, tuple(sorted(labels.items())))] += 1

    def capture_failure(self, error):
        if error.code in FENCES:
            self.inc("twl_fenced_writes_total", region=self.region, reason=FENCES[error.code])

    def inference(self, alias, served_region, status):
        self.inc("twl_inference_requests_total", region=self.region, alias=alias,
                 served_region=served_region, code=f"{status // 100}xx")

    def metrics(self):
        state = self.app.status()
        region = self.region
        peer = self.app.peer
        inbound = state["replication"]["inbound"]
        rows = [f"# TYPE {name} gauge" for name in GAUGES]
        rows.extend(f"# TYPE {name} counter" for name in COUNTERS)

        def sample(name, value, **labels):
            suffix = ",".join(f"{key}={json.dumps(val)}" for key, val in sorted(labels.items()))
            rows.append(f"{name}{{{suffix}}} {value}")

        sample("twl_geo_epoch", state["epoch"], region=region)
        for role in ("primary", "secondary", "draining", "fenced"):
            sample("twl_geo_role", int(state["role"] == role), region=region, role=role)
        sample("twl_geo_lease_remaining_seconds", state["lease"]["remaining_ms"] / 1000, region=region)
        sample("twl_replication_lag_seconds", inbound["lag_ms"] / 1000, source=peer, target=region)
        sample("twl_replication_negotiated_format", state["replication"]["negotiated_format"], region=region)
        sample("twl_conflicts_open", state["conflicts_open"], region=region)
        sample("twl_route_document_epoch", state["epoch"], region=region)
        with self.app.journal.lock:
            records, record_bytes = 0, 0
            if self.app.lease.holder == region:
                records, record_bytes = self.app.journal.db.execute(
                    "SELECT COUNT(*), COALESCE(SUM(length(content)), 0) FROM events WHERE pos>?",
                    (self.app.replica.confirmed,)).fetchone()
        sample("twl_replication_backlog_records", records, source=region, target=peer, stream="journal")
        sample("twl_replication_backlog_bytes", record_bytes, source=region, target=peer, stream="journal")
        if self.app.ledger is not None:
            for tenant in self.app.ledger.limits:
                usage = self.app.ledger.get(tenant, "/api/v1/quota")
                sample("twl_quota_used_tokens", usage["used_tokens"], tenant=tenant)
        with self.lock:
            counts = dict(self.counts)
        for name, labels in [
            ("twl_replication_applied_records_total", {"source": peer, "target": region}),
            *[("twl_fenced_writes_total", {"region": region, "reason": reason}) for reason in FENCES.values()],
            ("twl_inference_requests_total", {"region": region, "alias": "", "served_region": region, "code": "2xx"}),
        ]:
            counts.setdefault((name, tuple(sorted(labels.items()))), 0)
        for (name, labels), value in counts.items():
            sample(name, value, **dict(labels))
        return ("\n".join(rows) + "\n").encode()

    def alerts(self):
        state = self.app.status()
        now = time.monotonic()
        checks = [
            ("GeoReplicationLagHigh", {"source": self.app.peer, "target": self.region},
             state["replication"]["inbound"]["lag_ms"] > state["rpo_bound_ms"] / 2, 30),
            ("GeoConflictsPending", {}, bool(state["conflicts_open"]), 0),
        ]
        rows = []
        with self.lock:
            for name, labels, condition, delay in checks:
                if not condition:
                    self.since.pop(name, None)
                    continue
                elapsed = now - self.since.setdefault(name, now)
                if elapsed >= delay:
                    rows.append({"name": name, "labels": labels, "active_since_ms_ago": int(elapsed * 1000)})
        peer_age = self.peer_alert.age_ms()
        if peer_age is not None:
            rows.append({"name": "GeoPeerUnreachable", "labels": {"peer": self.app.peer},
                         "active_since_ms_ago": peer_age})
        return {"alerts": rows}

    def open(self, name, parent, epoch=None):
        if not parent or self.endpoint is None:
            return None
        _, trace_id, parent_id, flags = parent.split("-")
        span_id = secrets.token_hex(8)
        return {"name": name, "traceId": trace_id, "parentSpanId": parent_id, "spanId": span_id, "flags": flags,
                "kind": 2, "startTimeUnixNano": str(time.time_ns()), "attributes": [
                    {"key": "twl.region", "value": {"stringValue": self.region}},
                    {"key": "twl.epoch", "value": {"stringValue": str(self.app.lease.epoch if epoch is None else epoch)}}
                ]}

    @staticmethod
    def context(span):
        if span is not None:
            return f"00-{span['traceId']}-{span['spanId']}-{span['flags']}"

    def close(self, span):
        if span is None:
            return
        span["endTimeUnixNano"] = str(max(time.time_ns(), int(span["startTimeUnixNano"])))
        span.pop("flags", None)
        try:
            self.queue.put_nowait(span)
        except Full:
            return

    def replication_applied(self, event, fmt):
        self.inc("twl_replication_applied_records_total", source=self.app.peer, target=self.region)
        if fmt == 2:
            span = self.open("twl.replication.apply", event.get("traceparent"), event["epoch"])
            self.close(span)

    def run(self):
        while not self.stop.is_set():
            self.alerts()
            spans = []
            try:
                spans.append(self.queue.get(timeout=0.25))
            except Empty:
                continue
            for _ in range(127):
                try:
                    spans.append(self.queue.get_nowait())
                except Empty:
                    break
            document = {"resourceSpans": [{"scopeSpans": [{"scope": {"name": "twinlake"}, "spans": spans}]}]}
            request = Request(self.endpoint, json.dumps(document).encode(), {"Content-Type": "application/json"})
            try:
                with urlopen(request, timeout=1.5) as reply:
                    reply.read()
            except OSError:
                continue
