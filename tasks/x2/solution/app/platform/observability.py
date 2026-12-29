"""Bounded asynchronous trace export and Prometheus counters for Quarry services."""
from collections import Counter, defaultdict
from http.client import HTTPException
from queue import Empty, Full, Queue
import re
import secrets
import threading
import time

from quarry import call, compact, Error

BUCKETS = ("0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf")


def context(header):
    match = re.fullmatch(r"[a-f0-9]{2}-([a-f0-9]{32})-([a-f0-9]{16})-[a-f0-9]{2}", header or "")
    if match and int(match[1], 16) and int(match[2], 16):
        return {"trace": match[1], "parent": match[2], "root": secrets.token_hex(8)}
    return {"trace": secrets.token_hex(16), "parent": "", "root": secrets.token_hex(8)}


def linked(trace, span):
    return {"traceId": trace["trace"], "spanId": span}


class Telemetry:
    def __init__(self, settings, pod, bucket=None):
        self.target = settings.get("otlp_endpoint")
        self.name = pod
        self.queue = Queue(maxsize=16384)
        self.started = time.time()
        self.lock = threading.Lock()
        self.counts = Counter()
        self.durations = defaultdict(lambda: [0] * (len(BUCKETS) + 1))
        self.freshness = [0] * (len(BUCKETS) + 1)
        self.bucket = bucket
        self.key = f"metrics/{pod}"
        self.dirty = False
        if self.bucket:
            previous = self.bucket.get(self.key) or {}
            self.counts.update({tuple(key): value for key, value in previous.get("counts", [])})
            self.durations.update(previous.get("durations", {}))
        if self.target:
            threading.Thread(target=self.export, daemon=True).start()
        if self.bucket:
            threading.Thread(target=self.checkpoint, daemon=True).start()

    def span(self, name, trace, start, attrs, *, ident=None, parent=None, links=()):
        if not self.target or trace is None:
            return
        attribute = lambda key, value: {"key":key, "value": {"intValue":str(value)} if type(value) is int else {"stringValue":str(value)}}
        end = time.time_ns()
        item = {"name": name, "traceId": trace["trace"], "spanId": ident or secrets.token_hex(8),
                "parentSpanId": trace["root"] if parent is None else parent,
                "startTimeUnixNano": str(start), "endTimeUnixNano": str(end),
                "attributes": [attribute(k, v) for k, v in attrs.items()], "links": list(links)}
        try:
            self.queue.put_nowait(item)
        except Full:
            pass

    def export(self):
        while True:
            batch = [self.queue.get()]
            time.sleep(.025)
            while len(batch) < 256:
                try:
                    batch.append(self.queue.get_nowait())
                except Empty:
                    break
            payload = compact({"resourceSpans": [{"scopeSpans": [{"spans": batch}]}]})
            for _ in range(3):
                try:
                    if call(self.target, "POST", "/v1/traces", "", payload, timeout=1)[0] == 200:
                        break
                except (OSError, HTTPException):
                    pass
                time.sleep(.1)

    @staticmethod
    def observe(hist, elapsed):
        for i, le in enumerate(BUCKETS):
            hist[i] += elapsed <= float(le)
        hist[-1] += elapsed

    def request(self, tenant, route, status, elapsed):
        with self.lock:
            self.counts[tenant,route,status] += 1
            self.observe(self.durations[route], elapsed)
            self.dirty = True

    def checkpoint(self):
        while True:
            time.sleep(.5)
            with self.lock:
                if not self.dirty:
                    continue
                data = {"counts": list(self.counts.items()),
                        "durations": {name: list(values) for name, values in self.durations.items()}}
                self.dirty = False
            try:
                self.bucket.put(self.key, data)
            except (OSError, HTTPException, Error):
                with self.lock:
                    self.dirty = True

    def local_metrics(self):
        with self.lock:
            rows = [sample("quarry_requests_total", count, tenant=tenant, route=route, code=code)
                    for (tenant,route,code), count in self.counts.items()]
            for route, hist in self.durations.items():
                rows.extend(histogram("quarry_request_duration_seconds", hist, route=route))
        return rows


def sample(name, value, **labels):
    def escape(value):
        return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')
    encoded = ",".join(f'{key}="{escape(value)}"' for key, value in labels.items())
    return f"{name}{'{' + encoded + '}' if encoded else ''} {value}"


def histogram(name, values, **labels):
    return [sample(name + "_bucket", values[i], le=le, **labels) for i, le in enumerate(BUCKETS)] + [
        sample(name + "_count", values[-2], **labels), sample(name + "_sum", values[-1], **labels)]


def exposition(rows):
    families = {"quarry_requests_total": "counter", "quarry_request_duration_seconds": "histogram",
                "quarry_index_vectors": "gauge", "quarry_shard_replicas_serving": "gauge",
                "quarry_freshness_lag_seconds": "histogram", "quarry_purge_pending_versions": "gauge",
                "quarry_billing_units_total": "counter", "process_start_time_seconds": "gauge"}
    # A TYPE directive must appear before the samples of its family.
    return ("\n".join([f"# TYPE {name} {kind}" for name, kind in families.items()] + rows) + "\n").encode()
