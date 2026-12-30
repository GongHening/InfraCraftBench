# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Trace export and Prometheus metrics of the Quarry services."""
from collections import Counter, defaultdict
from queue import Empty, Full, Queue
import re
import secrets
import threading
import time
import uuid

from quarry import call, compact, Error, TRANSPORT

BUCKETS = ("0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf")
FAMILIES = {"quarry_requests_total": "counter", "quarry_request_duration_seconds": "histogram",
            "quarry_index_vectors": "gauge", "quarry_shard_replicas_serving": "gauge",
            "quarry_freshness_lag_seconds": "histogram", "quarry_purge_pending_versions": "gauge",
            "quarry_billing_units_total": "counter", "process_start_time_seconds": "gauge"}


def context(header):
    """The trace of a request: that of its traceparent header, or a new one."""
    match = re.fullmatch(r"[a-f0-9]{2}-([a-f0-9]{32})-([a-f0-9]{16})-[a-f0-9]{2}", header or "")
    if match and int(match[1], 16) and int(match[2], 16):
        return {"trace": match[1], "parent": match[2], "root": secrets.token_hex(8)}
    return {"trace": secrets.token_hex(16), "parent": "", "root": secrets.token_hex(8)}


def linked(trace, span):
    return {"traceId": trace["trace"], "spanId": span}


class Telemetry:
    """Exports spans in the background, in small groups. When the collector cannot keep up, spans are dropped."""

    def __init__(self, target):
        self.target = target
        self.queue = Queue(maxsize=16384)
        threading.Thread(target=self.export, daemon=True).start()

    def span(self, name, trace, start, attributes, *, ident=None, parent=None, links=()):
        """Record a span that ends now. Its parent is the root span of the trace unless `parent` names another."""
        def encode(value):
            return {"intValue": str(value)} if type(value) is int else {"stringValue": str(value)}

        span = {"name": name, "traceId": trace["trace"], "spanId": ident or secrets.token_hex(8),
                "parentSpanId": trace["root"] if parent is None else parent,
                "startTimeUnixNano": str(start), "endTimeUnixNano": str(time.time_ns()),
                "attributes": [{"key": key, "value": encode(value)} for key, value in attributes.items()],
                "links": list(links)}
        try:
            self.queue.put_nowait(span)
        except Full:
            pass

    def export(self):
        while True:
            batch = [self.queue.get()]
            time.sleep(.025)
            try:
                while len(batch) < 256:
                    batch.append(self.queue.get_nowait())
            except Empty:
                pass
            payload = compact({"resourceSpans": [{"scopeSpans": [{"spans": batch}]}]})
            for _ in range(3):
                try:
                    if call(self.target, "POST", "/v1/traces", "", payload, timeout=1)[0] == 200:
                        break
                except TRANSPORT:
                    pass
                time.sleep(.1)
            for _ in batch:
                self.queue.task_done()

    def flush(self, timeout):
        """Wait until the spans recorded so far are exported."""
        until = time.monotonic() + timeout
        while self.queue.unfinished_tasks and time.monotonic() < until:
            time.sleep(.01)


class Histogram:
    """Cumulative bucket counts, followed by the sum of the observations."""

    def __init__(self):
        self.values = [0] * (len(BUCKETS) + 1)

    def observe(self, value):
        for i, limit in enumerate(BUCKETS):
            self.values[i] += value <= float(limit)
        self.values[-1] += value

    def add(self, values):
        self.values = [a + b for a, b in zip(self.values, values)]

    def rows(self, name, **labels):
        return [*(sample(name + "_bucket", count, le=limit, **labels) for count, limit in zip(self.values, BUCKETS)),
                sample(name + "_count", self.values[-2], **labels), sample(name + "_sum", self.values[-1], **labels)]


class Requests:
    """Counts the public requests of a gateway across restarts and replacements.

    Each instance saves its counts in an object of its own, and a scrape adds up the objects of all instances: while a
    gateway is replaced, two of them serve under one name."""

    def __init__(self, bucket, service):
        self.bucket, self.prefix = bucket, f"metrics/{service}/"
        self.key = self.prefix + uuid.uuid4().hex
        self.lock = threading.Lock()
        self.counts = Counter()                     # (tenant, route, status) -> requests
        self.durations = defaultdict(Histogram)     # by route
        self.changed = False
        self.others = {}                            # object of another instance -> (etag, counts)
        threading.Thread(target=self.persist, daemon=True).start()

    def count(self, tenant, route, status, elapsed):
        with self.lock:
            self.counts[tenant, route, status] += 1
            self.durations[route].observe(elapsed)
            self.changed = True

    def persist(self):
        while True:
            time.sleep(.5)
            self.save()

    def save(self):
        with self.lock:
            if not self.changed:
                return
            data = {"counts": [[*labels, count] for labels, count in self.counts.items()],
                    "durations": {route: list(histogram.values) for route, histogram in self.durations.items()}}
            self.changed = False
        try:
            self.bucket.put(self.key, data, timeout=2)
        except (Error, *TRANSPORT):
            self.changed = True

    def rows(self):
        try:
            for key, etag, _ in self.bucket.list(self.prefix):
                if key != self.key and self.others.get(key, ("",))[0] != etag:
                    self.others[key] = etag, self.bucket.get(key)
        except (Error, *TRANSPORT):
            pass        # the counts of the other instances as of the last scrape
        with self.lock:
            counts, durations = Counter(self.counts), defaultdict(Histogram)
            for route, histogram in self.durations.items():
                durations[route].add(histogram.values)
        for _, data in list(self.others.values()):      # scrapes can overlap
            for tenant, route, status, count in data["counts"]:
                counts[tenant, route, status] += count
            for route, values in data["durations"].items():
                durations[route].add(values)
        durations["admin"]      # the family is complete before the first request
        return [*(sample("quarry_requests_total", count, tenant=tenant, route=route, code=status)
                  for (tenant, route, status), count in counts.items()),
                *(row for route, histogram in durations.items()
                  for row in histogram.rows("quarry_request_duration_seconds", route=route))]


def sample(name, value, **labels):
    def escape(value):
        return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')

    encoded = ",".join(f'{key}="{escape(value)}"' for key, value in labels.items())
    return f"{name}{'{' + encoded + '}' if encoded else ''} {value}"


def exposition(rows):
    # A TYPE directive must appear before the samples of its family.
    return ("\n".join([f"# TYPE {name} {kind}" for name, kind in FAMILIES.items()] + rows) + "\n").encode()
