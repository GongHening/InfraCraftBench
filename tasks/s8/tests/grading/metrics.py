"""Prometheus text parsing and the observability.md contract."""
import math
import re

from common import Violation, require

SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)(\s+\S+)?$')
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"\s*,?\s*')
BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
META_OPS = {"mkdir", "create", "unlink", "rmdir", "rename", "link", "lookup", "getattr", "readdir", "open", "close",
            "commit", "stage", "clone", "publish"}
CHUNK_OPS = {"write", "seal", "read", "stat", "list", "delete"}

# family -> (type, labels, roles)
REQUIRED = {
    "lattice_meta_requests_total": ("counter", {"op", "code"}, "meta"),
    "lattice_meta_request_duration_seconds": ("histogram", {"op"}, "meta"),
    "lattice_txn_total": ("counter", {"scope", "outcome"}, "meta"),
    "lattice_txn_recovered_total": ("counter", {"outcome"}, "meta"),
    "lattice_sessions_active": ("gauge", set(), "meta"),
    "lattice_chunk_volume_bytes": ("gauge", {"node"}, "chunk"),
    "lattice_chunk_replicas": ("gauge", {"node", "state"}, "chunk"),
    "lattice_chunk_requests_total": ("counter", {"node", "op", "code"}, "chunk"),
    "lattice_gc_cycles_total": ("counter", {"result"}, "gc"),
    "lattice_gc_reclaimed_bytes_total": ("counter", set(), "gc"),
    "lattice_gc_retained_files": ("gauge", set(), "gc"),
    "lattice_gc_orphan_bytes": ("gauge", set(), "gc"),
    "lattice_kv_is_leader": ("gauge", {"shard", "replica"}, "kv"),
    "lattice_kv_term": ("gauge", {"shard", "replica"}, "kv"),
}
ENUMS = {
    ("lattice_txn_total", "scope"): {"single", "multi"},
    ("lattice_txn_total", "outcome"): {"committed", "aborted"},
    ("lattice_txn_recovered_total", "outcome"): {"committed", "aborted"},
    ("lattice_chunk_replicas", "state"): {"open", "sealed"},
    ("lattice_gc_cycles_total", "result"): {"ok", "error"},
    ("lattice_meta_requests_total", "op"): META_OPS,
    ("lattice_meta_request_duration_seconds", "op"): META_OPS,
    ("lattice_chunk_requests_total", "op"): CHUNK_OPS,
}


class Scrape:
    def __init__(self, text):
        self.types = {}
        self.samples = []
        for number, line in enumerate(text.splitlines(), 1):
            line = line.strip()
            if not line:
                continue
            if line.startswith("#"):
                parts = line.split()
                if len(parts) >= 4 and parts[1] == "TYPE":
                    self.types[parts[2]] = parts[3]
                continue
            match = SAMPLE.match(line)
            if not match:
                raise Violation(f"metrics line {number} is not Prometheus text: {line[:80]!r}")
            labels = {}
            body = match.group(3) or ""
            consumed = 0
            for label in LABEL.finditer(body):
                if label.start() != consumed:
                    raise Violation(f"metrics line {number}: malformed labels")
                labels[label.group(1)] = bytes(label.group(2), "utf-8").decode("unicode_escape")
                consumed = label.end()
            if consumed != len(body.strip()) and body.strip():
                raise Violation(f"metrics line {number}: malformed labels")
            value = match.group(4)
            number_value = math.inf if value == "+Inf" else -math.inf if value == "-Inf" else float(value)
            self.samples.append((match.group(1), labels, number_value))

    def family(self, name):
        kind = self.types.get(name)
        if kind == "histogram":
            names = {name + "_bucket", name + "_sum", name + "_count"}
        else:
            names = {name}
        return [(n, labels, value) for n, labels, value in self.samples if n in names]

    def value(self, name, **labels):
        total = 0.0
        found = False
        for n, sample_labels, value in self.samples:
            if n == name and all(sample_labels.get(k) == v for k, v in labels.items()):
                total += value
                found = True
        return total if found else None


def check_family(scrape, name, where):
    kind, labels, _ = REQUIRED[name]
    require(scrape.types.get(name) == kind, f"{where}: {name} must be declared as {kind}, got {scrape.types.get(name)}")
    rows = scrape.family(name)
    require(rows, f"{where}: {name} has no samples")
    for sample_name, sample_labels, value in rows:
        expected = set(labels) | ({"le"} if sample_name.endswith("_bucket") else set())
        require(set(sample_labels) == expected, f"{where}: {sample_name} labels {sorted(sample_labels)} != {sorted(expected)}")
        require(math.isfinite(value) and value >= 0, f"{where}: {sample_name} has invalid value {value}")
        for label, allowed in ((lbl, ENUMS.get((name, lbl))) for lbl in labels):
            if allowed is not None:
                require(sample_labels[label] in allowed, f"{where}: {name} {label}={sample_labels[label]!r} not allowed")
    if kind == "histogram":
        check_histogram(scrape, name, where)


def check_histogram(scrape, name, where):
    series = {}
    for sample_name, labels, value in scrape.family(name):
        key = tuple(sorted((k, v) for k, v in labels.items() if k != "le"))
        entry = series.setdefault(key, {"buckets": {}, "sum": None, "count": None})
        if sample_name.endswith("_bucket"):
            bound = math.inf if labels["le"] == "+Inf" else float(labels["le"])
            entry["buckets"][bound] = value
        elif sample_name.endswith("_sum"):
            entry["sum"] = value
        else:
            entry["count"] = value
    for key, entry in series.items():
        bounds = sorted(entry["buckets"])
        require(bounds == sorted(BUCKETS) + [math.inf], f"{where}: {name}{dict(key)} buckets {bounds} differ from the card")
        counts = [entry["buckets"][b] for b in bounds]
        require(all(a <= b for a, b in zip(counts, counts[1:])), f"{where}: {name}{dict(key)} buckets not cumulative")
        require(entry["sum"] is not None and entry["count"] is not None, f"{where}: {name}{dict(key)} lacks _sum/_count")
        require(entry["count"] == counts[-1], f"{where}: {name}{dict(key)} _count differs from +Inf bucket")


def counters_monotonic(before, after, where):
    for name, (kind, _, _) in REQUIRED.items():
        if kind not in ("counter", "histogram"):
            continue
        prior = {(n, tuple(sorted(l.items()))): v for n, l, v in before.family(name)}
        for n, labels, value in after.family(name):
            key = (n, tuple(sorted(labels.items())))
            if key in prior and not n.endswith("_sum"):
                require(value >= prior[key], f"{where}: counter {n}{labels} decreased")
