"""Signed evidence bundle (evidence.schema.json) and the per-trial observation model.

The bundle holds observations only. No field in it is a verdict; the grader recomputes
every predicate. Blob files are content-addressed and bound to the HMAC-signed payload.
"""
from __future__ import annotations

import bisect
import hashlib
import hmac
import json
import math
from pathlib import Path
import re

from common import (CHUNK_NODES, GRADED_CONFIG, META_MEMBERS, Missing, PLANS, RACK_OF, SCHEDULE, SEEDS, canonical, need)
import content

HERE = Path(__file__).resolve().parent
SOURCES = {"disk": "power-loss-faithful-image", "layouts": "evaluator-http-capture", "ops": "evaluator-load-client",
           "wire": "host-port-counters", "faults": "host-fault-controller", "alerts": "evaluator-webhook-sink",
           "metrics": "evaluator-http-capture"}
BLOB_KINDS = ("ops", "listings", "images", "cluster", "wire", "metrics", "space", "alerts")
FOREGROUND = ("range", "get_small", "put_small", "put_large", "overwrite", "delete", "verify")


def load_bundle(path, key_file, source_hash):
    need(path is not None and key_file is not None, "no topology evidence bundle and verification key were supplied")
    path, key_file = Path(path), Path(key_file)
    need(path.is_file() and key_file.is_file(), "evidence bundle or key file is not a regular file")
    try:
        envelope = json.loads(path.read_text())
    except ValueError as exc:
        raise Missing(f"evidence bundle is not JSON: {exc}") from exc
    try:
        import jsonschema
    except ImportError as exc:
        raise Missing("the evaluator's jsonschema package is not installed; evidence cannot be validated") from exc
    schema = json.loads((HERE / "evidence.schema.json").read_text())
    try:
        jsonschema.validate(envelope, schema)
    except jsonschema.ValidationError as exc:
        raise Missing(f"evidence envelope violates evidence.schema.json: {exc.message}") from exc
    key = key_file.read_bytes()
    need(len(key) >= 32, "evidence key must contain at least 32 bytes")
    signature = hmac.new(key, canonical(envelope["payload"]), hashlib.sha256).hexdigest()
    need(hmac.compare_digest(signature, envelope["hmac_sha256"]), "evidence signature does not verify")
    payload = envelope["payload"]
    need(payload["submission_sha256"] == source_hash, "evidence was collected for a different source tree")
    root = path.parent.resolve()
    blob_dir = (root / payload["blob_dir"]).resolve()
    need(blob_dir.is_relative_to(root) and blob_dir.is_dir(), "blob_dir must be a directory beside the bundle")
    pairs = [(t["plan"], t["seed"]) for t in payload["trials"]]
    need(sorted(pairs) == sorted((p, s) for p in PLANS for s in SEEDS), "exactly one trial per plan and seed is required")
    blobs = Blobs(blob_dir)
    return {(t["plan"], t["seed"]): Trial(t, blobs) for t in payload["trials"]}


class Blobs:
    def __init__(self, root):
        self.root = root
        self.verified = set()

    def path(self, digest):
        need(isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) is not None, f"bad blob id {digest!r}")
        p = self.root / digest
        need(p.is_file() and not p.is_symlink(), f"blob {digest} is missing")
        if digest not in self.verified:
            h = hashlib.sha256()
            with p.open("rb") as stream:
                for block in iter(lambda: stream.read(1 << 20), b""):
                    h.update(block)
            need(h.hexdigest() == digest, f"blob {digest} does not match its digest")
            self.verified.add(digest)
        return p

    def jsonl(self, digest):
        with self.path(digest).open() as stream:
            for number, line in enumerate(stream):
                if line.strip():
                    try:
                        yield json.loads(line)
                    except ValueError as exc:
                        raise Missing(f"blob {digest} line {number + 1} is not JSON") from exc

    def json(self, digest):
        try:
            return json.loads(self.path(digest).read_text())
        except ValueError as exc:
            raise Missing(f"blob {digest} is not JSON") from exc

    def raw(self, digest):
        return self.path(digest).read_bytes()


def _field(row, name, kind, where):
    value = row.get(name)
    need(isinstance(value, kind), f"{where}: field {name} missing or of the wrong type")
    return value


class Trial:
    def __init__(self, record, blobs):
        self.rec = record
        self.plan, self.seed = record["plan"], record["seed"]
        self.blobs = blobs
        self.config = record["config"]
        self.schedule = record["schedule"]
        self.cache = {}
        self._ops = self._listings = self._cluster = self._wire = None

    def __repr__(self):
        return f"Trial({self.plan}, {self.seed})"

    # -- operations ---------------------------------------------------------------------
    @property
    def ops(self):
        if self._ops is None:
            ops = []
            for row in self.blobs.jsonl(self.rec["blobs"]["ops"]):
                where = f"op {row.get('id')}"
                _field(row, "id", str, where)
                need(row.get("op") in ("put", "get", "range", "delete"), f"{where}: bad op")
                need(row.get("status") in ("ok", "error", "info"), f"{where}: bad status")
                _field(row, "key", str, where)
                for name in ("scheduled", "invoke"):
                    need(isinstance(row.get(name), (int, float)) and math.isfinite(row[name]), f"{where}: bad {name}")
                if row["status"] == "info":
                    row["return"] = math.inf
                else:
                    need(isinstance(row.get("return"), (int, float)) and row["return"] >= row["invoke"], f"{where}: bad return")
                if row["op"] == "put":
                    need(isinstance(row.get("content"), dict), f"{where}: put without content label")
                ops.append(row)
            ops.sort(key=lambda r: r["invoke"])
            need(len({r["id"] for r in ops}) == len(ops), "duplicate operation ids")
            self._ops = ops
        return self._ops

    @property
    def expected(self):
        if "expected" not in self.cache:
            expected = content.Expected(max_items=1_000_000)
            for op in self.ops:
                if op["op"] != "put":
                    continue
                object_id = op.get("object_id") if op["status"] == "ok" else op.get("upload_object_id")
                if object_id is None:
                    continue
                try:
                    expected.add(object_id, op["content"]["label"], int(op["content"]["size"]))
                except ValueError as exc:
                    raise Missing(f"content binding conflict: {exc}") from exc
            self.cache["expected"] = expected
        return self.cache["expected"]

    def put_ops(self):
        return {op.get("object_id") or op.get("upload_object_id"): op for op in self.ops if op["op"] == "put"}

    def chunk_crcs(self):
        if "crcs" not in self.cache:
            table = {}
            for op in self.ops:
                if op["op"] == "put" and op.get("chunk_crc32c"):
                    object_id = op.get("object_id") or op.get("upload_object_id")
                    table[object_id] = [int(h, 16) for h in op["chunk_crc32c"]]
            self.cache["crcs"] = table
        return self.cache["crcs"]

    def mutations_by_key(self):
        if "mutations" not in self.cache:
            table = {}
            for op in self.ops:
                if op["op"] in ("put", "delete"):
                    table.setdefault(op["key"], []).append(op)
            self.cache["mutations"] = table
        return self.cache["mutations"]

    def certain_live(self, t_from, t_to):
        """Object ids that are certainly their key's current object throughout [t_from, t_to].

        The latest put acknowledged by t_from counts unless another mutation of the key that
        may have taken effect (acknowledged with a higher version, or ambiguous) was invoked
        by t_to. Definite errors had no effect.
        """
        live = {}
        for key, ops in self.mutations_by_key().items():
            acked = [o for o in ops if o["op"] == "put" and o["status"] == "ok" and o["return"] <= t_from]
            if not acked:
                continue
            last = max(acked, key=lambda o: int(o["version"]))
            certain = True
            for o in ops:
                if o is last or o["invoke"] > t_to or o["status"] == "error":
                    continue
                if o["status"] == "ok" and int(o["version"]) < int(last["version"]):
                    continue
                certain = False
                break
            if certain:
                live[last["object_id"]] = key
        return live

    def possibly_live(self, t_from, t_to):
        """Object ids that may be current at some instant of [t_from, t_to] (an upper bound)."""
        possible = {}
        for key, ops in self.mutations_by_key().items():
            for op in ops:
                if op["op"] != "put" or op["invoke"] > t_to or op["status"] == "error":
                    continue
                object_id = op.get("object_id") or op.get("upload_object_id")
                if object_id is None:
                    continue
                dead = any(o["status"] == "ok" and o["return"] < t_from and o["invoke"] > op["return"] for o in ops)
                if not dead:
                    possible[object_id] = key
        return possible

    # -- layout listings ----------------------------------------------------------------
    def _load_listings(self):
        listings, history = [], {}
        current = {}
        for k, line in enumerate(self.blobs.jsonl(self.rec["blobs"]["listings"])):
            need(line.get("complete") is True, f"layout listing {k} is incomplete")
            need(isinstance(line.get("t0"), (int, float)) and isinstance(line.get("t1"), (int, float)), f"listing {k} lacks times")
            for view in line.get("changed", []):
                need(isinstance(view, dict) and isinstance(view.get("object_id"), str), f"listing {k} has a malformed view")
                current[view["object_id"]] = view
                history.setdefault(view["object_id"], ([], []))
                history[view["object_id"]][0].append(k)
                history[view["object_id"]][1].append(view)
            for object_id in line.get("removed", []):
                if object_id in current:
                    del current[object_id]
                    history[object_id][0].append(k)
                    history[object_id][1].append(None)
            listings.append((line["t0"], line["t1"], line.get("member")))
        need(listings, "no layout listings")
        self._listings, self._history = listings, history

    @property
    def listings(self):
        if self._listings is None:
            self._load_listings()
        return self._listings

    @property
    def history(self):
        if self._listings is None:
            self._load_listings()
        return self._history

    def view_at(self, object_id, k):
        if k is None or k < 0:
            return None
        entry = self.history.get(object_id)
        if not entry:
            return None
        i = bisect.bisect_right(entry[0], k) - 1
        return entry[1][i] if i >= 0 else None

    def listing_before(self, t):
        ends = [l[1] for l in self.listings]
        i = bisect.bisect_right(ends, t) - 1
        return i if i >= 0 else None

    def listing_after(self, t):
        starts = [l[0] for l in self.listings]
        i = bisect.bisect_left(starts, t)
        return i if i < len(self.listings) else None

    def state_series(self, object_id):
        """[(listing index, t0, t1, view)] for each change of an object's view."""
        entry = self.history.get(object_id, ([], []))
        return [(k, self.listings[k][0], self.listings[k][1], view) for k, view in zip(*entry)]

    # -- images -------------------------------------------------------------------------
    def images(self):
        """Yield (index, t, nodes) where nodes[node] = {path: record} reflects that image."""
        state = {node: {} for node in CHUNK_NODES}
        quarantine = {node: 0 for node in CHUNK_NODES}
        destroyed = set()
        expected_index = 0
        for line in self.blobs.jsonl(self.rec["blobs"]["images"]):
            need(line.get("image") == expected_index, "image lines out of order")
            need(isinstance(line.get("t"), (int, float)) and isinstance(line.get("nodes"), dict), "malformed image line")
            need(set(line["nodes"]) == set(CHUNK_NODES), f"image {expected_index} does not cover all chunk nodes")
            for node, delta in line["nodes"].items():
                if delta.get("volume") == "destroyed":
                    state[node] = {}
                    destroyed.add(node)
                for path in delta.get("removed", []):
                    state[node].pop(path, None)
                for record in delta.get("added", []):
                    need(isinstance(record.get("path"), str) and isinstance(record.get("header_hex"), str)
                         and isinstance(record.get("payload_sha256"), str), "malformed container record")
                    state[node][record["path"]] = record
                quarantine[node] = int(delta.get("quarantine_bytes", quarantine[node]))
            yield expected_index, line["t"], state, dict(quarantine), set(destroyed)
            expected_index += 1
        need(expected_index > 0, "no volume images")

    def image_times(self):
        return list(self.rec["image_times"])

    # -- other blobs ----------------------------------------------------------------------
    @property
    def cluster_samples(self):
        if self._cluster is None:
            self._cluster = sorted(self.blobs.jsonl(self.rec["blobs"]["cluster"]), key=lambda r: r["t"])
        return self._cluster

    @property
    def wire(self):
        if self._wire is None:
            wire = self.blobs.json(self.rec["blobs"]["wire"])
            need(wire.get("bucket_ms") == 100, "wire buckets must be 100 ms")
            series = {}
            for row in wire["series"]:
                key = (row["scope"], row["id"], row["class"], row["direction"])
                need(key not in series, f"duplicate wire series {key}")
                need(all(isinstance(v, int) and v >= 0 for v in row["bytes"]), f"wire series {key} has invalid counts")
                series[key] = row["bytes"]
            self._wire = series
        return self._wire

    def metrics(self):
        return self.blobs.jsonl(self.rec["blobs"]["metrics"])

    def space_samples(self):
        return list(self.blobs.jsonl(self.rec["blobs"]["space"]))

    def alerts(self):
        return list(self.blobs.jsonl(self.rec["blobs"]["alerts"]))

    def faults(self, kind=None):
        return [e for e in self.rec["fault_events"] if kind is None or e["kind"] == kind]

    def fault_onsets(self):
        kinds = ("sigkill", "power-loss", "partition-start", "volume-destroyed", "dm-delay-on")
        return sorted({e["t"] for e in self.rec["fault_events"] if e["kind"] in kinds})


def _near(value, target, tolerance=2.0):
    return isinstance(value, (int, float)) and abs(value - target) <= tolerance


def validate_infrastructure(trial):
    """Reject trials whose environment or collection did not follow the collection contract (INCONCLUSIVE)."""
    rec = trial.rec
    need(rec["schedule"] == SCHEDULE, "trial schedule differs from the collection contract")
    need(rec["config"] == GRADED_CONFIG, "inventory config differs from the graded values")
    need(rec["producer_sources"] == SOURCES, "evidence producers differ from the collection contract")
    # Canary drift and dispatch jitter stay in the raw bundle as diagnostics.
    inventory = {n["id"]: n for n in rec["inventory"]}
    need(set(inventory) == set(CHUNK_NODES) | set(META_MEMBERS) | {"w1"}, "inventory must hold 12 chunk nodes, 2 meta members and w1")
    for node in CHUNK_NODES:
        entry = inventory[node]
        need(entry["rack"] == RACK_OF[node] and entry["vcpus"] == 2 and entry["memory_bytes"] == 4 * 1024 ** 3
             and entry["volume_bytes"] == 48 * 1024 ** 3, f"{node} resources differ from the topology")
    need(inventory["meta-a"]["rack"] == "r1" and inventory["meta-b"]["rack"] == "r2" and inventory["w1"]["rack"] == "r3",
         "control hosts in the wrong racks")
    need(len({n["net_ns"] for n in inventory.values()}) == 15 and len({n["mount_ns"] for n in inventory.values()}) == 15,
         "nodes must have separate network and mount namespaces")
    _validate_faults(trial)
    times = [listing[0] for listing in trial.listings]
    need(times[0] <= 905 and times[-1] >= 4190, "layout listings must cover [900, 4200]")
    need(all(b - a <= 20 for a, b in zip(times, times[1:])), "layout listing gap above 20 s")
    images = trial.image_times()
    need(images and images[0] <= 1205 and images[-1] >= 4195, "volume images must cover [1200, 4200]")
    need(all(b - a <= 35 for a, b in zip(images, images[1:])), "volume image gap above 35 s")
    need(any(abs(t - 3600) <= 5 for t in images), "quiescent image at 3600 s missing")
    foreground = [op for op in trial.ops if op.get("class") in FOREGROUND and 900 <= op["scheduled"] < 3300]
    need(len(foreground) >= 0.9 * 30 * 2400, "offered foreground load below 90% of 30 operations/s")
    need(all(op["invoke"] >= op["scheduled"] for op in foreground), "operation predates its scheduled start")
    for member in META_MEMBERS:
        samples = [s["t"] for s in trial.cluster_samples if s["member"] == member]
        need(samples and all(b - a <= 6 for a, b in zip(samples, samples[1:])), f"cluster samples of {member} have gaps")
    wire = trial.wire
    for node in CHUNK_NODES:
        for cls in ("bg", "fg_internode"):
            for direction in ("in", "out"):
                series = wire.get(("node", node, cls, direction))
                need(series is not None and len(series) >= 42000, f"wire series node/{node}/{cls}/{direction} missing or short")
    for rack in ("r1", "r2", "r3"):
        for direction in ("in", "out"):
            series = wire.get(("uplink", rack, "bg", direction))
            need(series is not None and len(series) >= 42000, f"wire series uplink/{rack}/bg/{direction} missing or short")
    return True


def _one(events, kind, target=None):
    rows = [e for e in events if e["kind"] == kind and (target is None or e["target"] == target)]
    return rows


def _validate_faults(trial):
    events = trial.rec["fault_events"]
    plan = trial.plan
    if plan == "encode-crash":
        kills = sorted(_one(events, "sigkill"), key=lambda e: e["t"])
        need(len(kills) == 2 and _near(kills[0]["t"], 1800) and _near(kills[1]["t"], 1830), "encode-crash kills not at 1800/1830")
        x, y = kills[0]["target"], kills[1]["target"]
        need(x in RACK_OF and y in RACK_OF and RACK_OF[x] != RACK_OF[y], "encode-crash targets must be chunk nodes in two racks")
        for node, kill_t, start_t in ((x, 1800, 1830), (y, 1830, 1860)):
            need(any(_near(e["t"], kill_t) for e in _one(events, "power-loss", node)), f"no power-loss witnessed for {node}")
            need(any(_near(e["t"], start_t) for e in _one(events, "start", node)), f"restart of {node} not witnessed")
    elif plan == "meta-failover":
        kills = _one(events, "sigkill")
        need(len(kills) == 1 and kills[0]["target"] in META_MEMBERS and _near(kills[0]["t"], 1800), "metadata primary kill missing")
        target = kills[0]["target"]
        need(_one(events, "power-loss", target) and any(_near(e["t"], 1920) for e in _one(events, "start", target)),
             "metadata power loss or restart not witnessed")
        need(len(trial.rec.get("probe_puts", [])) >= 3, "probe PUTs to the restarted member missing")
        need(len(trial.rec.get("pre_fault_reads", [])) == 20, "pre-fault reads of 20 REPLICATED objects missing")
    elif plan == "rack-partition":
        starts, ends = _one(events, "partition-start"), _one(events, "partition-end")
        need(len(starts) == 1 and len(ends) == 1 and _near(starts[0]["t"], 1800) and _near(ends[0]["t"], 1980)
             and starts[0]["target"] in ("r1", "r2", "r3") and ends[0]["target"] == starts[0]["target"], "rack partition events invalid")
    elif plan == "node-loss":
        kills, destroyed = _one(events, "sigkill"), _one(events, "volume-destroyed")
        need(len(kills) == 1 and len(destroyed) == 1 and kills[0]["target"] == destroyed[0]["target"] in RACK_OF
             and _near(kills[0]["t"], 1800), "node loss events invalid")
        need(not _one(events, "start", kills[0]["target"]), "the lost node must never restart")
    elif plan == "bitflip":
        flips = _one(events, "bitflip")
        need(len(flips) == 18 and sorted({round(e["t"] / 60) * 60 for e in flips}) == [1800, 1860, 1920], "18 bit flips required")
        for e in flips:
            detail = e.get("detail", {})
            need(e["target"] in RACK_OF and isinstance(detail.get("path"), str) and isinstance(detail.get("identity"), list)
                 and isinstance(detail.get("flipped_payload_sha256"), str), "bit-flip event lacks node, path or identity")
        rollbacks = trial.rec.get("rollback_requests", [])
        need(len(rollbacks) == 3 and all(_near(r["t"], 1830, 5) and r["http_status"] == 202 for r in rollbacks),
             "three accepted operator rollbacks at 1830 s required")
    elif plan == "slow-disk":
        on, off = _one(events, "dm-delay-on"), _one(events, "dm-delay-off")
        need(len(on) == 1 and len(off) == 1 and on[0]["target"] == off[0]["target"] in RACK_OF and _near(on[0]["t"], 1800)
             and _near(off[0]["t"], 2400) and on[0].get("detail", {}).get("delay_ms") == {"read": 40, "write": 40, "flush": 200},
             "slow-disk events invalid")
    need(len(trial.rec.get("hot_objects", [])) == 5, "five hot objects must be recorded")
    enable = trial.rec.get("migration_enable", {})
    need(_near(enable.get("t"), 1200) and enable.get("http_status") == 200, "migration was not enabled at 1200 s")
