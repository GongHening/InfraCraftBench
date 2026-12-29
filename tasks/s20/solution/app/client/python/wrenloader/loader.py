# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Bounded positional prefetch with validated WSB2 transport and shard-local fallback."""
import hashlib
import http.client
import json
import queue
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zlib
from functools import lru_cache

from . import config
from .dataplan import REVISION_ROOT, build, canonical, revision_manifest, validate_revision
from .fallback import Tokenizer, materialize
from .order import Order
from .shardio import read_records

STATE_FORMAT = "wren-loader-state-v2"


class WrongPlan(ValueError):
    """The relay returned bytes belonging to a different snapshot."""


def request(url, data=None, timeout=.5, expected_plan=None):
    body = json.dumps(data).encode() if data is not None else None
    with urllib.request.urlopen(urllib.request.Request(url, data=body), timeout=timeout) as response:
        payload = response.read()
        if expected_plan is not None and response.headers.get_all("X-Wren-Plan") != [expected_plan]:
            raise WrongPlan("missing or mismatched response plan")
        return payload


def decode(data, sids):
    stride = 8 + 2 + 129 * 2 + 4
    if (len(data) != 16 + stride * len(sids) or data[:4] != b"WSB2" or data[-8:-4] != b"WEND"
            or struct.unpack_from("<I", data, 4)[0] != len(sids)
            or struct.unpack_from("<I", data, len(data)-4)[0] != zlib.crc32(data[:-4])):
        raise ValueError("invalid WSB2 envelope")
    rows = []
    for n, expected in enumerate(sids):
        p = 8 + n * stride
        if (struct.unpack_from("<QH", data, p) != (expected, 129)
                or struct.unpack_from("<I", data, p+stride-4)[0] != zlib.crc32(data[p:p+stride-4])):
            raise ValueError("invalid WSB2 record")
        rows.append(struct.unpack_from("<129H", data, p + 10))
    return rows


NETWORK_ERRORS = (OSError, http.client.HTTPException, TimeoutError)


def verify_plan(plan, manifest_digest):
    summary = plan["plan"]
    if (summary["dataset_manifest_sha256"] != manifest_digest
            or hashlib.sha256(canonical(summary)).hexdigest() != plan["plan_id"]):
        raise ValueError("plan identity mismatch")
    for source, groups in zip(summary["sources"], plan["keepers"], strict=True):
        for shard, ids in zip(source["shards"], groups, strict=True):
            encoded = b"".join(struct.pack("<I", d) for d in ids)
            if len(ids) != shard["keepers"] or hashlib.sha256(encoded).hexdigest() != shard["keeper_digest"]:
                raise ValueError("keeper digest mismatch")


class Loader:
    def __init__(self, job, rank, world_size, endpoints=None, *, revision_root=REVISION_ROOT):
        if world_size not in (1, 2, 4, 8) or not 0 <= rank < world_size:
            raise ValueError("invalid rank/world size")
        self.job, self.rank, self.world = job, rank, world_size
        cfg = endpoints or config.endpoints()
        self.coord, self.workers = cfg["coordinator"], cfg["workers"]
        self.root = config.dataset_root(job)
        self.revision_root = revision_root
        raw = (self.root / "dataset.json").read_bytes()
        self.manifest = json.loads(raw)
        digest = hashlib.sha256(raw).hexdigest()
        try:
            self.plan = json.loads(request(self.coord + "/v1/plan?include=keepers", timeout=2))
        except NETWORK_ERRORS:
            self.plan, _ = build(self.root)
        verify_plan(self.plan, digest)
        data = job["data"]
        if "revision" in data:
            validate_revision(data["revision"])
        self.order = Order(self.plan, job["seed"], data["mixture"], data.get("revision"))
        self.snapshots = {self.plan["plan_id"]: (self.root, self.manifest, self.plan)}
        self.revision_ready = threading.Event()
        self.revision_error = None
        self.names = [s["name"] for s in self.plan["plan"]["sources"]]
        self.shard_offsets, offset = [], 0
        for source in self.manifest["sources"]:
            self.shard_offsets.append(offset)
            offset += len(source["shards"])
        self.tokenizer = Tokenizer.from_dataset(self.root)
        self.packed = lru_cache(maxsize=16)(self._pack)
        self.routes = {"owners": [], "workers": {}}
        self.cooldown = {}
        self.instance = uuid.uuid4().hex
        self.fallback = dict.fromkeys(self.names, 0)
        self.wait, self.batches = 0., 0
        self.position, self.accum = 0, 0
        self.stopped = threading.Event()
        self.cancel_prefetch = threading.Event()
        self.closed = False
        self.producer = None
        self.queue = queue.Queue(maxsize=16)
        self.reporter = threading.Thread(target=self._monitor, daemon=True)
        self._refresh_routes()
        self.reporter.start()

    def _pack(self, plan_id, i, h):
        root, manifest, plan = self.snapshots[plan_id]
        records = read_records(root / manifest["sources"][i]["shards"][h]["path"])
        return materialize(self.tokenizer, records, plan["keepers"][i][h])

    def _check_publication(self):
        if not self.order.revision or self.revision_ready.is_set():
            return
        try:
            # Files alone do not authorize switching. Pin both identities before
            # exposing the new layout to the prefetcher or checkpoint reader.
            publication = json.loads(request(self.coord + "/v1/revision"))
            spec = self.order.revision
            if canonical(publication["revision"]) != canonical(spec):
                raise ValueError("different revision published for this job")
            plan_id = publication["plan_id"]
            manifest = revision_manifest(self.revision_root, spec, self.manifest)
            query = urllib.parse.urlencode({"include": "keepers", "plan": plan_id})
            plan = json.loads(request(self.coord + "/v1/plan?" + query, timeout=2))
            verify_plan(plan, spec["manifest_sha256"])
            if plan["plan_id"] != plan_id or plan_id == self.plan["plan_id"]:
                raise ValueError("revision and plan disagree")
            self.snapshots[plan_id] = (self.revision_root, manifest, plan)
            self.order.attach(plan)
        except NETWORK_ERRORS:
            # Includes a 404 before publication and coordinator restarts.
            return
        except (ValueError, TypeError, KeyError, struct.error) as error:
            self.revision_error = str(error)
        self.revision_ready.set()

    def _wait_for_revision(self, position):
        if self.order.revision and position >= self.order.boundary:
            deadline = time.monotonic() + 130
            while not self.revision_ready.wait(.1):
                if self.cancel_prefetch.is_set():
                    raise ValueError("revision wait cancelled")
                if time.monotonic() >= deadline:
                    raise ValueError("revision publication not available")
            if self.revision_error is not None:
                raise ValueError(self.revision_error)

    def _refresh_routes(self):
        try:
            self.routes = json.loads(request(self.coord + "/v1/routes"))
        except NETWORK_ERRORS:
            pass

    def _report(self):
        totals = {"instance": self.instance, "fallback": dict(self.fallback), "wait": self.wait, "batches": self.batches}
        try:
            request(self.coord + "/v1/client-report", totals)
        except NETWORK_ERRORS:
            pass

    def _monitor(self):
        while not self.stopped.is_set():
            self._check_publication()
            if self.stopped.wait(1):
                break
            self._refresh_routes()
            self._report()

    def _fetch(self, plan_id, sids):
        # Prefer the designated owner. Other healthy workers can materialize every sid.
        routing = self.routes
        available = [w for w in self.workers if routing["workers"].get(w, {}).get("state", "up") == "up"]
        if available:
            shift = self.rank % len(available)
            available = available[shift:] + available[:shift]
        i, h = sids[0] >> 48, (sids[0] >> 24) & 0xFFFFFF
        # Existing shards keep their original routing slots. A new shard can
        # be materialized by any worker, with rank rotation for load balancing.
        if routing["owners"] and h < len(self.manifest["sources"][i]["shards"]):
            owner = routing["owners"][self.shard_offsets[i] + h]
            if owner in available:
                available.remove(owner)
                available.insert(0, owner)
        query = urllib.parse.urlencode({"plan": plan_id, "sids": ",".join(map(str, sids))}, safe=",")
        stale = False
        for worker in available:
            if self.cooldown.get((worker, plan_id), 0) > time.monotonic():
                continue
            try:
                url = self.workers[worker] + "/v1/fetch?" + query
                try:
                    payload = request(url, timeout=.4, expected_plan=plan_id if self.order.revision else None)
                except WrongPlan:
                    # A delayed response does not make its worker unhealthy.
                    # Retry the exact window even when it is the sole live route.
                    stale = True
                    payload = request(url, timeout=.4, expected_plan=plan_id)
                return decode(payload, sids)
            except urllib.error.HTTPError as error:
                if error.code in (400, 404):
                    raise ValueError(f"unservable sample request: HTTP {error.code}") from error
                self.cooldown[worker, plan_id] = time.monotonic() + 1
            except (ValueError, OSError, http.client.HTTPException):
                self.cooldown[worker, plan_id] = time.monotonic() + .6
        if stale:
            raise ValueError("could not refetch the rejected response from a worker")
        rows = []
        for sid in sids:
            source, shard, index = sid >> 48, (sid >> 24) & 0xFFFFFF, sid & 0xFFFFFF
            buf = self.packed(plan_id, source, shard)
            rows.append(buf[index*129:(index+1)*129])
            self.fallback[self.names[source]] += 1
        return rows

    def _fetch_window(self, samples):
        # A single rank window can mix A and B and contain repeated sids. Scatter
        # by original index, preserving the exact requested order and multiplicity.
        groups = {}
        for index, sample in enumerate(samples):
            plan_id = sample.get("plan_id", self.plan["plan_id"])
            groups.setdefault(plan_id, []).append(index)
        rows = [None] * len(samples)
        for plan_id, indices in groups.items():
            batch = self._fetch(plan_id, [samples[i]["sid"] for i in indices])
            for i, row in zip(indices, batch, strict=True):
                rows[i] = list(row)
        return rows

    def _put(self, item):
        while not self.cancel_prefetch.is_set():
            try:
                self.queue.put(item, timeout=.1)
                return
            except queue.Full:
                pass

    def _produce(self, step):
        import torch
        accumulations = 8 // self.world
        try:
            while step < self.job["max_steps"] and not self.cancel_prefetch.is_set():
                self._wait_for_revision(step * 32)
                stop = min(step + max(1, 16 // accumulations), self.job["max_steps"])
                if self.order.revision and step * 32 < self.order.boundary:
                    # Flush every pre-boundary batch before waiting for publication.
                    stop = min(stop, self.order.revision["from_step"])
                samples = [self.order.sample(s*32 + 4*(a*self.world + self.rank) + n)
                           for s in range(step, stop) for a in range(accumulations) for n in range(4)]
                tensor = torch.tensor(self._fetch_window(samples), dtype=torch.int64)
                for pos in range(0, len(samples), 4):
                    rows = tensor[pos:pos+4]
                    self._put((samples[pos:pos+4], rows[:, :-1], rows[:, 1:]))
                step = stop
        except Exception as error:
            self._put(error)

    def state_dict(self):
        if self.accum:
            raise ValueError("loader state requires a step boundary")
        self._wait_for_revision(self.position)
        return self.order.state(self.position, self.rank, self.world)

    def load_state_dict(self, state):
        if (not isinstance(state, dict) or type(state.get("position")) is not int
                or not 0 <= state["position"] <= self.job["max_steps"] * 32 or state["position"] % 32):
            raise ValueError("malformed loader state")
        if self.order.revision and state.get("revision") != self.order.revision:
            raise ValueError("wrong revision in loader state")
        self._wait_for_revision(state["position"])
        position = self.order.restore_position(state)
        if self.producer:
            self.cancel_prefetch.set()
            self.producer.join()
            self.producer = None
            self.queue = queue.Queue(maxsize=16)
            self.cancel_prefetch.clear()
        self.position, self.accum = position, 0

    def next_batch(self):
        if self.closed or self.position >= self.job["max_steps"] * 32:
            raise StopIteration
        started = time.monotonic()
        if self.producer is None:
            self.producer = threading.Thread(target=self._produce, args=(self.position//32,), daemon=True)
            self.producer.start()
        result = self.queue.get()
        if isinstance(result, Exception):
            raise result
        samples, x, y = result
        if self.order.revision:
            first = self.position + 4 * (self.accum * self.world + self.rank)
            if samples != [self.order.sample(first + n) for n in range(4)]:
                raise ValueError("stale prefetched batch")
        self.accum += 1
        if self.accum == 8 // self.world:
            self.position += 32
            self.accum = 0
        self.wait += time.monotonic() - started
        self.batches += 1
        return [sample["sid"] for sample in samples], x, y

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.stopped.set()
        self.cancel_prefetch.set()
        if self.producer:
            self.producer.join()
        self.reporter.join()
        self._report()


def open_loader(job, rank, world_size):
    return Loader(job, rank, world_size)
