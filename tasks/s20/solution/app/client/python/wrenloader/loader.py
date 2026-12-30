# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The loader of one trainer rank: positional prefetch from any worker, with local packing as the last resort."""
import hashlib
import json
import queue
import sys
import threading
import time
import urllib.error
import urllib.parse
import uuid
from functools import lru_cache
from pathlib import Path

from . import client, config
from .dataplan import REVISION_ROOT, build, canonical, revision_manifest, verify_plan
from .durable import save
from .fallback import SAMPLE_TOKENS, Tokenizer, materialize
from .health import LATE_S, Health
from .order import Order, Unpublished
from .shardio import read_records

STATE_FORMAT = "wren-loader-state-v2"
STATE_ROOT = Path("/data/wren/trainer")

GLOBAL_BATCH, MICRO_BATCH = 32, 4
QUEUED = 32         # micro-batches ready for next_batch: 16 steps at world size 4
RESERVE = 16        # micro-batches that have to last until samples packed here replace those of the workers
WINDOW = 16         # micro-batches per fetch: 64 samples, the most that one request can name
SMALL_WINDOW = 4    # for a quick start, and during an outage to notice its end soon
PATIENCE_S = 2      # how long to go on asking before samples are packed here, once per outage
FLUSH_S = 10        # how long close() tries to report samples that were packed here


class Cancelled(Exception):
    """The loader was closed or restored while this thread worked for its old position."""


class Loader:
    """A producer thread fills a bounded queue in the order of the global positions, a monitor thread talks to the
    coordinator, and `Health` probes the workers. Only next_batch() consumes, so none of them changes state_dict()."""

    def __init__(self, job, rank, world_size, endpoints=None, *, revision_root=REVISION_ROOT, state_root=STATE_ROOT):
        if world_size not in (1, 2, 4, 8) or not 0 <= rank < world_size:
            raise ValueError("invalid rank/world size")
        self.job, self.rank, self.world = job, rank, world_size
        self.per_step = GLOBAL_BATCH // MICRO_BATCH // world_size  # micro-batches of this rank
        self.total = job["max_steps"] * self.per_step
        cfg = endpoints or config.endpoints()
        self.coord, self.workers = cfg["coordinator"], cfg["workers"]
        self.root, self.revision_root = config.dataset_root(job), revision_root
        self.directory = Path(state_root) / job["name"]
        raw = (self.root / "dataset.json").read_bytes()
        self.manifest = json.loads(raw)
        self.plan = self._open_plan(hashlib.sha256(raw).hexdigest())
        self.order = Order(self.plan, job["seed"], job["data"]["mixture"], job["data"].get("revision"))
        self.names = [source["name"] for source in self.manifest["sources"]]
        self.offsets, shards = [], 0  # of each source in the manifest-order list of all shards
        for source in self.manifest["sources"]:
            self.offsets.append(shards)
            shards += len(source["shards"])
        self.tokenizer = Tokenizer.from_dataset(self.root)
        self.snapshots = {self.plan["plan_id"]: (self.root, self.manifest, self.plan)}
        self.packed = lru_cache(maxsize=16)(self._pack)

        self.position, self.accumulation = 0, 0
        self.producer, self.queue, self.cancel = None, queue.Queue(maxsize=QUEUED), threading.Event()
        self.closed = False
        self.revision_ready, self.revision_error = threading.Event(), None
        self.degraded = False  # the last window had to be packed here
        self.retry_at = {}  # (worker, plan_id) -> end of the pause that it asked for
        self.routes = {"owners": [], "workers": {}}
        self.instance = uuid.uuid4().hex
        self.fallback = dict.fromkeys(self.names, 0)
        self.reported = dict(self.fallback)
        self.wait, self.batches = 0., 0

        self.stopped, self.news = threading.Event(), threading.Event()
        self.health = Health(self.workers, self.plan["plan_id"], len(self.names), self.news.set)
        self.monitor = threading.Thread(target=self._monitor, daemon=True)
        self.monitor.start()

    # --- plans ---------------------------------------------------------------

    def _open_plan(self, digest):
        """Plan A as the coordinator publishes it, else as an earlier attempt left it on this node, else computed."""
        try:
            plan = json.loads(client.call(self.coord + "/v1/plan?include=keepers", timeout=2))
        except client.NETWORK_ERRORS:
            plan = self._recall("plan.json", lambda stored: verify_plan(stored, digest))
            if plan is None:
                plan, _ = build(self.root)
        verify_plan(plan, digest)
        self._remember("plan.json", plan)
        return plan

    def _remember(self, name, value):
        """Keep a document for later attempts of this job, which may start while the coordinator is down."""
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
            save(self.directory / name, value)
        except OSError as error:
            print(f"wrenloader: cannot store {name}: {error}", file=sys.stderr)

    def _recall(self, name, check):
        try:
            value = json.loads((self.directory / name).read_bytes())
            check(value)
            return value
        except (OSError, ValueError):
            return None

    def _check_receipt(self, receipt):
        try:
            publication, plan = receipt["publication"], receipt["plan"]
            if canonical(publication["revision"]) != canonical(self.order.revision):
                raise ValueError("another revision than that of this job was published")
            verify_plan(plan, self.order.revision["manifest_sha256"])
            if plan["plan_id"] != publication["plan_id"] or plan["plan_id"] == self.plan["plan_id"]:
                raise ValueError("publication and plan disagree")
        except (LookupError, TypeError) as error:
            raise ValueError("malformed publication") from error

    def _receipt(self):
        """The publication of this job's revision with B's plan, or None while nobody can confirm it."""
        try:
            publication = json.loads(client.call(self.coord + "/v1/revision"))
            query = urllib.parse.urlencode({"include": "keepers", "plan": publication["plan_id"]})
            plan = json.loads(client.call(f"{self.coord}/v1/plan?{query}", timeout=2))
        except urllib.error.HTTPError:
            return None  # Not published yet, or a coordinator that is still reading its state.
        except client.NETWORK_ERRORS:
            # A publication is final, so the receipt of an earlier attempt is as good as asking again.
            return self._recall("revision.json", self._check_receipt)
        receipt = {"publication": publication, "plan": plan}
        self._check_receipt(receipt)
        self._remember("revision.json", receipt)
        return receipt

    def _learn_revision(self):
        """Attach B once its publication is known here. That B's files are visible is no permission to use them."""
        try:
            receipt = self._receipt()
            if receipt is None:
                return
            manifest = revision_manifest(self.revision_root, self.order.revision, self.manifest)
            plan = receipt["plan"]
            self.snapshots[plan["plan_id"]] = (self.revision_root, manifest, plan)
            self.order.attach(plan)
        except OSError:
            return  # B's files are not visible on this node yet.
        except (ValueError, LookupError, TypeError) as error:
            self.revision_error = f"unusable revision: {error}"
        self.revision_ready.set()

    def _with_revision(self, compute):
        """The result of `compute`, after waiting for the publication if it depends on B."""
        try:
            return compute()
        except Unpublished:
            # Without a deadline: nobody else can tell which samples B has.
            while not self.revision_ready.wait(.1):
                if self.cancel.is_set():
                    raise Cancelled from None
            if self.revision_error:
                raise ValueError(self.revision_error) from None
            return compute()

    # --- coordinator ---------------------------------------------------------

    def _monitor(self):
        """Stay in touch with the coordinator, at once when there is news and otherwise every second."""
        while not self.stopped.is_set():
            if self.order.revision and not self.revision_ready.is_set():
                self._learn_revision()
            self._report()
            self.news.wait(1)
            self.news.clear()

    def _report(self):
        """Send cumulative numbers, so that a repeated or lost report does no harm. The answer has the routes."""
        counts = dict(self.fallback)
        report = {"instance": self.instance, "fallback": counts, "wait": self.wait, "batches": self.batches,
                  "late": dict(self.health.verdicts)}
        try:
            self.routes = json.loads(client.call(self.coord + "/v1/client-report", report, timeout=1))
            self.reported = counts
        except (ValueError, *client.NETWORK_ERRORS):
            pass

    # --- samples -------------------------------------------------------------

    def _candidates(self, plan_id, sid):
        """The workers to ask, best first. Each of them can serve every sample, so the choice only saves time."""
        routes, now = self.routes, time.monotonic()
        states, owners = routes["workers"], routes["owners"]
        source, shard = sid >> 48, (sid >> 24) & 0xFFFFFF
        # A shard that only B has belongs to nobody.
        owned = owners and shard < len(self.manifest["sources"][source]["shards"])
        owner = owners[self.offsets[source] + shard] if owned else None
        workers = [w for w in sorted(self.workers) if states.get(w) != "rejected" and self.health.alive(w)
                   and self.retry_at.get((w, plan_id), now) <= now]
        turn = self.rank % max(1, len(workers))
        return sorted(workers[turn:] + workers[:turn],
                      key=lambda w: (states.get(w) == "slow" or self.health.late(w), w != owner))

    def _fetch(self, plan_id, sids):
        """Rows from the first worker that serves the request in time, or None."""
        for worker in self._candidates(plan_id, sids[0]):
            for _ in range(3):
                try:
                    return client.fetch(self.workers[worker], plan_id, sids, LATE_S)
                except client.WrongPlan:
                    continue  # An old response says nothing about the worker, which is asked again.
                except urllib.error.HTTPError as error:
                    if error.code in (400, 404):
                        raise ValueError(f"unservable sample request: HTTP {error.code}") from error
                    if error.code in (409, 429, 503):
                        self.retry_at[worker, plan_id] = time.monotonic() + client.retry_after(error)
                except (ValueError, *client.NETWORK_ERRORS):
                    pass  # damaged, incomplete, late or missing
                break
        return None

    def _pack(self, plan_id, source, shard):
        root, manifest, plan = self.snapshots[plan_id]
        records = read_records(root / manifest["sources"][source]["shards"][shard]["path"])
        return materialize(self.tokenizer, records, plan["keepers"][source][shard])

    def _pack_here(self, plan_id, sids):
        rows = []
        for sid in sids:
            if self.cancel.is_set():
                raise Cancelled
            source, shard, index = sid >> 48, (sid >> 24) & 0xFFFFFF, sid & 0xFFFFFF
            tokens = self.packed(plan_id, source, shard)
            rows.append(tokens[index * SAMPLE_TOKENS:(index + 1) * SAMPLE_TOKENS].tolist())
            self.fallback[self.names[source]] += 1
        self.news.set()
        return rows

    def _obtain(self, plan_id, sids):
        """Rows from the workers, or packed here when none serves and the queue runs low. Packing costs CPU that the
        training needs, so an interruption that the queue outlasts is no reason for it."""
        rows, size = [], len(sids)
        deadline = time.monotonic() + (0 if self.degraded else PATIENCE_S)
        while len(rows) < len(sids):
            if self.cancel.is_set():
                raise Cancelled
            part = self._fetch(plan_id, sids[len(rows):len(rows) + size])
            if part is not None:
                rows += part
                size = len(sids) - len(rows)
                self.degraded = False
            elif time.monotonic() >= deadline and self.queue.qsize() <= RESERVE:
                rows += self._pack_here(plan_id, sids[len(rows):])
                self.degraded = True
            else:
                # A transport fault can belong to the exact request, which must not be repeated then.
                size = max(1, size // 2)
                self.cancel.wait(.05)
        return rows

    def _rows(self, samples):
        """Token rows in the order of `samples`, which can mix both plans and repeat ids."""
        groups = {}
        for n, sample in enumerate(samples):
            groups.setdefault(sample.get("plan_id", self.plan["plan_id"]), []).append(n)
        rows = [None] * len(samples)
        for plan_id, members in groups.items():
            for n, row in zip(members, self._obtain(plan_id, [samples[n]["sid"] for n in members]), strict=True):
                rows[n] = row
        return rows

    # --- prefetch ------------------------------------------------------------

    def _samples(self, index):
        """The samples of this rank's micro-batch `index`, counted from the start of the job."""
        first = MICRO_BATCH * (index * self.world + self.rank)
        return [self.order.sample(position) for position in range(first, first + MICRO_BATCH)]

    def _window(self, index, size):
        """Up to `size` micro-batches from `index` on. Those before the first that needs B do not wait for it."""
        window = [self._with_revision(lambda: self._samples(index))]
        try:
            for n in range(index + 1, min(index + size, self.total)):
                window.append(self._samples(n))
        except Unpublished:
            pass
        return window

    def _put(self, item):
        while not self.cancel.is_set():
            try:
                self.queue.put(item, timeout=.1)
                return
            except queue.Full:
                pass

    def _produce(self, index):
        import torch
        size = SMALL_WINDOW
        try:
            while index < self.total and not self.cancel.is_set():
                window = self._window(index, size)
                rows = torch.tensor(self._rows([s for samples in window for s in samples]), dtype=torch.int64)
                for samples, part in zip(window, rows.split(MICRO_BATCH), strict=True):
                    self._put((samples, part[:, :-1], part[:, 1:]))
                index += len(window)
                size = SMALL_WINDOW if self.degraded else WINDOW
        except Cancelled:
            pass
        except Exception as error:
            self._put(error)

    def _start(self):
        self.cancel.clear()
        self.queue = queue.Queue(maxsize=QUEUED)
        index = self.position // GLOBAL_BATCH * self.per_step
        self.producer = threading.Thread(target=self._produce, args=(index,), daemon=True)
        self.producer.start()

    def _stop(self):
        self.cancel.set()
        if self.producer:
            self.producer.join()

    # --- trainer interface ---------------------------------------------------

    def state_dict(self):
        if self.accumulation:
            raise ValueError("loader state requires a step boundary")
        return self._with_revision(lambda: self.order.state(self.position, self.rank, self.world))

    def load_state_dict(self, state):
        if (not isinstance(state, dict) or type(state.get("position")) is not int
                or not 0 <= state["position"] <= self.job["max_steps"] * GLOBAL_BATCH
                or state["position"] % GLOBAL_BATCH):
            raise ValueError("malformed loader state")
        if self.order.revision and state.get("revision") != self.order.revision:
            raise ValueError("wrong revision in loader state")
        position = self._with_revision(lambda: self.order.restore_position(state))
        self._stop()
        self.position, self.accumulation = position, 0
        self._start()

    def next_batch(self):
        if self.closed or self.position >= self.job["max_steps"] * GLOBAL_BATCH:
            raise StopIteration
        started = time.monotonic()
        if self.producer is None:
            self._start()
        item = self.queue.get()
        if isinstance(item, Exception):
            self.queue.put(item)  # The producer has ended. A later call must fail as well instead of waiting for it.
            raise item
        samples, x, y = item
        if samples[0]["position"] != self.position + MICRO_BATCH * (self.accumulation * self.world + self.rank):
            raise RuntimeError("prefetched batch is out of order")
        self.accumulation += 1
        if self.accumulation == self.per_step:
            self.position += GLOBAL_BATCH
            self.accumulation = 0
        self.wait += time.monotonic() - started
        self.batches += 1
        return [sample["sid"] for sample in samples], x, y

    def close(self):
        if self.closed:
            return
        self.closed = True
        self._stop()
        self.stopped.set()
        self.news.set()
        self.monitor.join()
        # Nobody else knows how many samples were packed here, so an unreported count would be lost.
        deadline = time.monotonic() + FLUSH_S
        self._report()
        while self.reported != self.fallback and time.monotonic() < deadline:
            time.sleep(.2)
            self._report()
        if self.reported != self.fallback:
            print(f"wrenloader: fallback counts were not reported: {self.fallback}", file=sys.stderr)
        self.health.close()


def open_loader(job, rank, world_size):
    return Loader(job, rank, world_size)
