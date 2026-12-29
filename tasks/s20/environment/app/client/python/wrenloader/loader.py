# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Trainer-side streaming loader (v1).

Each trainer rank keeps one prefetch thread per worker. Threads pop packed
samples for every source into local buffers; `next_batch` draws the source of
each sample from the job's mixture weights. A rank never stalls on one slow
source: if the drawn source has nothing buffered it takes another ready one.
"""
from __future__ import annotations

import collections
import random
import threading
import time

from wrenloader import config
from wrenloader.client import CoordinatorClient, TransportError, WorkerClient
from wrenloader.fallback import Tokenizer, pack_shard
from wrenloader.shardio import read_records

STATE_FORMAT = "wren-loader-state-v1"
MICRO_BATCH = 4
FETCH_SIZE = 64
STARVATION_WAIT = 0.05
BATCH_TIMEOUT = 300.0


class Loader:
    def __init__(self, job: dict, rank: int, world_size: int, endpoints: dict | None = None):
        if world_size not in (1, 2, 4, 8) or not 0 <= rank < world_size:
            raise ValueError("invalid rank/world size")
        self.job, self.rank, self.world_size = job, rank, world_size
        self.seed = job["seed"]
        cfg = endpoints or config.endpoints()
        self.coordinator = CoordinatorClient(cfg["coordinator"])
        self.sources = [s["name"] for s in self.coordinator.config()["sources"]]
        # Curriculum phases are planned for 1.5; v1 uses the first phase's weights.
        weights = job["data"]["mixture"][0]["weights"]
        total = float(sum(weights.values()))
        self.weights = [w / total for w in weights.values()]
        self.rng = random.Random(self.seed * 1000 + rank)
        self.buffers = {name: collections.deque() for name in self.sources}
        self.cond = threading.Condition()
        self.workers = {wid: WorkerClient(wid, url) for wid, url in cfg["workers"].items()}
        self.dead: set[str] = set()
        self.fetched = 0
        self.consumed = 0
        self._skip = 0
        self._stop = threading.Event()
        self._fallback_seen: set[bytes] = set()
        self._dataset = config.dataset_root(job)
        self._threads = [threading.Thread(target=self._prefetch, args=(wid,), name=f"wren-{wid}", daemon=True)
                         for wid in self.workers]
        for thread in self._threads:
            thread.start()

    # -- background ---------------------------------------------------------
    def _deliver(self, source: str, samples) -> None:
        with self.cond:
            self.buffers[source].extend(samples)
            self.fetched += len(samples)
            self.cond.notify_all()

    def _prefetch(self, worker_id: str) -> None:
        client = self.workers[worker_id]
        failures = 0
        while not self._stop.is_set():
            got_any = False
            for source in self.sources:
                try:
                    samples = client.stream(source, FETCH_SIZE)
                    failures = 0
                except TransportError:
                    failures += 1
                    if failures >= 3:
                        self._worker_lost(worker_id)
                        return
                    continue
                if samples:
                    got_any = True
                    self._deliver(source, samples)
            if not got_any:
                time.sleep(0.2)

    def _worker_lost(self, worker_id: str) -> None:
        """Packs the lost worker's shards locally so training does not stop."""
        self.dead.add(worker_id)
        try:
            owned = self.coordinator.assignments().get(worker_id, [])
        except TransportError:
            return
        tokenizer = Tokenizer.from_dataset(self._dataset)
        manifest_sources = [s["name"] for s in self.coordinator.config()["sources"]]
        for unit in owned:
            if unit.get("done") or self._stop.is_set():
                continue
            source = manifest_sources[unit["source"]]
            records = read_records(self._dataset / unit["path"])
            samples = pack_shard(tokenizer, records, self._fallback_seen)
            sid_base = (unit["source"] << 48) | (unit["shard"] << 24)
            self._deliver(source, [(sid_base | k, tokens) for k, tokens in enumerate(samples)])

    # -- consumer ------------------------------------------------------------
    def _choose_source(self) -> str:
        name = self.rng.choices(self.sources, weights=self.weights)[0]
        deadline = time.monotonic() + BATCH_TIMEOUT
        with self.cond:
            if not self.buffers[name]:
                self.cond.wait(timeout=STARVATION_WAIT)
            while True:
                if self.buffers[name]:
                    return name
                ready = [other for other in self.sources if self.buffers[other]]
                if ready:
                    return ready[0]
                if time.monotonic() > deadline or len(self.dead) == len(self.workers):
                    raise RuntimeError("wren: no data from any worker")
                self.cond.wait(timeout=1.0)

    def _next_sample(self):
        while True:
            name = self._choose_source()
            with self.cond:
                sid, tokens = self.buffers[name].popleft()
            if self._skip:
                self._skip -= 1
                continue
            return sid, tokens

    def next_batch(self):
        import torch
        sids, rows = [], []
        for _ in range(MICRO_BATCH):
            sid, tokens = self._next_sample()
            sids.append(int(sid))
            rows.append(tokens)
        self.consumed += MICRO_BATCH
        batch = torch.tensor(rows, dtype=torch.int64)
        return sids, batch[:, :-1].contiguous(), batch[:, 1:].contiguous()

    # -- checkpoint state ----------------------------------------------------
    def state_dict(self) -> dict:
        with self.cond:
            return {"format": STATE_FORMAT, "seed": self.seed, "rank": self.rank, "world_size": self.world_size,
                    "consumed": self.consumed, "fetched": self.fetched,
                    "position": self.consumed * self.world_size}

    def load_state_dict(self, state: dict) -> None:
        if state.get("format") != STATE_FORMAT or state.get("seed") != self.seed:
            raise ValueError("incompatible loader state")
        if state.get("world_size") != self.world_size:
            raise ValueError("loader state was written at another world size; resharding is not supported")
        # The previous process already trained on everything it fetched.
        with self.cond:
            self._skip = state["fetched"]
            self.consumed = state["consumed"]
            self.fetched = 0

    def close(self) -> None:
        self._stop.set()


def open_loader(job: dict, rank: int, world_size: int) -> Loader:
    return Loader(job, rank, world_size)
