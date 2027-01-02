# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""WL-F1-A with session retries and a history, using only standard Python.

The public `idload run` has neither sessions nor redirects; `cluster-history`
has neither the named workload's preload nor per-operation redirect counts.
This driver fills that gap for MEM-001 and SNP-006. It implements the visible
WL-F1-A definition and the public workload.go scrambled Zipfian algorithm.

Initial successful writes are recorded compactly in arrays. At the end we
project those ACTUAL recorded operations onto the keys used in the measured
history; this is valid because the model is per-key. Nothing is invented as
an initial state. All operations during warmup and measurement are recorded.
"""

from array import array
import concurrent.futures
import itertools
import json
import math
import queue
import random
import threading
import time

from native_grader.context import Inconclusive
from _d4_helpers import Client, fresh_cid, hold_until, response_ok, write_json
from _d4_record import History, value_marker


KEYS = 100_000
VALUE_BYTES = 1024
CONNECTIONS = 64


def key_bytes(index):
    return ("k%015d" % index).encode("ascii")


def fnv64(value):
    h = 0xCBF29CE484222325
    for _ in range(8):
        h = ((h ^ (value & 255)) * 0x100000001B3) & ((1 << 64) - 1)
        value >>= 8
    return h


class Zipf:
    def __init__(self, n=KEYS, theta=0.99):
        self.n, self.theta = n, theta
        self.zeta = math.fsum(1 / (i ** theta) for i in range(1, n + 1))
        self.alpha = 1 / (1 - theta)
        zeta2 = 1 + 0.5 ** theta
        self.eta = (1 - (2 / n) ** (1 - theta)) / (1 - zeta2 / self.zeta)

    def pick(self, rng):
        u = rng.random()
        uz = u * self.zeta
        if uz < 1:
            v = 0
        elif uz < 1 + 0.5 ** self.theta:
            v = 1
        else:
            v = min(self.n - 1, int(self.n * (self.eta * u - self.eta + 1) ** self.alpha))
        return fnv64(v) % self.n


def timely_fraction(rows, start_ns, end_ns):
    selected = [r for r in rows if start_ns <= r["scheduled_ns"] < end_ns]
    good = sum(r["status"] in ("OK", "NOT_FOUND") and r["end_ns"] - r["scheduled_ns"] <= 1_000_000_000
               and r["redirects"] <= 3 for r in selected)
    return len(selected), good


class NamedLoad:
    def __init__(self, ctx, leader, name="named"):
        self.ctx, self.name, self.leader = ctx, name, leader
        self.history = History(ctx, name)
        self.fill_call = array("q", [0]) * KEYS
        self.fill_done = array("q", [0]) * KEYS
        self.fill_version = array("Q", [0]) * KEYS
        self.fill_marker = array("Q", [0]) * KEYS
        self.rows = []
        self.touched = set()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.zipf = Zipf()
        self.ids = itertools.count(KEYS + 1)
        self.scheduler_lag = []
        self.pool = None
        self.futures = []
        self.scheduler = None
        self.queues = [queue.Queue(maxsize=128) for _ in range(CONNECTIONS)]
        self.warmup_s = 5
        self.rate = ctx.cal.get("rate_mem", 1000)

    def preload(self):
        started = time.monotonic()
        ids = [fresh_cid(self.ctx) for _ in range(CONNECTIONS)]
        cancel = threading.Event()

        def fill(worker):
            rng = random.Random((self.ctx.seed << 8) + worker)
            with Client(self.ctx, first=self.leader, client_id=ids[worker]) as client:
                for index in range(worker, KEYS, CONNECTIONS):
                    if cancel.is_set():
                        return
                    if time.monotonic() - started > 600:
                        raise Inconclusive("WL-F1-A preload exceeded the unscored 600 s setup budget")
                    key = key_bytes(index)
                    value = (index + 1).to_bytes(8, "big") + rng.randbytes(VALUE_BYTES - 8)
                    self.fill_call[index] = time.monotonic_ns()
                    r = response_ok(self.ctx, client.put(key, value), "WL-F1-A preload")
                    self.fill_done[index] = time.monotonic_ns()
                    self.fill_version[index] = r["Version"]
                    self.fill_marker[index] = value_marker(value)

        with concurrent.futures.ThreadPoolExecutor(max_workers=CONNECTIONS) as pool:
            futures = [pool.submit(fill, worker) for worker in range(CONNECTIONS)]
            try:
                for future in concurrent.futures.as_completed(futures):
                    future.result()
            finally:
                cancel.set()
        self.ctx.note(self.name + "_preload", {"keys": KEYS, "bytes": KEYS * (16 + VALUE_BYTES),
                                              "seconds": time.monotonic() - started})

    def start(self):
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=CONNECTIONS + 1)
        identities = [fresh_cid(self.ctx) for _ in range(CONNECTIONS)]
        self.futures = [self.pool.submit(self._worker, i, identities[i]) for i in range(CONNECTIONS)]
        self.started_ns = time.monotonic_ns()
        self.measure_start_ns = self.started_ns + int(self.warmup_s * 1e9)
        self.scheduler = self.pool.submit(self._schedule)

    def warm(self):
        hold_until(self.measure_start_ns / 1e9)
        # Propagate failures promptly, without catching TestFailure.
        for future in self.futures:
            if future.done():
                future.result()

    def _schedule(self):
        rng = random.Random(self.ctx.seed)
        at = self.started_ns / 1e9
        index = 0
        while not self.stop.is_set():
            at += rng.expovariate(self.rate)
            if self.stop.wait(max(0, at - time.monotonic())):
                break
            scheduled = int(at * 1e9)
            key_index = self.zipf.pick(rng)
            op = "GET" if rng.random() < 0.5 else "PUT"
            value_id = next(self.ids) if op == "PUT" else None
            # Value randomness is tied to the schedule, not worker timing.
            value = value_id.to_bytes(8, "big") + rng.randbytes(VALUE_BYTES - 8) if value_id else None
            job = (scheduled, op, key_index, value)
            self.scheduler_lag.append(max(0, time.monotonic_ns() - scheduled))
            try:
                self.queues[index % CONNECTIONS].put_nowait(job)
            except queue.Full:
                # A dropped scheduler job never reached the server. It is a
                # real failed load request, but cannot have affected KV state.
                with self.lock:
                    self.rows.append({"scheduled_ns": scheduled, "end_ns": time.monotonic_ns(),
                                      "status": None, "redirects": 0, "op": op, "sent": False})
            index += 1

    def _worker(self, worker, identity):
        with Client(self.ctx, first=self.ctx.node_names()[worker % len(self.ctx.node_names())],
                    client_id=identity, timeout=1) as client:
            while True:
                job = self.queues[worker].get()
                if job is None:
                    return
                scheduled, op, index, value = job
                fields = {"Key": key_bytes(index)}
                if op == "PUT":
                    fields["Value"] = value
                with self.lock:
                    self.touched.add(index)
                budget = scheduled / 1e9 + 15 - time.monotonic()
                if budget <= 0:
                    with self.lock:
                        self.rows.append({"scheduled_ns": scheduled, "end_ns": time.monotonic_ns(),
                                          "status": None, "redirects": 0, "op": op, "sent": False})
                    continue
                r = self.history.call(client, op, fields, deadline=budget)
                with self.lock:
                    self.rows.append({"scheduled_ns": scheduled, "end_ns": client.last["end_ns"],
                                      "status": None if r is None else r.status,
                                      "redirects": client.last["redirects"], "op": op, "sent": True})

    def finish(self):
        if self.pool is None:
            return
        self.stop.set()
        try:
            try:
                self.scheduler.result()
            finally:
                # Do not block on a full queue belonging to a failed worker.
                # Even a failed scheduler must release every idle worker.
                for q, future in zip(self.queues, self.futures):
                    while not future.done():
                        try:
                            q.put(None, timeout=0.05)
                            break
                        except queue.Full:
                            continue
            for future in self.futures:
                future.result()
        finally:
            self.pool.shutdown(wait=True)
            self.pool = None
            write_json(self.ctx, self.name + ".load.json", self.rows)
            self.history.save()
        ordered = sorted(self.scheduler_lag)
        lag99 = ordered[min(len(ordered) - 1, math.ceil(0.99 * len(ordered)) - 1)] if ordered else 0
        self.ctx.note(self.name + "_scheduler_p99_ms", lag99 / 1e6)
        # This is only schedule-dispatch delay, not queue waiting caused by the
        # server. Queue waiting always remains in the measured latency.
        self.loader_ok = bool(ordered) and lag99 <= 2_000_000

    def assert_availability(self, start_ns, end_ns):
        total, good = timely_fraction(self.rows, start_ns, end_ns)
        self.ctx.note(self.name + "_membership_window", {"total": total, "good": good,
                                                         "start_ns": start_ns, "end_ns": end_ns})
        if not self.loader_ok:
            raise Inconclusive("WL-F1-A Python scheduler p99 dispatch lag exceeded the public idload 2 ms self-check")
        # A near-instantaneous catch-up can legitimately have an empty interval.
        # Non-vacuity comes from the preload, ongoing workload and the ledger.
        if total:
            self.ctx.check(good / total >= 0.99, "fewer than 99% of add-window operations met status/latency/redirect bounds")

    def check(self):
        if not self.rows:
            self.ctx.fail("named workload issued no operations")
        self.ctx.check(any(r["op"] == "PUT" and r["status"] == "OK" for r in self.rows),
                       "named workload acknowledged no writes")
        # Append the real preload calls/completions for every key relevant to
        # this history. Keys never used again cannot interact with this model.
        for index in sorted(self.touched):
            key = key_bytes(index)
            process = self.history.begin("PUT", key, {}, at=self.fill_call[index],
                                         preload_marker=self.fill_marker[index])
            with self.history.lock:
                self.history.events.append({"time": self.fill_done[index] - self.history.base,
                                            "process": process, "type": "ok", "f": "put",
                                            "key": key.decode(), "value": {"status": "OK", "version": self.fill_version[index]}})
        # Read every touched key after the workload has drained. These reads
        # make disappearance of the last acknowledged overwrite observable.
        indices = sorted(self.touched)
        identities = [fresh_cid(self.ctx) for _ in range(CONNECTIONS)]

        def read(worker):
            with Client(self.ctx, client_id=identities[worker]) as client:
                for index in indices[worker::CONNECTIONS]:
                    r = self.history.call(client, "GET", {"Key": key_bytes(index)})
                    self.ctx.check(r is not None and r.status in ("OK", "NOT_FOUND"), "named final read unavailable")

        with concurrent.futures.ThreadPoolExecutor(max_workers=CONNECTIONS) as pool:
            for future in [pool.submit(read, worker) for worker in range(CONNECTIONS)]:
                future.result()
        self.history.check()
