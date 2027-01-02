"""Deterministic evaluator workloads (synthetic) and history recording."""
import random
import threading
import time

from common import Incomplete, Violation, require

POOL_DIRS = ["a", "b", "a/a", "a/b", "b/a", "b/b"]
POOL_FILES = ["x", "y", "a/x", "a/y", "b/x", "b/y"]
WRITER_MIX = [("rename", 30), ("mkdir", 14), ("create", 14), ("unlink", 9), ("rmdir", 9), ("link", 6),
              ("stat", 9), ("readdir", 9)]
RENAME_HEAVY = [("rename", 55), ("mkdir", 12), ("create", 12), ("unlink", 6), ("rmdir", 6), ("link", 3),
                ("stat", 3), ("readdir", 3)]
READER_MIX = [("stat", 55), ("readdir", 45)]


def weighted(rng, table):
    roll = rng.uniform(0, sum(w for _, w in table))
    for name, weight in table:
        roll -= weight
        if roll <= 0:
            return name
    return table[-1][0]


def next_op(rng, mix):
    op = weighted(rng, mix)
    if op in ("mkdir", "rmdir"):
        return op, [rng.choice(POOL_DIRS)]
    if op in ("create", "unlink"):
        return op, [rng.choice(POOL_FILES)]
    if op == "rename":
        pool = POOL_DIRS + POOL_FILES
        return op, [rng.choice(pool), rng.choice(pool)]
    if op == "link":
        return op, [rng.choice(POOL_FILES), rng.choice(POOL_FILES)]
    return op, [rng.choice([""] + POOL_DIRS + POOL_FILES)]


def absolute(base, cell, rel):
    root = f"{base}/c{cell}"
    return f"{root}/{rel}" if rel else root


def record(reply, client, rel_args):
    return {"client": client, "op": reply.op, "args": list(rel_args), "invoke": reply.invoke,
            "return": reply.ret, "outcome": reply.outcome,
            "payload": reply.payload() if reply.outcome != "info" else None,
            "elapsed": reply.elapsed}


def mkdirs(testee, path):
    parts = [p for p in path.split("/") if p]
    current = ""
    for part in parts:
        current += "/" + part
        reply = testee.call("mkdir", current)
        require(reply.ok or reply.errname == "EEXIST", f"setup mkdir {current}: {reply.describe()}")


class CellRun:
    """Concurrent clients on independent cells; collects per-cell histories."""

    def __init__(self, cluster, base, cells, seed_label):
        self.cluster = cluster
        self.base = base
        self.cells = cells
        self.seed_label = seed_label
        self.roots = {}
        self.records = {k: [] for k in range(cells)}
        self.lock = threading.Lock()
        self.errors = []
        self.lost = []
        self.testees = []

    def setup(self, kind="c"):
        setup = self.cluster.testee(kind, f"setup-{self.seed_label}")
        try:
            mkdirs(setup, self.base)
            for k in range(self.cells):
                reply = setup.call("mkdir", absolute(self.base, k, ""))
                require(reply.ok, f"setup cell {k}: {reply.describe()}")
                self.roots[k] = int(reply.values[0])
        finally:
            setup.close()

    def client(self, testee, cell, index, mix, rng, start_time, duration, think, operations):
        client = f"{cell}:{index}"
        try:
            stop_at = start_time() + duration
            done = 0
            while time.monotonic() < stop_at and (operations is None or done < operations):
                op, rel = next_op(rng, mix)
                reply = testee.call(op, *[absolute(self.base, cell, r) for r in rel])
                with self.lock:
                    self.records[cell].append(record(reply, client, rel))
                if testee.dead:
                    break
                done += 1
                time.sleep(rng.uniform(*think))
            if operations is not None and done != operations:
                with self.lock:
                    self.errors.append(f"client {client} completed {done} of {operations} requests")
        except (Violation, ValueError, IndexError) as exc:  # a malformed reply
            with self.lock:
                self.errors.append(f"client {client}: {exc}")
        except Exception as exc:  # noqa: BLE001 - the history lacks this call, so it cannot be judged
            with self.lock:
                self.lost.append(f"client {client}: {type(exc).__name__}: {exc}")

    def run(self, writers, readers, duration, think=(0.25, 0.55), kind="c", writer_mix=WRITER_MIX, side=None,
            operations=None):
        threads = []
        testees = self.testees = []
        origin_ready = threading.Event()
        origin = 0.0

        def start_time():
            origin_ready.wait()
            return origin

        try:
            for k in range(self.cells):
                for j in range(writers + readers):
                    mix = writer_mix if j < writers else READER_MIX
                    rng = random.Random(f"{self.seed_label}:{k}:{j}")
                    testee = self.cluster.testee(kind, f"{self.seed_label}-c{k}-{j}", rotate=k + j)
                    testees.append(testee)
                    args = (testee, k, j, mix, rng, start_time, duration, think, operations)
                    threads.append(threading.Thread(target=self.client, args=args, daemon=True))
            for thread in threads:
                thread.start()
            origin = time.monotonic()
            origin_ready.set()
            side_result = side() if side is not None else None
            finish_by = origin + duration + 120
            for thread in threads:
                thread.join(timeout=max(0.0, finish_by - time.monotonic()))
            if any(thread.is_alive() for thread in threads):
                raise Incomplete("history workload client watchdog expired")
            if self.errors:
                raise Violation("history workload failure: " + self.errors[0])
            if self.lost:
                raise Incomplete("history workload interrupted: " + self.lost[0])
            return side_result
        finally:
            origin_ready.set()
            for testee in testees:
                testee.close()

    def walk(self, kind="c", client="walk"):
        """Append a recursive stat/readdir walk of every cell to its history.

        Retry a missing final observation once. The live outage probe instead
        reports every unanswered call, including its original duration.
        """
        testee = self.cluster.testee(kind, f"walk-{self.seed_label}-{client}")
        slowest = 0.0
        problems = []

        def call(op, cell, rel):
            nonlocal slowest, testee
            for attempt in range(2):
                reply = testee.call(op, absolute(self.base, cell, rel))
                slowest = max(slowest, reply.elapsed)
                missing = reply.outcome == "info"
                retry = missing and client == "walk" and attempt == 0
                with self.lock:
                    self.records[cell].append(record(reply, "walk-attempt" if retry else client, [rel]))
                if not missing:
                    return reply
                if client != "walk":
                    problems.append(f"{reply.describe()} in {reply.elapsed:.2f}s")
                    return reply
                if not retry:
                    raise Incomplete(f"final walk missing {op} in cell {cell} at {rel!r} after retry")
                if testee.dead:
                    testee.close()
                    testee = self.cluster.testee(kind, f"walk-{self.seed_label}-retry-{cell}-{len(self.records[cell])}")

        try:
            for k in range(self.cells):
                pending = [""]
                while pending:
                    rel = pending.pop()
                    stat = call("stat", k, rel)
                    if not stat.ok or stat.values[1] != "d":
                        continue
                    listing = call("readdir", k, rel)
                    if listing.ok:
                        for name, _ino, _kind in listing.payload():
                            child = name.decode("utf-8", "surrogateescape")
                            pending.append(f"{rel}/{child}" if rel else child)
        finally:
            testee.close()
        return slowest, problems

    def cells_for_checker(self):
        return {k: {"root_ino": self.roots[k], "records": self.records[k]} for k in range(self.cells)}

    def counts(self):
        ok = sum(1 for recs in self.records.values() for r in recs if r["outcome"] == "ok")
        mutations = [r for recs in self.records.values() for r in recs
                     if r["op"] in ("mkdir", "create", "unlink", "rmdir", "rename", "link") and r["client"] != "walk"]
        definite = sum(1 for r in mutations if r["outcome"] != "info")
        return {"ok": ok, "mutations": len(mutations), "definite": definite,
                "definite_fraction": definite / len(mutations) if mutations else 0.0}


def kv_fault_schedule(rng, count=6, window=(4.0, 34.0)):
    span = (window[1] - window[0]) / count
    plan = []
    for i in range(count):
        t = window[0] + i * span + rng.uniform(0, span * 0.5)
        kind = "kill" if i % 2 == 0 else "pause"
        plan.append({"t": t, "kind": kind, "shard": rng.randrange(4), "duration": rng.uniform(4.0, 6.0)})
    return plan


def gc_pause_schedule(rng, total):
    """Alternating (pause, run) periods covering `total` seconds."""
    plan, t = [], rng.uniform(3, 8)
    while t < total:
        pause = rng.uniform(10, 45)
        plan.append((t, min(pause, total - t)))
        t += pause + rng.uniform(5, 20)
    return plan
