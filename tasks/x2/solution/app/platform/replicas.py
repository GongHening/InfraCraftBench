# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The leading coordinator's side of the shard replicas: keeps them current, watches them and searches them."""
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import random
import threading
import time

from observability import Histogram
from quarry import Error, internal, now_ms, TRANSPORT, Unreachable


class Replica:
    """What is known about one replica."""

    def __init__(self, shard, number, host):
        self.shard, self.number, self.host = shard, number, host
        self.pod = host.rpartition(":")[0]
        self.instance = None            # changes when the process restarts
        self.state = "down"             # as in the topology report
        self.seen = time.monotonic()    # when it last answered
        self.positions = {}             # tenant -> serial up to which it has applied the log
        self.models = {}                # model -> live vectors
        self.told = None                # the models that it was last asked to hold
        self.records = deque()          # committed records to send
        self.searches = 0               # under way


class Replicas:
    """All replicas. `state.changed` guards what is known about them.

    New records are sent as soon as they are committed. A replica that has missed some reads them from the log, so
    after a failure they are simply not sent again.
    """

    INTERVAL = .5       # seconds between two looks at an idle replica
    HEDGE = .03         # seconds after which a second replica is searched as well
    PATIENCE = 2.0      # seconds per replica when the client sets no deadline
    DEADLINE_PATIENCE = .65  # retain the shorter RPC bound for requests with a deadline

    def __init__(self, settings, state, telemetry):
        self.state, self.telemetry, self.token = state, telemetry, settings["credentials"]["internal"]
        self.shards = [[Replica(shard, number, host) for number, host in enumerate(hosts)]
                       for shard, hosts in enumerate(settings["shards"])]
        self.everyone = [replica for replicas in self.shards for replica in replicas]
        self.waiting = [deque() for _ in self.shards]   # commits that some replica lacks: (tenant, serial, time)
        self.freshness = Histogram()
        self.began, self.closed = now_ms(), False
        self.pool = ThreadPoolExecutor(max_workers=64)
        for replica in self.everyone:
            threading.Thread(target=self.follow, args=(replica,), daemon=True).start()

    def close(self):
        with self.state.changed:
            self.closed = True
            self.state.changed.notify_all()

    def publish(self, record):
        """Send a committed record to the replicas of its shard."""
        with self.state.changed:
            self.waiting[record["shard"]].append((record["tenant"], record["serial"], time.monotonic()))
            for replica in self.shards[record["shard"]]:
                replica.records.append(record)
            self.state.changed.notify_all()

    def follow(self, replica):
        """Keep one replica current for as long as this coordinator leads."""
        changed = self.state.changed
        while True:
            with changed:
                changed.wait_for(lambda: self.closed or replica.records or replica.told != self.state.models(),
                                 self.INTERVAL / 5 if self.state.busy() else self.INTERVAL)
                if self.closed:
                    return
                records, size = [], 0
                while replica.records and len(records) < 32 and size < 1 << 20:
                    records.append(replica.records.popleft())
                    size += records[-1].get("bytes", 0)
            self.sync(replica, records, timeout=2)

    def sync(self, replica, records=(), timeout=.3):
        """Tell a replica what it needs in order to be current, and note what it answers."""
        state = self.state
        with state.changed:
            heads = {tenant: state.partitions[tenant, replica.shard].head for tenant in state.tenants}
            models = replica.told = state.models()
        request = {"shard": replica.shard, "records": records, "positions": heads, "models": models}
        reply = None
        try:
            reply, found = internal(replica.host, "sync", self.token, request, timeout), "serving"
        except Error:
            found = "catching_up"       # it is loading its index
        except TRANSPORT:
            found = "down"
        with state.changed:
            if reply:
                known = replica.positions if reply["instance"] == replica.instance else {}
                replica.instance, replica.pod, replica.models = reply["instance"], reply["pod"], reply["models"]
                replica.positions = {tenant: max(position, known.get(tenant, 0))
                                     for tenant, position in reply["positions"].items()}
                if state.active[1] not in replica.models or any(replica.positions[t] < heads[t] for t in heads):
                    found = "catching_up"
            else:
                replica.records.clear()
            if found != "down":
                replica.seen = time.monotonic()
            replica.state = found
            self.confirm(replica.shard)
            state.changed.notify_all()

    def confirm(self, shard):
        """Note the freshness lag of the commits that every replica of a shard has applied by now."""
        waiting = self.waiting[shard]
        while waiting:
            tenant, serial, at = waiting[0]
            if any(replica.positions.get(tenant, 0) < serial for replica in self.shards[shard]):
                break
            waiting.popleft()
            self.freshness.observe(time.monotonic() - at)

    def sample(self):
        """Look at every replica now. One that does not answer within a moment is down."""
        list(self.pool.map(self.sync, self.everyone))

    def hold(self, model, grace):
        """Whether all replicas hold a model. One that has not answered for `grace` seconds does not count, unless no
        other replica of its shard is left."""
        now = time.monotonic()
        with self.state.changed:
            for replicas in self.shards:
                present = [replica for replica in replicas if now - replica.seen < grace]
                if not present or any(model not in replica.models for replica in present):
                    return False
            return True

    def lag(self):
        """For how many milliseconds an acknowledged write has been missing on some replica."""
        now = oldest = now_ms()
        with self.state.changed:
            for replica in self.everyone:
                for tenant in self.state.tenants:
                    partition, position = self.state.partitions[tenant, replica.shard], replica.positions.get(tenant, 0)
                    if position < partition.head:
                        # What a replica had before this term is unknown until it answers.
                        oldest = min([oldest, *(max(entry.receipt["at"], self.began)
                                                for entry in partition.documents.values() if entry.serial > position)])
        return now - oldest

    def preference(self, shard, model):
        """The replicas of a shard, the most promising one first."""
        rank = {"serving": 0, "catching_up": 1, "down": 2}
        with self.state.changed:
            return iter(sorted(self.shards[shard], key=lambda replica: (
                rank[replica.state], model not in replica.models, replica.searches, random.random())))

    def search(self, req, vector, k, generation, model, cut):
        """The k best chunks over all shards, and the shards that no replica could be reached for.

        Each shard is searched on one replica, and on another one as well if the first fails or takes long."""
        tenant, heads = req["tenant"], self.state.heads(req["tenant"])
        deadline = req.get("deadline")
        per_replica = self.DEADLINE_PATIENCE if deadline else self.PATIENCE
        candidates = [self.preference(shard, model) for shard in range(len(self.shards))]
        running, found, silent = {}, {}, set()

        def start(shard):
            replica = next(candidates[shard], None)
            if replica:
                request = dict(shard=shard, tenant=tenant, position=heads[shard], model=model, vector=vector, k=k,
                               filter=req["body"].get("filter", {}), cut=cut and cut[shard])
                running[self.pool.submit(self.ask, replica, request, req["trace"], generation, per_replica)] = shard

        patience = 2 * per_replica
        if deadline:
            # Taken before the clock below, so that a search that gives up at the deadline does not end before it.
            patience = min(patience, max(0, deadline - now_ms()) / 1000)
        began = time.monotonic()
        until = began + patience
        for shard in range(len(self.shards)):
            start(shard)
        hedge = min(until, began + self.HEDGE)
        while running and len(found) < len(self.shards) and time.monotonic() < until:
            done, _ = wait(running, max(0, (hedge or until) - time.monotonic()), FIRST_COMPLETED)
            for future in done:
                shard = running.pop(future)
                try:
                    found.setdefault(shard, future.result())
                    continue
                except Unreachable:
                    pass
                except (Error, *TRANSPORT):
                    silent.add(shard)
                if shard not in found:
                    start(shard)
            if hedge and time.monotonic() >= hedge:
                hedge = None
                for shard in range(len(self.shards)):
                    if shard not in found:
                        start(shard)
        if deadline and now_ms() >= deadline:
            raise Error("DEADLINE_EXCEEDED")
        missing = [shard for shard in range(len(self.shards)) if shard not in found]
        if silent.union(running.values()).intersection(missing):
            raise Error("SHARD_UNAVAILABLE")        # a replica is there, but it has not delivered a result
        # A replica that has read the log itself can be ahead of this coordinator for a moment.
        if not self.state.reached(tenant, [found[shard]["position"] if shard in found else 0
                                           for shard in range(len(self.shards))], patience=.5):
            raise Error("UNAVAILABLE")
        rows = [row for result in found.values() for row in result["results"]]
        rows.sort(key=lambda row: (-int(row["score"]), row["collection"], row["chunk_id"]))
        return [dict(row, rank=rank) for rank, row in enumerate(rows[:k], 1)], missing

    def ask(self, replica, request, trace, generation, timeout):
        began = time.time_ns()
        with self.state.changed:
            replica.searches += 1
        try:
            return internal(replica.host, "search", self.token, request, timeout=timeout)
        finally:
            with self.state.changed:
                replica.searches -= 1
            self.telemetry.span("quarry.shard.search", trace, began,
                                {"quarry.shard": replica.shard, "quarry.pod": replica.pod,
                                 "quarry.index_generation": generation, "quarry.embedding_model": request["model"]})
