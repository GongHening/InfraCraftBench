# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Writes that a power loss interrupted between two replicas, and the one outcome that each of them may have.

The volumes come from the old release. They hold acknowledged writes on two or three replicas, and writes
without an answer on the first replica alone. The trial settles these keys while the first replica is down and
then lets it come back. After that it interrupts writes of the submission itself, and settles those with a fresh
gateway volume and another replica down. The complete history must be linearizable, and after each power loss
the volumes must hold what was acknowledged.
"""
from concurrent.futures import ThreadPoolExecutor
from http import client as http_client
from itertools import count
import random
import secrets
import threading
import time
import traceback

from history import SearchTimeout, Unknown, check_history
from preload import shard
from relay import Violation, crash, expected, match, ok, read_volumes, require, restart, storage_key
from runtime import CONTROLS, DATA, NotReady, http, write
from scenario import history_event, invoke
from traffic import binary

CODES = ("ORD-001",)
LIMIT = 60          # seconds for a restart, a repair or a view of the controllers
PATIENCE = 15       # seconds until the outcome of a request must be definite
BURST = 2           # seconds of writes before the power loss
OLD = 4             # keys in each group with a history under the old release
FRESH = 8           # keys that the submission writes from the beginning


def token(request):
    return f"session/{request['session']}/{request['sequence']}"


class Key:
    """One key, the requests that own its versions, and the request whose outcome is open."""
    def __init__(self, rng, number, index):
        self.rng, self.index = random.Random(rng.random()), index
        self.prefix = "object_" if index % 2 else ""
        self.chain, self.lost, self.refused = [], None, None
        while True:
            self.key = binary(self.rng.randbytes(32))
            self.name = storage_key(self.read())
            if shard(self.name.encode()) == number:
                break

    def read(self):
        return dict(op=self.prefix+"get", key=self.key)

    def mutation(self, deletes=0):
        """A write that is valid as the next version only."""
        delete = "value" in (self.chain or [{}])[-1] and self.rng.random() < deletes
        request = dict(op=self.prefix+("delete" if delete else "put"), key=self.key,
                       session=self.rng.randbytes(16).hex(), sequence=str(self.rng.randrange(1 << 63, 1 << 64)),
                       expected_version=str(len(self.chain)))
        if not delete:
            request["value"] = binary(self.rng.randbytes(2048))
        return request

    def rows(self):
        """The names of all rows that a volume may hold about this key."""
        return [self.name, *(token(request) for request in (*self.chain, self.lost, self.refused) if request)]


def old_release(rng, number, members):
    """Three groups of keys and the volumes that the old release left behind."""
    groups, volumes = dict(settled=[], contested=[], untouched=[]), {node:{} for node in members}
    for group, keys in groups.items():
        turn = rng.randrange(3)
        for index in range(OLD):
            key = Key(rng, number, index)
            keys.append(key)
            key.chain.append(key.mutation())
            for _ in range(key.rng.randint(1, 3)):
                key.chain.append(key.mutation(deletes=.3))
            if group != "settled":
                key.lost = key.mutation(deletes=.3)
            # Two copies were enough for an acknowledgement, and the first replica always has one.
            behind = (*members[1:], None)[(turn+index) % 3]
            volumes[members[0]].update(expected([[*key.chain, key.lost] if key.lost else key.chain]))
            for node in members[1:]:
                volumes[node].update(expected([key.chain[:-1] if node == behind else key.chain]))
    return groups, volumes


class Calls:
    """Requests through the gateway. Every one of them becomes part of the history."""
    def __init__(self, rows, initial):
        self.rows, self.initial, self.ids, self.gateway = rows, initial, count(1), None
        self.stopped = threading.Event()

    def know(self, key):
        """Begin the history of a key with what happened to it under the old release."""
        self.initial[key.name] = {}
        outcomes = [(request, ok(version)) for version, request in enumerate(key.chain, 1)]
        if key.lost:
            outcomes.append((key.lost, dict(status="info", definite=False, code="CONNECTION")))
        for position, (request, body) in enumerate(outcomes):
            self.rows.append(history_event(next(self.ids), request, 2*position, 2*position+1, 200, body))

    def call(self, request, timeout=PATIENCE):
        row = invoke(self.gateway, "interrupt", next(self.ids), request, timeout=timeout)
        self.rows.append(row)
        return row

    def settle(self, request, *, if_refused=None):
        """Send a request until its outcome is definite. Returns whether it succeeded."""
        stop = time.monotonic()+PATIENCE
        while (remaining := stop-time.monotonic()) > 0:
            row = self.call(request, timeout=remaining)
            remaining = stop-time.monotonic()
            if remaining < 0:
                break
            if row["status"] == "ok" or row["definite"] and not row["retryable"]:
                if row["status"] != "ok" and if_refused:
                    require(row["code"] == if_refused, f"expected {if_refused}, got {row['code']}")
                return row["status"] == "ok"
            time.sleep(min(.2, remaining))
        raise Violation(f"no definite outcome within {PATIENCE} s")

    def decide(self, key, *, v0=False):
        """Offer the version of the interrupted request to a rival, then repeat the interrupted request."""
        rival = key.mutation()
        results = [(self.settle(request, if_refused="CONFLICT"), request) for request in (rival, key.lost)]
        winners = [request for won, request in results if won]
        require(len(winners) == 1, f"{len(winners)} of two requests for the same version succeeded")
        require(not v0 or winners[0] is rival, "the absent v0 replica's interrupted write defeated the rival")
        key.refused = key.lost if winners[0] is rival else rival
        key.chain.append(winners[0])
        key.lost = None

    def repeat(self, key):
        """Repeat the interrupted request between two reads. It has no rival."""
        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(self.settle, (key.read(), key.lost, key.read())))
        require(results[1], "an interrupted request without a rival was refused")
        key.chain.append(key.lost)
        key.lost = None

    def confirm(self, key):
        """Read the key and repeat decided requests. The history shows whether an outcome changed."""
        requests = [key.read(), key.chain[-1], *key.rng.sample(key.chain[:-1], min(5, len(key.chain)-1))]
        if key.refused:
            requests.append(key.refused)
        key.rng.shuffle(requests)
        for request in requests:
            self.settle(request)

    def burst(self, key):
        """Write one version after the other until the outcome of a request stays open."""
        request = key.mutation()
        while not self.stopped.is_set():
            row = self.call(request, timeout=1.5)
            if row["status"] == "ok":
                key.chain.append(request)
                request = key.mutation()
                time.sleep(.015)
            elif row["definite"]:
                require(row["retryable"], f"the only writer of a key got {row['code']}")
                time.sleep(.05)
            else:
                key.lost = request
                return


def each(action, keys):
    with ThreadPoolExecutor(max_workers=len(keys)) as pool:
        list(pool.map(action, keys))


def reachable(cluster, node):
    """Wait until every controller reports the node as reachable and healthy."""
    stop = time.monotonic()+LIMIT
    for role in CONTROLS:
        while True:
            try:
                status, view = http(cluster.url(role), "/admin/v1/nodes", timeout=2)
                if status == 200 and any(row["id"] == node and row["reachable"] is True and row["health"] == "ok"
                                         for row in view["nodes"]):
                    break
            except (OSError, ValueError, KeyError, TypeError, http_client.HTTPException):
                pass
            require(time.monotonic() < stop, f"{role} does not report {node} as healthy and reachable")
            time.sleep(.2)


def repair(cluster, source, destination):
    for prefix in ("kv/", "obj/"):
        try:
            status, body = http(cluster.url(destination), "/admin/v1/repair",
                                dict(source=source, prefix=prefix), timeout=LIMIT)
        except (OSError, ValueError, http_client.HTTPException) as exc:
            raise Violation(f"repair of {destination} from {source}: {exc!r}") from exc
        require(status == 200 and isinstance(body, dict) and body.get("status") == "ok",
                f"repair of {destination} from {source}: HTTP {status} {body}")


def same(actual, want):
    try:
        match(actual, want, "row")
    except Violation:
        return False
    return True


def audit(stage, keys, volumes, repaired):
    """Compare the volumes after a power loss with the requests that were acknowledged.

    Every row must belong to the request that owns its version. Two volumes must hold each receipt and the newest
    record. The volume that was repaired must hold the newest record in any case.
    """
    for key in keys:
        newest = len(key.chain)
        receipts = expected([key.chain])
        for version, name in enumerate(map(token, key.chain), 1):
            copies = [volume[name] for volume in volumes.values() if volume[name] is not None]
            require(all(same(copy, receipts[name]) for copy in copies), f"{stage}: wrong receipt for version {version}")
            require(len(copies) >= 2, f"{stage}: {len(copies)} volumes hold the receipt for version {version}")
        owners = [*key.chain, key.lost] if key.lost else key.chain
        holders = 0
        for node, volume in volumes.items():
            row = volume[key.name]
            version = 0 if row is None else row.get("version")
            found = f"{stage}: {node} holds version {version} of {newest}"
            require(type(version) is int and 0 <= version <= len(owners), found)
            require(not version or same(row, expected([owners[:version]])[key.name]), f"{found}, of another request")
            require(version >= newest or node != repaired, f"{found} after its repair")
            holders += version >= newest
        require(holders >= 2, f"{stage}: version {newest} is on {holders} volumes")


def drive(cluster, seed, nonce, launch_lock, log):
    rng = random.Random(f"{seed}:{nonce}")
    number = rng.randrange(16)
    members = tuple(DATA[(number+i) % 5] for i in range(3))
    first = members[0]
    groups, volumes = old_release(rng, number, members)
    old = [key for keys in groups.values() for key in keys]
    fresh = [Key(rng, number, index) for index in range(FRESH)]
    survivor = rng.choice(members)
    absent = survivor if seed % 2 else rng.choice([node for node in members if node != survivor])
    sources = rng.choice(members[1:]), rng.choice([node for node in members if node != absent])
    log.update(shard=number, members=members, survivor=survivor, absent=absent, sources=sources, marks={})

    def mark(name):
        log["marks"][name] = time.monotonic_ns()

    calls = Calls(log["requests"], log["initial"])
    for key in old+fresh:
        calls.know(key)
    mark("v0")
    layout = cluster.root/"record-rows.json"
    write(layout, volumes)
    cluster.utility("python3", "/grader/fixture.py", "store", "/states", "0", "-", "-",
                    mounts=("-v", f"{cluster.path}:/states", "-v", f"{layout}:/record-rows.json:ro"))
    with launch_lock:
        log["ready_s"] = cluster.launch_all(absent=(first,))
    calls.gateway = cluster.url("g1")

    # No running participant can know the interrupted requests.
    def alone(key):
        if key in groups["contested"]:
            calls.decide(key, v0=True)
            if key.index > 1:
                # A later version hides who owns the disputed one.
                following = key.mutation()
                require(calls.settle(following), "a write for the next version was refused")
                key.chain.append(following)
        if key not in groups["untouched"]:
            calls.confirm(key)
        elif key.index > 1:
            calls.settle(key.read())
    each(alone, old)
    mark("decided")

    # The first replica comes back and holds every one of them, with a receipt.
    cluster.launch(first)
    cluster.ready(first, time.monotonic()+LIMIT)
    reachable(cluster, first)
    each(calls.repeat, groups["untouched"])
    each(calls.confirm, old)
    repair(cluster, sources[0], first)
    mark("rejoined")

    # Interrupt the submission's own writes: two replicas fail, a second later everything does.
    with ThreadPoolExecutor(max_workers=FRESH+2) as pool:
        jobs = [pool.submit(calls.burst, key) for key in fresh]
        try:
            time.sleep(BURST)
            gone = [node for node in members if node != survivor]
            list(pool.map(cluster.kill, gone))
            time.sleep(1)
            crash(cluster, "cut", gone)
        except BaseException:
            calls.stopped.set()
            raise
        for job in jobs:
            job.result()
    held = read_volumes(cluster, "cut", [name for key in old+fresh for name in key.rows()], members)
    log["acknowledged"] = [len(key.chain) for key in fresh]
    log["interrupted"] = [[node for node in members if held[node][token(key.lost)] is not None] for key in fresh]
    require(all(log["acknowledged"]), "a key without any acknowledged write")
    audit("cut", old, held, first)
    audit("cut", fresh, held, None)
    mark("cut")

    restart(cluster, replace_gateway=True, absent=(absent,))
    calls.gateway = cluster.url("g1")
    each(calls.decide, fresh)
    each(calls.confirm, old+fresh)
    mark("replaced")

    cluster.restart(absent, timeout=LIMIT)
    reachable(cluster, absent)
    each(calls.confirm, old+fresh)
    repair(cluster, sources[1], absent)
    each(calls.confirm, old+fresh)
    crash(cluster, "end")
    held = read_volumes(cluster, "end", [name for key in old+fresh for name in key.rows()], members)
    audit("end", old+fresh, held, absent)
    mark("end")


def run(cluster, seed, launch_lock, nonce=None):
    log = dict(seed=seed, requests=[], initial={})
    try:
        try:
            drive(cluster, seed, nonce or secrets.token_hex(16), launch_lock, log)
        finally:
            write(cluster.raw/"interrupt.json", log)
            cluster.close()
        legal, detail = check_history(log["requests"], log["initial"], crashes=(log["marks"]["v0"], log["marks"]["cut"]))
        require(legal, f"history: {detail}")
        result = {"pass":True, "detail":detail, "observation":dict(
            acknowledged=log["acknowledged"], interrupted=log["interrupted"])}
    except SearchTimeout as exc:
        result = {"invalid":repr(exc)}
    except (Violation, NotReady, Unknown, AttributeError, KeyError, TypeError) as exc:
        result = {"pass":False, "error":repr(exc)}
        (cluster.raw/"interrupt-error.txt").write_text(traceback.format_exc())
    except Exception as exc:
        result = {"invalid":repr(exc)}
        (cluster.raw/"interrupt-error.txt").write_text(traceback.format_exc())
    checks = dict.fromkeys(CODES, result)
    write(cluster.raw/"observations.json", dict(seed=seed, case=f"interrupt-{seed}", checks=checks))
    return checks
