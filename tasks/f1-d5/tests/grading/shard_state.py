"""Independent state continuity observations for one explicit split or replica move."""
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier, Event
import time

from model import INDEFINITE, Incomplete, check_history, require


MS = 1_000_000
REDIRECTS = {"WRONG_SHARD", "NOT_LEADER"}


def enc(value):
    return b64encode(value).decode()


def ttl_verdict(put, read):
    """Use the original PUT interval. A read in the precision gap proves neither bound."""
    ttl = put["ttl_ms"] * MS
    if read["start_ns"] < put["end_ns"]:
        raise Incomplete("TTL read preceded the PUT acknowledgment")
    if read["end_ns"] <= put["start_ns"] + ttl - 50 * MS:
        require(read["status"] == "OK" and read["result_value"] == put["value"]
                and read["version"] == put["version"], "early TTL read lost the live value or version")
        return "early"
    if read["start_ns"] >= put["end_ns"] + ttl + 100 * MS:
        require(read["status"] == "NOT_FOUND", "TTL extended past the original PUT deadline")
        return "late"
    return "gap"


def tombstone_verdict(deleted, missing, revived, *, retention_observed=False):
    require(missing["status"] == "NOT_FOUND", "deleted value reappeared")
    # Creation cannot precede the DELETE invocation. Even a slow PUT must
    # complete inside this conservative window to prove retention.
    allowed = {int(deleted["version"]) + 1}
    if revived["end_ns"] >= deleted["start_ns"] + 60_000 * MS:
        if not retention_observed:
            raise Incomplete("missed the 60 s tombstone retention interval")
        allowed.add(1)  # Optional second observation after a slow leader transfer.
    require(revived["status"] == "OK" and int(revived["version"]) in allowed,
            "recreation did not continue the retained tombstone version")


def history_verdict(rows):
    """Each key has one known initial session PUT and two competing session CASes."""
    acknowledged = {}
    first_attempt = {}
    committed = {}
    for row in rows:
        status = row["status"]
        if row["op"] == "PUT":
            token = row["client_id"], row["seq"]
            # Each client here executes just one logical write. A replay
            # cannot extend the conservative bound from its first invocation.
            first = first_attempt.setdefault(token, row["start_ns"])
            if row["end_ns"] - first >= 600_000 * MS:
                raise Incomplete("missed the 600000 ms session retention interval")
            require(status != "SESSION_EXPIRED", "a retained transition session expired")
            if status in ("OK", "VERSION_MISMATCH"):
                outcome = status, row.get("version")
                require(acknowledged.setdefault(token, outcome) == outcome,
                        "session retry changed the original result or executed twice")
            if status == "OK":
                version = int(row["version"])
                require(committed.setdefault(version, token) == token, "competing writes claimed the same version")
    if not committed:
        raise Incomplete("missing acknowledged session setup")
    last = rows[-1]
    require(last["op"] == "GET" and last["status"] == "OK" and int(last["version"]) >= max(committed),
            "final read lost an acknowledged write")
    require(int(last["version"]) <= 2, "session retry or competing CAS produced an extra write")
    return check_history(rows)


class Transition:
    def __init__(self, probe, action, anchors, client, leaders):
        self.probe = probe
        self.action = action
        self.anchors = anchors
        self.client = client
        self.leaders = leaders
        self.target = None
        self.confirm_target = None
        self.record = getattr(probe, "record", lambda event: None)
        self.rows = {}
        self.revivals = []

    def call(self, label, key, *, value=None, expected=None, client=None, ttl=None,
             delete=False, connection=None, started=None):
        """Keep enough of each request to replay the exact history, including failed attempts."""
        op = "DELETE" if delete else "GET" if value is None else "PUT"
        fields, flags = {"Key": key}, []
        row = {"kind": "shard_state", "change": self.action, "id": label, "op": op, "key": enc(key)}
        if value is not None:
            fields["Value"] = value
            row["value"] = enc(value)
        if expected is not None:
            fields["ExpectedVersion"] = expected
            flags.append("CONDITIONAL")
            row["expected"] = str(expected)
        if client is not None:
            fields.update(ClientId=client, Seq=1)
            flags.append("SESSION")
            row.update(client_id=str(client), seq="1")
        if ttl is not None:
            fields["TtlMs"] = ttl
            flags.append("TTL")
            row["ttl_ms"] = ttl
        address = self.target if key.startswith(self.anchors[1]) else None
        row["address"] = connection.addr if connection is not None else address or self.probe.e["kv"][0]
        row["start_ns"] = time.monotonic_ns()
        if started is not None:
            started.set()
        try:
            if connection is not None:
                reply = connection.call(op, fields, flags)
            elif address is not None:
                # Routing this request to an old voter would hide lost state
                # on the incoming replica. Preserve its first reply verbatim.
                with self.probe.conn(address) as direct:
                    reply = direct.call(op, fields, flags)
            else:
                reply = self.probe.call(op, fields, flags)
            row["end_ns"] = time.monotonic_ns()
            row["status"] = reply.status
            require(reply.message == op, f"{label}: response opcode changed")
            if op == "GET":
                require(reply.status in {"OK", "NOT_FOUND", "TIMEOUT", "UNAVAILABLE"} | REDIRECTS,
                        f"{label}: invalid GET status {reply.status}")
            if reply.ok:
                row["version"] = str(reply["Version"])
                if op == "GET":
                    row["result_value"] = enc(reply["Value"])
            elif reply.status in REDIRECTS:
                hint = "LeaderHint" if reply.status == "NOT_LEADER" else "OwnerHint"
                row["hint"] = reply[hint].decode("ascii")
                allowed = self.probe.e["data"]
                if reply.status == "WRONG_SHARD":
                    allowed = allowed + self.probe.e["kv"]
                require(row["hint"] in allowed,
                        f"{label}: route hint outside the deployment")
                if reply.status == "WRONG_SHARD":
                    row["epoch"] = str(reply["Epoch"])
        except OSError as error:
            row.update(status="UNAVAILABLE", transport_error=repr(error))
        finally:
            if "end_ns" not in row:
                row["end_ns"] = time.monotonic_ns()
            self.record(row)
            self.rows.setdefault(key, []).append(row)
        return row

    def stable(self, label, key, **fields):
        """Only reads and identical session requests can retry indefinite outcomes."""
        for attempt in range(4):
            row = self.call(f"{label}-{attempt}", key, **fields)
            if self.target and row["address"] == self.target and row["status"] in REDIRECTS:
                require(row["status"] != "WRONG_SHARD", "incoming voter denied ownership of its shard")
                if self.confirm_target:
                    self.confirm_target()
                continue
            if row["status"] == "INTERNAL" and not label.startswith("confirm-"):
                raise Incomplete(f"{self.action} {label}: indefinite fixture result")
            if row["status"] not in ("TIMEOUT", "UNAVAILABLE", "OVERLOADED"):
                return row
            if row["status"] != "OVERLOADED" and row["op"] != "GET" and "client_id" not in row:
                break
            time.sleep(.05 * (attempt + 1))
        raise Incomplete(f"{self.action} {label}: no definite result after routing settled")

    def fixtures(self):
        # Stage different lifetimes so a quick split need not wait for a
        # worst-case migration. Age them before admission to expose a TTL reset.
        base = self.anchors[1]
        ttls = []
        for ttl in (5000, 15000, 35000, 60000, 90000):
            name = f"ttl-{ttl}"
            key = base + name.encode()
            put = self.stable(name, key, value=key, ttl=ttl)
            require(put["status"] == "OK" and put["version"] == "1", "TTL PUT setup")
            ttls.append((key, put))
        time.sleep(1.5)
        if self.action == "move":
            self.arrival = self.tombstone(base + b"arrival")
        return ttls, self.tombstone(base + b"deleted")

    def tombstone(self, key):
        put = self.stable("before-delete", key, value=b"original")
        require(put["status"] == "OK" and put["version"] == "1", "tombstone PUT setup")
        deleted = self.stable("delete", key, delete=True)
        require(deleted["status"] == "OK" and deleted["version"] == "2", "tombstone DELETE setup")
        require(self.stable("absent-before", key)["status"] == "NOT_FOUND", "DELETE had no effect")
        return key, deleted

    def before_transfer(self, histories):
        # Observe retention as soon as the move finishes. A later transfer
        # must not make a legal reclamation look premature.
        self.revive(*self.arrival)
        for key in histories:
            self.stable("after-move", key)

    def revive(self, key, deleted):
        missing = self.stable("absent-after", key)
        revived = self.stable("revive", key, value=b"new", expected=0)
        tombstone_verdict(deleted, missing, revived, retention_observed=bool(self.revivals))
        self.revivals.append(int(revived["version"]))
        restored = self.stable("restored", key)
        require(restored["status"] == "OK" and restored["version"] == revived["version"]
                and restored["result_value"] == enc(b"new"), "recreated key lost its value or version")

    def verify_expiry(self, ttls, tombstone):
        self.revive(*tombstone)
        for key, put in ttls:
            read = self.stable("early-" + put["id"], key)
            if ttl_verdict(put, read) == "early":
                return key, put
        raise Incomplete(f"{self.action}: no post-transition read within the guaranteed live interval")

    def late_read(self, key, put):
        deadline = put["end_ns"] + (put["ttl_ms"] + 100) * MS
        time.sleep(max(0, deadline - time.monotonic_ns()) / 1e9)
        if ttl_verdict(put, self.stable("late-" + put["id"], key)) != "late":
            raise Incomplete("missed the guaranteed late TTL read")

    def routed(self, name, key, *, connection, started, **fields):
        """Record each routed attempt, including redirects that cannot execute the operation."""
        rows = [self.call(name, key, connection=connection, started=started, **fields)]
        for number in range(1, 4):
            if rows[-1]["status"] not in REDIRECTS:
                break
            try:
                with self.probe.conn(rows[-1]["hint"]) as redirected:
                    rows.append(self.call(f"{name}-route-{number}", key, connection=redirected, **fields))
            except OSError as error:
                # A failed handshake never sent this operation. Do not invent a pending write.
                self.record({"kind": "route_failure", "change": self.action, "key": enc(key),
                             "address": rows[-1]["hint"], "error": repr(error), "at_ns": time.monotonic_ns()})
                break
        return rows

    def race(self, path, body):
        """Race warmed connections both with admission and with operation completion."""
        replay = {}
        batches = []
        with ExitStack() as stack:
            for wave in range(2):
                jobs = []
                for side, anchor in enumerate(self.anchors):
                    key = anchor + b"race" + bytes([wave])
                    base = self.client + 3 * (2 * wave + side)
                    original = dict(client=base, value=key + b"base")
                    first = self.stable("setup", key, **original)
                    require(first["status"] == "OK" and first["version"] == "1", "session setup")
                    writes = {"retry": original,
                              "cas-a": dict(client=base + 1, value=key + b"left", expected=1),
                              "cas-b": dict(client=base + 2, value=key + b"right", expected=1)}
                    replay[key] = writes
                    for index, (name, fields) in enumerate({"read": {}, **writes}.items()):
                        routers = self.probe.e["kv"]
                        address = self.leaders[side] if wave == 0 else routers[(side + index) % len(routers)]
                        conn = stack.enter_context(self.probe.conn(address))
                        jobs.append((name, key, dict(fields, connection=conn)))
                batches.append(jobs)
            fixtures = self.fixtures()
            with ThreadPoolExecutor(max_workers=sum(map(len, batches))) as clients:
                def launch(jobs, *, admitted=False):
                    ready = Barrier(len(jobs) + 1, timeout=10)

                    def issue(name, key, fields):
                        ready.wait()
                        return self.routed(name, key, **fields)

                    # Do not let the first completion poll overtake a worker
                    # that the scheduler has yet to release from the barrier.
                    started = [Event() for _ in jobs]
                    futures = [clients.submit(issue, name, key, dict(fields, started=event))
                               for (name, key, fields), event in zip(jobs, started)]
                    ready.wait()
                    if admitted and not all(event.wait(10) for event in started):
                        raise Incomplete("could not start the transition clients")
                    return futures

                admission = launch(batches[0])
                start = time.monotonic_ns()
                operation = self.probe.admit(path, body)
                accepted = time.monotonic_ns()
                completion = launch(batches[1], admitted=True)
                done = self.probe.wait_op(operation, 35 if self.action == "split" else 40, accepted_ns=accepted)
                end = time.monotonic_ns()
                self.record({"kind": "shard_change", "change": self.action, "start_ns": start,
                             "accepted_ns": accepted, "end_ns": end, "operation": operation, "done": done})
                attempts = [row for f in admission + completion for row in f.result()]

        for side in range(2):
            side_keys = {enc(key) for key in replay if key.startswith(self.anchors[side])}
            overlap = {r["id"].partition("-route-")[0] for r in attempts
                       if r["start_ns"] < end and r["end_ns"] > start
                       and r["key"] in side_keys and r["status"] not in REDIRECTS}
            if not {"read", "retry", "cas-a", "cas-b"} <= overlap:
                raise Incomplete(f"{self.action}: missed concurrent requests on side {side}")
        return fixtures, replay

    def verify(self, fixtures, replay, *, target=None, confirm_target=None):
        self.target = target
        self.confirm_target = confirm_target
        ttl_key, put = self.verify_expiry(*fixtures)
        with ThreadPoolExecutor(max_workers=1) as pool:
            late = pool.submit(self.late_read, ttl_key, put)
            self.confirm(replay)
            late.result()
        result = {enc(key): history_verdict(self.rows[key]) for key in replay}
        # Check every history for contradictions before reporting missing evidence.
        for anchor in self.anchors:
            rows = [r for key in replay if key.startswith(anchor) for r in self.rows[key]]
            retry = any(r["id"].startswith("confirm-retry-") and r["status"] == "OK" for r in rows)
            cas = any(r["id"].startswith("confirm-cas-") and r["status"] in ("OK", "VERSION_MISMATCH")
                      for r in rows)
            if not retry or not cas:
                raise Incomplete(f"{self.action}: missing definite session replay or CAS after transition")
        return {"ttl_ms": put["ttl_ms"], "tombstone_versions": self.revivals, "histories": result}

    def confirm(self, replay):
        for key, writes in replay.items():
            # Read before retries as well: a retry must not repair a lost acknowledgment.
            self.stable("before-retry", key)
            attempts = {r["id"].partition("-route-")[0]: r["status"] for r in self.rows[key]}
            for name, fields in writes.items():
                if attempts[name] in ("INTERNAL", "SESSION_EXPIRED"):
                    continue
                require(attempts[name] in {"OK", "VERSION_MISMATCH", "OVERLOADED"} | REDIRECTS | INDEFINITE,
                        f"{self.action}: unexpected session outcome {attempts[name]}")
                reply = self.stable("confirm-" + name, key, **fields)
                require(reply["status"] in ("OK", "VERSION_MISMATCH", "SESSION_EXPIRED", "INTERNAL"),
                        f"{self.action}: session retry returned {reply['status']}")
            self.stable("final", key)
