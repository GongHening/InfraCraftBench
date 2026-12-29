# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Targeted exactly-once fixtures; error Message text is deliberately ignored."""

import random
import time

from cbtools import kvp
from cbtools.grader.context import Inconclusive
from _d4_helpers import Client, fresh_cid, response_ok, write_json


def result_signature(response):
    if response is None:
        return None
    return response.status, dict(response.fields) if response.status == "OK" else {}


class SessionFixture:
    """Mix success, a conditional failure, an absent DELETE, and a real DELETE.

    Change the data with other sessions before replaying. A server that merely
    reruns the operation (even if it caches successful PUTs) cannot pass.
    """
    def __init__(self, ctx, label):
        self.ctx, self.label = ctx, label
        self.cid = fresh_cid(ctx)
        self.saved = []
        self.final = {}
        self.latest_started = None
        rng = random.Random(ctx.seed)
        with Client(ctx) as c:
            a, b, d = [ctx.key(f"{label}/{suffix}") for suffix in ("put", "absent", "delete")]
            v1, v2 = rng.randbytes(32), rng.randbytes(32)
            self._save(c, "PUT", {"Key": a, "Value": v1}, (), "OK")
            self._save(c, "PUT", {"Key": a, "Value": v2, "ExpectedVersion": 0}, ("CONDITIONAL",), "VERSION_MISMATCH")
            self._save(c, "DELETE", {"Key": b}, (), "NOT_FOUND")
            response_ok(ctx, c.put(d, v1), "prepare DELETE fixture")
            self._save(c, "DELETE", {"Key": d}, (), "OK")
            # Make the old failed condition true, the absent key present and
            # the deleted key present. Replays must still return old results.
            response_ok(ctx, c.delete(a), "prepare stale conditional replay")
            self.final[a] = None
            for key in (b, d):
                r = response_ok(ctx, c.put(key, v2), "prepare replay survivor")
                self.final[key] = (v2, r["Version"])
        self.next_seq = len(self.saved) + 1
        write_json(ctx, label + ".session.json", [{"op": op, "seq": seq, "result": sig}
                                                  for op, fields, flags, seq, sig in self.saved])

    def _save(self, client, op, fields, flags, expected):
        seq = len(self.saved) + 1
        self.latest_started = time.monotonic()
        r = client.call(op, fields, flags, session=(self.cid, seq))
        self.ctx.check(r is not None and r.status == expected, f"session fixture {op}: expected {expected}")
        self.saved.append((op, fields, flags, seq, result_signature(r)))

    def in_retention_window(self):
        if time.monotonic() - self.latest_started >= 600:
            raise Inconclusive("session-fixture observation outlasted its guaranteed retention window")

    def keepalive(self):
        """A new higher Seq extends the guaranteed window without displacing
        the four cached fixture results from the highest 1024 executed Seqs.
        """
        self.in_retention_window()
        key = self.ctx.key(self.label + "/keepalive")
        value = self.next_seq.to_bytes(8, "big")
        with Client(self.ctx) as client:
            started = time.monotonic()
            r = response_ok(self.ctx, client.put(key, value, session=(self.cid, self.next_seq)), "session keepalive")
        self.in_retention_window()
        self.latest_started = started
        self.next_seq += 1
        self.final[key] = (value, r["Version"])
        self.ctx.note(self.label + "_keepalive_seq", self.next_seq - 1)

    def replay(self, nodes=None):
        for node in nodes or self.ctx.node_names():
            with Client(self.ctx, first=node) as c:
                for op, fields, flags, seq, signature in self.saved:
                    self.in_retention_window()
                    r = c.call(op, fields, flags, session=(self.cid, seq))
                    self.in_retention_window()
                    self.ctx.check(result_signature(r) == signature, "retained session result changed on replay")
        with Client(self.ctx) as c:
            for key, expected in self.final.items():
                r = c.get(key)
                if expected is None:
                    self.ctx.check(r is not None and r.status == "NOT_FOUND", "replay resurrected deleted key")
                else:
                    response_ok(self.ctx, r, "session replay lost survivor")
                    self.ctx.check((r["Value"], r["Version"]) == expected, "session replay executed again")


def retention(ctx):
    from _d4_helpers import initial
    leader, _ = initial(ctx)
    # The floor is 1024 results, not an exact-size cache. Earlier results may
    # be retained indefinitely. No test requires SESSION_EXPIRED to occur.
    count, floor = 1100, 1024
    cid, key = fresh_cid(ctx), ctx.key("retention")
    results = {}
    started = time.monotonic()
    with Client(ctx, first=leader) as c:
        for seq in range(1, count + 1):
            if seq == count:
                latest = time.monotonic()
            r = response_ok(ctx, c.put(key, seq.to_bytes(8, "big"), session=(cid, seq)), "retention PUT")
            results[seq] = result_signature(r)
        for seq in random.Random(ctx.seed).sample(range(count - floor + 1, count + 1), floor):
            r = c.put(key, seq.to_bytes(8, "big"), session=(cid, seq))
            if time.monotonic() - latest >= 600:
                raise Inconclusive("verifier replay phase exceeded the guaranteed 600000 ms retention window")
            ctx.check(result_signature(r) == results[seq], "one of the highest 1024 results was not retained")
        expired = retained = 0
        for seq in range(1, count - floor + 1):
            if time.monotonic() - latest >= 600:
                raise Inconclusive("verifier replay phase exceeded the guaranteed 600000 ms retention window")
            r = c.put(key, seq.to_bytes(8, "big"), session=(cid, seq))
            ctx.check(r is not None, "old session replay had no answer")
            if r.status == "SESSION_EXPIRED":
                expired += 1
            else:
                retained += 1
                ctx.check(result_signature(r) == results[seq], "old replay was neither retained result nor SESSION_EXPIRED")
        r = response_ok(ctx, c.get(key), "retention final GET")
        ctx.check(r["Value"] == count.to_bytes(8, "big") and r["Version"] == results[count][1]["Version"],
                  "a replay changed the final value/version")
    ctx.note("retention", {"retained_optional": retained, "expired": expired,
                           "required_results": floor, "elapsed_s": time.monotonic() - started})


def validation(ctx):
    from _d4_helpers import initial
    leader, _ = initial(ctx)
    key = ctx.key("invalid-session")
    with kvp.connect(ctx.schema, ctx.node_addr(leader)) as c:
        for op in ("PUT", "DELETE"):
            for cid, seq in ((0, 1), (1, 0), (0, 0)):
                fields = {"Key": key, "ClientId": cid, "Seq": seq}
                if op == "PUT":
                    fields["Value"] = b"invalid"
                r = c.call(op, fields, ("SESSION",))
                ctx.check(r.status == "BAD_REQUEST", "zero ClientId/Seq was accepted")
                ctx.check(c.ping().status == "OK", "invalid session closed connection")
        ctx.check(c.get(key).status == "NOT_FOUND", "malformed session changed data")
    caps = [name for name in ctx.schema.capability_bit if name != "SESSION"]
    with kvp.connect(ctx.schema, ctx.node_addr(leader), caps=caps) as c:
        for op in ("PUT", "DELETE"):
            fields = {"Key": key, "ClientId": fresh_cid(ctx), "Seq": 1}
            if op == "PUT":
                fields["Value"] = b"unnegotiated"
            ctx.check(c.call(op, fields, ("SESSION",)).status == "UNSUPPORTED", "SESSION did not require negotiation")
            ctx.check(c.ping().status == "OK", "unsupported SESSION closed connection")
    SessionFixture(ctx, "error-replays").replay()
