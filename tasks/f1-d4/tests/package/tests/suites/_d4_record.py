# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small recorded histories and direct (never redirected) isolation probes."""

import concurrent.futures
import hashlib
import itertools
import threading
import time
import json

from cbtools import kvp
from _d4_helpers import Client, fresh_cid, hold_until, response_ok, write_json


def value_marker(data):
    """Same unsigned 64-bit full-value fingerprint as idload cluster-load."""
    return int.from_bytes(hashlib.sha256(data).digest()[:8], "big")


class History:
    def __init__(self, ctx, name):
        self.ctx, self.name = ctx, name
        self.base = time.monotonic_ns()
        self.events = []
        self.lock = threading.Lock()
        self.ids = itertools.count(1)

    def begin(self, op, key, fields, at=None, *, preload_marker=None):
        value = {}
        if op == "PUT":
            value["v"] = value_marker(fields["Value"]) if preload_marker is None else preload_marker
        if "ExpectedVersion" in fields:
            value["expected"] = fields["ExpectedVersion"]
        if "ClientId" in fields:
            value.update(client_id=str(fields["ClientId"]), seq=fields["Seq"])
        with self.lock:
            process = next(self.ids)
            self.events.append({"time": (at or time.monotonic_ns()) - self.base, "process": process,
                                "type": "invoke", "f": {"GET": "get", "PUT": "put", "DELETE": "del"}[op],
                                "key": key.decode("ascii"), "value": value})
        return process

    def end(self, process, op, key, response, at=None, **extra):
        value = dict(extra)
        if response is None:
            typ, error = "info", "no response"
        elif response.status in ("OK", "NOT_FOUND", "VERSION_MISMATCH"):
            typ, error = "ok", None
            value["status"] = response.status
            if response.status == "OK":
                value["version"] = response["Version"]
                if op == "GET":
                    value["v"] = value_marker(response["Value"])
        elif self.ctx.schema.statuses.get(response.status, {}).get("definite"):
            typ, error = "fail", response.status
        else:
            typ, error = "info", response.status
        with self.lock:
            self.events.append({"time": (at or time.monotonic_ns()) - self.base, "process": process,
                                "type": typ, "f": {"GET": "get", "PUT": "put", "DELETE": "del"}[op],
                                "key": key.decode("ascii"), "value": value, "error": error})

    def call(self, client, op, fields, **kwargs):
        fields = dict(fields)
        if op in ("PUT", "DELETE"):
            if "session" not in kwargs:
                client.seq += 1
                kwargs["session"] = (client.cid, client.seq)
            fields["ClientId"], fields["Seq"] = kwargs["session"]
        key = fields["Key"]
        process = self.begin(op, key, fields)
        response = client.call(op, fields, **kwargs)
        self.end(process, op, key, response, **client.last)
        return response

    def save(self):
        # Invocation and completion can be appended by different threads. The
        # monotonic timestamp, with insertion order as a tie breaker, is enough.
        ordered = sorted(enumerate(self.events), key=lambda x: (x[1]["time"], x[0]))
        with (self.ctx.out / (self.name + ".jsonl")).open("w") as f:
            for index, (_, event) in enumerate(ordered):
                f.write(json.dumps({"index": index, **event}) + "\n")

    def check(self):
        self.save()
        self.ctx.check(not any(e.get("error") == "SESSION_EXPIRED" for e in self.events),
                       "SESSION_EXPIRED for a serial session write")
        self.ctx.check_history(self.name, timeout_s=120)


class CutProbes:
    """No inference from a cluster-history completion's final node.

    Fresh requests are sent only after the cut's 100 ms guard. Responses count
    against REP-003 only while that same cut is still in effect. Indefinite
    writes are left open to the linearizability checker, including after heal.
    """
    def __init__(self, ctx, members):
        self.ctx = ctx
        self.history = History(ctx, "direct-probes")
        self.keys = {}
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=12)
        self.jobs = []
        self.rows = []
        self.serial = 0
        with Client(ctx) as c:
            for node in members:
                key = ctx.key("cut-delete/" + node)
                self.keys[node] = key
                response_ok(ctx, self.history.call(c, "PUT", {"Key": key, "Value": (123).to_bytes(8, "big")}),
                            "prepare isolated DELETE")

    def start(self, node, event):
        stop = threading.Event()
        cut_ns = event["t_mono_ns"]
        self.serial += 1
        number = self.serial
        # Allocate identities on the controller thread, reproducibly. Every request has a connection and a session
        # of its own, so that waiting for one answer does not hold the next request back.
        for seq, op in enumerate(("PUT", "DELETE", "PUT", "DELETE"), 1):
            job = self.pool.submit(self._probe, node, cut_ns, stop, number, seq, op, fresh_cid(self.ctx))
            self.jobs.append((stop, job))
        return stop

    def _probe(self, node, cut_ns, stop, number, seq, op, cid):
        hold_until(cut_ns / 1e9 + 0.101 + 0.6 * (seq - 1))
        if stop.is_set():
            return
        key = self.keys[node] if op == "DELETE" else self.ctx.key(f"cut-put/{number}/{seq}")
        fields = {"Key": key, "ClientId": cid, "Seq": 1}
        if op == "PUT":
            fields["Value"] = (number * 10 + seq).to_bytes(8, "big")
        try:
            conn = kvp.connect(self.ctx.schema, self.ctx.node_addr(node), timeout=2)
        except OSError:
            return  # no request was sent; no REP-003 assertion is possible
        with conn:
            sent = time.monotonic_ns()
            if stop.is_set():
                return
            process = self.history.begin(op, key, fields, at=sent)
            response = None
            try:
                response = conn.call(op, fields, ("SESSION",), timeout=5)
            except OSError:
                pass  # indefinite, not a definite rejection
            ended = time.monotonic_ns()
            isolated = not stop.is_set()
            self.history.end(process, op, key, response, at=ended, node=self.ctx.node_addr(node), attempts=1)
            self.rows.append({"node": node, "op": op, "cut_ns": cut_ns, "sent_ns": sent,
                              "end_ns": ended, "still_cut": isolated,
                              "status": None if response is None else response.status})
            self.ctx.check(not isolated or response is None or response.status != "OK",
                           "isolated member acknowledged a fresh session write received >100 ms after cut")

    def stop_cuts(self):
        # Set before beginning a heal, conservatively exclude the whole heal RPC.
        for stop, _ in self.jobs:
            stop.set()

    def majority_witness(self, isolated, majority, attempt_timeout=1):
        """Force a real cross-partition read dependency, even if the public
        load clients keep retrying TIMEOUT on the old leader. No active-fault
        availability claim is made here: only a definite PUT OK enables the
        subsequent stale-read assertion.
        """
        self.serial += 1
        key = self.ctx.key(f"cut-witness/{self.serial}")
        value = (1000 + self.serial).to_bytes(8, "big")
        with Client(self.ctx, names=majority, first=majority[0], timeout=attempt_timeout) as client:
            written = self.history.call(client, "PUT", {"Key": key, "Value": value}, deadline=3)
        if written is None or written.status != "OK":
            return
        try:
            conn = kvp.connect(self.ctx.schema, self.ctx.node_addr(isolated), timeout=2)
        except OSError:
            return
        with conn:
            process = self.history.begin("GET", key, {})
            r = None
            try:
                r = conn.get(key)
            except OSError:
                pass
            self.history.end(process, "GET", key, r, node=self.ctx.node_addr(isolated), attempts=1)
            self.ctx.check(r is None or r.status != "NOT_FOUND", "cut member served a stale NOT_FOUND after majority PUT OK")
            if r is not None and r.status == "OK":
                self.ctx.check(r["Value"] == value and r["Version"] == written["Version"],
                               "cut member served a stale value/version after majority PUT OK")

    def join(self):
        try:
            for _, future in self.jobs:
                future.result()
        finally:
            self.pool.shutdown(wait=True)
            write_json(self.ctx, "direct-probes.json", self.rows)
            self.history.save()

    def verify(self):
        # Final reads share the history with the seed writes and all uncertain
        # probes. A timed-out DELETE is allowed to have committed.
        keys = {e["key"] for e in self.history.events if e["type"] == "invoke"}
        with Client(self.ctx) as c:
            for key in sorted(keys):
                r = self.history.call(c, "GET", {"Key": key.encode("ascii")})
                self.ctx.check(r is not None and r.status in ("OK", "NOT_FOUND"), "no final direct-probe read")
        self.history.check()
