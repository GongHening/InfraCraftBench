# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Shared verifier code. Only public interfaces and grader APIs are used.

All time intervals in evidence use the grader's CLOCK_MONOTONIC.  A logical
retry is one history operation; an indefinite completion never becomes a
negative assertion in a ledger.
"""

import concurrent.futures
import contextlib
import json
import math
import os
import random
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request

from cbtools import kvp
# Raising Inconclusive is the permitted exception for undecidable tests.
from native_grader.context import Inconclusive


def seconds(ctx, key, default_ms):
    """Only documented calibration keys whose meanings are unambiguous."""
    return float(ctx.cal.get(key, default_ms)) / 1000


def evidence(ctx):
    ctx.note("contract_constants", ctx.cc)
    ctx.note("seed", ctx.seed)


def fresh_cid(ctx):
    serial = getattr(ctx, "_verifier_client_serial", 0) + 1
    ctx._verifier_client_serial = serial
    return random.Random((ctx.seed << 32) + serial).getrandbits(64) or 1


def write_json(ctx, name, value):
    (ctx.out / name).write_text(json.dumps(value, indent=2, default=str) + "\n")


def hold_until(deadline):
    """Hold a fault/window to a chosen instant; this is NOT a readiness wait."""
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            return
        time.sleep(min(left, 0.05))


def poll(ctx, predicate, deadline, message):
    """Do not let wait_until's final call silently extend a normative bound."""
    found = None

    def attempt():
        nonlocal found
        if time.monotonic() > deadline:
            return False
        value = predicate()
        if value and time.monotonic() <= deadline:
            found = value
        return bool(found)

    ctx.wait_until(attempt, timeout=max(0, deadline - time.monotonic()), interval=0.025)
    ctx.check(found is not None, message)
    return found


def views(ctx, names, timeout=0.3):
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(names)) as pool:
        pending = {n: pool.submit(ctx.cluster_status, n, timeout) for n in names}
        return {n: f.result() for n, f in pending.items()}


def validate_status(ctx, value, node=None):
    ctx.check(isinstance(value, dict), "cluster status is not an object")
    for k in ("node", "role", "leader", "members", "applied_index"):
        ctx.check(k in value, f"cluster status lacks {k}")
    names = set(ctx.node_names())
    ctx.check(value["node"] in names, "cluster status names an unknown node")
    if node is not None:
        ctx.check(value["node"] == node, "GET cluster was redirected or reports another node")
    ctx.check(value["role"] in ("leader", "follower", "spare"), "invalid role")
    members = value["members"]
    ctx.check(isinstance(members, list) and all(n in names for n in members), "invalid members")
    ctx.check(len(set(members)) == len(members), "duplicate member names")
    ctx.check(value["leader"] is None or value["leader"] in members, "leader is not a member")
    ctx.check(type(value["applied_index"]) is int and value["applied_index"] >= 0,
              "applied_index is not a nonnegative integer")
    ctx.check((value["node"] in members) == (value["role"] != "spare"), "role/membership disagree")
    ctx.check((value["role"] == "leader") == (value["leader"] == value["node"]),
              "role and own reported leader disagree")
    return value


def initial(ctx, expected_members=None):
    """Initial discovery under REQ-F1-REP-004 (second sentence): within 10000 ms after the readiness
    gate the running members report one and the same leader.

    After readiness, the service has 10 s to establish one leader. Failure to do so fails the
    check. The availability sample independently records whether the data plane responded.
    """
    evidence(ctx)
    start = time.monotonic()
    leader = ctx.leader(timeout=10)
    ctx.note("initial_leader_discovery_ms", (time.monotonic() - start) * 1000)
    if leader is None:
        # Diagnostics: the data-plane availability sample may itself fail first, with its own message.
        availability(ctx, expected_members or ctx.node_names()[:3], "initial", start + 10)
        ctx.fail("REQ-F1-REP-004: the running members did not report one and the same leader within "
                 "10000 ms after the readiness gate (data plane answered, but no single leader)")
    status = validate_status(ctx, ctx.cluster_status(leader), leader)
    return leader, list(status["members"])


class Client:
    """Session-aware client with explicit per-logical-operation evidence.

    Unlike the convenience client, it moves off TIMEOUT/UNAVAILABLE too.  It
    never retries INTERNAL or SESSION_EXPIRED and never swallows decode errors.
    It counts redirects separately from transport retries.
    """
    def __init__(self, ctx, names=None, first=None, client_id=None, timeout=1):
        self.ctx = ctx
        self.addrs = [ctx.node_addr(n) for n in (names or ctx.node_names())]
        self.target = self.addrs.index(ctx.node_addr(first)) if first else 0
        self.cid = client_id or fresh_cid(ctx)
        self.seq = 0
        self.timeout = timeout
        self.conn = None
        self.last = {}

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def move(self, hint=b""):
        self.close()
        if hint:
            try:
                address = hint.decode("ascii")
            except UnicodeDecodeError:
                self.ctx.fail("LeaderHint is not an ASCII inventory address")
            self.ctx.check(address in self.ctx.endpoints["services"]["kv"], "LeaderHint is not an endpoint")
            # Redirects may legitimately point outside the initial target set.
            if address not in self.addrs:
                self.addrs.append(address)
            self.target = self.addrs.index(address)
        else:
            self.target = (self.target + 1) % len(self.addrs)

    def prepare(self):
        if self.conn is None:
            self.conn = kvp.connect(self.ctx.schema, self.addrs[self.target], timeout=self.timeout)

    def call(self, op, fields=None, flags=(), session=None, deadline=15, retry_overloaded=True,
             deadline_from_send=False):
        fields, flags = dict(fields or {}), tuple(flags)
        if op in ("PUT", "DELETE"):
            if session is None:
                self.seq += 1
                session = self.cid, self.seq
            fields["ClientId"], fields["Seq"] = session
            flags += ("SESSION",)
        start = time.monotonic_ns()
        end = time.monotonic() + deadline
        attempts = redirects = 0
        response = None
        first_send = None
        while time.monotonic() < end:
            attempts += 1
            try:
                if self.conn is None:
                    self.conn = kvp.connect(self.ctx.schema, self.addrs[self.target],
                                            timeout=min(self.timeout, max(0.001, end - time.monotonic())))
                if first_send is None:
                    first_send = time.monotonic_ns()
                    if deadline_from_send:
                        end = first_send / 1e9 + deadline
                remaining = end - time.monotonic()
                if remaining <= 0:
                    break
                response = self.conn.call(op, fields, flags, timeout=min(self.timeout, remaining))
            except OSError:
                self.move()
                hold_until(min(end, time.monotonic() + 0.01))
                continue
            if response.status == "NOT_LEADER":
                redirects += 1
                self.move(response.fields["LeaderHint"])
            elif response.status in ("TIMEOUT", "UNAVAILABLE"):
                self.move()
            elif response.status == "OVERLOADED" and retry_overloaded:
                hold_until(min(end, time.monotonic() + 0.01))
            else:
                break
            response = None
        self.last = {"start_ns": start, "send_ns": first_send, "end_ns": time.monotonic_ns(),
                     "attempts": attempts, "redirects": redirects,
                     "node": self.addrs[self.target], "session": session}
        return response

    def put(self, key, value, **kw):
        return self.call("PUT", {"Key": key, "Value": value}, **kw)

    def get(self, key, **kw):
        return self.call("GET", {"Key": key}, **kw)

    def delete(self, key, **kw):
        return self.call("DELETE", {"Key": key}, **kw)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def response_ok(ctx, response, message):
    ctx.check(response is not None and response.status == "OK",
              f"{message}: {None if response is None else response.status}")
    return response


class Ledger:
    """Only immutable, uniquely named PUTs and definite DELETEs are asserted."""
    def __init__(self, ctx, name="ledger"):
        self.ctx, self.name = ctx, name
        self.entries = []
        self.rng = random.Random(ctx.seed ^ 0x1ED6E2)

    def add(self, client, count=4):
        for _ in range(count):
            key = self.ctx.key(f"{self.name}/{len(self.entries)}")
            value = self.rng.randbytes(128)
            response = response_ok(self.ctx, client.put(key, value), "ledger PUT")
            self.entries.append({"key": key.hex(), "value": value.hex(), "version": response["Version"],
                                 "ack_ns": client.last["end_ns"], "deleted": False})
        write_json(self.ctx, self.name + ".json", self.entries)

    def delete_some(self, client, start=0):
        for row in self.entries[start::2]:
            if row["deleted"]:
                continue
            response_ok(self.ctx, client.delete(bytes.fromhex(row["key"])), "ledger DELETE")
            row["deleted"] = True
        write_json(self.ctx, self.name + ".json", self.entries)

    def verify(self, names=None):
        with Client(self.ctx, names=names, client_id=self.rng.getrandbits(64) | 1) as client:
            for row in self.entries:
                r = client.get(bytes.fromhex(row["key"]))
                if row["deleted"]:
                    self.ctx.check(r is not None and r.status == "NOT_FOUND", "acknowledged DELETE lost")
                else:
                    response_ok(self.ctx, r, "acknowledged PUT lost")
                    self.ctx.check(r["Value"].hex() == row["value"] and r["Version"] == row["version"],
                                   "acknowledged value/version changed without a later write")
        self.ctx.note(self.name + "_verified", len(self.entries))


def _check_readbacks(ctx, label, rows):
    """Judge the sequential per-key histories separately from REP-004 availability."""
    live = {}
    for row in rows:
        key, op, status = row["key"], row["op"], row["status"]
        if op == "PUT" and status == "OK":
            live[key] = row["version"], row["value"]
        elif op == "DELETE" and status == "OK":
            live.pop(key, None)
        elif op == "GET":
            expected = live.get(key)
            why = f"REQ-F1-REP-001: {label}, GET via {row['first_node']}"
            if expected is None:
                ctx.check(status == "NOT_FOUND", f"{why} exposed an absent or deleted key ({status})")
            else:
                ctx.check(status == "OK" and (row["version"], row["value"]) == expected,
                          f"{why} disagreed with the acknowledged PUT value or version ({status})")


def availability(ctx, names, label, not_before, puts_only=False, ledger=None, check_reads=False):
    """Sample each majority member after the contractual grace, on prepared TCP.

    1 s is the entire request/redirect/retry budget, not 1 s per attempt. There
    is no added timing slack. Sleeps here position the samples; they do not
    wait for readiness or erase failures.
    """
    hold_until(not_before)
    rows = []
    for node in names:
        with Client(ctx, first=node) as c:
            key = ctx.key(f"availability/{label}/{node}")
            value = random.Random(key).randbytes(24)
            operations = [("PUT", {"Key": key, "Value": value})]
            if not puts_only:
                operations += [("GET", {"Key": key}), ("DELETE", {"Key": key}), ("GET", {"Key": key}),
                               ("SCAN", {"Start": key, "End": key + b"\x00", "Limit": 1, "Cursor": b""})]
            for op, fields in operations:
                # Each request starts at the member being sampled, even after an earlier redirect.
                if c.addrs[c.target] != ctx.node_addr(node):
                    c.move(ctx.node_addr(node).encode())
                c.prepare()
                r = c.call(op, fields, deadline=1, retry_overloaded=puts_only, deadline_from_send=True)
                row = {"first_node": node, "op": op, "key": key.hex(), **c.last,
                       "status": None if r is None else r.status}
                if r is not None and r.ok and op != "SCAN":
                    row["version"] = r["Version"]
                    if op != "DELETE":
                        row["value"] = (value if op == "PUT" else r["Value"]).hex()
                rows.append(row)
                write_json(ctx, label + ".availability.json", rows)
                ctx.check(r is not None, f"{label}: {op} has no definite answer within 1000 ms")
                elapsed = (row["end_ns"] - row["send_ns"]) / 1e9
                ctx.check(elapsed <= 1, f"{label}: {op} took {elapsed:.6f} s")
                ctx.check(row["redirects"] <= 3, f"{label}: more than 3 NOT_LEADER redirects")
                if puts_only:
                    ctx.check(r.status == "OK", f"{label}: PUT answered {r.status}")
                else:
                    # REP-004 promises a definite result, not successful writes.
                    ctx.check(ctx.schema.statuses.get(r.status, {}).get("definite") is True,
                              f"{label}: indefinite status {r.status}")
                if puts_only and ledger is not None:
                    ledger.entries.append({"key": key.hex(), "value": value.hex(), "version": r["Version"],
                                           "ack_ns": row["end_ns"], "deleted": False})
    ctx.note(label + "_max_ms", max((r["end_ns"] - r["send_ns"]) / 1e6 for r in rows))
    if check_reads:
        _check_readbacks(ctx, label, rows)
        ctx.note(label + "_verified_gets", sum(row["op"] == "GET" for row in rows))


def pair_events(events):
    """Pair sequential per-process histories. 'info' is not a definite failure."""
    pending, pairs = {}, []
    for event in events:
        if event.get("process", -1) < 0 or not event.get("f"):
            continue
        process = event["process"]
        if event["type"] == "invoke":
            if process in pending:
                raise ValueError("overlapping invocations for one history process")
            pending[process] = event
        elif event["type"] in ("ok", "fail", "info"):
            if process not in pending:
                raise ValueError("completion without invocation")
            invocation = pending.pop(process)
            if event["time"] < invocation["time"]:
                raise ValueError("negative history duration")
            pairs.append((invocation, event))
    pairs.extend((v, None) for v in pending.values())
    return pairs


def window_stats(events, base_ns, start_ns, end_ns):
    selected = [(a, b) for a, b in pair_events(events) if start_ns <= base_ns + a["time"] < end_ns]
    writes = [(a, b) for a, b in selected if a["f"] in ("put", "del")]
    acks = [(a, b) for a, b in writes if b and b["type"] == "ok" and b.get("value", {}).get("status") == "OK"]
    timely = [(a, b) for a, b in selected if b and b["type"] == "ok"
              and b.get("value", {}).get("status") in ("OK", "NOT_FOUND")
              and b["time"] - a["time"] <= 1_000_000_000]
    return {"operations": len(selected), "writes": len(writes), "acks": len(acks), "timely": len(timely)}


def check_session_errors(ctx, summary):
    # The generator uses fresh client IDs and finishes each sequence
    # before issuing the next. No request can have fallen out of retention.
    ctx.check(summary["counts"].get("unexpected:SESSION_EXPIRED", 0) == 0,
              "SESSION_EXPIRED for a serial session write")


def finish_history(ctx, proc, name, healthy_windows=(), minimum_acks=1, timeout=180):
    summary = ctx.wait_history(proc, name, timeout=timeout)
    events = ctx.history_events(name)
    pairs = pair_events(events)
    acks = sum(b is not None and a["f"] in ("put", "del") and b["type"] == "ok"
               and b.get("value", {}).get("status") == "OK" for a, b in pairs)
    ctx.note(name + "_counts", summary["counts"])
    check_session_errors(ctx, summary)
    ctx.check(acks >= minimum_acks, f"{name}: insufficient acknowledged writes ({acks})")
    for i, (start, end) in enumerate(healthy_windows):
        stats = window_stats(events, summary["base_monotonic_ns"], start, end)
        ctx.note(f"{name}_healthy_{i}", stats)
        ctx.check(stats["writes"] > 0 and stats["acks"] >= 0.8 * stats["writes"],
                  "fewer than 80% of writes acknowledged in the fault-free window")
    ctx.check_history(name, timeout_s=120)
    return events, summary


@contextlib.contextmanager
def history_process(ctx, name, duration, **kw):
    proc = ctx.cluster_history(name, duration_s=duration, **kw)
    try:
        yield proc
    finally:
        if proc.stdin is not None and not proc.stdin.closed:
            proc.stdin.close()
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


class LeaderObserver:
    """Sample OBS-004 around a controlled change, preserving all observations.

    An obligation is checked only while the candidate remains the observed
    leader. Superseded candidates are recorded but not used to infer that a
    transient report was absent between polls.
    """
    def __init__(self, ctx, members, old=None):
        self.ctx, self.members, self.old = ctx, list(members), old
        self.stop = threading.Event()
        self.rows = []
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        self.future = self.pool.submit(self._run)

    def _run(self):
        while not self.stop.is_set():
            started = time.monotonic_ns()
            snapshot = views(self.ctx, self.members, timeout=0.2)
            self.rows.append((time.monotonic_ns(), snapshot, started))
            self.stop.wait(0.025)

    def finish(self, name):
        self.stop.set()
        self.future.result()
        self.pool.shutdown()
        write_json(self.ctx, name + ".leaders.json", self.rows)
        violations, transitions = convergence_violations(self.rows, self.members, self.old,
                                                        seconds(self.ctx, "obs_leader_ms", 2000))
        self.ctx.note(name + "_leader_transitions", transitions)
        self.ctx.check(not violations, f"leader reports did not converge: {violations}")


def convergence_violations(rows, members, old, bound):
    pending = {}
    violations, transitions = [], []
    for row in rows:
        at, snapshot = row[:2]
        requested = row[2] if len(row) > 2 else at
        leaders = {v.get("leader") for v in snapshot.values() if v and v.get("leader")}
        for candidate in sorted(leaders - {old}):
            if candidate not in pending:
                pending[candidate] = {"first": at, "seen": set(), "done": False}
                transitions.append({"leader": candidate, "first_ns": at})
        for candidate, state in pending.items():
            if state["done"]:
                continue
            # A later report by a node that already reported this leader can
            # mean that the leader was superseded between polls. Do not assert
            # that all nodes must keep reporting an obsolete leader.
            if any(n in state["seen"] and v and v.get("leader") != candidate for n, v in snapshot.items()):
                state["done"] = True
                continue
            state["seen"].update(n for n, v in snapshot.items() if v and v.get("leader") == candidate)
            missing = set(members) - state["seen"]
            if not missing:
                state["done"] = True
            elif requested > state["first"] + int(bound * 1e9):
                # Require a contradictory response to a poll STARTED after
                # the bound. A slow response to a pre-bound poll is no proof
                # of lateness; neither is merely missing an intermediate poll.
                wrong = [n for n in missing if snapshot.get(n) and snapshot[n].get("leader") != candidate]
                if wrong:
                    violations.append({"leader": candidate, "missing": sorted(wrong)})
                    state["done"] = True
    return violations, transitions


def admin_change(ctx, method, path, body=None, node=None, timeout=10):
    """Use raw 307 responses so Location/method/body semantics remain observable."""
    current = node or ctx.node_names()[0]
    start = time.monotonic()
    for _ in range(4):
        remaining = timeout - (time.monotonic() - start)
        if remaining <= 0:
            return 0, None, time.monotonic()
        status, result, headers = ctx.admin(method, path, body, node=current, follow=0, timeout=remaining)
        if status != 307:
            if status == 503:
                retry = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
                ctx.check(retry is not None and str(retry).isdigit() and int(retry) >= 1,
                          "503 lacks a positive integer Retry-After")
            if status == 200:
                validate_status(ctx, result)
            return status, result, time.monotonic()
        location = next((v for k, v in headers.items() if k.lower() == "location"), None)
        candidates = {"http://" + ctx.node_addr(n, "admin") + ctx.params["admin"]["prefix"] + path: n
                      for n in ctx.node_names()}
        ctx.check(location in candidates, "307 Location is not the same path on an inventory admin endpoint")
        redirects = getattr(ctx, "_verifier_admin_redirects", [])
        redirects.append({"from": current, "to": candidates[location], "method": method, "path": path,
                          "at_ns": time.monotonic_ns()})
        ctx._verifier_admin_redirects = redirects
        ctx.note("admin_redirects", redirects)
        current = candidates[location]
    raise Inconclusive("admin redirect chain did not terminate; no general admin redirect-count bound")


def remove_member(ctx, target, members, node=None, under_faults=False):
    """Remove a member and wait for the others to stop listing it.

    With a connected majority and no concurrent change, REQ-F1-MEM-004 requires 200 within 10000
    ms. Under the FLT-026 partition, no answer, 503 and 504 are inconclusive. The 30 s observation
    budget belongs to the verifier.
    """
    status, body, ack = admin_change(ctx, "DELETE", "/members/" + target, node=node,
                                     timeout=30 if under_faults else 10)
    if under_faults and status in (0, 503, 504):
        raise Inconclusive("removal did not commit within observation budget under faults; no removal "
                           f"response-time bound there (answered {status})")
    ctx.check(status == 200, f"removal answered {status}; REQ-F1-MEM-004 requires 200 within 10000 ms "
                             "while a majority is connected and no other change is in progress")
    ctx.check(target not in body["members"], "successful removal body still lists removed member")
    remaining = [n for n in members if n != target]
    ctx.check(set(body["members"]) == set(remaining), "removal changed members other than its target")

    def converged():
        return all(v is not None and set(validate_status(ctx, v, n)["members"]) == set(remaining)
                   for n, v in views(ctx, remaining).items())

    poll(ctx, converged, ack + 5, "remaining members still list removed member after 5000 ms")
    return remaining, ack


def wait_catchup(ctx, target, request_at, names=None):
    deadline = request_at + seconds(ctx, "catchup_ms", 300000)
    samples = []

    def caught_up():
        status = views(ctx, names or ctx.node_names())
        candidates = [n for n, s in status.items() if s and s.get("role") == "leader" and s.get("leader") == n]
        if len(candidates) != 1:
            return False
        leader = candidates[0]
        a, b = status[leader], status.get(target)
        if not b or target not in a.get("members", []) or b.get("role") == "spare":
            return False
        # Read leader first, then target: a nonnegative gap uses no cross-node
        # atomic snapshot assumption. A target ahead of the earlier sample is OK.
        a = ctx.cluster_status(leader)
        b = ctx.cluster_status(target)
        if not a or not b:
            return False
        gap = a["applied_index"] - b["applied_index"]
        samples.append({"at_ns": time.monotonic_ns(), "leader": leader, "gap": gap})
        return gap <= ctx.cal.get("catchup_gap", 1000)

    try:
        poll(ctx, caught_up, deadline, "member did not catch up within 300000 ms of the request")
    finally:
        write_json(ctx, "catchup-" + target + ".json", samples)
    return time.monotonic()


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def http_node(ctx, node, service, path, timeout=2):
    url = "http://" + ctx.node_addr(node, service) + path
    try:
        with urllib.request.build_opener(NoRedirect).open(url, timeout=timeout) as r:
            return r.status, r.read(), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read(), dict(e.headers)
    except (urllib.error.URLError, OSError):
        return 0, b"", {}


def metric_subset(body, names):
    """Parse only the three D4 families; ignore unrelated metric extensions.

    Prometheus string escaping is JSON-compatible for the required peer values
    (inventory node names). Type declarations with no samples are meaningful.
    """
    types, samples = {}, {name: [] for name in names}
    sample = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s+\S+)?$')
    label = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*("(?:[^"\\]|\\.)*")\s*(?:,|$)')
    for line in body.decode("utf-8").splitlines():
        line = line.strip()
        if line.startswith("# TYPE "):
            parts = line.split()
            if len(parts) == 4 and parts[2] in names:
                types[parts[2]] = parts[3]
        elif line and not line.startswith("#"):
            match = sample.fullmatch(line)
            if not match or match[1] not in names:
                continue
            labels, pos = {}, 0
            raw = match[2] or ""
            while pos < len(raw):
                m = label.match(raw, pos)
                if not m:
                    raise ValueError("invalid D4 metric label syntax")
                if m[1] in labels:
                    raise ValueError("duplicate D4 metric label")
                labels[m[1]] = json.loads(m[2])
                pos = m.end()
            samples[match[1]].append((labels, float(match[3])))
    return types, samples


def metrics_d4(ctx, leader, members):
    prefix = ctx.params["observability"]["metric_prefix"]
    peer = ctx.params["observability"]["label_peer"]
    change, is_leader, lag = [prefix + x for x in ("cluster_leader_changes_total", "cluster_is_leader", "replication_lag_entries")]
    result = {}
    before = views(ctx, members)
    if any(not v or v.get("leader") != leader for v in before.values()):
        raise Inconclusive("cluster is changing during metric accuracy observation")
    expositions = {node: http_node(ctx, node, "metrics", "/metrics") for node in ctx.node_names()}
    after = views(ctx, members)
    if any(not v or v.get("leader") != leader for v in after.values()):
        raise Inconclusive("leader changed during metric accuracy observation")
    for node in ctx.node_names():
        code, raw, _ = expositions[node]
        ctx.check(code == 200, "metrics endpoint unavailable")
        try:
            types, samples = metric_subset(raw, (change, is_leader, lag))
        except (UnicodeDecodeError, ValueError) as error:
            ctx.fail("malformed D4 metric exposition: " + str(error))
        for name, typ in ((change, "counter"), (is_leader, "gauge"), (lag, "gauge")):
            if name == lag and node != leader and name not in types:
                # On a non-leader, the peer family may be absent or have a gauge TYPE line without
                # samples.
                continue
            ctx.check(types.get(name) == typ, f"missing/wrong D4 metric type: {name}")
        for name in (change, is_leader):
            ctx.check(len(samples[name]) == 1 and samples[name][0][0] == {}, f"wrong labels/series for {name}")
            ctx.check(math.isfinite(samples[name][0][1]) and samples[name][0][1] >= 0, f"invalid value of {name}")
            ctx.check(samples[name][0][1].is_integer(), f"non-integral value of {name}")
        ctx.check(samples[is_leader][0][1] == int(node == leader), "is_leader disagrees with stable cluster status")
        expected = set(members) - {leader} if node == leader else set()
        actual = []
        for labels, value in samples[lag]:
            ctx.check(set(labels) == {peer} and math.isfinite(value) and value >= 0 and value.is_integer(), "invalid replication lag series")
            actual.append(labels[peer])
        ctx.check(len(actual) == len(set(actual)) and set(actual) == expected, "wrong replication lag peers")
        result[node] = samples[change][0][1]
    return result


def allocated_file_bytes(directory):
    """Metadata-only accounting, de-duplicating hard links/renames by inode.

    Using allocated blocks as well as idfs's apparent usage avoids treating a
    large sparse file as proof of excessive physical occupancy. Vanished files
    are omitted rather than guessed; this deliberately undercounts races.
    """
    seen = {}
    for root, _, files in os.walk(directory):
        for name in files:
            try:
                stat = os.stat(os.path.join(root, name), follow_symlinks=False)
            except FileNotFoundError:
                continue
            identity = stat.st_dev, stat.st_ino
            size = stat.st_blocks * 512
            seen[identity] = min(seen.get(identity, size), size)
    return sum(seen.values())
