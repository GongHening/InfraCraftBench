# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""D4 deployment, per-node surfaces, redirects, election and admin operations."""

import json
import random
import time

from cbtools import kvp
from cbtools.grader.context import Inconclusive
from _d4_helpers import (Client, LeaderObserver, Ledger, admin_change, availability,
                      hold_until, http_node, initial, metrics_d4, poll, remove_member,
                      response_ok, seconds, validate_status, views, wait_catchup, write_json)
from _d4_sessions import SessionFixture


def surfaces(ctx):
    leader, members = initial(ctx)
    nodes = ctx.node_names()
    expected = nodes[:3]
    ctx.check(set(members) == set(expected), "initial config.members was not applied")
    addresses = {n.name: n.address for n in ctx.cluster.nodes}
    for service in ("kv", "admin", "metrics"):
        addrs = ctx.endpoints["services"][service]
        ctx.check(len(addrs) == len(nodes), "endpoints do not list every member and spare")
        for name, addr in zip(nodes, addrs):
            host, port = addr.rsplit(":", 1)
            ctx.check(host == addresses[name] and 1 <= int(port) <= 65535,
                      "endpoint is not on its node in inventory order")
    since = time.monotonic()
    status = views(ctx, nodes)
    for name, v in status.items():
        validate_status(ctx, v, name)
        ctx.check(set(v["members"]) == set(expected), "initial membership differs across nodes")
        for path in ("/healthz", "/readyz"):
            ctx.check(http_node(ctx, name, "admin", path)[0] == 200, "member/spare health endpoint not ready")
        # GET /cluster must not redirect. ctx.cluster_status would follow a 30x.
        code, body, _ = http_node(ctx, name, "admin", ctx.params["admin"]["prefix"] + "/cluster")
        ctx.check(code == 200, "GET cluster redirects or does not return 200")
        validate_status(ctx, json.loads(body), name)
        with kvp.connect(ctx.schema, ctx.node_addr(name)) as c:
            ctx.check(c.ping().status == "OK" and c.stats().status == "OK", "PING/STATS redirected")
    hold_until(since + seconds(ctx, "obs_leader_ms", 2000))
    after = views(ctx, nodes)
    # Stable leader is the precondition for exact LeaderHint and metric accuracy.
    if any(not after[n] or after[n].get("leader") != leader for n in members):
        raise Inconclusive("no stable leader observation for LeaderHint/metric comparison")
    key, value = ctx.key("redirect/data"), random.Random(ctx.seed).randbytes(32)
    with Client(ctx) as c:
        original = response_ok(ctx, c.put(key, value), "redirect fixture")
    rejected_puts, rejected_deletes, hints = [], [], []
    for name in nodes:
        with kvp.connect(ctx.schema, ctx.node_addr(name)) as c:
            own = ctx.key("redirect/" + name)
            # No session on these deliberately un-retried writes: if a node says
            # NOT_LEADER it must have had no effect independently of deduplication.
            tests = [("GET", {"Key": key}), ("PUT", {"Key": own, "Value": value}),
                     ("DELETE", {"Key": key}),
                     ("SCAN", {"Start": key, "End": key + b"\x00", "Limit": 1, "Cursor": b""})]
            # Restore the shared key before each node's DELETE.
            with Client(ctx) as routed:
                original = response_ok(ctx, routed.put(key, value), "restore DELETE fixture")
            live = True
            for op, fields in tests:
                r = c.call(op, fields)
                if name not in members:
                    ctx.check(r.status == "NOT_LEADER", "spare executed a data operation")
                if r.status == "NOT_LEADER":
                    hints.append((name, op, r["LeaderHint"]))
                    if op == "PUT":
                        rejected_puts.append(own)
                    if op == "DELETE":
                        with Client(ctx) as routed:
                            now = response_ok(ctx, routed.get(key), "NOT_LEADER DELETE changed data")
                            ctx.check(now["Value"] == value and now["Version"] == original["Version"], "NOT_LEADER DELETE had an effect")
                        rejected_deletes.append(name)
                else:
                    ctx.check(r.status == "OK", f"healthy {op} on member answered {r.status}")
                    if op == "GET":
                        ctx.check(r["Value"] == value and r["Version"] == original["Version"], "member served stale GET")
                    elif op == "DELETE":
                        live = False
                    elif op == "SCAN":
                        expected = [{"Key": key, "Value": value, "Version": original["Version"]}] if live else []
                        ctx.check(r["Entries"] == expected, "member/spare SCAN returned stale data")
            ctx.check(c.ping().status == "OK", "NOT_LEADER closed connection")
    with Client(ctx) as routed:
        for key in rejected_puts:
            ctx.check(routed.get(key).status == "NOT_FOUND", "NOT_LEADER PUT had an effect")
    hold_until(time.monotonic() + 2)  # card's quiescent window, no load connections remain
    if any(v and v.get("leader") != leader for n, v in views(ctx, nodes).items() if n in members):
        raise Inconclusive("leader changed during stable metric/LeaderHint experiment")
    for node, op, hint in hints:
        ctx.check(hint == ctx.node_addr(leader).encode(), f"{node} {op}: stable NOT_LEADER has wrong LeaderHint")
    metrics_d4(ctx, leader, members)
    availability(ctx, members, "after-deployment", since + 10)
    ctx.note("redirect_coverage", {"rejected_puts": len(rejected_puts), "rejected_deletes": rejected_deletes})


def leader_stops(ctx):
    old, members = initial(ctx)
    rest = [n for n in members if n != old]
    ledger = Ledger(ctx)
    with Client(ctx) as c:
        ledger.add(c)
    current = ctx.leader(timeout=2, among=members)
    if current is None:
        raise Inconclusive("no leader immediately before planned leader outage")
    old, rest = current, [n for n in members if n != current]
    observer = LeaderObserver(ctx, rest, old)
    try:
        event = ctx.fault("node_down", old)
        begun = event["t_mono_ns"] / 1e9
        # Actual PUTs, not status polls, decide the failover bound.
        availability(ctx, rest, "leader-stopped", begun + seconds(ctx, "elect_ms", 5000),
                     puts_only=True, ledger=ledger)
        elected = ctx.leader(timeout=1, among=rest)
        ctx.note("replacement_leader", elected)
        ctx.note("leader_discovery_after_stop_ms", (time.monotonic() - begun) * 1000)
        hold_until(begun + 8)
        observer.finish("stop")
    finally:
        observer.stop.set()
        observer.pool.shutdown(wait=True)
        healed = ctx.fault("heal_all")
    availability(ctx, members, "stop-recovered", healed["t_mono_ns"] / 1e9 + 10)
    ledger.verify()


def transfer_and_membership(ctx):
    leader, members = initial(ctx)
    rng = random.Random(ctx.seed)
    target = rng.choice([n for n in members if n != leader])
    spare = rng.choice([n for n in ctx.node_names() if n not in members])
    fixture = SessionFixture(ctx, "transfer-replay")
    # Exercise the membership API first: a later 504 transfer may still be
    # settling, and must not make a following 409 look like a server failure.
    # Merge edit 2026-10-20 (E7 / ruling D4-8): healthy cluster, majority connected, no other change in
    # progress: the add must be answered 200 within 10000 ms (REQ-F1-MEM-004, second sentence); any
    # other answer (503, 504, no answer) is a FAIL.
    code, body, _ = admin_change(ctx, "POST", "/members", {"node": spare}, node=target, timeout=10)
    ctx.check(code == 200, f"add answered {code}; REQ-F1-MEM-004 requires 200 within 10000 ms while a "
                           "majority is connected and no other change is in progress")
    ctx.check(code == 200 and spare in body["members"], "successful add did not commit spare as member")
    ctx.check(set(body["members"]) == set(members + [spare]), "add changed unrelated members")
    remaining, _ = remove_member(ctx, spare, members + [spare], node=leader)
    ctx.check(set(remaining) == set(members), "membership round trip changed original members")
    fixture.replay()
    leader = ctx.leader(timeout=10)
    # Merge edit 2026-10-20 (Q17 rule on preconditions): a healthy cluster with a majority connected
    # has one leader (REQ-F1-REP-004); its absence is a contract failure, not scaffolding.
    ctx.check(leader is not None, "REQ-F1-REP-004: no single leader on a healthy cluster within 10000 ms "
                                  "after a membership round trip")
    target = rng.choice([n for n in members if n != leader])
    hold_until(time.monotonic() + 2)
    lifecycle_before = {n.name: len(ctx.cluster.events(n)) for n in ctx.cluster.nodes}
    before = metrics_d4(ctx, leader, members)
    observer = LeaderObserver(ctx, members, leader)
    start = time.monotonic()
    try:
        code, body, done = admin_change(ctx, "POST", "/leader/transfer", {"node": target}, node=spare, timeout=5)
        ctx.note("transfer", {"code": code, "elapsed_ms": (done - start) * 1000, "target": target})
        ctx.check(done - start <= 5, "leader transfer exceeded 5000 ms")
        # Merge edit 2026-10-20 (ruling D4-7, option 2): a healthy cluster, a majority connected and a
        # caught-up target: the transfer must be answered 200 (REQ-F1-MEM-005).  The 504 and 503 that the
        # card defines stay acceptable only under faults (FLT tests), not here.  A fabricated 200 is
        # still rejected by the body check.
        ctx.check(code == 200, f"leader transfer answered {code}; with no fault and a caught-up target "
                               "REQ-F1-MEM-005 requires 200 within 5000 ms")
        ctx.check(body["leader"] == target, "transfer returned 200 without naming the requested leader")
        hold_until(done + seconds(ctx, "obs_leader_ms", 2000) + 0.05)
        observer.finish("transfer")
    finally:
        observer.stop.set()
        observer.pool.shutdown(wait=True)
    fixture.replay()
    current = ctx.leader(timeout=10)
    ctx.check(current is not None, "REQ-F1-REP-004: no single leader on a healthy cluster within 10000 ms "
                                   "after a leader transfer")
    if current:
        hold_until(time.monotonic() + 2)
        after = metrics_d4(ctx, current, members)
        if any(e.get("kind") in ("exit", "restart") for n in ctx.cluster.nodes
               for e in ctx.cluster.events(n)[lifecycle_before[n.name]:]):
            raise Inconclusive("process restarted during leader-counter comparison; counter persistence is unspecified")
        if code == 200:
            # A truthful 200 requires the target to have become leader. Even
            # if it subsequently steps down before our next status poll, its
            # own leader-change counter must witness entering (and leaving)
            # that state. Do not require an unspecified minimum tenure.
            minimum_changes = 1 if current == target else 2
            ctx.check(after[target] >= before[target] + minimum_changes,
                      "200 transfer has no target-node evidence of becoming leader")
            if current == target:
                for node in members:
                    ctx.check(after[node] >= before[node] + 1, "leader-change counter did not count observed transfer")


def admin_errors(ctx):
    leader, members = initial(ctx)
    spare = next(n for n in ctx.node_names() if n not in members)
    unknown = "n" + str(max(int(n[1:]) for n in ctx.node_names()) + 1)
    cases = [("POST", "/members", {}, 400),
             ("POST", "/members", {"node": unknown}, 404),
             ("POST", "/members", {"node": members[0]}, 409),
             ("DELETE", "/members/" + spare, None, 404),
             ("POST", "/leader/transfer", {}, 400),
             ("POST", "/leader/transfer", {"node": spare}, 404)]
    for node in ctx.node_names():
        for method, path, body, expected in cases:
            before_leader = ctx.leader(timeout=2, among=members)
            first_redirect = len(getattr(ctx, "_verifier_admin_redirects", []))
            code, _, _ = admin_change(ctx, method, path, body, node=node)
            if code == 503 or code == 409 and expected != 409:
                raise Inconclusive("admin validation overlapped unavailable leadership or a busy change; error precedence is unspecified")
            ctx.check(code == expected, f"{node}: {method} {path} answered {code}, expected {expected}")
            if before_leader and ctx.leader(timeout=2, among=members) == before_leader:
                for redirect in getattr(ctx, "_verifier_admin_redirects", [])[first_redirect:]:
                    ctx.check(redirect["to"] == before_leader, "stable admin 307 points to a non-leader")
        current = ctx.leader(timeout=2, among=members)
        if current is None:
            raise Inconclusive("no current leader for transfer-to-self check")
        start = time.monotonic()
        code, body, done = admin_change(ctx, "POST", "/leader/transfer", {"node": current}, node=node, timeout=5)
        ctx.check(done - start <= 5, "transfer-to-self response exceeded 5000 ms")
        if code != 200 and ctx.leader(timeout=1, among=members) != current:
            raise Inconclusive("target ceased to be the current leader during transfer-to-self check")
        ctx.check(code == 200 and body["leader"] == current, "transfer to current leader did not return 200")
    with Client(ctx) as c:
        response_ok(ctx, c.put(ctx.key("admin-nonvacuity"), b"works"), "admin test data-plane witness")


def configured_members(ctx):
    names = ctx.node_names()
    # Always include both original spares so a hard-coded n1/n2/n3 cluster
    # cannot accidentally pass for one of the seeds.
    selected = names[3:] + [random.Random(ctx.seed).choice(names[:3])]
    ctx.redeploy(members=selected, sync="always")
    leader, members = initial(ctx, expected_members=selected)
    ctx.check(set(members) == set(selected), "deployment ignored config.members")
    for node, view in views(ctx, names).items():
        validate_status(ctx, view, node)
        ctx.check(set(view["members"]) == set(selected), "node has wrong inventory membership")
        ctx.check((view["role"] == "spare") == (node not in selected), "inventory spare/member role wrong")
        with kvp.connect(ctx.schema, ctx.node_addr(node)) as conn:
            ctx.check(conn.ping().status == "OK", "configured node did not start a server")
            if node not in selected:
                ctx.check(conn.get(ctx.key("configured-missing")).status == "NOT_LEADER", "inventory spare served data")
    with Client(ctx, first=leader) as c:
        key = ctx.key("configured-value")
        response_ok(ctx, c.put(key, b"configuration applied"), "configured membership write")
        r = response_ok(ctx, c.get(key), "configured membership read")
        ctx.check(r["Value"] == b"configuration applied", "configured cluster did not store data")
