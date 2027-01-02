# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Single-node fault plans. No partitions, clock changes, slow disks or D4 sessions."""

import http.client
import json
import random
import time
from pathlib import Path

from native_grader.context import Inconclusive, InfraError

from _b_helpers import (Job, Ledger, assert_read, blob, crash, evidence, ok, recover,
                      probe_member, save, seeded_ledger, server_kw, service_key, sigterm_stop, snapshot, until)

from _b_helpers import observation_only
from _d4_helpers import http_node
from _space_error import full_volumes


def _attempt(conn, method, key, value=None):
    """Never resend an indefinite write. Decode/protocol failures propagate."""
    try:
        r = conn.put(key, value) if method == "PUT" else conn.delete(key)
        return {"status": r.status, "fields": r.fields, "at": time.monotonic()}
    except OSError as exc:
        return {"status": None, "error": str(exc), "at": time.monotonic()}


def allowed_after(ctx, outcome, old, new):
    """Pure outcome classification, separately unit tested."""
    status = outcome["status"]
    if status == "OK":
        ctx.check(outcome["fields"]["Version"] == new[1], "write acknowledged an impossible version")
        return {new}
    if status is not None and ctx.schema.statuses.get(status, {}).get("definite", False):
        return {old}
    return {old, new}


def _verify_pending(ctx, key, outcomes):
    with ctx.connect() as c:
        r = c.get(key)
    if r.status == "OK":
        observed = (r["Value"], r["Version"])
        ctx.check(observed in outcomes, "in-flight write recovered a torn value, wrong version, or impossible outcome")
        return {observed}
    else:
        ctx.check(r.status == "NOT_FOUND" and any(value is None for value, _ in outcomes),
                  f"in-flight key unexpectedly answered {r.status}")
        return {p for p in outcomes if p[0] is None}


@observation_only
def torn_inflight_put(ctx):
    ledger = seeded_ledger(ctx)
    target = ctx.key("inflight-put")
    old = (blob(ctx.seed, "old", 4096), 1)
    new = (blob(ctx.seed, "new", 1 << 20), 2)
    with ctx.connect() as c:
        ok(ctx, c.put(target, old[0]), "initial target PUT")
    conn = ctx.connect(timeout=5)
    armed = False
    try:
        ctx.fs("POST", "/arm", {"op": "fsync", "nth": 1, "when": "before"})
        armed = True
        job = Job(_attempt, conn, "PUT", target, new[0])
        ctx.wait_until(lambda: ctx.fs("GET", "/stats")["armed_hit"] or job.done(),
                       timeout=2, interval=0.005)
        stats = ctx.fs("GET", "/stats")
        # This tiny seeded delay is a crash time, not a response-time assertion.
        until(ctx, time.monotonic() + random.Random(ctx.seed).uniform(0.001, 0.025))
        crash(ctx, "torn")
        armed = False
        outcome = job.result(10)
    finally:
        if armed:
            crash(ctx, "torn")  # release a blocked operation even on an assertion/error
        conn.close()
    save(ctx, "pending-outcome.json", outcome)
    ctx.note("checkpoint", stats)
    recover(ctx)
    ledger.verify()
    observed = _verify_pending(ctx, target, allowed_after(ctx, outcome, old, new))
    # Recovery must leave the log appendable, not just readable at its torn tail.
    with ctx.connect() as c:
        ledger.put(c, ledger.key(1000), blob(ctx.seed, "after-tear", 16384))
    crash(ctx, "drop")
    recover(ctx)
    ledger.verify()
    _verify_pending(ctx, target, observed)


@observation_only
def torn_inflight_delete(ctx):
    ledger = seeded_ledger(ctx)
    key = ctx.key("inflight-delete")
    value = blob(ctx.seed, "delete-target", 32768)
    with ctx.connect() as c:
        r = ok(ctx, c.put(key, value), "initial delete target")
    old, new = (value, r["Version"]), (None, r["Version"] + 1)
    conn = ctx.connect(timeout=5)
    armed = False
    try:
        ctx.fs("POST", "/arm", {"op": "fsync", "nth": 1, "when": "before"})
        armed = True
        job = Job(_attempt, conn, "DELETE", key)
        ctx.wait_until(lambda: ctx.fs("GET", "/stats")["armed_hit"] or job.done(),
                       timeout=2, interval=0.005)
        ctx.note("checkpoint", ctx.fs("GET", "/stats"))
        crash(ctx, "torn")
        armed = False
        outcome = job.result(10)
    finally:
        if armed:
            crash(ctx, "torn")
        conn.close()
    save(ctx, "pending-outcome.json", outcome)
    recover(ctx)
    ledger.verify()
    _verify_pending(ctx, key, allowed_after(ctx, outcome, old, new))


@observation_only
def immediate_ack_power_cuts(ctx):
    """No per-write fsync count assumption: O_SYNC and group commit remain valid."""
    ledger = Ledger(ctx)
    rng = random.Random(ctx.seed)
    modes = ["drop", "torn", "drop", "torn"]
    for step, mode in enumerate(modes):
        with ctx.connect() as c:
            key = ledger.key(0)
            if step == 2:
                ledger.delete(c, key)
            else:
                ledger.put(c, key, blob(ctx.seed, f"step-{step}", rng.choice([1, 4096, 65536])))
            # No stats, metrics or snapshot RPC between the final ACK and cut.
            ack = time.monotonic()
        crash(ctx, mode)
        ctx.note(f"cut_{step}_after_ack_s", time.monotonic() - ack)
        recover(ctx)
        ledger.verify()
    ledger.dump()


def _eio_plan(ctx, advisory=False):
    ledger = seeded_ledger(ctx)
    targets = [ctx.key(f"eio-{i}") for i in range(8)]
    old = [(blob(ctx.seed, f"eio-old-{i}", 1024), 1) for i in range(len(targets))]
    new = [(blob(ctx.seed, f"eio-new-{i}", 65536), 2) for i in range(len(targets))]
    with ctx.connect() as c:
        for key, (value, _) in zip(targets, old):
            ok(ctx, c.put(key, value), "EIO baseline PUT")
    connections = [ctx.connect(timeout=5) for _ in targets]
    jobs = []
    before = ctx.fs("GET", "/stats")
    target = ctx.server_node()
    event_count = len(ctx.cluster.events(target))
    try:
        evidence(ctx, "eio_begin", duration_ms=2500, op="fsync")
        ctx.fs("POST", "/eio", {"op": "fsync", "duration_ms": 2500})
        for c, key, (value, _) in zip(connections, targets, new):
            jobs.append(Job(_attempt, c, "PUT", key, value))
        ctx.wait_until(lambda: all(j.done() for j in jobs), timeout=1.8, interval=0.01)
    finally:
        # End the only active fault before injecting the later power loss.
        ctx.fs("POST", "/eio", {"op": "fsync", "duration_ms": 0})
        evidence(ctx, "eio_end")
    after = ctx.fs("GET", "/stats")
    ctx.note("eio", {"before": before, "after": after})
    exits = ctx.cluster.events(target)[event_count:]
    save(ctx, "eio-lifecycle.json", exits)
    # Cutting now tests every OK already received, including an incorrect OK
    # after a failed fsync discarded buffered data. Remaining writes are unknown.
    crash(ctx, "drop")
    if advisory:
        # The faulted process can exit after the snapshot but before KILL.
        # idnode records a signal death separately from a normal exit code.
        late = ctx.cluster.events(target)[event_count + len(exits):]
        save(ctx, "eio-crash-lifecycle.json", late)
        exits.extend(e for e in late if e.get("detail", "").startswith("exit_code="))
    outcomes = []
    try:
        for job in jobs:
            outcomes.append(job.result(10))
    finally:
        for c in connections:
            c.close()
    save(ctx, "eio-outcomes.json", outcomes)
    recover(ctx)
    ledger.verify()
    for key, result, was, wanted in zip(targets, outcomes, old, new):
        _verify_pending(ctx, key, allowed_after(ctx, result, was, wanted))
    if advisory:
        if after["eio"] == before["eio"]:
            raise Inconclusive("no fsync failure observed (for example, the server may use O_SYNC)")
        observed_exits = [e for e in exits if e.get("kind") == "exit"]
        if not observed_exits:
            raise Inconclusive("SHOULD exit not observed; DUR-005 specifies no exit deadline")
        ctx.check(any(e.get("detail") == "exit_code=4" for e in observed_exits),
                  "SHOULD: process exited after failed fsync, but no exit used code 4")


@observation_only
def failing_fsync(ctx):
    _eio_plan(ctx)


@observation_only
def failing_fsync_advisory(ctx):
    _eio_plan(ctx, advisory=True)


@observation_only
def full_volume(ctx):
    ledger = seeded_ledger(ctx, count=40)
    initial_events = len(ctx.lifecycle())
    before = ctx.fs("GET", "/stats")
    attempts = []
    members = ctx.members()
    with full_volumes(ctx, members) as window:
        full_deadline = window["deadline"]
        evidence(ctx, "fill", members=members, armed_s=window["armed"])
        with ctx.connect() as c:
            for i in range(24):
                if time.monotonic() >= full_deadline:
                    raise Inconclusive("full-volume experiment reached its bounded observation window")
                # No expectation of ENOSPC: pre-reserved space belongs to the SUT.
                if i % 3 == 0:
                    key = ledger.key(2 + i)
                    previous = ledger.rows[key]
                    if previous[0] is None:
                        continue
                    r = c.delete(key)
                    new_value = None
                else:
                    key = ledger.key(100 + i)
                    previous = (None, 0, time.monotonic())
                    new_value = blob(ctx.seed, f"full-{i}", 256 << 10)
                    r = c.put(key, new_value)
                ctx.check(r.status in ("OK", "NO_SPACE"),
                          f"full-volume write answered {r.status}"
                          "; REQ-F1-DUR-003 requires NO_SPACE for a write that cannot be made durable")
                attempts.append({"key": key.hex(), "status": r.status, "delete": new_value is None})
                if r.status == "OK":
                    ctx.check(r["Version"] == previous[1] + 1, "full-volume successful write version")
                    ledger.rows[key] = (new_value, r["Version"], time.monotonic())
                    ledger.writes += 1
                else:
                    ledger.rows.setdefault(key, previous)
                    assert_read(ctx, c.get(key), previous[0], previous[1], key)
                ok(ctx, c.stats(), "STATS while disk full")
        ledger.verify(scan=True, deadline=full_deadline)  # GET and every SCAN page must keep working.
        ctx.note("full_volume", {"before": before, "during": ctx.fs("GET", "/stats"),
                                 "attempts": attempts})
    freed = window["freed"]
    evidence(ctx, "space_freed", last_clear_s=freed)
    # New independent requests after indefinite outcomes; never retry such a write.
    deadline, succeeded, probes = freed + 10, False, []
    i = 0
    while time.monotonic() < deadline:
        try:
            with ctx.connect(timeout=max(0.001, min(0.5, deadline - time.monotonic()))) as c:
                key = ctx.key(f"space-return-{i}")
                i += 1
                put = c.put(key, b"space-is-back")
                probes.append(put.status)
                if put.status == "OK":
                    delete = c.delete(key)
                    probes.append(delete.status)
                    if delete.status == "OK":
                        succeeded = time.monotonic() <= deadline
                        break
        except (OSError, RuntimeError):
            probes.append("connection")
        until(ctx, min(deadline, time.monotonic() + 0.02))
    ctx.note("space_recovery", {"elapsed_s": time.monotonic() - freed, "probes": probes})
    ctx.check(succeeded, "PUT and DELETE did not both succeed within 10000 ms after space was freed")
    exits = [e for e in ctx.lifecycle()[initial_events:] if e.get("kind") in ("exit", "restart")]
    ctx.check(not exits, f"full-volume recovery required a process exit/restart: {exits}")
    ledger.dump()
    crash(ctx, "drop")
    recover(ctx)
    ledger.verify(scan=True)


def _check_event(ctx, nodes):
    """A service of these nodes logged the event of REQ-F1-REC-004 as observability.md Section 4 describes it."""
    named = False
    for n, v in ctx.services():
        if n.name not in nodes:
            continue
        logs = ctx.logs(v["name"], tail=10000, node=n.name)
        (Path(ctx.out) / f"corruption-{n.name}-{v['name']}.log").write_text(logs)
        for line in logs.splitlines():
            try:
                obj = json.loads(line)
            except ValueError:
                continue
            named = named or (isinstance(obj, dict) and obj.get("event") == "corruption_detected"
                              and isinstance(obj.get("file"), str)
                              and type(obj.get("offset")) is int and obj["offset"] >= 0)
    ctx.check(named, "REQ-F1-REC-004: exit 3 lacked a JSON corruption_detected event whose file is a string and "
                     "whose offset is a non-negative integer")


def _judge_damaged(ctx, node, event_count, deadline):
    """The other members can serve without the member that holds the changed byte; it answers for itself."""
    def outcome():
        if http_node(ctx, node, "admin", "/readyz")[0] == 200:
            return "ready"
        if any(e.get("node") == node and e.get("kind") == "exit" and e.get("detail") == "exit_code=3"
               for e in ctx.lifecycle()[event_count:]):
            return "refused"
        return None

    ctx.wait_until(outcome, timeout=max(0, deadline - time.monotonic()), interval=0.05)
    seen = outcome()
    ctx.note("damaged_member", {"node": node, "outcome": seen})
    ctx.check(seen, f"REQ-F1-REC-004: {node}, whose volume holds the changed byte, neither became ready nor exited "
                    "with code 3 within 120 s of the restart")
    if seen == "refused":
        _check_event(ctx, {node})
    return seen


def _flip_one(ctx, members, with_snapshot):
    """Change one persisted, nonzero byte. File names and on-disk formats are unrestricted."""
    for recent in ([0, 1 << 20] if with_snapshot else [1 << 20, 0]):
        for name in members:
            plan = {"count": 1, "seed": ctx.seed, "nonzero_only": True, "recent_bytes": recent}
            report = ctx.cluster.fs(ctx.cluster.node(name), "POST", "/flip", plan)
            evidence(ctx, "flip", node=name, plan=plan, result=report)
            if not isinstance(report, dict) or "flipped" not in report:
                raise InfraError(f"missing bit-flip result on {name}")
            changes = report["flipped"]
            if changes is None or changes == []:
                continue
            if not isinstance(changes, list) or len(changes) != 1 or not isinstance(changes[0], dict):
                raise InfraError(f"ambiguous bit-flip result on {name}")
            change = changes[0]
            if (not isinstance(change.get("file"), str) or not change["file"]
                    or type(change.get("offset")) is not int or change["offset"] < 0
                    or type(change.get("bit")) is not int or change["bit"] not in (1, 2, 4, 8, 16, 32, 64, 128)):
                raise InfraError(f"invalid bit-flip evidence on {name}")
            ctx.note("changed_byte", {"node": name, **change})
            return name
    raise InfraError("no stopped member volume yielded a persisted byte to corrupt")


def _corruption(ctx, with_snapshot):
    ledger = seeded_ledger(ctx, count=128, value_bytes=16384)
    if with_snapshot:
        snapshot(ctx, ledger.writes)
        with ctx.connect() as c:
            for i in range(128, 144):
                ledger.put(c, ledger.key(i), blob(ctx.seed, f"corruption-tail-{i}", 4096))
    ledger.verify(scan=True, whole=True)
    ledger.dump()
    primary = ctx.bound_node()
    members = [primary, *sorted(set(ctx.members()) - {primary})]
    # Wait for SIGTERM shutdown before changing any file (deploy.md Section 8).
    sigterm_stop(ctx)
    # The single changed bit is an independent, subsequent fault while stopped.
    services = [v for _, v in ctx.services()]
    if any(v["state"] == "running" for v in services):
        raise Inconclusive("automatic restart prevented a stopped-volume corruption experiment")
    event_count = len(ctx.lifecycle())
    damaged = _flip_one(ctx, members, with_snapshot)
    after_pairs = ctx.services()
    after = [v for _, v in after_pairs]
    events = ctx.lifecycle()[event_count:]
    if any(v["state"] == "running" for v in after) or any(e.get("kind") in ("start", "restart") for e in events):
        raise Inconclusive("automatic restart raced bit corruption; no SUT verdict is sound")

    # Every replica uses the same service name. Include the node in the key.
    before_start = {service_key(n, v): (v["pid"], v["started_at_ms"], v["restarts"]) for n, v in after_pairs}
    ctx.restart(wait_ready=False)
    observed = {}
    current = {}

    def outcome():
        observed["ready"] = ctx.http("admin", "/readyz", timeout=0.25)[0] == 200
        current["pairs"] = [(service_key(n, v), v) for n, v in ctx.services()]
        observed["services"] = [v for _, v in current["pairs"]]
        observed["code3"] = [v["name"] for (node, _), v in current["pairs"]
                             if node == damaged and v.get("exit_code") == 3]
        return observed["ready"] or bool(observed["code3"])

    restarted = time.monotonic()
    decided = ctx.wait_until(outcome, timeout=120, interval=0.05)
    ctx.note("corruption_outcome", observed)
    if observed.get("ready"):
        ledger.verify(scan=True, whole=True)
        state = _judge_damaged(ctx, damaged, event_count, restarted + 120)
        probe_member(ctx, damaged, ledger, ready=state == "ready")
        return
    if not decided:
        started = all(k in before_start and
                      (v["pid"], v["started_at_ms"], v["restarts"]) != before_start[k]
                      for k, v in current["pairs"])
        # An observed restart must reach one of the required outcomes within budget. An unobserved
        # start leaves this probe inconclusive.
        if not started or not observed["services"]:
            raise Inconclusive("neither readiness nor corruption refusal within observation budget, and the "
                               "harness did not observably start every service again")
        ctx.check(not all(v["state"] in ("exited", "failed") for v in observed["services"]),
                  "REQ-F1-REC-004: corruption recovery exited without code 3")
        ctx.fail("REQ-F1-REC-004: after the changed byte the server neither became ready nor exited with code 3 "
                 "within 120 s of the restart")
    _check_event(ctx, {damaged})
    probe_member(ctx, damaged, ledger, ready=False)


@observation_only
def changed_bits_log(ctx):
    _corruption(ctx, False)


@observation_only
def changed_bits_snapshot(ctx):
    _corruption(ctx, True)


@observation_only
def crash_during_snapshot(ctx):
    ledger = seeded_ledger(ctx, count=128, value_bytes=256 << 10)
    # A completed baseline snapshot plus subsequent writes exercises replacement
    # snapshots as well as first-time publication.
    snapshot(ctx, ledger.writes, "baseline_snapshot")
    acknowledged = 0  # writes in flight at a cut that were answered OK
    overlaps = 0
    for n, (op, when) in enumerate([("write", "before"), ("fsync", "after"), ("rename", "before")]):
        with ctx.connect() as c:
            for i in range(64 if n == 0 else 8):
                ledger.put(c, ledger.key(i), blob(ctx.seed, f"snapshot-new-{n}-{i}", 256 << 10))
        ledger.dump()
        answered, observed = _cut_snapshot(ctx, ledger, op, when, acknowledged)
        acknowledged += answered
        overlaps += int(observed)
    ctx.note("snapshot_cuts_observed", overlaps)
    if not overlaps:
        raise Inconclusive("no snapshot operation was held across a power cut")


def _snapshot_overlap(op, gate, released, request, writers_ns, cut_ns):
    """The gate must precede all concurrent PUTs and stay held through KILL."""
    return (gate.get("active") is True and gate.get("hit") is True and gate.get("op") == op
            and released.get("active") is False and released.get("hit") is True
            and released.get("t_ns") == gate.get("t_ns") and released.get("op") == op
            and request["status"] == 0 and cut_ns is not None
            and request["sent_ns"] <= gate.get("t_ns", 0) <= writers_ns <= cut_ns <= request["finished_ns"])


def _cut_snapshot(ctx, ledger, op, when, acknowledged):
    """Cut power and check every outcome, even when the checkpoint was missed."""
    name = f"{op}-{when}"
    targets = [(ctx.key(f"snapshot-inflight/{name}/{i}"), blob(ctx.seed, f"snapshot-flight-{name}-{i}", 65536))
               for i in range(4)]
    connections = [ctx.connect(timeout=5) for _ in targets]
    target = ctx.bound_node()
    node = ctx.cluster.node(target)
    request = {}
    cut = None

    def snapshot_request():
        request["sent_ns"] = time.monotonic_ns()
        try:
            status, body, _ = ctx.admin("POST", "/snapshot", timeout=35, node=target, follow=0)
        except (OSError, http.client.HTTPException) as exc:
            status, body = 0, str(exc)  # The cut can interrupt a partially written reply.
        request.update(status=status, body=body, finished_ns=time.monotonic_ns())

    def gate_status():
        return ctx.cluster.fs(node, "GET", "/block")

    try:
        # Start quiescent. In particular an ordinary PUT cannot supply a
        # matching log flush. A write gate also covers O_SYNC and O_DSYNC.
        ctx.cluster.fs(node, "POST", "/block", {"ops": [op], "nth": 1, "when": when})
        job = Job(snapshot_request)
        ctx.wait_until(lambda: gate_status()["hit"] or job.done(), timeout=30, interval=0.005)
        gate = gate_status()
        writers_ns = time.monotonic_ns()
        writers = [Job(_attempt, c, "PUT", key, value)
                   for c, (key, value) in zip(connections, targets)]
        evidence(ctx, "crash_begin", mode="torn", node=target, gate=gate)
        cut = ctx.power_loss(torn=True, blocked_node=target)
        cut_ns = cut["signal_ns"]
        evidence(ctx, "crash_end", mode="torn", result=cut)
        job.result(40)
        outcomes = [writer.result(10) for writer in writers]
        overlap = _snapshot_overlap(op, gate, cut["released_gate"], request, writers_ns, cut_ns)
        ctx.note(f"snapshot_cut_{name}", {"node": target, "gate": gate, "request": request,
                                        "writers_ns": writers_ns, "cut_ns": cut_ns, "observed": overlap})
    finally:
        if cut is None:
            ctx.cluster.fs(node, "POST", "/unblock", {"abandon": False})
        for c in connections:
            c.close()
    recover(ctx)
    ledger.verify(scan=True)
    observed = [_verify_pending(ctx, key, allowed_after(ctx, result, (None, 0), (value, 1)))
                for (key, value), result in zip(targets, outcomes)]
    save(ctx, f"snapshot-writer-outcomes-{name}.json", outcomes)
    answered = sum(r["status"] == "OK" for r in outcomes)
    snapshot(ctx, ledger.writes + acknowledged + answered, f"snapshot_after_crash_{name}")
    crash(ctx, "drop")
    recover(ctx)
    ledger.verify()
    for (key, _), choices in zip(targets, observed):
        _verify_pending(ctx, key, choices)
    return answered, overlap


@observation_only
def batch_process_crash(ctx):
    ctx.redeploy(sync="batch")
    ledger = seeded_ledger(ctx)
    # A SIGKILL must preserve even a write acknowledged less than 1000 ms ago.
    with ctx.connect() as c:
        ledger.put(c, ledger.key(99), blob(ctx.seed, "batch-last", 32768))
    crash(ctx, "kill")
    recover(ctx)
    ledger.verify(scan=True)


@observation_only
def batch_durable_deadline(ctx):
    ctx.redeploy(sync="batch")
    ledger = seeded_ledger(ctx)
    with ctx.connect() as c:
        ledger.put(c, ledger.key(99), blob(ctx.seed, "batch-final", 32768))
        ledger.delete(c, ledger.key(0))
        last_ack = time.monotonic()
    # Every ledger write has aged at least 1000 ms. No later write may overwrite
    # one of these values; that would invalidate the durable-ledger inference.
    until(ctx, last_ack + 1.000)
    evidence(ctx, "batch_cut_age", seconds=time.monotonic() - last_ack)
    crash(ctx, "drop")
    recover(ctx)
    ledger.verify(scan=True)

