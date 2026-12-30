# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""KVP and admin observations across changes of term, configuration and snapshot."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import random
import time

from cbtools import kvp
from native_grader import promparse
from native_grader.context import Inconclusive, InfraError
from _b_helpers import admin_stats_at, blob, probe_member, seeded_ledger
from _d4_helpers import Client, hold_until, http_node, initial, response_ok, validate_status
from _d4_sessions import SessionFixture


@contextmanager
def paused(ctx, node):
    """The grader times the whole freeze, including the two Docker commands."""
    pause = ctx.fault("pause", node)
    try:
        yield
    finally:
        resumed = ctx.fault("resume", node)
        duration = (resumed["t_mono_ns"] - pause["t_cmd_start_mono_ns"]) / 1e6
        ctx.note("pause_ms_" + node, duration)
        if duration > 10000:
            raise InfraError(f"{node} freeze exceeded the 10000 ms fault bound ({duration:.0f} ms)")


def rejected_write(ctx):
    """A PUT receiving NOT_LEADER must never become visible, even after quorum returns."""
    leader, members = initial(ctx)
    first, second = [node for node in members if node != leader]
    key = ctx.key("outcome/not-retried")
    value = random.Random(ctx.seed).randbytes(64)
    reply = None
    with kvp.connect(ctx.schema, ctx.node_addr(leader), timeout=3) as direct:
        # Keep one follower paused while the other recovers. No other client ever writes this key.
        with paused(ctx, second):
            with paused(ctx, first):
                try:
                    reply = direct.put(key, value)
                except (ConnectionError, TimeoutError):
                    pass
            with Client(ctx, names=[leader, first], first=leader, timeout=0.25) as client:
                client.get(key, deadline=3)
    with Client(ctx) as client:
        final = client.get(key)
    ctx.check(final is not None and final.status in ("OK", "NOT_FOUND"), "cannot read the key after recovery")
    ctx.note("single_put", {"node": leader, "status": reply.status if reply else None,
                            "final_status": final.status, "final_value": final.fields.get("Value", b"").hex()})
    if reply is not None and reply.status == "NOT_LEADER":
        ctx.check(final.status == "NOT_FOUND", "a single, never-retried PUT answered NOT_LEADER took effect")
    if reply is not None and reply.status == "OK":
        ctx.check(final.status == "OK" and final["Value"] == value and final["Version"] == reply["Version"],
                  "a single acknowledged PUT was lost or changed")


def _expiry_read(ctx, leader, majority, key, ttl_ms, ack_ns):
    """The unshifted SEM-005 boundary is measured from the original PUT acknowledgment."""
    deadline_ns = ack_ns + (ttl_ms + 100) * 1_000_000
    with Client(ctx, names=majority, first=leader) as client:
        hold_until(deadline_ns / 1e9)
        result = client.get(key, deadline=3)
    ctx.note("ttl_after_election", {"first": leader, "put_ack_ns": ack_ns, "ttl_ms": ttl_ms,
                                   "late_from_ns": deadline_ns, **client.last,
                                   "status": result.status if result is not None else None,
                                   "version": result["Version"] if result is not None and result.ok else None})
    if result is None or client.last["send_ns"] is None:
        raise Inconclusive("no definite expiry observation during the election")
    if client.last["send_ns"] < deadline_ns:
        raise InfraError("GET was sent before the post-expiry observation window")
    ctx.check(result.status == "NOT_FOUND",
              f"REQ-F1-SEM-005: GET after the original TTL + 100 ms returned {result.status}")


def deposed_read(ctx):
    """Read from the old leader after the new majority acknowledged a different value."""
    old, members = initial(ctx)
    majority = [node for node in members if node != old]
    key = ctx.key("thaw/overwrite")
    with Client(ctx, first=old) as client:
        response_ok(ctx, client.put(key, b"before"), "preparing the old value")
    with kvp.connect(ctx.schema, ctx.node_addr(old), timeout=4) as direct:
        expiring, ttl_ms = ctx.key("thaw/ttl"), 100
        expiry = direct.put(expiring, random.Random(ctx.seed).randbytes(32), ttl_ms=ttl_ms)
        ack_ns = time.monotonic_ns()
        response_ok(ctx, expiry, "TTL PUT before election")
        try:
            with paused(ctx, old):
                # The cut remains active when the node thaws. No new-term message can repair
                # its stale local state ahead of the already queued read.
                ctx.fault("partition", [old], [node for node in ctx.node_names() if node != old])
                replacement = ctx.leader(timeout=2, among=majority)
                ctx.check(replacement, "the majority named no new leader within 2000 ms while the leader was paused "
                                       "and cut off")
                # Keep the cluster idle between the TTL acknowledgment and the first post-election GET.
                _expiry_read(ctx, replacement, majority, expiring, ttl_ms, ack_ns)
                with kvp.connect(ctx.schema, ctx.node_addr(replacement), timeout=1) as client:
                    write = client.put(key, b"after")
                if write.status != "OK":
                    raise Inconclusive("the majority did not acknowledge the overwrite during the pause")
                rid = direct.alloc_id()
                direct.send(ctx.schema.request("GET", rid, {"Key": key}))
            try:
                reply = direct.recv_response(timeout=4)
            except (ConnectionError, TimeoutError):
                reply = None  # The isolated member has no general availability obligation.
            ctx.note("after_ack", {"old": old, "new": replacement, "version": write["Version"],
                                   "read": reply.status if reply else None,
                                   "value": reply.fields.get("Value", b"").hex() if reply else None})
            if reply is not None:
                ctx.check(reply.request_id == rid, "GET response has the wrong request id")
                ctx.check(reply.status != "NOT_FOUND", "isolated former leader missed an acknowledged overwrite")
                if reply.status == "OK":
                    ctx.check(reply["Value"] == b"after" and reply["Version"] == write["Version"],
                              "isolated former leader served its earlier value after the majority acknowledged a write")
        finally:
            ctx.fault("heal_partitions")
    with Client(ctx) as client:
        final = response_ok(ctx, client.get(key), "read after healing")
    ctx.check(final["Value"] == b"after" and final["Version"] == write["Version"], "lost the acknowledged overwrite")


def concurrent_membership(ctx):
    """Two committed add/remove responses must describe a possible serial configuration history."""
    leader, members = initial(ctx)
    first, second = [node for node in members if node != leader]
    spare = next(node for node in ctx.node_names() if node not in members)
    with ThreadPoolExecutor(max_workers=2) as pool:
        with paused(ctx, first), paused(ctx, second):
            add = pool.submit(ctx.admin, "POST", "/members", {"node": spare}, node=leader, follow=0, timeout=12)
            remove = pool.submit(ctx.admin, "DELETE", "/members/" + first, node=leader, follow=0, timeout=12)
            time.sleep(0.25)
        add_code, added, _ = add.result()
        rm_code, removed, _ = remove.result()
    ctx.note("membership_results", {"add": [add_code, added], "remove": [rm_code, removed]})
    for code in (add_code, rm_code):
        ctx.check(code in (200, 307, 409, 503, 504), f"unexpected membership response {code}")
    if 200 not in (add_code, rm_code):
        # admin.yaml: a change survives a majority out of reach for at most 2000 ms. The majority was out of
        # reach while both were paused, which is the whole of the inner pause.
        lost = ctx.notes["pause_ms_" + second]
        if lost > 2000:
            raise InfraError(f"the grader kept the majority out of reach for {lost:.0f} ms, more than 2000 ms")
        ctx.fail(f"no configuration change was acknowledged although the majority was out of reach for {lost:.0f} ms")
    if add_code == 200:
        ctx.check(spare in added["members"], "the acknowledged add omits its member")
    if rm_code == 200:
        ctx.check(first not in removed["members"], "the acknowledged removal still lists its member")
    if add_code == rm_code == 200:
        final = (set(members) | {spare}) - {first}
        ctx.check(any(set(view["members"]) == final for view in (added, removed)),
                  "the two committed membership changes lost one another")


def _snapshot_counter(ctx, member):
    status, raw, _ = http_node(ctx, member, "metrics", "/metrics", timeout=5)
    ctx.check(status == 200, f"{member} snapshot counter unavailable")
    counter = promparse.parse(raw.decode(errors="replace")).get(ctx.metric_name("snapshots_total"))
    ctx.check(counter is not None, f"{member} lacks snapshots_total")
    return counter


def _check_snapshot(ctx, member, body, minimum, before):
    """A success concerns this member's persisted state, even if another member leads."""
    index = body.get("snapshot_index") if isinstance(body, dict) else None
    stats = admin_stats_at(ctx, member)
    saved = stats.get("snapshot_index")
    applied = validate_status(ctx, ctx.cluster_status(member), member)["applied_index"]
    after = _snapshot_counter(ctx, member)
    ctx.note(f"snapshot_{member}", {"minimum": minimum, "response_index": index, "stats_index": saved,
                                   "applied_index": applied, "counter_before": before, "counter_after": after})
    ctx.check(type(index) is int and index >= 0, f"{member} invalid snapshot response index")
    ctx.check(type(saved) is int and saved >= minimum, f"{member} snapshot omitted acknowledged writes")
    ctx.check(index <= saved <= applied, f"{member} inconsistent snapshot and applied indices")
    ctx.check(after >= before + 1, f"{member} snapshots_total did not advance")
    return saved


def _member_snapshot(ctx, member, minimum, isolated=False):
    before = _snapshot_counter(ctx, member)
    started = time.monotonic()
    deadline = started + 30  # admin.yaml, used bytes below 128 MiB
    statuses = []
    while True:
        sent = time.monotonic()
        ctx.check(sent < deadline, f"{member} gave no successful snapshot within 30 s")
        code, body, _ = ctx.admin("POST", "/snapshot", node=member, follow=0, timeout=deadline - sent)
        done = time.monotonic()
        statuses.append({"sent_s": sent, "answered_s": done, "code": code})
        ctx.note(f"snapshot_requests_{member}_{'isolated' if isolated else 'connected'}", statuses)
        if isolated and code != 200:
            return None  # Retry on the connected member. No availability inference from a partition.
        ctx.check(done <= deadline, f"{member} completed the snapshot after 30 s")
        if code == 409:
            time.sleep(0.05)
            continue
        ctx.check(code == 200, f"snapshot of {member} answered {code}")
        return _check_snapshot(ctx, member, body, minimum, before)


def snapshot_sessions(ctx):
    """Snapshot across a follower's catch-up, then cut power and replay retained session results."""
    leader, members = initial(ctx)
    target = random.Random(ctx.seed).choice(sorted(set(members) - {leader}))
    ledger = seeded_ledger(ctx, count=384, value_bytes=32768)
    fixture = SessionFixture(ctx, "persisted")
    snapshots = {}
    with ThreadPoolExecutor(max_workers=1) as pool:
        ctx.fault("partition", [target], [name for name in ctx.node_names() if name != target])
        try:
            # Leave untouched data on both sides of overwritten and deleted keys.
            # The ledger alone gives a lower bound independent of command numbering.
            with ctx.connect() as conn:
                for i in range(0, 384, 3):
                    key = ledger.key(i)
                    if i % 2 == 0 and ledger.rows[key][0] is not None:
                        ledger.delete(conn, key)
                    else:
                        ledger.put(conn, key, blob(ctx.seed, f"catchup-{i}", 32768))
            ledger.dump()
            minimum = ledger.writes
            lagging = validate_status(ctx, ctx.cluster_status(target), target)
            ctx.note("isolated_follower", {"view": lagging, "acknowledged_writes": minimum})
            snapshots[leader] = _member_snapshot(ctx, leader, minimum)
            # The follower may wait for the quorum, reject this attempt, or be
            # installing a snapshot when its local request resumes.
            pending = pool.submit(_member_snapshot, ctx, target, minimum, True)
            hold_until(time.monotonic() + 5.5)
        finally:
            heal_started = time.monotonic()
            healed = ctx.fault("heal_partitions")
            ctx.note("snapshot_heal", {"started_s": heal_started, "done_ns": healed["t_mono_ns"]})
        snapshots[target] = pending.result()
        if ctx.notes[f"snapshot_requests_{target}_isolated"][0]["sent_s"] >= heal_started:
            raise InfraError("the follower snapshot request missed the partition")
    for member in [target, *sorted(set(members) - {target})]:
        if snapshots.get(member) is None:
            snapshots[member] = _member_snapshot(ctx, member, minimum)
    ctx.note("persisted_snapshot_indices", snapshots)
    ctx.note("snapshot_power_loss", ctx.power_loss())
    ctx.restart(wait_ready=False)
    if not ctx.wait_until(ctx._all_ready, timeout=120):
        raise Inconclusive("could not reach every readiness endpoint after the cluster power loss")
    for member, index in snapshots.items():
        saved = admin_stats_at(ctx, member).get("snapshot_index")
        ctx.check(type(saved) is int and saved >= index, f"{member} lost a persisted snapshot after power loss")
    ledger.verify(scan=True)
    probe_member(ctx, target, ledger, ready=True)
    fixture.replay()


def reused_volume(ctx):
    """Exercise the ordinary occupied-block bound after a history of acknowledged overwrites."""
    from crash import _keyspace, disk_usage

    count, key_bytes, _, value_bytes = _keyspace(ctx, "WL-F1-A")
    used_by_workload = count * (key_bytes + value_bytes)
    key = ctx.key("superseded")
    # Keep one live key and remove it before the unchanged workload's load phase. Large
    # random bodies keep this finite prehistory meaningful also on compressing implementations.
    rng = random.Random(ctx.seed)
    body_bytes = min(64 << 10, int(ctx.schema.limits["valueMaxBytes"]))
    target = 3 * used_by_workload + (256 << 20)
    written = 0
    outcomes = Counter()
    last_progress = time.monotonic()
    with ctx.connect(timeout=60) as client:
        while written < target:
            requests = [("PUT", {"Key": key, "Value": rng.randbytes(body_bytes)}, ()) for _ in range(8)]
            replies = client.pipeline(requests, timeout=60)
            outcomes.update(reply.status for reply in replies)
            accepted = sum(reply.ok for reply in replies)
            if accepted:
                written += body_bytes * accepted
                last_progress = time.monotonic()
            elif time.monotonic() - last_progress > 15:
                ctx.note("prehistory_outcomes", dict(outcomes))
                raise Inconclusive(f"could not establish overwrite prehistory ({written} bytes, {dict(outcomes)})")
        removed = client.delete(key)
        if not removed.ok:
            raise Inconclusive(f"could not remove the temporary key ({removed.status})")
    ctx.note("prehistory_outcomes", dict(outcomes))
    ctx.note("superseded_bytes", written)
    disk_usage(ctx, window_s=30)
