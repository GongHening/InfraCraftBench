# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""KVP and admin observations across changes of term, configuration and snapshot."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import random
import time

from cbtools import kvp
from cbtools.grader.context import Inconclusive, InfraError
from _d4_helpers import Client, initial, response_ok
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


def deposed_read(ctx):
    """Read from the old leader after the new majority acknowledged a different value."""
    old, members = initial(ctx)
    majority = [node for node in members if node != old]
    key = ctx.key("thaw/overwrite")
    with Client(ctx, first=old) as client:
        response_ok(ctx, client.put(key, b"before"), "preparing the old value")
    with kvp.connect(ctx.schema, ctx.node_addr(old), timeout=4) as direct:
        try:
            with paused(ctx, old):
                # The cut remains active when the node thaws. No new-term message can repair
                # its stale local state ahead of the already queued read.
                ctx.fault("partition", [old], [node for node in ctx.node_names() if node != old])
                replacement = ctx.leader(timeout=2, among=majority)
                ctx.check(replacement, "the majority named no new leader within 2000 ms while the leader was paused "
                                       "and cut off")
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


def snapshot_sessions(ctx):
    """Restart all members from snapshots containing successes and failed conditional writes."""
    _, members = initial(ctx)
    fixture = SessionFixture(ctx, "persisted")
    snapshots = {}
    for member in members:
        deadline = time.monotonic() + 30
        while True:
            code, body, _ = ctx.admin("POST", "/snapshot", node=member, timeout=30)
            if code != 409:
                break
            if time.monotonic() >= deadline:
                raise Inconclusive(f"{member} kept reporting a snapshot already in progress")
            time.sleep(0.1)
        ctx.check(code == 200, f"snapshot of {member} answered {code}")
        snapshots[member] = body["snapshot_index"]
    ctx.note("persisted_snapshot_indices", snapshots)
    ctx.power_loss()
    ctx.restart(wait_ready=False)
    if not ctx.wait_until(ctx._all_ready, timeout=120):
        raise Inconclusive("could not reach every readiness endpoint after the cluster power loss")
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
