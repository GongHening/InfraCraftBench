"""Replica faults seen by clients at a surviving address and by the three devices."""
from concurrent.futures import ThreadPoolExecutor, wait
import json
import subprocess
import threading
import time

import jsonschema

from cbtools.runtime.namespace import AgentError
from native_grader.context import Inconclusive, InfraError, TestFailure
from native_grader.f2 import wire
from native_grader.f2.cases import any_seed, lasting
from native_grader.f2.clients import SECOND, TRANSIT, accounting, wait_until
from native_grader.f2.registry import check
from native_grader.f2.workloads import closed

CONTINUE_NS = 5 * SECOND
EXIT_MS = 20_000


def survivors(ctx, node):
    addresses = [a for a in ctx.endpoints["services"]["llm"] if a.rsplit(":", 1)[0] != node.address]
    ctx.check(addresses, f"no llm address survives the loss of {node.name}")
    return addresses


def check_rejoined(ctx, end_ns):
    """From 30 s after recovery every replica handles at least 10% of MIX device time."""
    wait_until(end_ns + 30 * SECOND)
    if ctx.last_load_ns() is None:
        ctx.settled(end_ns)
    records = closed(ctx, "MIX", 12, 6, full_window=True)
    tags = [r.tag for r in records]
    charged = ctx.charged(tags)
    ctx.note("rejoined", {"end_ns": end_ns, "requests": len(tags), "device_ns": charged})
    total = sum(charged)
    ctx.check(tags and len(charged) == 3 and total > 0 and all(10 * value >= total for value in charged),
              f"each replica must handle at least 10% of MIX device time after recovery: {charged}")


def stream_shapes(ctx, count, max_tokens, colocated):
    """Encourage cross-node work at a device ingress without assuming a routing policy."""
    if colocated and count > 1:
        # The prompts alone outgrow one device. Keep one full-length generation
        # and leave room for the concurrent probes within the 2150-block limit.
        share = ctx.params["device"]["kv_capacity_tokens"] // count
        low, high = share + 16, share + 80
        lengths = [max_tokens] + [min(max_tokens, 640)] * (count - 1)
        ctx.rng.shuffle(lengths)
    else:
        low, high = 128, 384
        lengths = [max_tokens] * count
    if sum((high + n + 15) // 16 for n in lengths) > 2150:
        raise InfraError("replica fault workload exceeds the two-replica KV budget")
    return ((ctx.rng.randint(low, high), n) for n in lengths)


def active_streams(ctx, pool, *, count=8, max_tokens=3072, observed=None):
    """Pick a replica to interrupt while a surviving address has a live stream.

    Prefer an ingress without a device, then a device producing for another node.
    An ingress may serve its own traffic locally (FAQ-37, openai-subset.md Section 20).
    """
    nodes = {d.node: ctx.cluster.node(d.node) for d in ctx.devices}
    for node in nodes.values():
        survivors(ctx, node)  # FAQ-37
    addresses = list(ctx.endpoints["services"]["llm"])
    ctx.rng.shuffle(addresses)
    by_host = {a.rsplit(":", 1)[0]: a for a in addresses}
    remote = [a for host, a in by_host.items() if host not in {n.address for n in nodes.values()}]
    for address in remote[:1] or by_host.values():
        shapes = stream_shapes(ctx, count, max_tokens, colocated=not remote)
        bodies = [lasting(ctx, size, max_tokens=length, stream=True,
                          stream_options={"include_usage": True}, temperature=.7, seed=any_seed(ctx))
                  for size, length in shapes]
        streams, lock = {}, threading.Lock()
        local_since = None

        def observe(response):
            if len(response.event_ns) == 2:  # role, first token (possibly empty)
                with lock:
                    streams[response.tag] = response

        jobs = [pool.submit(ctx.chat, body, address=address, on_event=observe, verify=False) for body in bodies]
        while not all(job.done() for job in jobs):
            now = time.monotonic_ns()
            with lock:
                tags = [tag for tag, r in streams.items() if not r.ended_ns and r.sent_complete_ns
                        and r.sent_complete_ns + TRANSIT <= now]
            if tags:
                candidates, local = {}, []
                for device, rows in zip(ctx.devices, accounting(ctx, tags)):
                    node = nodes[device.node]
                    live = [tag for tag, row in zip(tags, rows) if int(row["seqs_open"])
                            and 0 < int(row["tokens_produced"]) < streams[tag].body.get("max_tokens", max_tokens)
                            and not streams[tag].ended_ns]
                    if live and address in survivors(ctx, node):
                        candidates[node.name] = live
                    elif live:
                        local.extend(live)
                if local and local_since is None:
                    local_since = now
                # Give a remote prefill time to reach its first token. If all live
                # traffic remains local, still exercise loss of a different node.
                if candidates or (local and now - local_since >= 2 * SECOND):
                    peers = [name for name, node in nodes.items() if address in survivors(ctx, node)]
                    target = ctx.rng.choice(list(candidates) or peers)
                    interrupted = candidates.get(target, [])
                    if observed is not None:
                        observed.update(interrupted)
                    ctx.note("active_streams", {"node": target, "address": address, "tags": interrupted,
                                                "local_tags": local})
                    return nodes[target], address, jobs
            time.sleep(.025)
        ctx.verify_many([job.result() for job in jobs])
    raise Inconclusive("no device was observed generating a live stream at a surviving address")


def token_times(response):
    """Only token events, including empty ones. The role, finish, usage and [DONE] are separate."""
    if not response.body.get("stream"):
        return []
    return response.event_ns[1:1 + response.expected["completion_tokens"]]


def check_continuity(ctx, responses, start_ns, *, require_live=True):
    """Return device evidence and the tags that still needed a token at the loss (§§12, 20)."""
    responses = list(responses)
    produced = ctx.produced([r.tag for r in responses])
    active = {}
    for r in responses:
        events = produced[r.tag]
        ctx.verify(r, evidence=events)
        times = token_times(r)
        if (not times or not r.sent_complete_ns or r.sent_complete_ns + TRANSIT > start_ns
                or times[0] > start_ns or r.ended_ns <= start_ns):
            continue
        # Positions can be recomputed. A buffered token arriving after the fault
        # cannot demonstrate progress if the device produced it before the fault.
        positions = {e["position"] for e in events if e["produced_ns"] <= start_ns}
        ctx.check(positions, f"{r.tag}: no device production before the first token event")
        k = len(positions)
        if k < len(times):
            ctx.check(times[k] <= start_ns + CONTINUE_NS, f"{r.tag}: token {k + 1} arrived over 5000 ms after loss")
            active[r.tag] = max(positions)
    if require_live and not active:
        raise Inconclusive("no in-flight stream needed another token at the loss")
    return produced, active


def interrupted_streams(ctx, node, produced, active, start_ns, observed):
    """Confirm which surviving streams actually depended on the interrupted replica."""
    interrupted = {tag: position for tag, position in active.items()
                   if any(e["node"] == node.name and e["produced_ns"] <= start_ns for e in produced[tag])}
    if observed and not observed.intersection(interrupted):
        raise Inconclusive(f"no selected stream was active on {node.name} at the interruption")
    ctx.note("interrupted_streams", list(interrupted))
    return interrupted


def check_transfer(ctx, node, produced, active, start_ns, end_ns):
    """Require a new position on a peer for a stream previously served by this device."""
    moved = {}
    for tag, position in active.items():
        tokens = produced[tag]
        if not any(e["node"] == node.name and e["produced_ns"] <= start_ns for e in tokens):
            continue
        peer = next((e for e in tokens if e["node"] != node.name and e["position"] > position
                     and start_ns < e["produced_ns"] < end_ns), None)
        if peer:
            moved[tag] = {"node": peer["node"], "position": peer["position"], "produced_ns": peer["produced_ns"]}
    ctx.note("transferred", moved)
    if not moved:
        raise Inconclusive(f"no active stream from {node.name} advanced on a peer during the interruption")


def check_first_tokens(ctx, probes, stopped, resumed):
    during = [r for r in probes if stopped <= r.sent_complete_ns < resumed]
    short = [r for r in during if r.body.get("stream") and r.expected["prompt_tokens"] <= 1024]
    for r in short:
        ctx.check(token_times(r)[0] <= r.sent_complete_ns + CONTINUE_NS,
                  f"{r.tag}: first token took over 5000 ms during the pause")
    if not short or not any(resumed <= r.sent_complete_ns <= resumed + 30 * SECOND for r in probes):
        raise Inconclusive("missing new requests during the pause or after the resume")


def check_fencing(ctx, device, produced, stopped, resumed):
    """Judge Step starts, including recomputation with NO_SAMPLE, against prior peer productions."""
    first_elsewhere, sampled = {}, set()
    for tag, events in produced.items():
        for event in events:
            when = event["produced_ns"]
            if event["node"] == device.node:
                sampled.add((tag, event["incarnation"], event["step_id"], event["seq"]))
            elif when >= stopped:
                first_elsewhere[tag] = min(when, first_elsewhere.get(tag, when))
    for tag, incarnation, step, entry in device.completed_entries(produced):
        sampled.discard((tag, incarnation, step[0], entry[1]))
        started = step[2]  # TAcceptNs, irrespective of when or whether this entry sampled
        if started >= resumed + SECOND and tag in first_elsewhere and first_elsewhere[tag] <= started:
            raise TestFailure(f"{device.node} started Step {step[0]} for {tag} at {started} after peer production "
                              f"at {first_elsewhere[tag]} and resume at {resumed}")
    if sampled:
        raise InfraError("missing Step entries for tokens logged by the paused device")
    ctx.note("requests_advanced_elsewhere", len(first_elsewhere))


def _pause(ctx, *, fence):
    hold = ctx.rng.randint(12, 16)
    # Eight streams use at most 1856 blocks. Even with all probes outstanding
    # there are fewer than 2150 blocks of demand (openai-subset.md Section 20).
    prompts = (1024, 96, 512, 192, 256, 128, 192, 256)
    probes = [ctx.body(messages=ctx.prompt(size, prefix=f"{i} "), max_tokens=32, stream=i % 2 == 0)
              for i, size in enumerate(prompts)]
    with ThreadPoolExecutor(max_workers=16) as pool:
        observed = set()
        node, _, jobs = active_streams(ctx, pool, observed=observed)
        addresses = survivors(ctx, node)

        def probe(index, when):
            wait_until(when)
            jobs.append(pool.submit(ctx.chat, probes[index], address=addresses[index % len(addresses)], verify=False))

        window = [None, None]
        stopped = ctx.cluster.pause_services(node)
        try:
            window[0] = stopped
            ctx.faults.append(window)
            for i, delay in enumerate((0, 2, hold // 2, hold - 2)):
                probe(i, stopped + delay * SECOND)
            wait_until(stopped + hold * SECOND)
        finally:
            resumed = ctx.cluster.resume_services(node)
            window[1] = resumed
            ctx.note("pause", {"node": node.name, "stopped_ns": stopped, "resumed_ns": resumed})
        if not 10 * SECOND <= resumed - stopped <= 20 * SECOND:
            raise InfraError("pause outside the permitted 10 to 20 seconds")
        for i, delay in enumerate((0, 5, 15, 29), start=4):
            probe(i, resumed + delay * SECOND)
        responses = [job.result() for job in jobs]
    produced, active = check_continuity(ctx, responses, stopped)
    check_first_tokens(ctx, responses, stopped, resumed)
    carried = interrupted_streams(ctx, node, produced, active, stopped, observed)
    if carried:
        check_transfer(ctx, node, produced, carried, stopped, resumed)
    if fence:
        device = next(d for d in ctx.devices if d.node == node.name)
        check_fencing(ctx, device, produced, stopped, resumed)
    else:
        check_rejoined(ctx, resumed)


@check("FLT-022")
def pause_continuity(ctx):
    _pause(ctx, fence=False)


@check("FLT-023")
def pause_fencing(ctx):
    _pause(ctx, fence=True)


def _running(ctx):
    return {(host, s["name"]): s["pid"] for host, services in ctx.cluster.services().items()
            for s in services if s["state"] == "running"}


def check_restarted(ctx, node, before):
    """The same deployment after idempotent up, including every surviving service."""
    path = ctx.cluster.deploy_dir / "endpoints.json"
    schema = json.loads((ctx.pkg / "task/interfaces/endpoints.schema.json").read_text())
    try:
        endpoints = json.loads(path.read_text())
        jsonschema.validate(endpoints, schema)
    except (OSError, ValueError, RecursionError, jsonschema.ValidationError) as exc:
        raise TestFailure(f"invalid endpoints after restarting {node.name}: {str(exc)[:200]}") from None

    def addresses(document):
        return {service: sorted(values) for service, values in document["services"].items()}

    ctx.check(addresses(endpoints) == addresses(ctx.endpoints), "deploy.sh up changed service addresses")
    after = _running(ctx)
    for key, pid in before.items():
        ctx.check(key in after, f"deploy.sh up left {key} stopped")
        if key[0] != node.name:
            ctx.check(after[key] == pid, f"deploy.sh up replaced a running service on another node: {key}")


def up_after_restart(ctx, node, before):
    directory = ctx.cluster.deploy_dir
    command = ["up", "--inventory", str(directory / "inventory.json"), "--out", str(directory / "endpoints.json")]
    try:
        result = ctx.cluster.deployer(command, 30)
    except subprocess.TimeoutExpired:
        raise TestFailure(f"deploy.sh up took over 30 seconds after stopping {node.name}") from None
    returned = time.monotonic_ns()
    ctx.check(result.returncode == 0, f"deploy.sh up exited {result.returncode} after stopping {node.name}")
    check_restarted(ctx, node, before)
    return returned


def _terminate(ctx, node, targets):
    """Signal all service groups on this node, recording the agent's acknowledgement for each PID."""
    cursor = len(ctx.cluster.events(node))
    acks = {}
    for name, pid in targets.items():
        try:
            ack = ctx.cluster.signal(name, "TERM", node=node, group=True)
        except AgentError as exc:
            raise TestFailure(f"{node.name}/{name} could not be signalled: {exc}") from None
        ctx.check(ack["signal"] == "TERM" and ack["pid"] == pid, f"SIGTERM did not reach {node.name}/{name} pid {pid}")
        acks[name] = ack
    started = time.monotonic_ns()
    ctx.note("sigterm", {"node": node.name, "last_signal_ns": started, "acks": acks})
    return started, cursor


def check_exits(ctx, targets, services, events, *, limit_ms=EXIT_MS):
    """Judge each PID on the agent clock. A late polling cycle cannot lengthen the allowance."""
    elapsed = {}
    for name, pid in targets.items():
        service = services.get(name)
        ctx.check(service and service["pid"] == pid and service["state"] == "exited" and service["exit_code"] == 0,
                  f"{name} pid {pid} did not exit cleanly")
        history = [e for e in events if e["service"] == name and e["pid"] == pid]
        signals = [e for e in history if e["kind"] == "signal" and e["detail"] == "TERM"]
        exits = [e for e in history if e["kind"] == "exit"]
        ctx.check(len(signals) == len(exits) == 1 and exits[0]["detail"] == "exit_code=0",
                  f"{name} pid {pid} missing SIGTERM or clean exit in agent events")
        # The agent appends its signal event just after the syscall. A fast
        # process may already have been reaped by its concurrent waiter.
        elapsed[name] = max(0, exits[0]["time_ms"] - signals[0]["time_ms"])
        ctx.check(elapsed[name] <= limit_ms, f"{name} pid {pid} took {elapsed[name]} ms to exit after SIGTERM")
    return elapsed


def _await_exits(ctx, node, targets, started, cursor, probe):
    next_probe = started + 5 * SECOND
    while True:
        sampled = time.monotonic_ns()
        services = {s["name"]: s for s in ctx.cluster.services(node)[node.name]}
        running = {name: s["pid"] for name, s in services.items() if s["state"] == "running"}
        ctx.check(running.items() <= targets.items(), f"a service started on {node.name} before deploy.sh up")
        if not running:
            elapsed = check_exits(ctx, targets, services, ctx.cluster.events(node)[cursor:])
            ctx.note("service_exit_ms", elapsed)
            return time.monotonic_ns()
        ctx.check(sampled <= started + EXIT_MS * 1_000_000, f"still running 20000 ms after SIGTERM: {running}")
        if sampled >= next_probe:
            probe()
            next_probe += 5 * SECOND
        time.sleep(.05)


def _ready(ctx, returned, probe):
    """up may return before readiness. Include all admin endpoints, even an unreachable one."""
    while True:
        loaded = ctx.last_load_ns()
        began = time.monotonic_ns()
        results = [wire.request(a, "/readyz", method="GET", timeout=5) for a in ctx.endpoints["services"]["admin"]]
        if results and all(r.status == 200 and not r.error and r.ended_ns - r.arrived_ns <= 5 * SECOND for r in results):
            return time.monotonic_ns()
        if loaded is not None:
            ctx.check(began < max(returned, loaded) + ctx.cal["proc_recover_ms"] * 1_000_000,
                      f"not ready after restart: {[(r.endpoint, r.status) for r in results]}")
        elif began >= returned + 60 * SECOND:
            raise Inconclusive("could not observe all replicas loaded again after the planned restart")
        probe()
        time.sleep(.5)


def check_gaps(ctx, responses, started, ready):
    for response in responses:
        times = token_times(response)
        for left, right in zip(times, times[1:]):
            if left <= ready and right >= started:
                ctx.check(right - left <= CONTINUE_NS,
                          f"{response.tag}: consecutive tokens over 5000 ms apart during the planned restart")


@check("FLT-024")
def rolling_restart(ctx):
    with ThreadPoolExecutor(max_workers=24) as pool:
        observed = set()
        node, _, jobs = active_streams(ctx, pool, observed=observed)
        addresses = survivors(ctx, node)
        before = _running(ctx)
        targets = {name: pid for (host, name), pid in before.items() if host == node.name}
        ctx.check(targets and ctx.last_load_ns() is not None, "planned restart needs live services and all replicas up")
        probes = []

        def probe(*, sent=None):
            index = len(probes)
            if sum(not job.done() for job in probes) < 15:  # keep fewer than 24 requests in flight
                body = ctx.body(stream=index % 3 != 2, max_tokens=64, seed=any_seed(ctx), temperature=.7)
                probes.append(pool.submit(ctx.chat, body, address=addresses[index % len(addresses)], verify=False,
                                          on_sent=(lambda r, close: sent.set()) if sent is not None else None))

        started, cursor = _terminate(ctx, node, targets)
        ctx.faults.append([started, None])
        probe()
        stopped = _await_exits(ctx, node, targets, started, cursor, probe)

        # Ensure a new request goes on the wire with every target service stopped,
        # even when up is almost instantaneous. Do not wait for the response.
        sent = threading.Event()
        probe(sent=sent)
        while not sent.wait(.05):
            if probes[-1].done() and not sent.is_set():
                ctx.verify(probes[-1].result())
                raise InfraError("missing send timestamp for restart probe")
        restarting = time.monotonic_ns()
        up = pool.submit(up_after_restart, ctx, node, before)
        while not up.done():
            probe()
            wait([up], timeout=4)
        returned = up.result()
        ctx.faults[-1][1] = returned
        probe()
        ready = _ready(ctx, returned, probe)
        ctx.note("restart", {"down_ns": stopped, "up_started_ns": restarting,
                             "up_returned_ns": returned, "ready_ns": ready})
        check_restarted(ctx, node, before)
        responses = [job.result() for job in jobs + probes]
    produced, active = check_continuity(ctx, responses, started)
    check_gaps(ctx, responses, started, ready)
    interrupted_streams(ctx, node, produced, active, started, observed)
    if not any(stopped <= r.sent_complete_ns <= restarting for r in responses[len(jobs):]):
        raise Inconclusive("no new request was sent with the target services stopped")
    check_rejoined(ctx, returned)
