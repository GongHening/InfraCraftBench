# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Dual-snapshot protocol, transport, complete history and Gloo predicates."""
from __future__ import annotations

from collections import defaultdict
import json
from urllib.parse import parse_qs

from common import canonical, needed, require
from frames import body_bytes, body_json, output_lines, parse_wsb2, query_sids
from oracle.dataplan import rows_digest
from oracle.revision import changed_ids
from plan import DATA_NODES
from verify_data import _probe_batches
from verify_faults import _metrics, _prefetch_depth, fallbacks_counted
from verify_train import Run, _compare_artifacts, _compare_numerics, _compare_rank, check_states, checkpoint_steps


def publication(ctx, seed):
    case = ctx.case("revision", seed)
    spec, probes = ctx.spec(case), case.probes()
    reference = ctx.revision_order(spec["job"])
    base, revised = reference.plan, reference.revised.plan
    revision = spec["job"]["data"]["revision"]
    params = spec["params"]
    planned = {item["id"]: item for stage in ("publish", "recover", "checks")
               for item in params[stage] if item["do"] == "http"}

    def response(name, status=200):
        row = probes.get(name)
        needed(row and name in planned, f"missing HTTP evidence for {name}")
        needed(all(row[k] == planned[name][k] for k in ("target", "path", "method")), f"wrong probe for {name}")
        require(row["status"] == status, f"{name}: HTTP {row['status']}, expected {status}")
        return row

    def compare(name, expected):
        require(canonical(body_json(ctx, response(name))) == canonical(expected), f"{name}: incorrect JSON result")

    def error(name, status, code):
        obj = body_json(ctx, response(name, status))
        require(isinstance(obj, dict) and obj.get("error") == code, f"{name}: expected {code}")
        return obj

    error("before", 404, "UNKNOWN_REVISION")
    error("unpublished-plan", 404, "UNKNOWN_PLAN")
    error("unpublished-history", 404, "UNKNOWN_REVISION")
    error("malformed", 400, "INVALID_REQUEST")
    error("wrong-digest", 400, "INVALID_REQUEST")
    error("after-invalid", 404, "UNKNOWN_REVISION")
    for name in ("publish", "recovered", "retry", "stable"):
        compare(name, dict(revision=revision, plan_id=revised.plan_id))
    elapsed = probes["publish"].get("elapsed_ns")
    if elapsed is not None:
        ctx.record_metric("revision_publish_s", seed, elapsed / 1e9)
    error("conflict", 409, "REVISION_CONFLICT")
    error("unknown-revision", 404, "UNKNOWN_REVISION")
    for name in ("unknown-plan", "unknown-docs"):
        error(name, 404, "UNKNOWN_PLAN")
    # A second coordinator outage belongs to the cold recovery.
    life = case.stream("lifecycle")
    times = {}
    for name in ("revision_visible", "coord_kill", "coord_start"):
        events = [row["at_ns"] for row in life if row["kind"] == name]
        needed(events, f"missing {name}")
        times[name] = events[0]
    needed(times["revision_visible"] < probes["publish"]["at_ns"] < times["coord_kill"] <
           times["coord_start"] < probes["recovered"]["at_ns"] < probes["retry"]["at_ns"],
           "publication did not span a coordinator restart before retry")
    for name, plan in (("default", base), ("plan-A", base), ("plan-B", revised)):
        compare(name, dict(plan_id=plan.plan_id, plan=plan.summary, keepers=plan.keepers()))
    collisions = changed_ids(base, revised, seed)
    for value in collisions:
        for label, plan in (("A", base), ("B", revised)):
            compare(f"docs-{label}-{value}", dict(sid=value, **plan.documents(value)))
    new_sid = len(base.shards[0]) << 24
    for node in DATA_NODES:
        for label, plan in (("B", revised), ("A", base), ("B-again", revised)):
            row = response(f"fetch-{label}-{node}")
            require(row["headers"].get("x-wren-plan") == plan.plan_id, f"{node}: missing/wrong plan header")
            values = query_sids(row["path"])
            require(parse_wsb2(body_bytes(ctx, row), values) == [plan.tokens(v) for v in values],
                    f"{node}: {label} failed version-qualified fetch")
        require(error(f"absent-{node}", 404, "UNKNOWN_SAMPLE").get("sid") == new_sid,
                f"{node}: B-only sid leaked into A")
        error(f"unknown-{node}", 409, "PLAN_MISMATCH")
    for name in ("history-0", "history-1", "history-2", "history-default", "history-carry"):
        request = json.loads(bytes.fromhex(planned[name]["body_hex"]))
        if "revision" in request:
            job = dict(spec["job"], data=dict(spec["job"]["data"], mixture=request["mixture"]))
            order = ctx.revision_order(job)
        else:
            order = ctx.reference(seed, request["mixture"])
        expected = order.window_detail(request["from_position"], request["count"])
        compare(name, dict(plan_id=base.plan_id, samples=expected))
    return f"durable, idempotent release, both plans on every worker, {len(collisions)} same-ID lineage changes"


def publication_crashes(ctx, seed):
    """Publications on fresh deployments: competing proposals, a waiting loader and SIGKILL at several moments."""
    case = ctx.case("conformance", seed)
    action = next(a for a in ctx.spec(case)["actions"] if a["do"] == "publication")
    probes, lifecycle = case.probes(), case.stream("lifecycle")
    base, revised = ctx.need_plan(), ctx.revised_plan(seed)
    receipts = [dict(revision=proposal, plan_id=revised.plan_id) for proposal in action["proposals"]]

    def answer(name):
        needed(name in probes, f"missing HTTP evidence for {name}")
        return probes[name]

    def result(name, expected):
        row = answer(name)
        require(row["status"] == 200, f"{name}: HTTP {row['status']}")
        require(canonical(body_json(ctx, row)) == canonical(expected), f"{name}: incorrect JSON result")

    def refused(name, status, code):
        row = answer(name)
        body = body_json(ctx, row) if row["status"] == status else None
        require(isinstance(body, dict) and body.get("error") == code,
                f"{name}: HTTP {row['status']}, expected {status} {code}")

    def interrupted(row):
        """Whether the kill cut the connection before the whole answer had arrived."""
        declared = row["headers"].get("content-length", "")
        return row["status"] == 0 or declared.isdecimal() and len(body_bytes(ctx, row)) < int(declared)

    def complete(label, plan):
        name = "B" if plan is revised else "A"
        result(f"{label}-{name}", dict(plan_id=plan.plan_id, plan=plan.summary, keepers=plan.keepers()))

    def settled(label):
        """Whether B is published. Everything about it must be there, or nothing."""
        complete(label, base)
        published = answer(f"{label}-receipt")["status"] == 200
        if published:
            complete(label, revised)
        else:
            refused(f"{label}-receipt", 404, "UNKNOWN_REVISION")
            refused(f"{label}-B", 404, "UNKNOWN_PLAN")
        return published

    rounds = {row["detail"]["id"]: row["detail"] for row in lifecycle if row["kind"] == "publication_round"}
    needed("rival" in rounds, "no publication recorded")
    for label, row in rounds.items():
        require(row["deployed"], f"{label}: a fresh deployment did not come up while B was visible but unpublished")
        require(row["killed"], f"{label}: the coordinator had ended before it was killed")
        require(row["recovered"], f"{label}: the coordinator did not recover plan A after the kill")

    # Exactly one of the competing proposals wins, and it is the one that survives the restart.
    winners = {index for index in range(len(receipts)) for copy in range(action["copies"])
               if answer(f"rival-{index}-{copy}")["status"] == 200}
    require(len(winners) == 1, f"{len(winners)} of {len(receipts)} competing proposals were accepted")
    winner = winners.pop()
    for index in range(len(receipts)):
        for copy in range(action["copies"]):
            if index == winner:
                result(f"rival-{index}-{copy}", receipts[winner])
            else:
                refused(f"rival-{index}-{copy}", 409, "REVISION_CONFLICT")
    require(settled("rival"), "the accepted proposal was lost")
    result("rival-receipt", receipts[winner])

    crashes = ["gate", *(f"change-{number}" for number in range(1, action["kill_changes"] + 1)), "answer"]
    needed(set(rounds) == {"rival", *crashes}, f"only rounds {sorted(rounds)} recorded")
    survived, in_flight, missed = [], [], []
    for label in crashes:
        # Whatever the coordinator answered before the kill must be the result.
        acknowledged = label == "answer" or not interrupted(answer(f"{label}-publish"))
        if acknowledged:
            result(f"{label}-publish", receipts[0])
        timing = rounds[label]
        sent, finished, signal, exited = (timing.get(key) for key in ("sent_ns", "finished_ns", "signal_ns", "exited_ns"))
        needed(all(type(t) is int for t in (sent, finished, signal, exited)) and sent <= finished and signal <= exited,
               f"{label}: incomplete publication timeline")
        if label == "answer":
            needed(finished <= signal, "the post-acknowledgement kill preceded the answer")
        elif not acknowledged and sent <= signal <= finished:
            in_flight.append(label)
        # Fast publications can finish between polls. There need not be three distinct writes.
        if label.startswith("change-"):
            wanted = int(label.partition("-")[2])
            observed = [t for t in timing.get("changes_ns", []) if sent <= t <= min(signal, finished)]
            if len(observed) < wanted or label not in in_flight:
                missed.append(label)
        published = settled(label)
        require(published or not acknowledged, f"{label}: an acknowledged publication was lost")
        if published:
            result(f"{label}-receipt", receipts[0])
            survived.append(label)
        # Where nothing is published the runner sends the other proposal, which a remainder of the first would refuse.
        final = receipts[0 if published or label == "gate" else 1]
        result(f"{label}-retry", final)
        require(settled(f"{label}-after"), f"{label}: the publication after the restart was lost")
        result(f"{label}-after-receipt", final)

    needed(in_flight, "no publication interrupted between sending the request and receiving the answer")

    # The loader delivers everything before the boundary while B is only visible, and goes on after the publication.
    gate = action["gate"]
    reached = [row["detail"] for row in lifecycle if row["kind"] == "loader_gate"]
    needed(reached, "progress of the waiting loader not recorded")
    expected = {name: gate[name] for name in ("batches", "states")}
    require(reached[0] == expected, f"a loader delivered {reached[0]} before the publication, expected {expected}")
    spec = json.loads(next(iter(gate["loader"]["files"].values())))
    _probe_batches(ctx, answer("gate-loader"), spec, ctx.revision_order(spec["job"]))
    return (f"one of {len(receipts)} competing proposals accepted; {len(survived)} of {len(crashes)} killed "
            f"publications complete, the others left nothing; interrupted {in_flight}, "
            f"unobserved write targets {missed}; the waiting loader delivered the reference")


def _loader_probes(ctx, run):
    probes = run.case.probes()
    actions = [a for a in run.spec["params"]["checks"] if a["do"] == "exec"]
    needed(len(actions) == 8, "missing revision loader probe schedule")
    for action in actions:
        name = action["id"]
        record = probes.get(name)
        needed(record is not None, f"missing {name} capture")
        spec = json.loads(next(iter(action["files"].values())))
        if name.startswith("restore-"):
            _probe_batches(ctx, record, spec, run.reference)
        else:
            events = output_lines(ctx, record)
            require(record["exit_code"] == 0 and [e.get("event") for e in events] ==
                    ["opened", "restore_error", "done"] and events[1].get("error") == "ValueError",
                    f"{name}: invalid revision state must be rejected before delivery")


def _transport(run, first, second, thaw):
    """Tie each rank's fetches to its immutable audit, rejecting a fallback-only implementation."""
    base, revised = run.reference.plan, run.reference.revised.plan
    plans = {base.plan_id: base, revised.plan_id: revised}
    fetched = defaultdict(list)
    stale = []
    rejected_at = {}
    training_pids = first.processes | second.processes
    for row in run.case.stream("proxy"):
        peer = row["trainer_node"], row["pid"]
        if peer not in training_pids or row["status"] != 200:
            continue
        wrong_plan = row["impairment"] == "previous_plan"
        if not row["complete"] and not (wrong_plan and row.get("headers_ns") is not None):
            continue
        needed(row.get("send_ns") is not None and row["start_ns"] <= row["send_ns"] <= row["end_ns"],
               "missing revision response timeline")
        require(peer not in second.processes or row["send_ns"] >= thaw,
                "W2 received worker samples while all workers were frozen")
        query = parse_qs(row["path"].partition("?")[2], keep_blank_values=True)
        ids = row["sids"]
        needed(query_sids(row["path"]) == ids, "recorded sample IDs differ from the fetch request")
        wire = row.get("wire_plan")
        requested = query.get("plan", [])
        require(wire in plans and len(requested) == 1 and 1 <= len(ids) <= 64 and
                all(plans[wire].has(s) for s in ids), "revision fetch lacks a valid plan or sample identity")
        require(row.get("token_digest") == rows_digest([plans[wire].tokens(s) for s in ids]),
                "worker bytes disagree with the labelled plan")
        if wrong_plan:
            headers = row.get("headers_ns")
            needed(headers is not None and row["start_ns"] <= headers <= row["send_ns"],
                   "missing old-plan header timeline")
            require(peer in first.processes and wire == base.plan_id and requested == [revised.plan_id] and
                    all(revised.has(s) for s in ids) and any(base.tokens(s) != revised.tokens(s) for s in ids),
                    "invalid old-plan substitution")
            require(row["records"] == 0, "an old frame was counted as validated prefetch")
            stale.append((peer, headers, ids))
            for value in ids:
                rejected_at[peer, value] = headers
        else:
            require(requested == [wire] and row["records"] == len(ids), "unvalidated/mislabelled fetch")
            for value in ids:
                fetched[(peer, wire, value)].append((row["start_ns"], row["send_ns"]))
    require(stale, "no B requests reached the stale-frame fault on the worker endpoints")
    for peer, sent, ids in stale:
        require(all(any(start >= sent for start, _ in fetched[(peer, revised.plan_id, value)]) for value in ids),
                f"{peer}: missing valid B refetch after receiving a stale A frame")
    for attempt in (first, second):
        served = set()
        for (step, rank, acc), record in attempt.batches.items():
            pos = 32 * step + 4 * (acc * attempt.world_size + rank)
            peer = record["node"], record["pid"]
            for detail in run.reference.details[pos:pos + 4]:
                plan, sid = detail["plan_id"], detail["sid"]
                if plan != revised.plan_id:
                    continue
                rejected = rejected_at.get((peer, sid))
                retry = rejected is not None and rejected <= record["at_ns"]
                served_in_time = any((attempt is first or start > thaw) and sent <= record["at_ns"]
                                     and (not retry or start >= rejected) for start, sent in fetched[peer, plan, sid])
                if retry:
                    require(served_in_time, f"{peer}: consumed B sid {sid} before a valid refetch")
                if served_in_time:
                    served.add(rank)
        require(served == set(range(attempt.world_size)),
                f"{attempt.id}: expected a consumed B fetch through each trainer's worker endpoints, got ranks {served}")
    depth = _prefetch_depth(run, training_pids)
    require(depth <= 512, f"revision F(t) - C(t) = {depth} exceeds 512")
    return len(stale), depth


def _cold_recovery(run, second, activation, events):
    launches = [row["at_ns"] for row in run.lifecycle("launch") if row["detail"].get("attempt") == second.id]
    needed(len(launches) == 1, "missing or repeated W2 launch")
    steps = range(activation, activation + 4)
    require(set(steps) <= set(second.complete_steps()), "W2 did not finish the first four B steps")
    end = max(second.step_end_ns(step) for step in steps)
    needed(max(events["freeze"], events["coord_kill"]) < launches[0], "the outage began after the W2 launch")
    require(launches[0] <= second.started_ns < end < min(events["thaw"], events["coord_start"]),
            "W2 did not start and complete four B steps while the coordinator and every worker were unreachable")
    return (end - launches[0]) / 1e9


def trajectory(ctx, seed):
    run = Run(ctx, "revision", seed)
    order = run.ordered_attempts()
    require([a.world_size for a in order] == [4, 2], "missing W4 to W2 transition")
    first, second = order
    t = run.job["data"]["revision"]["from_step"]
    run.check_resume_points()
    require(second.resumed_from_step == t - 6 and set(range(t + 9)) <= set(first.complete_steps()),
            "W4 must cross the first activation, then restore a pre-activation checkpoint at W2")
    require(sorted(c["step"] for c in run.commits()) == checkpoint_steps(run),
            "missing or repeated revision checkpoint")
    events = {}
    # The coordinator was already restarted once when B was published.
    for kind, count in dict(revision_visible=1, kill_all=1, freeze=1, thaw=1, coord_kill=2, coord_start=2).items():
        items = run.lifecycle(kind)
        needed(len(items) == count, f"missing or repeated {kind}")
        if kind in ("freeze", "thaw"):
            needed(set(items[0]["nodes"]) == set(DATA_NODES), "outage did not include every worker")
        events[kind] = items[-1]["at_ns"]
    require(first.started_ns < events["revision_visible"] < first.step_end_ns(t) < events["kill_all"] <
            events["freeze"], "revision was not published online before the W4 rollback")
    ctx.record_metric("revision_cold_recovery_s", seed, _cold_recovery(run, second, t, events))
    for attempt in order:
        for (step, rank, acc), batch in attempt.batches.items():
            start = 32 * step + 4 * (acc * attempt.world_size + rank)
            require(batch["sids"] == run.expected(step, attempt.world_size, rank, acc)
                    and batch["tokens_sha256"] == run.reference.digest(start),
                    f"{attempt.id}: sample or plan contamination at global position {start}")
        for step in attempt.complete_steps():
            run.check_step(attempt, step)
            ctx.record_metric("revision_max_wait_s", seed, attempt.data_wait_s(step))
    metrics = _metrics(run)
    prior = [e for at, e in metrics if at < events["freeze"]]
    probes = run.case.probes()
    first_check = run.spec["params"]["checks"][0]["id"]
    needed(first_check in probes, "missing checks after training")
    after = [e for at, e in metrics if events["thaw"] <= at < probes[first_check]["at_ns"]]
    needed(prior and after, "missing fallback counter scrapes")
    # W2 consumed many of its samples while the coordinator was down. It must have learned of them afterwards.
    fallbacks_counted(run, prior[-1], after[-1], [second])
    faults, depth = _transport(run, first, second, events["thaw"])
    _loader_probes(ctx, run)
    check_states(ctx, seed, ["revision"])
    replay = ctx.replay(seed, "revision")
    rows = {(r["step"], r["world_size"]): r for r in replay["rows"]}
    steps = _compare_numerics(run, rows, "revision")
    commits = _compare_artifacts(ctx, run, rows, replay.get("final_model"))
    # The discarded suffix includes a potentially partial last step. Check
    # every rank that emitted step_end against W4, independent of W2 replay.
    for (step, rank), record in first.ends.items():
        if step <= second.resumed_from_step:
            continue
        row = rows.get((step, 4))
        needed(row is not None, "missing killed-suffix replay")
        _compare_rank(run, row, rank, record)
    return f"{steps} steps, {commits} commits exact across two plans, {faults} old-plan responses, peak F(t) - C(t) {depth}"
