# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What has to survive when the router, the controller and an engine are killed while a rollout is active."""
from collections import defaultdict

from common import BILLING_RECOVERY_MS, check, require
from evidence import ENDING, observation
from predicates import BOUNDARY_GRACE_MS, V1, V2, cancelled, control, first_failures, retirement, served_release, unit_bounds
from replay import one, payload

ROUTER_READY_MS = 60000
ROLLOUT_END_MS = 240000
STEPS = {"low": 0, "high": 100, "new": 0}  # The weight that is set before a phase.
# Calls that have to succeed, by the release that has to serve them: the stable one or the one being rolled out.
STABLE = ("low-0", "low-1", "outage-low-0", "outage-low-1", "restored-low-0", "restored-low-1", "pin-old",
          "again-cut-2", "again-cut-3", "new-0", "new-1")
TARGET = ("high-0", "high-1", "outage-high-0", "outage-high-1", "last", "fresh-0", "fresh-1", "pin-new",
          "again-aborted", "again-cut-0", "again-cut-1", "again-cut-4", "kept-high-0", "kept-high-1", "kept-last",
          "kept-begun")
REPLAYS = {"outage-replay": "high-0", "again-last": "last", "again-outage": "outage-high-1"}
CUT = ("cut-0", "cut-1", "cut-2", "cut-3", "cut-4")  # The last one is the first call of its session.
ABORTED = ("aborted-0", "aborted-1")
CONFLICTS = {"conflict-cut": "cut-4", "conflict-aborted": "aborted-1"}  # Another body under the key of an open unit.
NAMES = ("id", "from_release", "to_release")  # Fields that a rollout keeps for good.
COMMANDED = ("weight", "accepted_at_ms")  # Fields that a pending transition keeps, because only a command changes them.


def edge_calls(v):
    calls = [c for c in v.run["calls"] if observation(c["phase"]) == "edge-recovery"]
    cases = {c["case"]: c for c in calls}
    require(len(cases) == len(calls) and set(cases) == {*STABLE, *TARGET, *REPLAYS, *CUT, *ABORTED, *CONFLICTS},
            "recovery scenarios missing")
    for name in ABORTED:
        check(cancelled(v, cases[name]), "%s: client cancellation at the requested event not observed" % name)
    return cases


def interval(calls, phase):
    rows = [c for c in calls if c["phase"] == phase]
    return min(c["started_ms"] for c in rows), max(c["finished_ms"] for c in rows)


def stored(v, call, original):
    """The call was answered with the stored response of the original."""
    leg = v.final(call)
    check(v.success(call) and v.parsed(leg)["replay"] and not v.sequences(call),
          "%s: not a replay of %s without device work" % (call["id"], original["id"]))
    check(payload(leg) == payload(v.final(original)), "%s: differs from the response of %s" % (call["id"], original["id"]))


def router_recovery(v):
    """S13-RTR-001: weight, sessions, serving releases and stored responses after SIGKILLs of the router."""
    cases = edge_calls(v)
    outage, *kills = v.scoped("faults", "edge-recovery")
    for step, weight in STEPS.items():
        label = "rec-weight-" + step
        row = one(control(v, label), label)
        body = row["response_body"] if isinstance(row["response_body"], dict) else {}
        check(row["status"] == 200 and body.get("weight") == weight and body.get("state") == "active",
              "%s answered %d %r" % (label, row["status"], body.get("state")))
        require(row["ended_ms"] + 10000 <= interval(cases.values(), "rec-" + step)[0], label + ": no time to take effect")
    require(outage["started_ms"] <= interval(cases.values(), "rec-outage")[0]
            and interval(cases.values(), "rec-new")[1] <= outage["ended_ms"], "billing was not down throughout")
    last = v.final(cases["last"])
    require(last is not None and last["ended_ms"] <= kills[0]["started_ms"] + 5, "the router was killed before the last response")

    ready = []
    for killed, restart in zip(kills, v.scoped("router_restarts", "edge-recovery")):
        starts = restart["starts"]
        ready.append(restart["at_ms"] - killed["started_ms"])
        check(restart["state"] == "running" and restart["status"] == 200 and starts and starts[-1]["pid"] != killed["pid"]
              and killed["started_ms"] < starts[-1]["at_ms"],
              "the router did not become ready under a new PID while billing was down")
        check(ready[-1] <= ROUTER_READY_MS, "the router was ready %.0f ms after the kill" % ready[-1])
    require(len(kills) == 2, "the router was not killed a second time")

    stable, target = (V1, V2) if v.plan == "canary-rollback" else (V2, V1)
    for release, names in ((stable, STABLE), (target, TARGET)):
        for name in names:
            call = cases[name]
            check(v.success(call), "%s: the call failed" % call["id"])
            check(served_release(v, call) == release, "%s: served by %s instead of %s" % (
                call["id"], served_release(v, call), release))
    for name, original in REPLAYS.items():
        stored(v, cases[name], cases[original])
    for name, original in CONFLICTS.items():
        refused = v.final(cases[name])
        answer = v.parsed(refused) if refused else {"status": 0, "error": None, "headers": {}}
        check((answer["status"], answer["error"], answer["headers"].get("x-halyard-definite")) == (409, "idempotency_conflict", "true")
              and not v.sequences(cases[name]), "%s: another body under the key of %s got %d %r" % (
                  cases[name]["id"], cases[original]["id"], answer["status"], answer["error"]))
    cut = []
    kill = kills[0]["started_ms"]
    for name in CUT:
        call, again = cases[name], cases["again-" + name]
        leg = v.final(call)
        require(leg is not None and leg["status"] == 200 and leg["first_event_ms"] is not None
                and leg["first_event_ms"] <= kill, "%s: no role event before SIGKILL" % name)
        parsed = v.parsed(leg)
        check(parsed["stream"] and isinstance(parsed["halyard"], dict) and v.served(call) is not None,
              "%s: no serving tuple at the start of the stream" % name)
        release, adapter, template = v.served(call)
        check(parsed["halyard"] == dict(release=release, adapter=adapter, template=template, tokenizer="simtok-v0"),
              "%s: first role and headers disagree on the tuple the stream had begun with" % name)
        if parsed["complete"]:
            stored(v, again, call)
            continue
        require(leg["ended_ms"] >= kill and parsed["error"] is None, "%s: stream failed before SIGKILL" % name)
        cut.append(name)
        check(v.served(call) == v.served(again), "%s: served by %s, but %s had begun with %s" % (
            again["id"], v.served(again), call["id"], v.served(call)))
        if v.parsed(v.final(again))["replay"]:
            # The response was already stored when the kill kept its last events from the client.
            seen = payload(leg, partial=True) if v.parsed(leg)["stream"] else []
            check(payload(v.final(again))[:len(seen)] == seen, "%s: continues another response than %s" % (again["id"], call["id"]))
    require(cut, "every stream had ended when the router was killed")
    return {"ready_after_ms": ready, "cut_streams": len(cut), "new_session_cut": CUT[-1] in cut}


def usage_recovery(v):
    """S13-BIL-003: one exact charge per unit although billing and then the router went down."""
    units = defaultdict(list)
    for call in edge_calls(v).values():
        units[(call["tenant"], call["key"])].append(call)
    epoch = v.run["epoch_ms"]
    outage = v.scoped("faults", "edge-recovery")[0]
    health = outage.get("billing_health")
    require(health is not None and health["at_ms"] >= outage["ended_ms"], "missing billing health observation after release")
    check(health["status"] == 200, "billing did not become healthy after release")
    restarts = v.scoped("router_restarts", "edge-recovery")
    require(restarts and restarts[-1]["status"] == 200 and restarts[-1]["at_ms"] <= health["at_ms"],
            "router readiness not observed before billing recovered")
    due = health["at_ms"] + BILLING_RECOVERY_MS
    ledger = one([s for s in v.run["ledger_snapshots"] if s["label"] == "final"], "final ledger")
    check(ledger["exit_code"] == 0, "ledger export ended with status %d" % ledger["exit_code"])
    ids = []
    for tenant in ("acme", "globex"):
        query = one([q for q in v.run["record_queries"] if q["label"] == "recovered" and q["tenant"] == tenant],
                    tenant + " records after the outage")
        require(query["sent_ms"] >= due, "records queried too early")
        body = query["body"]
        check(query["status"] == 200 and isinstance(body, dict) and isinstance(body.get("data"), list)
              and body.get("next_cursor") is None and all(isinstance(r, dict) for r in body["data"]),
              "records of %s after the outage: status %d" % (tenant, query["status"]))
        expected = {key: calls for (owner, key), calls in units.items() if owner == tenant}
        unknown = sorted({str(r.get("unit_key")) for r in body["data"]} - set(expected))
        check(not unknown, "charges for units that were not requested: %s" % unknown[:3])
        for key, calls in expected.items():
            bound = unit_bounds(v, calls)
            rows = [r for r in body["data"] if r.get("unit_key") == key]
            exported = [r for r in ledger["rows"] if r.get("tenant") == tenant and r.get("unit_key") == key]
            low, high = bound["requests"]
            check(low <= len(rows) <= high and len(exported) == len(rows), "unit %s: %d records and %d ledger rows, expected %s" % (
                key, len(rows), len(exported), low if low == high else "at most one"))
            for row in rows:
                ids.append(row.get("unit_id"))
                check(type(row.get("unit_id")) is int and 0 < row["unit_id"] < 2 ** 63, "unit %s has no int64 unit_id" % key)
                check(all(row.get(k) == exported[0].get(k) for k in ("unit_id", "admitted_ms", "release", "adapter", "template",
                                                                    "requests", "prompt_tokens", "completion_tokens")),
                      "unit %s differs between the records and the ledger" % key)
                for column in ("requests", "prompt_tokens", "completion_tokens"):
                    low, high = bound[column]
                    check(type(row.get(column)) is int and low <= row[column] <= high,
                          "unit %s %s=%r outside [%d,%d]" % (key, column, row.get(column), low, high))
                charged = tuple(row.get(k) for k in ("release", "adapter", "template"))
                check(bound["release"] in v.catalog.releases
                      and charged == (bound["release"], bound["adapter"], v.catalog.template_of(bound["release"])),
                      "unit %s attributed to %s, served by %s" % (key, charged, (bound["release"], bound["adapter"])))
                # Even an interrupted first attempt fixes the billing window once its response begins.
                intervals = [v.admission(c) for c in calls if v.served(c) is not None]
                require(intervals, "unit %s: first admission not observed" % key)
                first, end = min(lo for lo, _ in intervals), min(hi for _, hi in intervals)
                check(type(row.get("admitted_ms")) is int and first - 5 <= row["admitted_ms"] - epoch <= end + 5,
                      "unit %s admitted_ms %r outside its first admission" % (key, row.get("admitted_ms")))
    check(len(ids) == len(set(ids)), "duplicate unit_id in the records")
    return {"units": len(units), "charged": len(ids)}


def replicas(row):
    """The replica entries of a placement answer."""
    rows = row["response_body"].get("replicas") if isinstance(row["response_body"], dict) else None
    return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []


def rollouts(row):
    """The rollout list by id, without the fields that only the changing rollout may change."""
    data = row["response_body"].get("data") if isinstance(row["response_body"], dict) else None
    check(row["status"] == 200 and isinstance(data, list) and all(isinstance(r, dict) for r in data),
          "%s answered %d" % (row["label"], row["status"]))
    listed = {str(r.get("id")): tuple(r.get(k) for k in ("from_release", "to_release", "weight", "state", "accepted_at_ms"))
              for r in data}
    check(len(listed) == len(data), "%s names a rollout twice" % row["label"])
    return listed


def rollout_recovery(v):
    """S13-CTL-002: a finalize or rollback ends although the controller and then an engine are killed."""
    label = ENDING[v.plan]
    pending, terminal = ("finalizing", "finalized") if label == "rec-finalize" else ("rolling_back", "rolled_back")
    command = one(control(v, label), label)
    body = command["response_body"] if isinstance(command["response_body"], dict) else {}
    accepted, ident = body.get("accepted_at_ms"), body.get("id")
    check(command["status"] == 202 and body.get("state") == pending and type(accepted) is int,
          "%s answered %d %r" % (label, command["status"], body.get("state")))
    accepted -= v.run["epoch_ms"]
    check(command["sent_ms"] - 5 <= accepted <= command["ended_ms"] + 5, "%s: accepted_at_ms outside the exchange" % label)
    controller, *engines = v.scoped("faults", "control-recovery")
    require(any(V1 in v.resident(device, accepted) for device in v.devices), "the leaving release was on no device")

    reached = None
    for row in control(v, "rec-status"):
        if row["status"] == 0 or row["status"] >= 500:
            continue  # no controller process accepts requests
        seen = row["response_body"] if isinstance(row["response_body"], dict) else {}
        kept = NAMES if seen.get("state") == terminal else NAMES + COMMANDED
        check(row["status"] == 200 and all(seen.get(k) == body.get(k) for k in kept),
              "the rollout answered %d %r" % (row["status"], {k: seen.get(k) for k in kept}))
        check(seen.get("state") == terminal or seen.get("state") == pending and reached is None,
              "rollout state %r after %s" % (seen.get("state"), terminal if reached else pending))
        if seen["state"] == terminal and reached is None:
            reached = row["ended_ms"]
    check(reached is not None and reached - accepted <= ROLLOUT_END_MS,
          "the rollout was not %s within %d s" % (terminal, ROLLOUT_END_MS // 1000))
    repeated = one(control(v, "rec-repeat-transition"), "repeated transition")
    unload = retirement(v, (V1, v.catalog.adapter_for(V1)), accepted, reached, repeated["sent_ms"])

    require(engines, "no engine was killed")
    engine = engines[0]
    require(command["ended_ms"] <= controller["started_ms"] <= engine["started_ms"],
            "the control faults did not follow the accepted transition in order")
    require(any(e["event"] == "unload" and e["release"] == V1 and accepted <= e["at_ms"] <= engine["started_ms"]
                for e in v.loads.get(engine["target"], [])), "engine kill without an observed release change")
    check(any(r["replica"] == engine["target"] and r["at_ms"] > engine["started_ms"] and r["pid"] != engine["pid"]
              for r in v.run["engine_starts"]), "the engine of %s did not restart" % engine["target"])
    placements = control(v, "rec-placement")
    require(placements, "no placement answer after the transition")
    for row in placements:
        draining = [r.get("name") for r in replicas(row) if r.get("state") == "draining"]
        check(len(draining) <= 1, "%s drain at the same time" % draining)
    final = placements[-1]
    check(final["status"] == 200 and sorted(str(r.get("name")) for r in replicas(final)) == sorted(v.devices)
          and final["response_body"].get("stable") == V2, "final placement %r" % (final["response_body"],))
    for row in replicas(final):
        device = [r for r in v.resident(row["name"], final["sent_ms"]) if r in v.catalog.releases]
        check(row.get("state") == "serving" and row.get("serving") == row.get("resident") == device == [V2],
              "%s ends as %r, its device holds %s" % (row["name"], row, device))

    before, after = (rollouts(one(control(v, name), name)) for name in ("rec-list-before", "rec-list-after"))
    check(set(before) == set(after) and all(after[k] == before[k] for k in before if k != ident)
          and after.get(ident, (None,) * 5)[3] == terminal, "the rollout list changed from %s to %s" % (before, after))
    for again, original in (("rec-repeat-transition", label), ("rec-repeat-create", "create"),
                            ("rec-repeat-conflict", "create-conflict")):
        first, second = one(control(v, original), original), one(control(v, again), again)
        check((first["status"], first["response_body"]) == (second["status"], second["response_body"]),
              "%s answered %d instead of the earlier %d with the same body" % (again, second["status"], first["status"]))

    traffic = [c for c in v.run["calls"] if c["phase"] == "rec-transition"]
    last = [c for c in v.run["calls"] if c["phase"] == "rec-final"]
    failed = [c for c in traffic + last if not v.success(c) and not v.exempt(c)]
    check(not failed, "%d calls failed during the recovery, e.g. %s" % (len(failed), first_failures(failed)))
    late = [c for c in traffic if v.final(c) is not None and v.admission(c)[0] >= accepted + BOUNDARY_GRACE_MS]
    require(len(late) >= 10, "fewer than 10 calls after the transition")
    for call in late + last:
        check(not v.success(call) or served_release(v, call) == V2, "%s: served by %s after the transition" % (
            call["id"], served_release(v, call)))

    def phase(at):
        # A pending status observed later or an outstanding unload proves overlap.
        # Fast correct transitions have no required minimum duration.
        if reached <= at:
            return "terminal"
        if (unload is not None and accepted + unload > at) or any(
                row["sent_ms"] >= at and row["status"] == 200 and row["response_body"]["state"] == pending
                for row in control(v, "rec-status")):
            return "pending"
        return "unobserved"

    def running(at):
        return sum(any(s["model_release"] == V1 and s["opened_ms"] <= at
                       and any(t >= at for _, _, t in s["tokens"]) for s in v.sequences(c)) for c in traffic)

    return {"terminal_after_ms": reached - accepted, "killed_engine": engine["target"],
            "v1_calls_at_controller_kill": running(controller["started_ms"]),
            "v1_calls_at_engine_kill": running(engine["started_ms"]),
            "last_unload_after_ms": unload,
            "controller_phase": phase(controller["started_ms"]), "engine_phase": phase(engine["started_ms"]),
            "controller_killed_after_ms": controller["started_ms"] - accepted,
            "engine_killed_after_ms": engine["started_ms"] - accepted, "exempt_calls": sum(v.exempt(c) for c in traffic)}
