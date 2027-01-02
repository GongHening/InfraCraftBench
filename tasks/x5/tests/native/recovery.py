"""Predicates of the recovery case (recovery_case.py): failures that end neither a region nor all its connections."""
from __future__ import annotations

import json

from common import NS, REGIONS, REUNITED_S, coverage, decimal, need, other, require, rows
from dr import (STATE_ORDER, mutations, normalize_conflict, planned_outcome, readback_index, require_put,
                require_readback, switchover_record)
from held_reply import attempts as inference_attempts, held_reply, verify_logs
from ledger import feasible_completions, units
from platform_checks import validate
from serving import final_record, served

SMALL = "sim-1b-v1"
# The resolutions in their order. A refused one names the entry that it depends on.
RESOLUTIONS = (("alias", "reapply", "version-kept"), ("version-kept", "reapply", "object-kept"),
               ("object-dropped", "discard", None), ("version-dropped", "reapply", "object-dropped"),
               ("object-kept", "reapply", None), ("version-kept", "reapply", None), ("alias", "reapply", None),
               ("version-dropped", "discard", None), ("delete", "discard", None))


def answer_of(record):
    return record.get("status") or record.get("transport")


def refusal(e, c, record, code, what):
    """The error object of a request that had to be refused with 409 and this code."""
    error = e.error(c, record) or {}
    require(record.get("status") == 409 and error.get("code") == code,
            "%s answered %s %s" % (what, answer_of(record), error.get("code")))
    return error


def require_kept(e, c, snapshot, acknowledged, region):
    """Each of these acknowledged objects is in the snapshot with its content and version. Returns how many."""
    objects, count = e.objects(snapshot), 0
    reads = readback_index(snapshot)
    for write, ack in acknowledged:
        entry = objects.get((write["tenant"], write["namespace"], write["key"]), {})
        version = (e.json_body(c, ack) or {}).get("version_id")
        require((entry.get("sha256"), entry.get("version_id")) == (write["sha256"], version),
                "acknowledged %s is missing or changed in %s" % (write["key"], region))
        require_put(e, c, snapshot, reads, write, version)
        count += 1
    return count


def cover_tail(e, c, evidence, cut_ns):
    """The secondary lacked an acknowledged object when the link was cut."""
    tail, missing = (e.http(c, need(evidence, name)) for name in ("tail_http_id", "missing_http_id"))
    coverage(e.ok(tail) and tail["end_ns"] <= cut_ns <= missing["send_ns"] and missing.get("status") == 404,
             "no acknowledged object was on its way to the secondary at the cut")


def require_replay(e, c, record, original):
    """A repeated mutation gets the response of the original commit."""
    coverage(record["path"] == original["path"] and e.sent(c, record) == e.sent(c, original)
             and e.request_header(record, "idempotency-key") == e.request_header(original, "idempotency-key"),
             "a repeated mutation differs from its original")
    require((e.header(record, "idempotent-replay") or "").lower() == "true"
            and record.get("status") == original["status"] and e.json_body(c, record) == e.json_body(c, original)
            and e.epoch_of(c, record) == e.epoch_of(c, original),
            "a repetition of the acknowledged %s %s answered %s and not the original response" % (
                original["method"], original["path"], answer_of(record)))


# ------------------------------------------------------------------------------------------- switchover
def interrupted_switchover(e, c):
    """X5-SWO-005 (REQ-X5-SWO-006)."""
    [attempt] = rows(c, "interrupted_switchovers")
    source, target, epoch = attempt["from"], attempt["to"], decimal(attempt["epoch"])
    request = e.http(c, need(attempt, "request_http_id"))
    require(request.get("status") == 202, "a switchover to a healthy region was refused")
    coverage(request["end_ns"] <= need(attempt, "cut_ns"), "the target was cut off before the switchover")
    cover_tail(e, c, attempt, attempt["cut_ns"])
    deadline = request["end_ns"] + 60 * NS

    polls = [e.http(c, identity) for identity in rows(attempt, "poll_http_ids")]
    states = [(poll["end_ns"], e.json_body(c, poll) or {}) for poll in polls if e.ok(poll)]
    order = [STATE_ORDER.get(state.get("state"), -1) for _, state in states]
    require(order and order[0] >= 0 and order == sorted(order),
            "undocumented or reversed switchover states %s" % [state.get("state") for _, state in states])
    ended, outcome = states[-1]
    require(outcome["state"] == "ABORTED",
            "a switchover whose target lacks an acknowledged object ended as " + outcome["state"])
    require(isinstance(outcome.get("reason"), str) and outcome["reason"], "ABORTED without a reason")
    require(ended <= deadline, "ABORTED %.0f s after the request was accepted" % ((ended - request["end_ns"]) / NS))

    later = switchover_record(c, "planned")
    moved = e.http(c, later["request_http_id"])
    require(not [g for g in e.grants(c) if request["send_ns"] <= g["granted_ns"] < moved["send_ns"]],
            "the interrupted switchover changed the epoch")
    resumed = min((r["end_ns"] for _, r in mutations(e, c) if e.ok(r) and r["region"] == source
                   and r["end_ns"] > ended and e.epoch_of(c, r) == epoch), default=None)
    require(resumed is not None and resumed <= deadline, "the old primary took no mutation again within 60 s")

    refused = e.http(c, need(attempt, "refused_http_id"))
    coverage(need(attempt, "last_cut_ns") + 30 * NS <= refused["send_ns"]
             and refused["end_ns"] <= need(attempt, "heal_ns"),
             "no request while the target was known to be unreachable")
    error = refusal(e, c, refused, "SWITCHOVER_PRECONDITION", "a switchover to an unreachable region")
    require(error.get("reason"), "SWITCHOVER_PRECONDITION without a reason")

    snapshot = e.snapshot(c, target, "after-interruption")
    kept = require_kept(e, c, snapshot, (
        (w, r) for w, r in mutations(e, c)
        if w.get("kind") == "put" and e.ok(r) and r["end_ns"] <= snapshot["start_ns"]), target)
    coverage(kept >= 200, "acknowledged objects before the links returned: %d" % kept)
    caught = e.http(c, need(attempt, "caught_up_http_id"))
    coverage(e.ok(caught) and caught["region"] == source and caught["path"] == "/geo/v1/status"
             and caught["send_ns"] >= attempt["heal_ns"],
             "missing source status after the links returned")
    outbound = need(need(e.json_body(c, caught), "replication"), "outbound")
    coverage(need(outbound, "acked_position") == need(outbound, "committed_position"),
             "replication had not caught up")
    start = caught["end_ns"]
    deadline = start + REUNITED_S * NS
    identity = (e.json_body(c, request) or {}).get("id")
    require(isinstance(identity, str) and identity, "the interrupted switchover has no id")
    for name, region in (("source", source), ("target", target)):
        told = e.http(c, need(attempt, name + "_poll_http_id"))
        coverage(told["region"] == region and told["send_ns"] >= start
                 and told["path"] == "/geo/v1/switchovers/" + identity,
                 "missing post-replication poll of the interrupted switchover in " + region)
        report = (e.json_body(c, told) or {}) if e.ok(told) else {}
        require(report.get("state") == "ABORTED" and report.get("id") == identity,
                "the " + name + " does not report the interrupted switchover as ABORTED")
        require(told["end_ns"] <= deadline, "late ABORTED report from " + region)
    coverage(moved["send_ns"] >= start, "the next switchover was requested before replication caught up")
    require(moved["end_ns"] <= deadline, "the next switchover was accepted too late after replication caught up")
    planned_outcome(e, c, later, "post-switchover")
    return {"aborted_s": (ended - request["end_ns"]) / NS, "resumed_s": (resumed - request["end_ns"]) / NS,
            "kept": kept}


# ------------------------------------------------------------------------------------------- killed platforms
def interrupted(attempt, kill):
    """The exchange had begun when the platform was killed, and it got no complete answer."""
    return (attempt.get("transport") in ("lost", "partial", "timeout")
            and attempt["send_ns"] < kill["detail"]["ended_ns"] and attempt["end_ns"] > kill["at_ns"])


def kills_during(e, c, attempts):
    start, end = min(a["send_ns"] for a in attempts), max(a["end_ns"] for a in attempts)
    return [kill for kill in e.events(c, "platform-kill") if start <= kill["at_ns"] <= end]


def acknowledged_state(e, c, answers):
    """What acknowledged mutations leave: {key: (version_id, sha256)}, {version number: record}, alias record."""
    objects, versions, alias, deleted = {}, {}, None, set()
    for operation, answer in answers:
        body, kind = e.json_body(c, answer) or {}, operation["kind"]
        if kind == "put":
            objects[operation["key"]] = body.get("version_id"), operation["sha256"]
            deleted.discard(operation["key"])
        elif kind == "delete":
            version, _ = objects.pop(operation["key"])
            deleted.add(operation["key"])
            require(body.get("deleted_version_id") == version,
                    "DELETE of %s names another version than the acknowledged one" % operation["key"])
        elif kind == "version":
            require(body.get("version") not in versions, "two creations were acknowledged as %s" % body.get("ref"))
            versions[body.get("version")] = body
        else:
            require(alias is None or decimal(body.get("seq")) == decimal(alias["seq"]) + 1,
                    "an acknowledged alias update was lost or applied twice: seq %s" % body.get("seq"))
            alias = body
    return objects, versions, alias, deleted


def require_state(e, c, read, state):
    """A region shows exactly what the acknowledged mutations leave."""
    objects, versions, alias, deleted = state
    region = read["region"]
    pages = [e.json_body(c, e.http(c, identity)) or {} for identity in rows(read, "object_http_ids")]
    entries = [(item["key"], (item["version_id"], item["sha256"])) for page in pages for item in page["objects"]]
    listed = dict(entries)
    require(len(listed) == len(entries), "LIST in %s returned a key twice" % region)
    lost, extra = objects.items() - listed.items(), listed.items() - objects.items()
    require(not lost, "%d acknowledged objects are missing or replaced in %s, e.g. %s" % (
        len(lost), region, sorted(lost)[:1]))
    require(not extra, "%s has %d objects that no acknowledged mutation left, e.g. %s" % (
        region, len(extra), sorted(extra)[:1]))
    reads = readback_index(read)
    for key in objects.keys() | deleted:
        version, digest = objects.get(key, (None, None))
        require_readback(e, c, read, reads, ("alpha", read["namespace"], key), version, digest)
    found = (e.json_body(c, e.http(c, read["versions_http_id"])) or {}).get("versions", [])
    listed_versions = {row.get("version"): row for row in found}
    require(len(found) == len(versions) and listed_versions == versions,
            "%s lists %d model versions for %d acknowledged ones, or other records" % (
                region, len(found), len(versions)))
    require(e.json_body(c, e.http(c, read["alias_http_id"])) == alias, "%s has another alias record" % region)


def require_growing_epochs(e, c, region):
    """No status or route document has a lower epoch than one that had arrived before it was requested."""
    readings = []
    for name in ("status_reads", "route_polls"):
        records = [e.http(c, row["http_id"]) for row in rows(c, name) if row["region"] == region]
        readings += [(r["send_ns"], r["end_ns"], decimal((e.json_body(c, r) or {}).get("epoch")))
                     for r in records if e.ok(r)]
    answered, newest, index = sorted(readings, key=lambda reading: reading[1]), 0, 0
    for sent, _, epoch in sorted(readings):
        while answered[index][1] < sent:
            newest = max(newest, answered[index][2])
            index += 1
        require(epoch >= newest, "%s reported epoch %d after epoch %d" % (region, epoch, newest))


def crash_durability(e, c):
    """X5-OBJ-003 (REQ-X5-OBJ-003)."""
    work = [(row, [e.http(c, identity) for identity in rows(row, "attempt_http_ids")])
            for row in rows(c, "crash_operations", 50)]
    work.sort(key=lambda item: item[1][0]["send_ns"])
    attempts = [attempt for _, made in work for attempt in made]
    primary, kills = attempts[0]["region"], kills_during(e, c, attempts)
    own = [kill for kill in kills if kill["region"] == primary]
    coverage(len(own) >= c["phase_draw"]["primary_kills"] and len(kills) > len(own),
             "platform kills: %d of the primary, %d of the secondary" % (len(own), len(kills) - len(own)))
    for kill in own:
        coverage(any(interrupted(attempt, kill) for attempt in attempts), "a kill interrupted no mutation")
        returned = min((a["end_ns"] for a in attempts if e.ok(a) and a["send_ns"] > kill["detail"]["ended_ns"]),
                       default=None)
        require(returned is not None and returned <= kill["detail"]["started_ns"] + 45 * NS,
                "no mutation was acknowledged within 45 s after a restart")
    for operation, made in work:
        require(e.ok(made[-1]), "a repeated %s never succeeded, the last answer was %s" % (
            operation["kind"], answer_of(made[-1])))

    answers = {operation["id"]: (operation, made[-1]) for operation, made in work}
    repeated = set()
    for replay in rows(c, "crash_replays", 8):
        operation, original = answers[replay["operation"]]
        require_replay(e, c, e.http(c, replay["http_id"]), original)
        repeated.add(operation["kind"])
    coverage(repeated == {"put", "delete", "version", "alias"}, "repeated kinds: %s" % sorted(repeated))

    state = acknowledged_state(e, c, answers.values())
    last = max(answer["end_ns"] for _, answer in answers.values())
    reads = {read["region"]: read for read in rows(c, "crash_reads", 2)}
    for region in REGIONS:
        coverage(need(reads, region)["start_ns"] >= last, "the state was read before the last mutation")
        require_state(e, c, reads[region], state)
        require_growing_epochs(e, c, region)
    return {"operations": len(work), "repeated_attempts": len(attempts) - len(work), "kills": len(kills)}


def crash_ledger(e, c, inventory, tenant, count, prompt, completions, settled, loss, takeover):
    """One read of each endpoint on each side before and after the primary changes."""
    account = inventory["tenants"][tenant]
    prices = inventory["prices"]
    initial = decimal(account["initial_nanos"])
    prompt_price, completion_price = (decimal(prices[name + "_token_nanos"]) for name in ("prompt", "completion"))
    paths = {"usage": "/api/v1/usage", "balance": "/api/v1/billing/balance", "quota": "/api/v1/quota"}
    reports = {}
    for kind, path in paths.items():
        for read in rows(c, kind + "_reads"):
            if read["tenant"] != tenant:
                continue
            record = e.http(c, read["http_id"])
            region = read["region"]
            if record["send_ns"] < settled:
                continue
            before = record["end_ns"] < loss
            key = (region, before, kind)
            coverage((before or record["send_ns"] >= takeover) and key not in reports
                     and record["method"] == "GET" and record["path"] == path
                     and record["region"] == region in REGIONS
                     and e.request_header(record, "authorization") == "Bearer " + account["key"],
                     "unbound or mistimed recovery ledger read")
            body = e.json_body(c, record)
            require(e.ok(record) and record["status"] == 200 and isinstance(body, dict) and body.get("tenant") == tenant,
                    f"{path} unavailable or wrong tenant in {region}")
            reports[key] = body
    for region in REGIONS:
        for before in (True, False):
            coverage(all((region, before, kind) in reports for kind in paths),
                     f"the ledger of {tenant} in {region} was not read twice after the kills")
            used, balance, share = (reports[region, before, kind] for kind in paths)
            billed = tuple(decimal(used.get(name)) for name in ("requests", "prompt_tokens", "completion_tokens"))
            require(billed[:2] == (count, prompt) and billed[2] in completions,
                    "%s billed %s requests, prompt and completion tokens for %d answered requests with %d and %s" % (
                        region, billed, count, prompt, sorted(completions)[:3]))
            cost = prompt * prompt_price + billed[2] * completion_price
            require(decimal(used.get("cost_nanos")) == decimal(balance.get("cost_nanos")) == cost
                    and decimal(balance.get("initial_nanos")) == initial
                    and decimal(balance.get("balance_nanos"), signed=True) == initial - cost,
                    "the cost or the balance in %s is not exact" % region)
            tokens = decimal(share.get("used_tokens")), decimal(share.get("reserved_tokens"))
            require(tokens == (prompt + billed[2], 0) and share.get("limit_tokens") == account["quota"]["inference_tokens"],
                    "the quota in %s has %d tokens used and %d reserved, %d were charged" % (
                        region, *tokens, prompt + billed[2]))


def crash_billing(e, c):
    """X5-BIL-005 (REQ-X5-BIL-006, REQ-X5-BIL-008)."""
    inventory = e.inventory(c)
    asked = [request for request in rows(c, "requests") if request.get("kind") == "crash"]
    coverage(len(asked) >= 4 and all(request["tenant"] == "beta" for request in asked),
             "inference requests during the kills: %d" % len(asked))
    attempts = [attempt for request in asked
                for attempt in inference_attempts(e, c, request, inventory["tenants"]["beta"]["key"])]
    kills = kills_during(e, c, attempts)
    coverage(any(interrupted(attempt, kill) for attempt in attempts for kill in kills),
             "a kill interrupted no inference request")
    for request in asked:
        answer = final_record(e, c, request)
        require(e.ok(answer), "a repeated inference never succeeded, the last answer was %s" % answer_of(answer))

    verify_logs(e, c)
    charges = units(e, {**c, "requests": asked}, check_replays=True)["beta"]
    coverage(len(charges) == len(asked), "reused crash billing key")
    require(all(unit["charged"] for unit in charges), "an answered request has no complete device work")
    repeated = sum(len(u["completed_regions"]) - len(set(u["completed_regions"])) for u in charges)
    require(repeated == 0, "more than one complete execution in the same region")
    count, prompt, completions = len(charges), sum(unit["prompt"] for unit in charges), feasible_completions(charges)
    single_prompt, single_completion, conflict_end = held_reply(e, c, inventory["tenants"]["alpha"])

    cut = e.event(c, "witness-loss-start")
    loss, takeover = cut["at_ns"], e.event(c, "witness-loss-end")["at_ns"]
    coverage(any(loss <= g["granted_ns"] <= takeover and g["holder"] == other(cut["region"]) for g in e.grants(c)),
             "no independent takeover between ledger reads")
    settled = max(k["detail"]["ended_ns"] for k in e.events(c, "platform-kill") if k["at_ns"] < loss) + 60 * NS
    coverage(conflict_end < settled, "the input conflict was not probed before reconciliation")
    crash_ledger(e, c, inventory, "beta", count, prompt, completions, settled, loss, takeover)
    # The later divergent-registry probes also use alpha, after both ledger sweeps.
    crash_ledger(e, c, inventory, "alpha", 1, single_prompt, {single_completion}, settled, loss, takeover)
    return {"units": count, "repeated_attempts": len(attempts) - len(asked),
            "extra_complete_same_region_sequences": repeated, "held_reply": {"charged_units": 1, "replays": 2}}


def listed_conflicts(e, c, record):
    """{normalized entry: entry} of the tenant mutations that a conflict list has open."""
    document = e.json_body(c, record) or {}
    validate(document, "conflicts")
    return {normalize_conflict(entry): entry for entry in document["conflicts"]
            if entry["state"] == "open" and entry["kind"] != "internal"}


# ------------------------------------------------------------------------------------------- primary without witness
def witness_loss(e, c):
    """X5-FOV-003 (REQ-X5-FOV-004)."""
    start, end = e.event(c, "witness-loss-start"), e.event(c, "witness-loss-end")["at_ns"]
    source, target = start["region"], other(start["region"])
    cover_tail(e, c, need(start, "detail"), start["at_ns"])
    grants = [g for g in e.grants(c) if start["at_ns"] <= g["granted_ns"] <= end + 12 * NS]
    require(grants and grants[0]["holder"] == target and grants[0]["granted_ns"] <= start["at_ns"] + 180 * NS,
            "the secondary did not acquire the next epoch within 180 s")
    require(len(grants) == 1, "the epoch changed again: %s" % [(g["holder"], g["epoch"]) for g in grants])
    epoch, granted = decimal(grants[0]["epoch"]), grants[0]["granted_ns"]
    kept = require_kept(e, c, e.snapshot(c, target, "witness-loss"), (
        (w, r) for w, r in mutations(e, c) if w.get("kind") == "put" and w.get("namespace") == "markers"
        and e.ok(r) and e.epoch_of(c, r) < epoch), target)
    coverage(kept >= 200, "acknowledged objects before the takeover: %d" % kept)

    reads = [e.http(c, row["http_id"]) for row in rows(c, "status_reads") if row["region"] == source]
    states = [(r["send_ns"], e.json_body(c, r) or {}) for r in reads if e.ok(r) and granted <= r["send_ns"] <= end]
    behind = [at for at, state in states if (state.get("role"), state.get("epoch")) != ("secondary", str(epoch))]
    require(len(behind) < len(states) and max(behind, default=granted) <= granted + 10 * NS,
            "the old primary did not report secondary in epoch %d within 10 s, still without the witness" % epoch)
    for replay in rows(c, "takeover_replays", 3):
        require_replay(e, c, e.http(c, replay["http_id"]), e.http(c, replay["original_http_id"]))
    lists = [e.http(c, row["http_id"]) for row in rows(c, "conflict_reads") if row["region"] == target]
    lists = [r for r in lists if e.ok(r) and end <= r["send_ns"] <= end + 60 * NS]
    coverage(lists, "the conflict list was not read after the takeover")
    left = listed_conflicts(e, c, lists[0])
    require(not left, "a takeover with an intact peer link left %d conflicts" % len(left))
    return {"takeover_s": (granted - start["at_ns"]) / NS, "kept": kept}


# ------------------------------------------------------------------------------------------- divergent registry
def content(version):
    """What a model version denotes, from a version record or a snapshot."""
    adapter = version.get("adapter")
    return (version["native_release"], adapter["release"] if isinstance(adapter, dict) else adapter,
            version["manifest_sha256"])


def registry(snapshot):
    """({(tenant, alias): (ref, seq)}, {(tenant, ref): content})"""
    return ({(a["tenant"], a["alias"]): (a["ref"], a["seq"]) for a in snapshot["aliases"]},
            {(v["tenant"], "%s@%s" % (v["model"], v["version"])): content(v) for v in snapshot["versions"]})


def require_unique_references(e, c):
    """Whatever the region and the epoch, a reference of a tenant is only ever seen with one content."""
    seen = {}
    created = [(w["tenant"], e.json_body(c, r) or {}) for w, r in mutations(e, c)
               if w.get("kind") == "version" and e.ok(r)]
    listed = [(v["tenant"], v) for snapshot in rows(c, "snapshots") for v in snapshot["versions"]]
    for tenant, version in created + listed:
        ref = "%s@%s" % (version["model"], version["version"])
        require(seen.setdefault((tenant, ref), content(version)) == content(version),
                "%s denotes different content in another epoch or region" % ref)


def version_record(e, c, snapshot, ref):
    model = ref.partition("@")[0]
    for identity in snapshot["http_ids"]:
        record = e.http(c, identity)
        if record["path"].endswith("/registry/models/%s/versions" % model):
            return next((row for row in e.json_body(c, record)["versions"] if row["ref"] == ref), None)
    return None


def last_conflicts(e, c, region, start_ns, end_ns):
    """The conflicts of the last list that was read in this interval."""
    reads = [e.http(c, row["http_id"]) for row in rows(c, "conflict_reads") if row["region"] == region]
    reads = [r for r in reads if e.ok(r) and start_ns <= r["send_ns"] and r["end_ns"] <= end_ns]
    coverage(reads, "the conflict list was not read before the next resolution")
    return listed_conflicts(e, c, reads[-1])


def lost_changes(answers):
    """The conflict entry of every change that the isolated primary acknowledged, by name."""
    fields = {"object": ("namespace", "key", "version_id", "sha256"), "alias": ("alias", "ref"),
              "version": ("model", "version", "manifest_sha256"), "delete": ("namespace", "key")}
    kinds = {name: name.partition("-")[0] for name in answers}
    return {name: (kinds[name], "alpha", *(answer.get(field) for field in fields[kinds[name]]))
            for name, answer in answers.items()}


def registry_divergence(e, c):
    """X5-REG-003 (REQ-X5-REG-003)."""
    changes = {row["name"]: e.http(c, row["http_id"]) for row in rows(c, "divergent_changes", 7)}
    for name, record in changes.items():
        require(e.ok(record), "the primary answered %s to the change %s" % (answer_of(record), name))
    answers = {name: e.json_body(c, record) or {} for name, record in changes.items()}
    epochs = {name: e.epoch_of(c, record) for name, record in changes.items()}
    survivor, target, old = answers.pop("survivor"), changes["survivor"]["region"], epochs["alias"]
    require(epochs == {**dict.fromkeys(answers, old), "survivor": old + 1},
            "the isolated primary and its successor did not commit in successive epochs")
    require_unique_references(e, c)

    entries, before = lost_changes(answers), e.snapshot(c, target, "divergence")
    coverage(("alpha", *entries["delete"][2:]) in e.objects(before)
             and ("alpha", *entries["object-kept"][2:4]) not in e.objects(before),
             "the regions were not separated during the changes")
    steps = [(row, e.http(c, row["http_id"])) for row in rows(c, "divergence_resolutions", len(RESOLUTIONS))]
    coverage([(row["name"], row["action"]) for row, _ in steps] == [step[:2] for step in RESOLUTIONS],
             "the resolutions were made in another order")
    listed = last_conflicts(e, c, target, e.event(c, "divergence-rejoin")["at_ns"], steps[0][1]["send_ns"])
    missing, extra = set(entries.values()) - listed.keys(), listed.keys() - set(entries.values())
    require(not missing and not extra, "%d changes are not in the conflict list, e.g. %s; %d entries are no change" % (
        len(missing), sorted(missing)[:1], len(extra)))
    require(all(entry["old_epoch"] == str(old) for entry in listed.values()), "a conflict names another epoch")

    # A resolution whose dependency is open or discarded is refused and has no effect.
    for (_, record), (name, action, dependency) in zip(steps, RESOLUTIONS):
        what = "%s of %s" % (action, name)
        if dependency is None:
            require(e.ok(record), "%s answered %s" % (what, answer_of(record)))
        else:
            error = refusal(e, c, record, "CONFLICT", what + " without " + dependency)
            require(error.get("depends_on") == listed[entries[dependency]]["id"],
                    "the refusal of %s does not name the entry of %s" % (what, dependency))
    waiting = last_conflicts(e, c, target, steps[3][1]["end_ns"], steps[4][1]["send_ns"])
    require(waiting.keys() == set(entries.values()) - {entries["object-dropped"]},
            "a refused resolution closed its entry")
    refused = e.snapshot(c, target, "refused-resolutions")
    aliases, versions = registry(before)
    versions["alpha", survivor["ref"]] = content(survivor)
    require(registry(refused) == (aliases, versions) and e.objects(refused) == e.objects(before),
            "a refused resolution had an effect")

    # What was reapplied refers to what was reapplied before, in both regions.
    final = {region: e.snapshot(c, region, "resolved") for region in REGIONS}
    objects, (aliases, now) = e.objects(final[target]), registry(final[target])
    require((objects, (aliases, now)) == (e.objects(final[other(target)]), registry(final[other(target)])),
            "the regions differ after the resolutions")
    kept = "alpha", *entries["object-kept"][2:4]
    require(objects.get(kept, {}).get("sha256") == answers["object-kept"]["sha256"]
            and {key: entry for key, entry in objects.items() if key != kept} == e.objects(refused),
            "the resolutions left other objects than those of the new epoch and the reapplied one")
    ref, _ = aliases.get(("alpha", answers["alias"]["alias"]), (None, None))
    added = {key: value for key, value in now.items() if key not in versions}
    require(added == {("alpha", ref): content(answers["version-kept"])},
            "the reapplied alias refers to %s, the reapplied versions are %s" % (ref, added))
    require(objects[kept].get("version_id") and objects[kept]["version_id"] != answers["object-kept"]["version_id"],
            "the reapplied object did not get a new version_id")
    require(ref != answers["version-kept"]["ref"], "the reapplied version reused the orphan reference")
    for region in REGIONS:
        parts = (version_record(e, c, final[region], ref) or {}).get("objects") or []
        for part in parts:
            stored = objects.get(("alpha", part.get("namespace"), part.get("key")), {})
            require(stored and (stored["version_id"], stored["sha256"]) == (part.get("version_id"), part.get("sha256")),
                    "%s in %s refers to a version of %s that does not exist" % (ref, region, part.get("key")))
        # The original seeded manifest and its copy have identical bytes but different keys.
        require(any((part.get("namespace"), part.get("key")) == kept[1:] for part in parts),
                "%s in %s does not reference the reapplied manifest" % (ref, region))

    tests = rows(c, "divergence_inference", 2)
    expected = e.oracle([(SMALL, None, test["body"]) for test in tests])
    for test in tests:
        record = e.http(c, test["http_id"])
        _, version, release, adapter, body = served(e, c, record)
        output = expected[json.dumps((SMALL, None, test["body"]), sort_keys=True)]
        text = (body.get("choices") or [{}])[0].get("message", {}).get("content")
        require(e.ok(record) and (version, release, adapter, text) == (ref, SMALL, None, output["text"]),
                "%s does not serve the reapplied alias as %s with %s" % (test["region"], ref, SMALL))
    return {"conflicts": len(entries), "reapplied": ref}
