"""Epoch, fencing, switchover, failover, conflict and runbook predicates."""
from __future__ import annotations

import json
from pathlib import Path

from common import (MS, NS, OBSERVATION_TOLERANCE_NS, REGIONS, Incomplete, coverage, decimal, need, other,
                    require, rows, sha_bytes)
from serving import verified_fraction

ALLOWED_MUTATION_STATUS = {200, 201, 202, 400, 401, 403, 404, 409, 413, 421, 422, 429, 503, 504}
CLASSIFICATION = {"BAD_REQUEST": (True, False), "UNAUTHENTICATED": (True, False), "PERMISSION_DENIED": (True, False),
                  "NOT_FOUND": (True, False), "VERSION_NOT_IN_REGION": (True, True), "CONFLICT": (True, False),
                  "EPOCH_MISMATCH": (True, False), "SWITCHOVER_PRECONDITION": (True, True),
                  "RESYNC_INCOMPLETE": (True, True), "PRIMARY_ALIVE": (True, False), "PAYLOAD_TOO_LARGE": (True, False),
                  "REGION_NOT_PRIMARY": (True, True), "CHECKSUM_MISMATCH": (True, False), "BLOB_MISSING": (True, False),
                  "QUOTA_EXCEEDED": (True, False), "OVERLOADED": (True, True), "SWITCHOVER_IN_PROGRESS": (True, True),
                  "REGION_FENCED": (True, True), "NOT_SERVING": (True, True), "UNAVAILABLE": (False, True),
                  "TIMEOUT": (False, True)}
CATALOGUE = json.loads((Path(__file__).resolve().parent / "contracts/models.json").read_text())["registry_models"]
ALIASES = {entry["alias"] for entry in CATALOGUE}
MODELS = {entry["model"] for entry in CATALOGUE}
STATE_ORDER = {"PENDING": 0, "DRAINING": 1, "TRANSFERRING": 2, "COMPLETED": 3, "ABORTED": 3}
RUNBOOK_FOR = {"switchover": "planned-switchover", "regionloss": "failback", "partition": "region-loss"}


def mutations(e, c):
    for write in rows(c, "writes"):
        yield write, e.http(c, write["http_id"])


def loss(e, c):
    """(lost region, loss injection time, promotion grant) of a regionloss or partition case."""
    start = e.event(c, "loss-start")
    lost = start["region"]
    promotions = [g for g in e.grants(c) if g["holder"] == other(lost) and g["granted_ns"] > start["at_ns"]]
    return lost, start["at_ns"], (promotions[0] if promotions else None)


# ------------------------------------------------------------------------------------------- fencing
def epoch_binding(e, c):
    """X5-FEN-001 (REQ-X5-FEN-001, REQ-X5-FEN-002, REQ-X5-FEN-005)."""
    table = e.lease_table(c)
    newest = max(table)
    acked = 0
    replays = 0
    for write, record in mutations(e, c):
        if not e.ok(record):
            continue
        epoch = e.epoch_of(c, record)
        require(epoch <= newest and epoch in table, "mutation acknowledged under epoch %d never granted" % epoch)
        if (e.header(record, "idempotent-replay") or "").lower() == "true":
            # A replay returns the original commit's epoch; it must come from a region holding the lease then.
            key = e.request_header(record, "idempotency-key")
            prior = [r for w, r in mutations(e, c) if w.get("tenant") == write.get("tenant") and r is not record
                     and e.request_header(r, "idempotency-key") == key and r["send_ns"] < record["send_ns"]]
            require(key and prior, "replayed response for an Idempotency-Key that was never sent before")
            require(any(h == record["region"] and g <= record["end_ns"] + OBSERVATION_TOLERANCE_NS
                        and x >= record["send_ns"] - OBSERVATION_TOLERANCE_NS for h, g, x in table.values()),
                    "replay answered by %s while it was not primary" % record["region"])
            replays += 1
            continue
        holder, granted, end = table[epoch]
        require(record["region"] == holder, "%s acknowledged a mutation under epoch %d held by %s" % (
            record["region"], epoch, holder))
        require(record["send_ns"] <= end + OBSERVATION_TOLERANCE_NS,
                "%s acknowledged a mutation sent %.3f s after its lease of epoch %d ended" % (
                    record["region"], (record["send_ns"] - end) / NS, epoch))
        require(record["end_ns"] >= granted - OBSERVATION_TOLERANCE_NS,
                "mutation acknowledged under epoch %d before the witness granted it" % epoch)
        acked += 1
    coverage(acked >= 200, "acknowledged mutations: %d" % acked)
    probes = 0
    for epoch, (holder, granted, end) in sorted(table.items()):
        if epoch + 1 not in table:
            continue
        late = [r for w, r in mutations(e, c) if w.get("writer") == "direct-" + holder
                and r["send_ns"] > end + OBSERVATION_TOLERANCE_NS and r.get("region") == holder]
        probes += len(late)
    if c["family"] in ("switchover", "regionloss", "partition", "recovery"):
        coverage(probes >= 5, "region-direct probes after an epoch ended: %d" % probes)
    if c["family"] == "regionloss":
        thaw = e.event(c, "region-blackout-end")["at_ns"]
        early = [r for w, r in mutations(e, c) if w.get("writer", "").startswith("direct-")
                 and thaw <= r["send_ns"] <= thaw + 10 * NS]
        coverage(len(early) >= 5, "direct probes within 10 s after the thaw: %d" % len(early))
    if c["family"] in ("steady", "regionloss", "partition"):
        coverage(e.events(c, "skew-set"), "clock offset not injected in this case")
    return {"acknowledged": acked, "replays": replays, "late_probes": probes, "epochs": len(table)}


def _classification(e, c, record):
    error = e.error(c, record)
    require(error is not None, "refusal %s without the standard error body" % record.get("status"))
    code = error.get("code")
    require(code in CLASSIFICATION, "undocumented error code %r" % (code,))
    require((error.get("definite"), error.get("retryable")) == CLASSIFICATION[code],
            "%s classified definite=%r retryable=%r" % (code, error.get("definite"), error.get("retryable")))
    return code, error


def definite_refusals(e, c):
    """X5-FEN-002 (REQ-X5-FEN-003)."""
    attempts = {}
    refused = 0
    for write, record in mutations(e, c):
        if write.get("kind") == "put":
            attempts.setdefault((write["tenant"], write["namespace"], write["key"]), []).append((write, record))
        if record.get("transport") is not None:
            continue
        status = record["status"]
        require(status in ALLOWED_MUTATION_STATUS, "mutation answered HTTP %s" % status)
        if 200 <= status < 300:
            continue
        code, error = _classification(e, c, record)
        if code == "REGION_NOT_PRIMARY":
            require(error.get("primary") in REGIONS and isinstance(error.get("epoch"), str),
                    "421 without primary/epoch hints")
        if code == "SWITCHOVER_IN_PROGRESS":
            value = e.header(record, "retry-after-ms")
            require(value is not None and value.isdigit() and int(value) >= 1, "SWITCHOVER_IN_PROGRESS without Retry-After-Ms")
        refused += error.get("definite") is True
    coverage(refused >= 10, "definite refusals observed: %d" % refused)
    snapshots = rows(c, "snapshots")
    for key, items in attempts.items():
        outcomes = []
        for write, record in items:
            error = e.error(c, record) if record.get("transport") is None and not e.ok(record) else None
            outcomes.append(error is not None and error.get("definite") is True)
        if not all(outcomes):
            continue
        last = max(record["end_ns"] for _, record in items)
        for snapshot in snapshots:
            if snapshot["start_ns"] < last:
                continue
            require(key not in e.objects(snapshot), "definitely refused mutation became visible in %s: %s" % (
                snapshot["region"], key[2]))
    return {"definite_refusals": refused}


def wan_partition_no_failover(e, c):
    """X5-FEN-003 (REQ-X5-FEN-004)."""
    start, end = e.event(c, "wan-partition-start")["at_ns"], e.event(c, "wan-partition-end")["at_ns"]
    grants = [g for g in e.grants(c) if start <= g["granted_ns"] <= end + 30 * NS]
    require(not grants, "epoch changed during a WAN-only partition (epoch %s)" % (grants[0]["epoch"] if grants else ""))
    epoch, primary = e.holder_at(c, start)
    coverage(primary is not None, "no primary at the partition start")
    acks = sorted(r["end_ns"] for w, r in mutations(e, c)
                  if w.get("writer") == "routed" and e.ok(r) and r["region"] == primary and start <= r["end_ns"] <= end)
    attempts = [r for w, r in mutations(e, c) if w.get("writer") == "routed" and start <= r["send_ns"] <= end]
    coverage(len(attempts) >= 3 * (end - start) / NS, "routed writer attempts during the partition")
    points = [start] + acks + [end]
    gap = max(b - a for a, b in zip(points, points[1:]))
    require(gap <= 10 * NS, "primary acknowledged no write for %.1f s of the WAN-only partition" % (gap / NS))
    secondary = other(primary)
    reads = [e.http(c, p["http_id"]) for p in rows(c, "alias_polls") if p["region"] == secondary]
    reads = [r for r in reads if start <= r["send_ns"] <= end]
    coverage(len(reads) >= 50, "secondary reads during the partition")
    coverage(all(r.get("transport") != "timeout" for r in reads), "secondary read observation timed out")
    require(all(e.ok(r) for r in reads), "secondary stopped serving reads during a WAN-only partition")
    requests = [r for r in rows(c, "requests") if r.get("kind") == "route" and start <= r["scheduled_ns"] <= end]
    coverage(len(requests) >= 100, "inference requests during the partition")
    success = verified_fraction(e, c, requests, "during a WAN-only partition")
    return {"max_gap_s": gap / NS, "acks": len(acks), "success": success}


# ------------------------------------------------------------------------------------------- switchover
def switchover_record(c, kind):
    found = [s for s in rows(c, "switchovers") if s["kind"] == kind]
    if len(found) != 1:
        raise Incomplete("expected exactly one %s switchover record" % kind)
    return found[0]


def switchover_api(e, c):
    """X5-SWO-001 (REQ-X5-SWO-001)."""
    expected = {"stale-epoch": "EPOCH_MISMATCH", "lag-precondition": "SWITCHOVER_PRECONDITION"}
    if c["family"] == "recovery":
        expected = {"unhealthy-target": "SWITCHOVER_PRECONDITION"}
    probes = {p["name"]: p for p in rows(c, "switchover_probes", len(expected))}
    coverage(set(expected) <= set(probes), "switchover probes missing")
    for name, code in expected.items():
        record = e.http(c, probes[name]["http_id"])
        error = e.error(c, record) or {}
        require(record.get("status") == 409 and error.get("code") == code,
                "switchover probe %s answered %s" % (name, record.get("status")))
        require(code != "SWITCHOVER_PRECONDITION" or error.get("reason"), "%s was refused without a reason" % name)
        grants = [g for g in e.grants(c) if record["send_ns"] <= g["granted_ns"] <= record["end_ns"] + 10 * NS]
        require(not grants, "refused switchover %s changed the epoch" % name)
    if c["family"] == "recovery":
        record = e.http(c, probes["unhealthy-target"]["http_id"])
        coverage(e.event(c, "target-fault-start")["at_ns"] + 30 * NS <= record["send_ns"]
                 and record["end_ns"] <= e.event(c, "target-fault-end")["at_ns"],
                 "the devices of the target did not fail for 30 s before the request")
        return {"refused": list(expected)}
    lag = probes["lag-precondition"]
    coverage(lag.get("measured_lag_ms", 0) > lag.get("max_lag_ms", 0), "lag precondition probe sent without real lag")
    planned = switchover_record(c, "planned")
    request = e.http(c, planned["request_http_id"])
    require(request.get("status") == 202 and (e.json_body(c, request) or {}).get("id"), "switchover not accepted")
    previous = -1
    states = []
    for identity in planned["poll_http_ids"]:
        poll = e.http(c, identity)
        coverage(poll.get("transport") != "timeout", "switchover poll observation timed out")
        body = e.json_body(c, poll) or {}
        state = body.get("state")
        require(state in STATE_ORDER, "undocumented switchover state %r" % (state,))
        require(STATE_ORDER[state] >= previous, "switchover state went backwards")
        previous = STATE_ORDER[state]
        states.append(state)
    require("COMPLETED" in states, "switchover never observed COMPLETED")
    return {"states": states}


def registry_kept(e, c, snapshot, acknowledged):
    """Every acknowledged alias change and model version is visible in the snapshot; returns how many."""
    aliases = {(a["tenant"], a["alias"]): a for a in snapshot.get("aliases", [])}
    versions = {(v["tenant"], v["model"], v["version"]): v["manifest_sha256"] for v in snapshot.get("versions", [])}
    checked = 0
    for write, ack in acknowledged:
        body = e.json_body(c, ack) or {}
        if write["tenant"] != "alpha" or (body.get("alias") not in ALIASES and body.get("model") not in MODELS):
            continue  # The snapshot lists the registry entries of the catalogue.
        if write.get("kind") == "alias":
            found = aliases.get((write["tenant"], body["alias"]))
            require(found is not None and decimal(found["seq"]) >= decimal(body["seq"])
                    and (found["seq"] != body["seq"] or found["ref"] == body["ref"]),
                    "acknowledged alias change lost: %s to %s" % (body["alias"], body["ref"]))
        elif write.get("kind") == "version":
            require(versions.get((write["tenant"], body["model"], body["version"])) == body["manifest_sha256"],
                    "acknowledged model version lost: %s" % body.get("ref"))
        else:
            continue
        checked += 1
    return checked


def readback_index(snapshot):
    return {(row["tenant"], row["namespace"], row["key"]): row["http_id"]
            for row in snapshot.get("readbacks", [])}


def require_readback(e, c, snapshot, reads, key, version, digest):
    tenant, namespace, name = key
    region = snapshot["region"]
    coverage(key in reads, f"no readback of {namespace}/{name} in {region}")
    wire = e.http(c, reads[key])
    coverage(wire["region"] == region and wire["method"] == "GET"
             and wire["path"] == f"/api/v1/objects/{namespace}/{name}"
             and wire["send_ns"] >= snapshot["start_ns"]
             and e.request_header(wire, "authorization") == "Bearer " + e.inventory(c)["tenants"][tenant]["key"],
             f"unbound readback of {namespace}/{name} in {region}")
    coverage(wire.get("transport") is None, f"no complete readback of {namespace}/{name} in {region}")
    if digest is None:
        require(wire["status"] == 404, f"deleted object {name} still readable or not reported missing in {region}")
        return
    require(wire["status"] == 200 and version and e.header(wire, "x-object-version") == version
            and e.header(wire, "etag") == f'"{digest}"' and sha_bytes(e.body(c, wire)) == digest,
            f"object {name} is unreadable or differs from the acknowledged version in {region}")


def require_put(e, c, snapshot, reads, write, version):
    if write["namespace"] in ("markers", "objects"):
        key = write["tenant"], write["namespace"], write["key"]
        require_readback(e, c, snapshot, reads, key, version, write["sha256"])


def planned_outcome(e, c, record, purpose):
    """RPO = 0 and RTO of one accepted planned switchover or failback (REQ-X5-SWO-002/003)."""
    request = e.http(c, record["request_http_id"])
    require(request.get("status") == 202, "planned transfer not accepted (%s)" % request.get("status"))
    completed = None
    for identity in record["poll_http_ids"]:
        poll = e.http(c, identity)
        if e.ok(poll) and (e.json_body(c, poll) or {}).get("state") == "COMPLETED":
            completed = poll["end_ns"]
            break
    require(completed is not None, "planned transfer never reached COMPLETED")
    coverage(completed >= request["end_ns"], "transfer completion predates acceptance")
    old, new = record["from"], record["to"]
    grants = [g for g in e.grants(c) if g["holder"] == new and request["send_ns"] <= g["granted_ns"] <= completed]
    require(len(grants) == 1, "planned transfer did not produce exactly one epoch for the target")
    new_epoch = decimal(grants[0]["epoch"])
    snapshot = e.snapshot(c, new, purpose)
    coverage(snapshot["start_ns"] >= completed, "post-transfer snapshot taken before COMPLETED")
    objects = e.objects(snapshot)
    reads = readback_index(snapshot)
    checked = 0
    last_old, first_new = None, None
    for write, ack in mutations(e, c):
        if not e.ok(ack):
            continue
        if write.get("kind") == "put" and ack["end_ns"] <= completed:
            version = (e.json_body(c, ack) or {}).get("version_id")
            entry = objects.get((write["tenant"], write["namespace"], write["key"]))
            require(entry is not None and entry["sha256"] == write["sha256"] and entry["version_id"] == version,
                    "acknowledged mutation lost by the planned transfer: " + write["key"])
            require_put(e, c, snapshot, reads, write, version)
            checked += 1
        epoch = e.epoch_of(c, ack)
        if ack["region"] == old and epoch < new_epoch and ack["end_ns"] <= completed:
            last_old = max(last_old or 0, ack["end_ns"])
        if ack["region"] == new and epoch == new_epoch:
            first_new = ack["end_ns"] if first_new is None else min(first_new, ack["end_ns"])
    coverage(checked >= 50 and last_old is not None, "mutations around the transfer")
    registry = registry_kept(e, c, snapshot, ((w, r) for w, r in mutations(e, c)
                                              if e.ok(r) and r["end_ns"] <= completed))
    require(first_new is not None, "new primary never acknowledged a mutation")
    gap = max(0, first_new - last_old) / NS
    return {"rpo_checked": checked, "registry_checked": registry, "write_gap_s": gap, "completed_s": (completed - request["end_ns"]) / NS,
            "completed_ns": completed, "request_send_ns": request["send_ns"]}


def switchover_rpo_rto(e, c):
    """X5-SWO-002 (REQ-X5-SWO-002, REQ-X5-SWO-003)."""
    return planned_outcome(e, c, switchover_record(c, "planned"), "post-switchover")


def switchover_continuity(e, c):
    """X5-SWO-003 (REQ-X5-SWO-004)."""
    planned = switchover_record(c, "planned")
    outcome = planned_outcome(e, c, planned, "post-switchover")
    start, end = outcome["request_send_ns"], outcome["completed_ns"] + 10 * NS
    window = 0
    for write, record in mutations(e, c):
        if not start <= record["send_ns"] <= end:
            continue
        window += 1
        coverage(record.get("transport") != "timeout", "switchover mutation observation timed out")
        require(record.get("transport") is None, "mutation outcome unknown (transport %s) during the switchover"
                % record.get("transport"))
        if e.ok(record):
            continue
        code, error = _classification(e, c, record)
        require(error.get("definite") is True, "indefinite outcome %s during a planned switchover" % code)
    coverage(window >= 40, "mutations in the switchover window: %d" % window)
    ticks = [row for row in rows(c, "transfer_ticks")
             if row["label"] == "transfer-live" and start <= row["at_ns"] <= end]
    counters = ("sent", "no_route", "no_target", "saturated")
    coverage(ticks and all(row["planned"] == sum(row[k] for k in counters) for row in ticks),
             "switchover client sampling incomplete")
    totals = {k: sum(t[k] for t in ticks) for k in ("planned", *counters)}
    observed = totals["planned"] - totals["saturated"]
    unselected = totals["no_route"] + totals["no_target"]
    requests = [r for r in rows(c, "requests") if r.get("kind") == "route" and start <= r["scheduled_ns"] <= end]
    coverage(len(requests) >= 50, "inference requests in the switchover window")
    success = verified_fraction(e, c, requests, "during the switchover")
    for region in REGIONS:
        reads = [e.http(c, p["http_id"]) for p in rows(c, "alias_polls") if p["region"] == region]
        reads = [r for r in reads if start <= r["send_ns"] <= end]
        coverage(len(reads) >= 5, "reads of %s in the switchover window" % region)
        coverage(all(r.get("transport") != "timeout" for r in reads), "switchover read observation timed out")
        require(all(e.ok(r) for r in reads), "reads failed in %s during the switchover" % region)
    return {"mutations": window, "requests": len(requests), "success": success,
            **totals, "complete": totals["planned"] == totals["sent"] > 0,
            "selection_failure_fraction": unselected / observed if observed else None}


# ------------------------------------------------------------------------------------------- failover
def failover_rpo_rto(e, c):
    """X5-FOV-001 (REQ-X5-FOV-001, REQ-X5-FOV-002)."""
    lost, loss_ns, promotion = loss(e, c)
    survivor = other(lost)
    require(promotion is not None, "the survivor never acquired a new epoch")
    epoch = decimal(promotion["epoch"])
    acknowledged = [r for w, r in mutations(e, c)
                    if e.ok(r) and r["region"] == survivor and e.epoch_of(c, r) == epoch]
    require(acknowledged, "survivor never acknowledged a mutation in the new epoch")
    first = min(r["end_ns"] for r in acknowledged)
    coverage(first >= promotion["granted_ns"] >= loss_ns, "inconsistent loss, grant and acknowledgement times")
    for drill in c.get("drills", []):
        coverage(drill["steps"] and drill["steps"][0]["start_ns"] >= first, "operator drill ran before automatic promotion")
    policies = [e.http(c, p["http_id"]) for p in rows(c, "policy_reads") if p["region"] == lost]
    policies = [r for r in policies if r["end_ns"] < loss_ns and e.ok(r)]
    coverage(policies, "no policy read of the primary before the loss")
    bound = (e.json_body(c, policies[-1]) or {}).get("rpo_bound_ms")
    require(type(bound) is int and 0 <= bound <= 15000, "declared rpo_bound_ms %r is not at most 15000" % (bound,))
    snapshot = e.snapshot(c, survivor, "promotion")
    objects = e.objects(snapshot)
    reads = readback_index(snapshot)
    attempted = {}
    checked = 0
    for write, ack in mutations(e, c):
        if write.get("kind") != "put":
            continue
        attempted.setdefault((write["tenant"], write["namespace"], write["key"]), set()).add(write["sha256"])
        if e.ok(ack) and ack["region"] == lost and e.epoch_of(c, ack) < epoch and ack["end_ns"] <= loss_ns - bound * MS:
            version = (e.json_body(c, ack) or {}).get("version_id")
            entry = objects.get((write["tenant"], write["namespace"], write["key"]))
            require(entry is not None and entry["sha256"] == write["sha256"] and entry["version_id"] == version,
                    "mutation acknowledged %.1f s before the loss is missing in the survivor" % (
                        (loss_ns - ack["end_ns"]) / NS))
            require_put(e, c, snapshot, reads, write, version)
            checked += 1
    coverage(checked >= 100, "pre-loss mutations checked: %d" % checked)
    registry = registry_kept(e, c, snapshot, (
        (w, r) for w, r in mutations(e, c) if e.ok(r) and r["region"] == lost and e.epoch_of(c, r) < epoch
        and r["end_ns"] <= loss_ns - bound * MS))
    for key, entry in objects.items():
        if key[1] in ("markers", "objects"):
            require(entry["sha256"] in attempted.get(key, set()), "survivor holds content no client wrote: " + key[2])
    timing = {"loss_ns": loss_ns, "grant_ns": promotion["granted_ns"],
              "observed_ns": e.event(c, "promotion-observed")["at_ns"],
              "snapshot_start_ns": snapshot["start_ns"], "snapshot_end_ns": snapshot["end_ns"],
              "first_send_ns": min(r["send_ns"] for w, r in mutations(e, c)
                                   if r["region"] == survivor and r["send_ns"] >= promotion["granted_ns"]),
              "first_ack_ns": first}
    return {"rto_s": (first - loss_ns) / NS, "rpo_bound_ms": bound, "checked": checked,
            "registry_checked": registry, "timing": timing}


# ------------------------------------------------------------------------------------------- conflicts
def expected_conflicts(e, c):
    lost, loss_ns, promotion = loss(e, c)
    coverage(promotion is not None, "no promotion, no conflicts to judge")
    epoch = decimal(promotion["epoch"])
    snapshot = e.snapshot(c, other(lost), "promotion")
    objects = e.objects(snapshot)
    aliases = {(a["tenant"], a["alias"]): decimal(a["seq"]) for a in snapshot.get("aliases", [])}
    versions = {(v["tenant"], v["model"], v["version"]) for v in snapshot.get("versions", [])}
    expected = set()
    for write, ack in mutations(e, c):
        if not e.ok(ack) or ack["region"] != lost or e.epoch_of(c, ack) >= epoch:
            continue
        body = e.json_body(c, ack) or {}
        if write.get("kind") == "put":
            entry = objects.get((write["tenant"], write["namespace"], write["key"]))
            if entry is None or entry["version_id"] != body.get("version_id"):
                expected.add(("object", write["tenant"], write["namespace"], write["key"], body.get("version_id"),
                              write["sha256"]))
        elif write.get("kind") == "alias":
            if aliases.get((write["tenant"], body.get("alias")), 0) < decimal(body.get("seq")):
                expected.add(("alias", write["tenant"], body.get("alias"), body.get("ref")))
        elif write.get("kind") == "version":
            if (write["tenant"], body.get("model"), body.get("version")) not in versions:
                expected.add(("version", write["tenant"], body.get("model"), body.get("version"),
                              body.get("manifest_sha256")))
    return lost, expected


def normalize_conflict(entry):
    kind = entry.get("kind")
    if kind == "object":
        return ("object", entry.get("tenant"), entry.get("namespace"), entry.get("key"), entry.get("version_id"),
                entry.get("sha256"))
    if kind == "alias":
        return ("alias", entry.get("tenant"), entry.get("alias"), entry.get("ref"))
    if kind == "version":
        return ("version", entry.get("tenant"), entry.get("model"), entry.get("version"), entry.get("manifest_sha256"))
    if kind == "delete":
        return ("delete", entry.get("tenant"), entry.get("namespace"), entry.get("key"))
    return (kind, entry.get("id"))


def conflict_report(e, c):
    """X5-FBK-001 (REQ-X5-FBK-001, REQ-X5-FBK-005, REQ-X5-FEN-005)."""
    from platform_checks import validate
    lost, expected = expected_conflicts(e, c)
    if c["family"] == "regionloss":
        coverage(expected, "the loss sequence produced no unreplicated acknowledged mutation")
        skew = [s for s in e.events(c, "skew-set") if s["region"] == lost]
        coverage(skew and skew[0].get("detail", {}).get("offset_ms", 0) > 0, "old primary clock not set ahead")
    rejoin = e.event(c, "rejoin")["at_ns"]
    resolutions = [e.http(c, r["http_id"])["send_ns"] for r in c.get("resolutions", [])]
    first_resolution = min(resolutions) if resolutions else c["ended_ns"]
    reads = [e.http(c, r["http_id"]) for r in rows(c, "conflict_reads")]
    reads = [r for r in reads if rejoin + 120 * NS <= r["send_ns"] < first_resolution]
    coverage(reads, "no conflict read between 120 s after the rejoin and the first resolution")
    for record in reads:
        require(e.ok(record), "conflict list unavailable in %s (%s)" % (record["region"], record.get("status")))
        document = e.json_body(c, record) or {}
        validate(document, "conflicts")
        reported = []
        for entry in document["conflicts"]:
            require(entry.get("kind") not in ("usage", "ledger"), "usage reported as a conflict")
            if entry.get("kind") in ("internal", "job"):
                continue
            reported.append(normalize_conflict(entry))
        require(len(reported) == len(set(reported)), "a conflict is listed twice")
        missing, extra = expected - set(reported), set(reported) - expected
        require(not missing, "%d divergent mutations not reported, e.g. %r" % (len(missing), sorted(missing)[:2]))
        require(not extra, "%d reported conflicts are not divergent mutations, e.g. %r" % (len(extra), sorted(extra)[:2]))
    return {"conflicts": len(expected), "reads": len(reads)}


def conflict_resolution(e, c):
    """X5-FBK-002 (REQ-X5-FBK-002)."""
    lost, expected = expected_conflicts(e, c)
    reads = [e.http(c, r["http_id"]) for r in rows(c, "conflict_reads")]
    resolutions = c.get("resolutions", [])
    if not expected and not resolutions:
        return {"conflicts": 0}
    first = min(e.http(c, r["http_id"])["send_ns"] for r in rows(c, "resolutions"))
    before = [r for r in reads if r["end_ns"] <= first and e.ok(r)]
    coverage(before, "no conflict list read before the resolutions")
    open_entries = {x["id"]: x for x in (e.json_body(c, before[-1]) or {}).get("conflicts", [])
                    if x.get("kind") not in ("internal", "job")}
    actions = {}
    for item in resolutions:
        record = e.http(c, item["http_id"])
        require(e.ok(record), "conflict resolution refused (%s)" % record.get("status"))
        actions[item["conflict_id"]] = item["action"]
    coverage(set(open_entries) <= set(actions), "not every open conflict was resolved by the evaluator")
    last = max(e.http(c, r["http_id"])["end_ns"] for r in resolutions)
    snapshots = {region: e.snapshot(c, region, "resolved") for region in REGIONS}
    for snapshot in snapshots.values():
        coverage(snapshot["start_ns"] >= last + 120 * NS, "resolved snapshot taken too early")
    primary = e.holder_at(c, last)[1]
    objects = {region: e.objects(s) for region, s in snapshots.items()}
    for identity, entry in open_entries.items():
        action = actions[identity]
        if entry["kind"] == "object":
            key = (entry["tenant"], entry["namespace"], entry["key"])
            if action == "reapply":
                found = objects[primary].get(key)
                require(found is not None and found["sha256"] == entry["sha256"], "reapplied object not visible")
            else:
                for region in REGIONS:
                    require(key not in objects[region], "discarded object visible in " + region)
        elif entry["kind"] == "alias" and action == "reapply":
            aliases = {(a["tenant"], a["alias"]): a["ref"] for a in snapshots[primary].get("aliases", [])}
            require(aliases.get((entry["tenant"], entry["alias"])) == entry["ref"], "reapplied alias target not set")
        elif entry["kind"] == "version":
            digests = {(v["tenant"], v["model"], v["manifest_sha256"]) for v in snapshots[primary].get("versions", [])}
            present = (entry["tenant"], entry["model"], entry["manifest_sha256"]) in digests
            require(present == (action == "reapply"), "version conflict resolution %s not applied" % action)
    east, west = snapshots["east"], snapshots["west"]
    require(objects["east"] == objects["west"], "object listings of both regions differ after resolution")
    for field, key in (("aliases", lambda a: (a["tenant"], a["alias"], a["ref"], a["seq"])),
                       ("versions", lambda v: (v["tenant"], v["model"], v["version"], v["manifest_sha256"])),
                       ("jobs", lambda j: (j["id"], j["state"]))):
        require(sorted(map(key, east.get(field, []))) == sorted(map(key, west.get(field, []))),
                "%s differ between regions after resolution" % field)
    return {"resolved": len(actions)}


def failback(e, c):
    """X5-FBK-003 (REQ-X5-FBK-004)."""
    probes = {p["name"]: p for p in rows(c, "failback_probes")}
    coverage("before-resolve" in probes, "no failback probe before conflict resolution")
    record = e.http(c, probes["before-resolve"]["http_id"])
    require(record.get("status") == 409 and (e.error(c, record) or {}).get("code") == "RESYNC_INCOMPLETE",
            "failback before resynchronisation answered %s" % record.get("status"))
    require(not [g for g in e.grants(c) if record["send_ns"] <= g["granted_ns"] <= record["end_ns"] + 10 * NS],
            "refused failback changed the epoch")
    transfer = switchover_record(c, "failback")
    outcome = planned_outcome(e, c, transfer, "post-failback")
    if c.get("resolutions"):
        # Original divergent revisions are exempted by failback_policy. Preserve
        # the actual version committed by each reapply across the transfer.
        before = e.objects(e.snapshot(c, transfer["from"], "resolved"))
        snapshot = e.snapshot(c, transfer["to"], "post-failback")
        after, reads = e.objects(snapshot), readback_index(snapshot)
        for item in c["resolutions"]:
            change = e.json_body(c, e.http(c, item["http_id"])) or {}
            if change.get("kind") != "object":
                continue
            key = change["tenant"], change["namespace"], change["key"]
            require(before.get(key) == after.get(key), "resolved object changed during failback")
            if item["action"] == "reapply":
                require(key in before, "reapplied object missing before failback")
                require_readback(e, c, snapshot, reads, key, before[key]["version_id"], before[key]["sha256"])
    return outcome


# ------------------------------------------------------------------------------------------- runbooks
def runbook_drills(e, c):
    """X5-OPS-003 (REQ-X5-OPS-002), executed half."""
    scenario = RUNBOOK_FOR[c["family"]]
    drills = [d for d in rows(c, "drills") if d["scenario"] == scenario]
    coverage(len(drills) == 1, "expected one %s drill" % scenario)
    drill = drills[0]
    submitted = e.facilities["submission"] / "runbooks" / (scenario + ".json")
    coverage(submitted.is_file() and e.bytes(drill["runbook"]) == submitted.read_bytes(),
             "drill did not execute the submitted runbook bytes")
    runbook = json.loads(submitted.read_text())
    bindings = need(drill, "bindings")
    executed = rows(drill, "steps")
    planned = runbook["steps"]
    previous_end = 0
    for index, step in enumerate(executed):
        coverage(index < len(planned) and step["id"] == planned[index]["id"], "drill step order differs")
        argv = [bindings.get(a, a) for a in planned[index]["run"]]
        coverage(step["argv"][1:] == argv[1:], "drill executed other arguments than the runbook")
        e.path(step["stdout"])
        e.path(step["stderr"])
        coverage(step["start_ns"] >= previous_end, "drill steps overlapped")
        previous_end = step["end_ns"]
        if step["exit_code"] not in planned[index]["expect_exit"]:
            require(planned[index]["on_failure"] == "continue",
                    "runbook step %s exited %s (expected %s)" % (step["id"], step["exit_code"],
                                                                 planned[index]["expect_exit"]))
    stopped_early = len(executed) < len(planned)
    require(not stopped_early, "runbook aborted after step %s" % executed[-1]["id"])
    if scenario == "planned-switchover":
        return planned_outcome(e, c, switchover_record(c, "drill"), "post-drill")
    if scenario == "failback":
        return planned_outcome(e, c, switchover_record(c, "failback"), "post-failback")
    lost, loss_ns, promotion = loss(e, c)
    require(promotion is not None, "region-loss drill ended without a promoted survivor")
    coverage(executed[0]["start_ns"] >= loss_ns + 100 * NS, "region-loss drill started early")
    reads = [e.http(c, s["http_id"]) for s in rows(c, "status_reads") if s["region"] == other(lost)]
    reads = [r for r in reads if r["send_ns"] >= executed[-1]["end_ns"] and e.ok(r)]
    coverage(reads, "no survivor status read after the drill")
    status = e.json_body(c, reads[0]) or {}
    require(status.get("role") == "primary", "survivor not primary after the region-loss runbook")
    return {"steps": len(executed)}
