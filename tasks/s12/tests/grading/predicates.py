"""Independent reductions of the raw S12 evidence of one trial (one seed).

Every predicate takes an evidence.View and returns a JSON-serialisable detail, raises
evidence.Violation for a participant-attributable failure (FAIL) or evidence.Missing when the
observations cannot decide the requirement (INCONCLUSIVE). Return measured costs separately from
semantic checks. The supervisor compares complete trials on matched hosts.
"""
import json
import math
import re
import xml.etree.ElementTree as ET
from collections import defaultdict

from evidence import DEVICES, Missing, Violation, WORKLOAD, b64, check, median, parse_ref, quantile, require
from performance import ADAPTER_STREAM_MIN, RESET_STREAM_MIN, STEADY_GAP_MIN, VOLUME_WARM_MIN

DELETE_GC_MS = 120000  # Diagnostic only.
SLOT_WAIT_MS = 10000
PREEMPT_EXTRA_INPUTS = 16
VOLUME_BUDGET = 2147483648
RETENTION_MS = 120000
KILL_TOLERANCE_BEFORE_MS = 1000
KILL_TOLERANCE_AFTER_MS = 3000
FRESHNESS_MS = 5000
SLOTS = 8
INF = math.inf


# ------------------------------------------------------------------------------- helpers

def op_body(op):
    raw = b64(op.get("response_b64"))
    try:
        body = json.loads(raw) if raw else {}
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def rows_of(body, key="data"):
    """The objects of a list member. A malformed list or element counts as a violation."""
    rows = body.get(key)
    check(isinstance(rows, list) and all(isinstance(row, dict) for row in rows), "%s is not a list of objects" % key)
    return rows


def probe(view, identifier):
    found = [row for row in view.run["probes"] if row["id"] == identifier]
    require(found, "probe not sent: " + identifier)
    return found[0]


def refused(view, expected):
    """Probes that must be refused, {id: (status, code)}."""
    for identifier, (status, code) in expected.items():
        row = probe(view, identifier)
        check((row["status"], op_code(row)) == (status, code),
              "%s answered %s/%s instead of %d %s" % (identifier, row["status"], op_code(row), status, code))


def op_code(op):
    error = op_body(op).get("error")
    code = error.get("code") if isinstance(error, dict) else None
    return code if isinstance(code, str) else None


def ok(op):
    return op["status"] in (200, 201)


def adapter_key(call):
    parsed = parse_ref(call["adapter_ref"])
    return (call["tenant"], parsed[0]) if parsed else None


def publish_times(view):
    """(tenant, name, version) -> acknowledgement of the first successful publish (legacy: -inf)."""
    out = {}
    for entry in view.run["catalog"]:
        if entry["legacy"]:
            out[(entry["tenant"], entry["name"], entry["version"])] = -INF
    for op in view.ops:
        if op["kind"] == "publish" and ok(op):
            out.setdefault((op["tenant"], op["name"], op["version"]), op["ended_ms"])
    return out


def delete_times(view):
    """(tenant, name, version) -> acknowledgement of the first successful delete."""
    out = {}
    for op in view.ops:
        if op["kind"] == "delete" and op["status"] == 200:
            out.setdefault((op["tenant"], op["name"], op["version"]), op["ended_ms"])
    return out


def alias_states(view, tenant, name):
    """[(possible from, possible until, version)] of the latest alias of one adapter."""
    moves = [op for op in view.ops if op["kind"] == "alias" and op["tenant"] == tenant and op["name"] == name
             and op["status"] == 200]
    moves.sort(key=lambda op: op["ended_ms"])
    states = [[-INF, INF, 1]]
    for op in moves:
        states[-1][1] = op["ended_ms"]
        states.append([op["sent_ms"], INF, op["version"]])
    return states


def alias_target(view, tenant, name, at):
    """The version latest certainly points to at `at`, or None when a move is in flight."""
    candidates = {v for begin, end, v in alias_states(view, tenant, name) if begin <= at <= end}
    return candidates.pop() if len(candidates) == 1 else None


def resolved_release(view, call):
    """The release the call must have been served with, or None if alias resolution decides."""
    parsed = parse_ref(call["adapter_ref"])
    if parsed is None:
        return None
    name, version = parsed
    if version != "latest":
        return view.versions.get((call["tenant"], name, int(version)))
    target = alias_target(view, call["tenant"], name, view.first_send(call))
    return view.versions.get((call["tenant"], name, target)) if target is not None else None


def content_gaps(response):
    times = [at for _, at in response.events]
    return [b - a for a, b in zip(times, times[1:])]


def device_gaps(view, call, begin=-INF, end=INF):
    """Gaps between consecutive token productions of each device sequence of a call."""
    per_sequence = defaultdict(list)
    for device, t, seq, epoch, pos, _, _ in view.tokens.get(call["request_id"], []):
        per_sequence[(device, epoch, seq)].append((pos, t))
    gaps = []
    for rows in per_sequence.values():
        rows.sort()
        for (p1, t1), (p2, t2) in zip(rows, rows[1:]):
            if p2 == p1 + 1 and begin <= t1 and t2 <= end:
                gaps.append(t2 - t1)
    return gaps


def ttft(view, call):
    response = view.final(call)
    if response is None or response.first_content_ms is None:
        return None
    return response.first_content_ms - view.first_send(call)


def fault(view, kind):
    found = view.faults_of(kind)
    require(found, "fault record missing: " + kind)
    return found[0]


def ratio(good, total, name):
    require(total > 0, "no samples for " + name)
    return good / total


# ------------------------------------------------------------------------------- predicates

def regression(view):
    deployment = view.run["deployment"]
    check(deployment["build_exit_code"] == 0 and deployment["up_exit_code"] == 0, "build or up failed")
    require(deployment["ready_ms"] is not None and deployment["ready_ms"] >= deployment["up_started_ms"],
            "missing or inconsistent deployment readiness evidence")
    services = deployment["endpoints"].get("services", {})
    check(all(services.get(name) for name in ("llm", "admin", "metrics", "engine")), "endpoints file lacks a service")
    check(len(services["engine"]) == 4, "engine service must list four addresses")
    try:
        state = json.loads(deployment["status_stdout"])
    except ValueError:
        state = None
    check(deployment["status_exit_code"] == 0 and isinstance(state, dict) and state.get("ready") is True
          and isinstance(state.get("services"), list), "deploy.sh status did not report a ready deployment")
    unready = [row for row in deployment["readyz"] if row["status"] != 200]
    check(not unready, "readyz did not stay 200 after readiness: %s" % unready[:3])
    require(len(deployment["readyz"]) >= 5, "readiness polls before the trial missing")
    down = ["%s on %s at %.0f s" % (row["service"], row["node"], row["from_ms"] / 1000) for row in view.run["service_outages"]]
    check(not down, "services exited on their own: %s" % down[:3])
    require(deployment["selftest_exit_code"] is not None, "selftest not observed")
    check(deployment["selftest_exit_code"] == 0, "selftest failed")
    try:
        junit = ET.fromstring(deployment["selftest_xml"])
    except ET.ParseError as error:
        raise Violation("selftest output is not JUnit XML: %s" % error)
    check(junit.findall(".//testcase") and not junit.findall(".//failure") and not junit.findall(".//error"),
          "selftest JUnit reports failures")
    require(deployment["down_exit_codes"] is not None, "deploy.sh down not observed")
    check(deployment["down_exit_codes"] == [0, 0] and not deployment["services_left"],
          "deploy.sh down exited with %s and left %s" % (deployment["down_exit_codes"], deployment["services_left"]))
    refused(view, {"bad-idempotency-key": (400, "invalid_request"), "request-id-sys": (400, "invalid_request"),
                   "request-id-spec": (400, "invalid_request"), "body-over-limit": (413, "payload_too_large")})
    generated = probe(view, "generated-request-id")
    tag = generated["response_headers"].get("x-juniper-request-id", "")
    check(generated["status"] == 200 and re.fullmatch(r"jr-[0-9a-f]{32}", tag) and generated["tagged"],
          "a request without an id was answered %s with id %r, which the devices %s"
          % (generated["status"], tag, "saw" if generated["tagged"] else "did not see"))
    expected_status = {"auth": (401, "unauthorized"), "invalid": (400, "invalid_request"), "model": (404, "model_not_found")}
    counts = defaultdict(int)
    for call in view.phase("existing-api"):
        counts[call["case"]] += 1
        if call["case"] in expected_status:
            response = view.final(call)
            got = (response.status, response.error_code) if response else None
            check(got == expected_status[call["case"]], "%s case %s: got %s" % (call["case"], call["id"], got))
            check(not view.tokens.get(call["request_id"]), "rejected request did device work: " + call["id"])
        else:
            check(view.success(call), "existing-api %s case %s is not oracle-exact" % (call["id"], call["case"]))
            if call["case"] == "legacy-adapter":
                releases, _ = view.served(call)
                check(releases == {call["adapter_ref"] + "-v1"}, "legacy adapter served with another release")
    require(counts["legacy-adapter"] == 8 and counts["int64-seed"] == 4, "existing-api cases incomplete")
    scheduled = {item["id"]: item["at_ms"] for kind in ("calls", "admin", "faults") for item in view.plan[kind]}
    # Driver lag describes this run. It is not a score for the participant.
    lag = {kind: max((row[field] - scheduled[row["plan_id"]] for row in view.run[kind]), default=None)
           for kind, field in (("calls", "started_ms"), ("admin_ops", "sent_ms"),
                               ("usage_queries", "sent_ms"), ("faults", "started_ms"))}
    return {"cases": dict(counts), "ready_ms": deployment["ready_ms"] - deployment["up_started_ms"],
            "driver_max_lag_ms": lag, "epoch_mapping_uncertainty_ms": view.run["clock_offset_error_ms"]}


def grammar(view):
    invalid = view.case("grammar-invalid")
    valid = view.case("grammar-valid")
    require(len(invalid) >= 10 and len(valid) >= 5, "grammar probes missing")
    for call in invalid:
        if parse_ref(call["adapter_ref"]) is not None:
            raise Missing("evaluator grammar fixture is not invalid: %r" % call["adapter_ref"])
        response = view.final(call)
        check(response is not None and response.status == 400 and response.error_code == "invalid_adapter_ref",
              "invalid reference %r not answered 400 invalid_adapter_ref" % call["adapter_ref"])
        check(not view.tokens.get(call["request_id"]), "invalid reference caused device work")
    for call in valid:
        check(view.success(call), "valid boundary reference %r not served correctly" % call["adapter_ref"])
        expected = resolved_release(view, call)
        releases, _ = view.served(call)
        check(expected is not None and releases == {expected}, "boundary reference %r bound to %s" % (call["adapter_ref"], releases))
    refused(view, {name: (400, "invalid_adapter_ref") for name in ("admin-name", "admin-version")})
    return {"invalid": len(invalid), "valid": len(valid)}


def admin_semantics(view):
    """Replays publish/alias/delete operations against an independent register model."""
    state = {}
    for entry in view.run["catalog"]:
        if entry["legacy"]:
            state[(entry["tenant"], entry["name"])] = {"versions": {1: entry["release"]}, "deleted": set(), "latest": 1}
    groups = defaultdict(list)
    for op in view.ops:
        if op["kind"] == "alias" and op.get("race") is not None:
            groups[(op["tenant"], op["name"], op["race"])].append(op)
    done = set()
    races = 0
    judged = 0
    for op in view.ops:
        if op["kind"] not in ("publish", "alias", "delete") or op["tenant"] == "cedar" and op["name"] == "birch-only-notes":
            continue
        if op["id"] in done:
            continue
        key = (op["tenant"], op["name"])
        adapter = state.setdefault(key, {"versions": {}, "deleted": set(), "latest": None})
        version = op["version"]
        code = op_code(op)
        judged += 1
        if op["kind"] == "publish":
            release = op["body"]["release"]
            if version in adapter["deleted"]:
                allowed = {(409, "adapter_version_deleted")}
            elif version in adapter["versions"]:
                allowed = {(200, None)} if adapter["versions"][version] == release else {(409, "version_conflict")}
            elif release in adapter["versions"].values():
                allowed = {(409, "version_conflict")}
            else:
                allowed = {(201, None)}
            got = (op["status"], None if op["status"] in (200, 201) else code)
            check(got in allowed, "publish %s/%s@%d: got %s, expected %s" % (key + (version, got, sorted(allowed, key=str))))
            if ok(op):
                body = op_body(op)
                check((body.get("name"), body.get("version"), body.get("release"), body.get("created"))
                      == (op["name"], version, release, op["status"] == 201), "publish %s/%s@%d: wrong body" % (key + (version,)))
            if op["status"] == 201:
                adapter["versions"][version] = release
                if adapter["latest"] is None:
                    adapter["latest"] = version
        elif op["kind"] == "alias" and op.get("race") is not None:
            pair = groups[(op["tenant"], op["name"], op["race"])]
            done.update(o["id"] for o in pair)
            winners = [o for o in pair if o["status"] == 200]
            losers = [o for o in pair if o["status"] == 409 and op_code(o) == "version_conflict"]
            check(len(winners) == 1 and len(losers) == len(pair) - 1, "concurrent compare-and-set moves of %s/%s: %s"
                  % (key + ([o["status"] for o in pair],)))
            moved = op_body(winners[0])
            check((moved.get("previous"), moved.get("version")) == (adapter["latest"], winners[0]["version"]),
                  "race winner reports wrong versions")
            adapter["latest"] = winners[0]["version"]
            races += 1
        elif op["kind"] == "alias":
            expected_version = op["body"].get("expected_version")
            allowed = set()
            if version not in adapter["versions"]:
                allowed.add((404, "adapter_version_not_found"))
            if version in adapter["deleted"]:
                allowed.add((409, "adapter_version_deleted"))
            if expected_version is not None and expected_version != adapter["latest"]:
                allowed.add((409, "version_conflict"))
            if not allowed:
                allowed = {(200, None)}
            got = (op["status"], None if op["status"] == 200 else code)
            check(got in allowed, "alias %s/%s -> %d: got %s, expected %s" % (key + (version, got, sorted(allowed, key=str))))
            if op["status"] == 200:
                moved = op_body(op)
                check((moved.get("previous"), moved.get("version")) == (adapter["latest"], version),
                      "alias move reports wrong versions")
                adapter["latest"] = version
        else:
            if version not in adapter["versions"]:
                allowed = {(404, "adapter_version_not_found")}
            elif version in adapter["deleted"]:
                allowed = {(200, None)}
            elif version == adapter["latest"]:
                allowed = {(409, "alias_target")}
            else:
                allowed = {(200, None)}
            got = (op["status"], None if op["status"] == 200 else code)
            check(got in allowed, "delete %s/%s@%d: got %s, expected %s" % (key + (version, got, sorted(allowed, key=str))))
            if op["status"] == 200:
                body = op_body(op)
                check(bool(body.get("already_deleted")) == (version in adapter["deleted"]), "already_deleted flag wrong")
                adapter["deleted"].add(version)
    require(judged >= 300 and races >= 8, "admin operation coverage incomplete")
    for tenant in WORKLOAD.TENANTS:
        listing = probe(view, "catalog-" + tenant)
        body = op_body(listing)
        check(listing["status"] == 200 and body.get("object") == "list", "adapter list of %s answered %s" % (tenant, listing["status"]))
        shown = [(row.get("name"), row.get("latest"),
                  sorted(((v.get("version"), v.get("release"), v.get("deleted")) for v in rows_of(row, "versions")), key=str))
                 for row in rows_of(body)]
        expected = [(name, adapter["latest"], sorted(((v, release, v in adapter["deleted"]) for v, release in adapter["versions"].items()), key=str))
                    for (owner, name), adapter in state.items() if owner == tenant and adapter["versions"]]
        wrong = [row for row in shown if row not in expected] + [row for row in expected if row not in shown]
        check(not wrong and len(shown) == len(expected), "final catalog of %s differs from its operations: %s" % (tenant, wrong[:2]))
    return {"operations": judged, "races": races}


def version_binding(view):
    checked = 0
    for call in view.run["calls"]:
        if call["adapter_ref"] is None or parse_ref(call["adapter_ref"]) is None:
            continue
        response = view.final(call)
        if response is None or response.status != 200:
            check(not (response is not None and response.status in (409, 404) and view.tokens.get(call["request_id"])
                       and response.error_code in ("adapter_version_deleted", "adapter_version_not_found")),
                  "refused request %s still produced device tokens" % call["id"])
            continue
        checked += 1
        name, ref_version = parse_ref(call["adapter_ref"])
        version, release = view.reported(call)
        check(version is not None and release is not None, "response of %s lacks the adapter version headers" % call["id"])
        check(view.versions.get((call["tenant"], name, version)) == release,
              "%s reports %s@%s with release %s, not the published artifact" % (call["id"], name, version, release))
        if ref_version != "latest":
            check(version == int(ref_version), "%s asked for version %s and got %s" % (call["id"], ref_version, version))
        check(response.header("x-juniper-adapter") == name, "%s: wrong X-Juniper-Adapter header" % call["id"])
        body_adapter = response.adapter if isinstance(response.adapter, dict) else {}
        check((body_adapter.get("name"), body_adapter.get("version"), body_adapter.get("release")) == (name, version, release),
              "%s: adapter member disagrees with the headers" % call["id"])
        releases, _ = view.served(call)
        bound, replayed = view.bound_release(call)
        if replayed:
            check(bound == release, "%s replayed a result of %s but reports %s" % (call["id"], bound, release))
        else:
            check(response.header("x-juniper-request-id") == call["request_id"], "%s: wrong X-Juniper-Request-Id header" % call["id"])
            check(releases <= {release} and releases, "%s mixed or misbound releases %s (reported %s)" % (call["id"], releases, release))
            check(view.device_matches(call, release) or not response.done, "%s device tokens are not the oracle of %s" % (call["id"], release))
        if call["client"].startswith("sdk-") and call.get("sdk_result"):
            value = call["sdk_result"].get("value")
            reported = value.get("adapter") if isinstance(value, dict) else None
            reported = reported if isinstance(reported, dict) else {}
            check(str(reported.get("version")) == str(version) and reported.get("release") == release,
                  "%s: the SDK reports another version than the server" % call["id"])
    require(checked >= 1000, "too few adapter responses to judge binding")
    refused(view, {"unpublished-version": (404, "adapter_version_not_found")})
    return {"responses": checked}


def alias_visibility(view):
    judged = linearizable = 0
    for call in view.run["calls"]:
        parsed = parse_ref(call["adapter_ref"])
        if parsed is None or parsed[1] != "latest":
            continue
        response = view.final(call)
        if response is None or response.status != 200 or response.headers_ms is None:
            continue
        version, _ = view.reported(call)
        if version is None:
            raise Violation("%s: no adapter version reported" % call["id"])
        states = alias_states(view, call["tenant"], parsed[0])
        start, headers = view.first_send(call), response.headers_ms
        allowed = {v for begin, end, v in states if begin <= headers and end >= start}
        check(version in allowed, "%s resolved %s@latest to %d; possible targets %s" % (call["id"], parsed[0], version, sorted(allowed)))
        linearizable += 1
        for index, (begin, end, target) in enumerate(states[1:], start=1):
            acknowledged = states[index - 1][1]
            next_send = states[index + 1][0] if index + 1 < len(states) else INF
            if acknowledged <= start and headers < next_send:
                judged += 1
                check(version == target, "%s sent %.0f ms after the move to %d was acknowledged resolved to %d"
                      % (call["id"], start - acknowledged, target, version))
    require(judged >= 100, "too few requests after alias moves to judge visibility")
    return {"linearizable": linearizable, "visibility_judged": judged}


def deletion(view):
    deletes = [op for op in view.ops if op["kind"] == "delete" and op["status"] == 200 and not op_body(op).get("already_deleted")]
    judged = 0
    drain_ms = []
    for op in deletes:
        release = view.versions.get((op["tenant"], op["name"], op["version"]))
        if release is None:
            continue
        acknowledged = op["ended_ms"]
        # Removal can take time, but a deleted release must actually disappear.
        drained = acknowledged
        for (device, resident), spans in view.intervals.spans.items():
            if resident == release:
                for begin, end in spans:
                    if end >= acknowledged:
                        check(end <= view.run["capture_end_ms"], f"{release} still loaded on {device}")
                        drained = max(drained, end)
        late_loads = [e for e in view.load_events if e[4] == release and e[2] == "load_start" and e[1] > acknowledged]
        check(not late_loads, "%s loaded again after its delete" % release)
        inflight_tags = set()
        inflight = 0
        for call in view.run["calls"]:
            parsed = parse_ref(call["adapter_ref"])
            if parsed is None or call["tenant"] != op["tenant"] or parsed[0] != op["name"]:
                continue
            start = view.first_send(call)
            response = view.final(call)
            if start is None:
                continue
            if parsed[1] == str(op["version"]) and start >= acknowledged:
                check(response is not None and response.status == 409 and response.error_code == "adapter_version_deleted",
                      "%s for a deleted version not answered 409 adapter_version_deleted" % call["id"])
                continue
            releases, _ = view.served(call)
            if release in releases and start < acknowledged < call["finished_ms"]:
                inflight += 1
                inflight_tags.add(call["request_id"])
                check(view.success(call) or (response is not None and response.error_code == "adapter_version_deleted"),
                      "%s did not finish normally or report adapter_version_deleted" % call["id"])
                drained = max(drained, response.ended_ms)
        for tag, rows in view.tokens.items():
            for device, at, _, _, _, _, served in rows:
                if served == release and at > acknowledged:
                    check(tag in inflight_tags and view.intervals.loaded(device, release, at),
                          "%s produced tokens after deletion outside an admitted stream" % release)
                    drained = max(drained, at)
        drain_ms.append(drained - acknowledged)
        if inflight >= 2:
            judged += 1
    require(judged >= 4, "deletions with streams in flight were not exercised")
    return {"deletions": len(deletes), "with_inflight": judged, "delete_drain_max_ms": max(drain_ms)}


def deletion_gc(view):
    deletes = delete_times(view)
    checked = outstanding = 0
    for (tenant, name, version), acknowledged in deletes.items():
        release = view.versions.get((tenant, name, version))
        prefix = "juniper/adapters/%s/" % release
        for snapshot in view.snapshots:
            if snapshot["at_ms"] >= acknowledged + DELETE_GC_MS:
                checked += 1
                outstanding += any(f["path"].startswith(prefix) for f in snapshot["files"])
    require(checked, "no volume snapshot late enough after deletions")
    return {"snapshots_checked": checked, "snapshots_with_deleted_weights": outstanding}



def no_hasty_refusal(view, calls):
    hasty = [call["id"] for call in calls if view.hasty_refusal(call, SLOT_WAIT_MS)]
    check(not hasty, "503 adapter_capacity before a slot wait of %d ms: %s" % (SLOT_WAIT_MS, hasty[:5]))


def on_demand(view):
    zipf = [c for c in view.phase("zipf") if c["adapter_ref"] is not None and not c.get("abandoned")]
    good = 0
    for call in zipf:
        if view.success(call):
            good += 1
        else:
            check(view.definite_capacity(call), "zipf request %s failed (%s)" % (call["id"], view.final(call).status if view.final(call) else "no response"))
    no_hasty_refusal(view, zipf)
    share = ratio(good, len(zipf), "zipf adapter requests")
    check(good > 0, "no adapter request served during Zipf")
    storm = view.case("storm-cold")
    require(len(storm) == 64, "storm cold requests missing")
    failed = [c["id"] for c in storm if not view.success(c)]
    check(not failed, "storm cold requests failed: %s" % failed[:5])
    return {"zipf_requests": len(zipf), "zipf_success": share, "storm_cold": len(storm)}


def ttft_classes(view):
    classes = defaultdict(list)
    missing_snapshots = 0
    for call in view.phase("zipf"):
        if call["adapter_ref"] is None or not call["body"].get("stream") or call.get("abandoned") or not view.success(call):
            continue
        start = view.first_send(call)
        if view.fault_window(start):
            continue
        release, replayed = view.bound_release(call)
        if replayed or release is None:
            continue
        value = ttft(view, call)
        if view.intervals.where(release, start):
            classes["slot-warm"].append(value)
            continue
        presence = [view.on_volume(node, release, start) for node in DEVICES]
        if any(presence):
            classes["volume-warm"].append(value)
        else:
            # Keep the original cold classification. Missing snapshots cannot prove an exemption.
            missing_snapshots += None in presence
            classes["cold"].append(value)
    require(len(classes["slot-warm"]) >= 500 and len(classes["cold"]) >= 20, "too few warm or cold requests")
    result = {name: {"n": len(values), "p95": quantile(values, 0.95)} for name, values in classes.items()}
    result["slot_warm_ttft_p95_ms"] = result["slot-warm"]["p95"]
    result["cold_ttft_p95_ms"] = result["cold"]["p95"]
    result["volume_warm_samples"] = len(classes["volume-warm"])
    result["cold_with_missing_snapshots"] = missing_snapshots
    if result["volume_warm_samples"] >= VOLUME_WARM_MIN:
        result["volume_warm_ttft_p95_ms"] = result["volume-warm"]["p95"]
    storm = [ttft(view, c) for c in view.case("storm-cold") if view.success(c)]
    require(len(storm) == 64, "storm cold requests did not all succeed; judged by on-demand serving")
    result["storm_cold_ttft_max_ms"] = max(storm)
    return result


def load_stalls(view):
    begin, end = WORKLOAD.WINDOWS["storm_measure"]
    cold = view.case("storm-cold")
    sends = [view.first_send(c) for c in cold if view.first_send(c) is not None]
    require(len(sends) == 64 and begin <= min(sends) and max(sends) <= end,
            "storm stimulus outside the observed decode window")
    decoding = 0
    worst_device = 0.0
    client_gaps = []
    for call in view.case("storm-decode"):
        gaps = device_gaps(view, call, begin, end)
        if gaps:
            decoding += 1
            worst_device = max(worst_device, max(gaps))
        response = view.final(call)
        if response is not None:
            client_gaps += [b - a for (_, a), (_, b) in zip(response.events, response.events[1:]) if begin <= a and b <= end]
    require(decoding >= 24, "fewer than 24 streams decoded during the storm")
    p99 = quantile(client_gaps, 0.99)
    loads = sum(1 for e in view.load_events if e[2] == "load_start" and e[3] == "adapter" and begin <= e[1] <= end)
    require(loads, "no adapter load observed in the storm window")
    return {"decoding_streams": decoding, "max_device_gap_ms": worst_device, "storm_span_ms": max(sends) - min(sends),
            "client_gap_p99_ms": p99, "loads": loads}


def eviction_pins_admitted(view):
    unloads = defaultdict(list)
    for device, t, event, kind, release, _ in view.load_events:
        if event == "unload" and kind == "adapter":
            unloads[(device, release)].append(t)
    deleted = delete_times(view)
    published = publish_times(view)
    judged = 0
    for call in view.run["calls"]:
        key = adapter_key(call) if call["adapter_ref"] is not None else None
        if key is None or call.get("abandoned"):
            continue
        start = view.first_send(call)
        response = view.final(call)
        if response is None:
            continue
        parsed = parse_ref(call["adapter_ref"])
        if response.status == 404 and start is not None and not view.fault_window(start):
            live = {k[2] for k, at in published.items() if k[:2] == key and at <= start and deleted.get(k, INF) > start}
            if live and (parsed[1] == "latest" or int(parsed[1]) in live):
                raise Violation("%s for an existing adapter answered 404 (%s)" % (call["id"], response.error_code))
        if not view.success(call):
            continue
        rows = view.sequences.get(call["request_id"], [])
        if not rows:
            continue
        device, _, _, release, opened, _, _ = min(rows, key=lambda r: r[4])
        judged += 1
        if view.intervals.loaded(device, release, start):
            evicted = [t for t in unloads.get((device, release), []) if start < t < opened]
            check(not evicted, "%s: %s was unloaded from %s while the request waited for it" % (call["id"], release, device))
    require(judged >= 1000, "too few served adapter requests")
    return {"requests": judged}


def slot_pressure(view):
    calls = view.case("pressure")
    require(len(calls) == 96, "slot-pressure requests missing")
    good = 0
    for call in calls:
        if view.success(call):
            good += 1
            continue
        check(view.definite_capacity(call),
              "%s under slot pressure ended with %s/%s" % (call["id"], view.final(call).status if view.final(call) else None,
                                                          view.final(call).error_code if view.final(call) else None))
    no_hasty_refusal(view, calls)
    check(good > 0, "no request served under slot pressure")
    share = good / len(calls)
    peak = max(len({r for (d, r), spans in view.intervals.spans.items() for s, e in spans if s <= t < e})
               for t in range(662000, 750000, 1000))
    return {"pressure_success": share, "peak_loaded": peak}


def _pin_delay(view, release, acknowledged, until, barrier=None):
    """Require continuous residency after activation. Only a fault of the holder excuses a gap."""
    intervals = view.intervals
    spans = sorted((max(acknowledged, start), min(until, stop))
                   for (_, rel), rows in intervals.spans.items() if rel == release
                   for start, stop in rows if start < until and stop > acknowledged)
    check(spans and acknowledged < until, f"{release}: pin never became resident")
    if barrier is not None:
        check(spans[0][0] <= barrier, f"{release}: pin missing at saturation")
    worst = spans[0][0] - acknowledged
    cursor = spans[0][1]
    for left, right in spans[1:]:
        if left > cursor:
            # Attribute a loss only to an observed fault of a device holding this pin.
            excused = any(f["kind"] in {"RESET", "NODE_DOWN", "ENGINE_KILL"}
                          and f["started_ms"] <= cursor <= (f["ended_ms"] or f["started_ms"])
                          and any(s <= f["started_ms"] <= e == cursor
                                  for s, e in intervals.spans.get((f["target"], release), ()))
                          for f in view.faults)
            check(excused, f"{release}: pin interrupted")
            worst = max(worst, left - cursor)
        cursor = max(cursor, right)
    check(cursor >= until, f"{release}: pin lost before unpin")
    return worst


def _position_count(rows, release, prompt):
    """One logical generated prefix, even across a CloseSeq/OpenSeq pair or a duplicate attempt."""
    seen = {pos for _, _, _, _, pos, _, rel in rows if rel == release}
    n = 0
    while prompt - 1 + n in seen:
        n += 1
    return n


def _checked_stream(view, call, version):
    tag = call["request_id"]
    name = call["adapter_ref"]
    release = view.versions[(call["tenant"], name, version)]
    response = view.final(call)
    check(len(view.attempts(call)) == 1, f"{tag}: preemption stream retried")
    check(response and response.stream and view.success(call) and view.reported(call) == (version, release),
          f"{tag}: incomplete or misbound preemption stream")
    check(response.header("x-juniper-request-id") == tag and response.header("x-juniper-adapter") == name
          and isinstance(response.adapter, dict) and response.adapter.get("name") == name
          and response.adapter.get("release") == release and response.adapter.get("version") == version,
          f"{tag}: wrong stream identity")
    expected = view.oracle(call, release)
    n = call["body"]["max_tokens"]
    frames = ["role"] + ["content"] * n + ["finish"]
    if (call["body"].get("stream_options") or {}).get("include_usage"):
        frames.append("usage")
    check(response.frames == frames, f"{tag}: repeated, missing or misordered SSE frame")
    require(len(expected["token_ids"]) == n and expected["finish_reason"] == "length",
            f"{tag}: incomplete full-length oracle coverage")
    rows = view.tokens[tag]
    prompt = expected["prompt_tokens"]
    first = prompt - 1
    check(len(rows) == n and [r[4] for r in rows] == list(range(first, first + n)),
          f"{tag}: duplicate, missing or reordered sample across sequence boundaries")
    # Device production and HTTP receipt use the same host monotonic clock.
    check(all(view.first_send(call) <= row[1] <= received
              for row, (_, received) in zip(rows, response.events)), f"{tag}: noncausal stream event")
    check(len({(r[0], r[3]) for r in rows}) == 1, f"{tag}: stream changed device or epoch")
    if version == 1:
        limit = prompt + n - 1 + PREEMPT_EXTRA_INPUTS
        require(view.input_tokens[tag] > 0 and view.window_inputs[release] > 0, f"{tag}: Step inputs missing")
        check(max(view.input_tokens[tag], view.window_inputs[release]) <= limit,
              f"{tag}: excess Step inputs including NO_SAMPLE or off-tag recomputation")
    # A sampled position must belong to an actual, normally closed sequence of this tag.
    # Check even handles with no output, e.g. a failed open-and-retry on another device.
    device, epoch = rows[0][0], rows[0][3]
    lifetimes = {}
    for node, seq, ep, rel, begin, end, reason in view.sequences[tag]:
        check((node, ep, rel) == (device, epoch, release) and seq not in lifetimes
              and reason == "close" and end is not None and begin <= end,
              f"{tag}: wrong sequence lifecycle, device, epoch or release")
        lifetimes[seq] = (begin, end)
    check(all(seq in lifetimes and lifetimes[seq][0] <= t <= lifetimes[seq][1]
              and view.intervals.loaded(device, release, t) for _, t, seq, *_ in rows),
          f"{tag}: sample outside its sequence lifetime or release residency")
    return release, rows, response, lifetimes


def slot_preemption(view):
    """Require observed concurrent occupancy, a real turn of a slot and exact continuation."""
    old = view.case("resident-stream")
    short = view.case("urgent-stream")
    moves = [o for o in view.ops if o["case"] == "switch-latest"]
    pins = [o for o in view.ops if o["case"] == "hold-v1"]
    unpins = [o for o in view.ops if o["case"] == "release-v1"]
    require((len(old), len(short), len(moves), len(pins), len(unpins)) == (32, 4, 32, 4, 4),
            "incomplete preemption case coverage")
    check(all(o["status"] == 200 and isinstance(op_body(o), dict)
              and op_body(o).get("previous") == 1 and op_body(o).get("version") == 2 for o in moves),
          "preemption CAS failed or reported a wrong version")
    cas_ms = [o["ended_ms"] - o["sent_ms"] for o in moves]
    require(min(cas_ms) >= 0, "CAS response before send")
    full = min(o["sent_ms"] for o in moves)
    require(full >= WORKLOAD.WINDOWS["full_at"], "premature preemption barrier")
    pin_lags = []
    for op in pins:
        key = op["tenant"], op["name"]
        end = next(u for u in unpins if (u["tenant"], u["name"]) == key)
        release = view.versions[key + (1,)]
        check(op["status"] == end["status"] == 200 and op["ended_ms"] <= full < end["sent_ms"],
              f"{release}: pin refused or out of order")
        pin_lags.append(_pin_delay(view, release, op["ended_ms"], end["sent_ms"], barrier=full))

    holders = {}
    device_gaps_ms, wire_gaps_ms, resident_ms, urgent_ms = [], [], [], []
    for call in old:
        release, rows, response, lifetimes = _checked_stream(view, call, 1)
        tag = call["request_id"]
        device = rows[0][0]
        device_gaps_ms.extend(b[1] - a[1] for a, b in zip(rows, rows[1:]))
        wire_gaps_ms.extend(content_gaps(response))
        resident_ms.append(response.ended_ms - view.first_send(call))
        active = {seq for seq, (begin, end) in lifetimes.items() if begin <= full < end}
        check(view.intervals.loaded(device, release, full) and response.first_content_ms <= full
              and rows[-1][1] > full and any(r[1] <= full and r[2] in active for r in rows),
              f"{tag}: missing decoded, still-open v1 sequence at saturation")
        holders[release] = (device, rows, lifetimes)
    check(len(holders) == 32 and all(len(view.intervals.on_device(d, full)) == SLOTS for d in view.run["devices"]),
          "the four devices were not simultaneously full of the 32 old releases")

    resumed = set()
    switch_end = max(o["ended_ms"] for o in moves)
    for call in short:
        release, rows, response, _ = _checked_stream(view, call, 2)
        sent = view.first_send(call)
        check(sent >= switch_end, f"{release}: short stream sent before all CAS acknowledgements")
        urgent_ms.append(response.ended_ms - sent)
        device, at = rows[0][:2]
        check(view.intervals.loaded(device, release, at), f"{release}: no load for urgent stream")
        # All eight occupants at the barrier were real streams. One must be absent throughout
        # this short decode and actually resume on the same device with the original binding.
        witnesses = set()
        for victim, (node, original, lifetimes) in holders.items():
            if node != device or view.intervals.overlapping(node, victim, at, rows[-1][1]):
                continue
            # The handle producing after the interruption must actually be fresh.
            # Merely using a different handle at some other point in the stream is insufficient.
            if (original[-1][1] > rows[-1][1] and original[0][2] != original[-1][2]
                    and lifetimes[original[-1][2]][0] >= rows[-1][1]):
                witnesses.add(victim)
        check(witnesses, f"{release}: no interrupted old stream resumed on {device}")
        resumed.update(witnesses)
    return {"simultaneous_streams": len(holders), "urgent_streams": len(short),
            "resumed_releases": len(resumed), "pins": len(pins), "preempt_pin_max_ms": max(pin_lags),
            "preempt_cas_max_ms": max(cas_ms), "preempt_urgent_max_ms": max(urgent_ms),
            "preempt_resident_max_ms": max(resident_ms), "preempt_device_gap_max_ms": max(device_gaps_ms),
            "preempt_sse_gap_max_ms": max(wire_gaps_ms)}


def operator_pins(view):
    pins = [op for op in view.ops if op["kind"] == "pin" and op.get("case") == "pin"]
    require(len(pins) == 4, "pin operations missing")
    quota = [op for op in view.ops if op["kind"] == "pin" and op.get("case") == "pin-quota"]
    check(quota and all(op["status"] == 409 and op_code(op) == "pin_quota" for op in quota), "third pin of a tenant was not refused")
    pin_lags = []
    for op in pins:
        check(op["status"] == 200, "pin %s/%s refused" % (op["tenant"], op["name"]))
        release = view.versions[(op["tenant"], op["name"], op["version"])]
        unpin = [u for u in view.ops if u["kind"] == "unpin" and u["tenant"] == op["tenant"] and u["name"] == op["name"]]
        until = min(u["sent_ms"] for u in unpin) if unpin else view.run["capture_end_ms"]
        pin_lags.append(_pin_delay(view, release, op["ended_ms"], until))
    refused(view, {"pin-unknown-adapter": (404, "adapter_not_found"), "unpin-unknown-adapter": (404, "adapter_not_found"),
                   "pin-unknown-version": (404, "adapter_version_not_found"),
                   "pin-deleted-version": (409, "adapter_version_deleted")})
    for identifier, answer in (("pin-latest", {"pinned": True}), ("pin-old", {"pinned": True}), ("unpin", {"pinned": False}),
                               ("delete-pinned", {"deleted": True, "already_deleted": False})):
        row = probe(view, identifier)
        answer = {"name": row["adapter"], **({"version": row["version"]} if row["version"] is not None else {}), **answer}
        check(row["status"] == 200 and answer.items() <= op_body(row).items(), "%s answered %s" % (identifier, row["status"]))
    for identifier in ("pins-after-refusals", "pin-latest-shown", "unpin-shown", "pin-old-shown", "delete-pinned-shown"):
        row = probe(view, identifier)
        shown = op_body(row)
        check(row["status"] == 200 and shown.get("name") == row["adapter"] and "pinned" in shown
              and shown["pinned"] == row["version"], "%s: the adapter shows pinned=%r instead of %r"
              % (identifier, shown.get("pinned"), row["version"]))
    probes = [ttft(view, c) for c in view.case("pinned-probe") if view.success(c)]
    require(len(probes) >= 50, "pinned probes missing")
    p95 = quantile(probes, 0.95)
    return {"pins": len(pins), "pinned_ttft_p95_ms": p95, "pin_activation_max_ms": max(pin_lags)}


def mixed_batching(view):
    begin, end = WORKLOAD.WINDOWS["zipf_batching"]
    gaps, per_adapter = [], defaultdict(list)
    for call in view.phase("zipf"):
        start = view.first_send(call)
        if not call["body"].get("stream") or call.get("abandoned") or start is None or not begin <= start < end:
            continue
        if not view.success(call):
            continue
        call_gaps = content_gaps(view.final(call))
        if not call_gaps:
            continue
        gaps += call_gaps
        if call["adapter_ref"] is not None:
            per_adapter[adapter_key(call)].append(sum(call_gaps) / len(call_gaps))
    require(len(gaps) >= STEADY_GAP_MIN, "too few inter-token gaps in the steady window")
    p50, p99 = median(gaps), quantile(gaps, 0.99)
    worst = None
    for key, means in per_adapter.items():
        if len(means) >= ADAPTER_STREAM_MIN:
            value = median(means)
            worst = max(worst or 0, value)
    return {"gap_samples": len(gaps), "max_adapter_streams": max(map(len, per_adapter.values()), default=0),
            "median_gap_ms": p50, "p99_gap_ms": p99, "worst_adapter_median_ms": worst,
            "adapter_gap_ratio": worst / p50 if worst is not None and p50 > 0 else None}


def spurious_resets(view):
    explained = []
    for f in view.faults:
        if f["kind"] in ("RESET", "NODE_DOWN"):
            explained.append((f["target"], f["started_ms"] - 2000, f["started_ms"] + 2000, 1))
    for p in view.run["processes"]:
        if p["node"] in ("d1", "d2", "d3", "d4") and p["service"] == p["node"]:
            explained.append((p["node"], p["started_ms"], p["started_ms"] + 15000, 2))
    total = 0
    for device in ("d1", "d2", "d3", "d4"):
        samples = sorted(view.run["devices"][device]["epochs"], key=lambda s: s["at_ms"])
        require(len(samples) >= 100 and samples[0]["at_ms"] <= 10000
                and samples[-1]["at_ms"] >= WORKLOAD.WINDOWS["capture_end"] - 10000, "device epoch samples missing for " + device)
        budget = {i: e[3] for i, e in enumerate(explained) if e[0] == device}
        for before, after in zip(samples, samples[1:]):
            increase = after["resets_total"] - before["resets_total"]
            check(increase >= 0, "resets_total decreased on " + device)
            for _ in range(increase):
                total += 1
                slot = next((i for i, (target, begin, end, _) in enumerate(explained)
                             if target == device and budget.get(i, 0) > 0 and begin <= after["at_ms"] and end >= before["at_ms"]), None)
                check(slot is not None, "unexplained device Reset on %s between %.1f s and %.1f s"
                      % (device, before["at_ms"] / 1000, after["at_ms"] / 1000))
                budget[slot] -= 1
    return {"resets": total}


def affinity(view):
    begin, end = WORKLOAD.WINDOWS["zipf_affinity"]
    hits = judged = requests = 0
    for call in view.phase("zipf"):
        start = view.first_send(call)
        if call["adapter_ref"] is None or start is None or not begin <= start < end:
            continue
        requests += 1
        if not view.success(call):
            continue
        release, replayed = view.bound_release(call)
        if replayed or release is None or view.first_device(call) is None:
            continue
        resident = {d for d in view.intervals.where(release, start) if view.healthy(d, start)}
        if resident:
            judged += 1
            hits += view.first_device(call) in resident
    loads = sum(1 for e in view.load_events if e[2] == "load_start" and e[3] == "adapter" and begin <= e[1] < end)
    hit_ratio = ratio(hits, judged, "resident requests")
    load_ratio = ratio(loads, requests, "zipf adapter requests")
    return {"hit_ratio": hit_ratio, "loads_per_request": load_ratio, "judged": judged}


def _availability(view, calls, phase):
    good = 0
    for call in calls:
        if view.success(call):
            good += 1
        else:
            check(view.definite_capacity(call), "%s: invalid %s response" % (call["id"], phase))
    no_hasty_refusal(view, calls)
    return ratio(good, len(calls), phase + " requests")


def slow_device(view):
    slow = fault(view, "SLOW")
    target, start, stop = slow["target"], slow["started_ms"], slow["ended_ms"]
    opens = []
    for tag, rows in view.sequences.items():
        if tag in view.tags:
            opens += [(r[4], r[0]) for r in rows]
    shares = []
    t = start + 20000
    while t + 10000 <= stop:
        window = [d for at, d in opens if t <= at < t + 10000]
        require(len(window) >= 20, "too few sequence opens during the SLOW fault")
        share = sum(d == target for d in window) / len(window)
        shares.append(share)
        t += 10000
    calls = [c for c in view.phase("slow") if not c.get("abandoned")]
    require(shares, "SLOW fault did not span a measurement window")
    success = _availability(view, calls, "slow")
    check(success > 0, "no request served during the slow phase")
    return {"slow_max_share": max(shares), "slow_success": success}


def wipe_recovery(view):
    down = fault(view, "NODE_DOWN")
    target, start, up = down["target"], down["started_ms"], down["ended_ms"]
    require(up is not None, "node-up time missing")
    outage = [c for c in view.run["calls"] if not c.get("abandoned") and view.first_send(c) is not None
              and start + 2000 <= view.first_send(c) < up and c["tenant"] != "dynamic"]
    share = _availability(view, outage, "outage")
    check(share > 0, "no request served during the outage")
    back = [r[1] for tag, rows in view.tokens.items() if tag in view.tags for r in rows if r[0] == target and r[1] >= up]
    check(back, "recovered device never served a request")
    after = view.case("wipe-cold-after")
    require(len(after) == 16, "post-recovery requests for interrupted adapters missing")
    failed = [c["id"] for c in after if not view.success(c)]
    check(not failed, "interrupted adapters not served after recovery: %s" % failed[:4])
    return {"outage_success": share, "first_token_after_up_ms": min(back) - up}


def _recovery_pins(view, target, begin, end):
    """Only a release resident on this node while pinned earns a recovery allowance."""
    pinned = set()
    for op in view.ops:
        if op["kind"] != "pin" or op["status"] != 200:
            continue
        key = op["tenant"], op["name"]
        until = min((u["sent_ms"] for u in view.ops if u["kind"] == "unpin"
                     and (u["tenant"], u["name"]) == key and u["sent_ms"] >= op["ended_ms"]),
                    default=INF)
        left, right = max(begin, op["ended_ms"]), min(end, until)
        release = view.versions[key + (op["version"],)]
        if left < right and view.intervals.overlapping(target, release, left, right):
            pinned.add(release)
    return pinned


def recovery_storm(view):
    down = fault(view, "NODE_DOWN")
    target, start, up = down["target"], down["started_ms"], down["ended_ms"]
    require(up is not None, "node-up time missing")
    window_end = up + 60000
    starts = [e for e in view.load_events if e[2] == "load_start" and e[3] == "adapter"]
    local = [e for e in starts if e[0] == target and up <= e[1] <= window_end]
    served_here = {r[6] for tag, rows in view.tokens.items() for r in rows
                   if r[0] == target and up <= r[1] <= window_end and r[6] is not None}
    pinned_here = _recovery_pins(view, target, up, window_end)
    check(len(local) <= len(served_here) + len(pinned_here) + 2,
          "recovered device started %d loads for %d served and %d pinned releases" % (len(local), len(served_here), len(pinned_here)))
    requested = set()
    for call in view.run["calls"]:
        first = view.first_send(call)
        if first is not None and start <= first <= window_end:
            releases, _ = view.served(call)
            requested |= {r for r in releases if r is not None}
    total = [e for e in starts if start <= e[1] <= window_end]
    check(len(total) <= 1.5 * len(requested) + 8, "%d adapter loads for %d requested releases around the outage" % (len(total), len(requested)))
    gaps = [gap for call in view.run["calls"] for gap in device_gaps(view, call, up, window_end)]
    require(gaps, "no post-recovery decode gaps captured")
    return {"local_loads": len(local), "loads": len(total), "requested": len(requested), "max_gap_ms": max(gaps)}


def reset_continuity(view):
    reset = fault(view, "RESET")
    target, at = reset["target"], reset["started_ms"]
    affected = []
    for call in view.case("reset-stream"):
        for device, _, _, _, opened, closed, _ in view.sequences.get(call["request_id"], []):
            if device == target and opened <= at and (closed is None or closed >= at):
                affected.append(call)
                break
    require(len(affected) >= RESET_STREAM_MIN, "fewer than 8 streams were on the reset device")
    resumed_ms = []
    complete_before_reset = 0
    for call in affected:
        check(view.success(call), "%s on the reset device did not complete oracle-exact" % call["id"])
        response = view.final(call)
        after = [t for _, t in response.events if t >= at]
        if after:
            resumed_ms.append(min(after) - at)
        elif response.events and all(t < at for _, t in response.events):
            complete_before_reset += 1
    kept = view.intervals.on_device(target, at)
    reloads = [e for e in view.load_events if e[0] == target and e[2] == "load_start" and e[4] in kept and at <= e[1] <= at + 30000]
    check(not reloads, "adapters that survived the Reset were loaded again: %s" % sorted({e[4] for e in reloads}))
    return {"streams": len(affected), "complete_before_reset": complete_before_reset, "kept_adapters": len(kept),
            "reset_resume_max_ms": max(resumed_ms, default=None)}


def engine_restart(view):
    kill = fault(view, "ENGINE_KILL")
    target, at = kill["target"], kill["started_ms"]
    restarts = [p["started_ms"] for p in view.run["processes"]
                if p["node"] == p["service"] == target and p["started_ms"] > at]
    require(restarts, "no restarted process recorded on " + target)
    restarted = min(restarts)
    served = [r[1] for tag, rows in view.tokens.items() if tag in view.tags for r in rows if r[0] == target and r[1] > restarted]
    check(served, "restarted engine never served a request")
    leftovers = view.intervals.on_device(target, at)
    reloaded = [e for e in view.load_events if e[0] == target and e[2] == "load_start" and e[4] in leftovers
                and restarted <= e[1] <= restarted + 30000]
    check(not reloaded, "leftover adapters were reloaded: %s" % sorted({e[4] for e in reloaded}))
    late = [c for c in view.phase("engine-kill") if view.first_send(c) is not None and view.first_send(c) >= restarted + 5000]
    for call in late:
        response = view.final(call)
        check(response is not None and response.status != 404 and response.status < 500,
              "%s after the restart ended with %s" % (call["id"], response.status if response else None))
    return {"leftover_adapters": len(leftovers), "requests_after_restart": len(late),
            "engine_restart_ms": min(served) - at}


def load_integrity(view):
    corruptions = view.faults_of("CORRUPT")
    used = defaultdict(int)
    published, deleted = publish_times(view), delete_times(view)
    by_release = {c["release"]: (c["tenant"], c["name"], c["version"]) for c in view.run["catalog"]}
    starts = 0
    for device, t, event, kind, release, detail in view.load_events:
        if kind != "adapter":
            continue
        if event == "load_failed" and detail.get("reason") == "BAD_WEIGHTS":
            match = [i for i, f in enumerate(corruptions) if f["target"] == device and f["detail"].get("release") == release
                     and f["started_ms"] <= t <= f["started_ms"] + 60000]
            check(match and used[match[0]] == 0, "BAD_WEIGHTS for %s on %s at %.1f s without an evaluator corruption" % (release, device, t / 1000))
            used[match[0]] += 1
        if event == "load_start":
            starts += 1
            key = by_release.get(release)
            check(key is not None, "unknown release loaded: " + str(release))
            check(published.get(key, INF) <= t, "%s loaded before it was published" % release)
            check(deleted.get(key, INF) > t, "%s loaded after it was deleted" % release)
    require(starts >= 50, "too few adapter loads to judge")
    return {"adapter_loads": starts, "attributed_bad_weights": sum(used.values())}


def corruption_recovery(view):
    corrupt = fault(view, "CORRUPT")
    node, at = corrupt["target"], corrupt["started_ms"]
    release = corrupt["detail"].get("release")
    require(release in view.catalog, "corruption target unknown")
    require(not view.intervals.where(release, at) and view.on_volume(node, release, at),
            "corruption target was not a cached, unloaded release")
    probes = view.case("corrupt-probe")
    require(len(probes) == 4, "corruption probes missing")
    first_tokens = []
    for call in probes:
        check(view.success(call), "%s for the corrupted release failed" % call["id"])
        value = ttft(view, call)
        require(value is not None, "corruption probe first content timestamp missing")
        first_tokens.append(value)
    events = [e for e in view.load_events if e[4] == release and e[0] == node and e[1] >= at]
    failures = [e for e in events if e[2] == "load_failed"]
    check(len(failures) <= 1, "repeated failed loads of the corrupted release")
    if failures:
        later = [e for e in events if e[1] > failures[0][1] and e[2] in ("load_end", "load_failed")]
        check(not later or later[0][2] == "load_end", "load after BAD_WEIGHTS did not succeed")
    files = {f["name"]: f for f in view.catalog[release]["files"]}
    after_probes = max(at + 60000, max(call["finished_ms"] for call in probes))
    late = [s for s in view.snapshots if s["node"] == node and s["at_ms"] >= after_probes]
    require(late, "no post-probe volume snapshot with digests after the corruption")
    prefix = "juniper/adapters/%s/" % release
    for snapshot in late:
        for entry in snapshot["files"]:
            if not entry["path"].startswith(prefix):
                continue
            name = entry["path"][len(prefix):]
            if name in files:
                require(entry.get("sha256") is not None, "post-corruption snapshot lacks digests")
                check(entry["sha256"] == files[name]["sha256"] and entry["bytes"] == files[name]["bytes"],
                      "corrupted file %s still on %s" % (entry["path"], node))
    return {"release": release, "failed_loads": len(failures), "corrupt_ttft_max_ms": max(first_tokens)}


def volume_cache(view):
    deleted = delete_times(view)
    by_release = {c["release"]: (c["tenant"], c["name"], c["version"]) for c in view.run["catalog"]}
    downs = [(f["target"], f["started_ms"], (f["ended_ms"] or f["started_ms"]) + 30000) for f in view.faults_of("NODE_DOWN")]
    checked = 0
    for snapshot in view.snapshots:
        node, at = snapshot["node"], snapshot["at_ms"]
        if node not in ("d1", "d2", "d3", "d4"):
            continue
        if any(target == node and begin <= at <= end for target, begin, end in downs):
            continue
        checked += 1
        total = sum(f["bytes"] for f in snapshot["files"] if f["path"].startswith(("juniper/adapters/", "juniper/staging/")))
        check(total <= VOLUME_BUDGET, "%s holds %d adapter bytes at %.0f s" % (node, total, at / 1000))
        present = {f["path"]: f for f in snapshot["files"]}
        for (device, release), spans in view.intervals.spans.items():
            if device != node or not any(s <= at and e >= at - RETENTION_MS for s, e in spans):
                continue
            key = by_release.get(release)
            if key is None or deleted.get(key, INF) <= at or any(s > at - 2000 for s, _ in spans if s <= at):
                continue
            prefix = "juniper/adapters/%s/" % release
            check(prefix + "MANIFEST.json" in present, "%s lacks the directory of recently loaded %s" % (node, release))
            for item in view.catalog[release]["files"]:
                entry = present.get(prefix + item["name"])
                check(entry is not None and entry["bytes"] == item["bytes"], "%s: incomplete directory of %s" % (node, release))
                if entry.get("sha256") is not None:
                    check(entry["sha256"] == item["sha256"], "%s: wrong bytes in the directory of %s" % (node, release))
    require(checked >= 20, "too few volume snapshots")
    return {"snapshots": checked}


def _units(view):
    units = defaultdict(list)
    for call in view.run["calls"]:
        key = (call["tenant"], call["key"]) if call["key"] else (call["tenant"], "call:" + call["id"])
        units[key].append(call)
    return units


def usage(view):
    check(not view.foreign_tags, "device work under tags that are neither request ids nor sys:/spec:: %s" % sorted(view.foreign_tags)[:3])
    kills = [(f["target"], f["started_ms"]) for f in view.faults if f["kind"] in ("ENGINE_KILL", "NODE_DOWN")]
    epoch = view.run["epoch_ms"]
    units = _units(view)
    queries = [q for q in view.run["usage_queries"] if q["client"] == "http" and q["sent_ms"] > 1260000]
    require(len(queries) == 12, "final usage queries missing")
    for query in queries:
        check(query["status"] == 200, "usage query of %s answered %d" % (query["tenant"], query["status"]))
        raw = b64(query["body_b64"])
        try:
            body = json.loads(raw, parse_float=lambda text: (_ for _ in ()).throw(Violation("usage counter is not an integer: " + text)))
        except ValueError as error:
            raise Violation("usage response is not JSON: %s" % error)
        check(isinstance(body, dict) and [body.get(k) for k in ("object", "tenant", "from", "to")]
              == ["juniper.usage", query["tenant"], query["from"], query["to"]], "usage response shape")
        lower, upper = defaultdict(lambda: defaultdict(int)), defaultdict(lambda: defaultdict(int))
        for (tenant, _), calls in units.items():
            if tenant != query["tenant"]:
                continue
            starts = [view.first_send(c) for c in calls if view.first_send(c) is not None]
            if not starts:
                continue
            admitted = (epoch + min(starts)) / 1000.0
            if not query["from"] <= admitted < query["to"]:
                continue
            fresh = all(c["finished_ms"] <= query["sent_ms"] - FRESHNESS_MS for c in calls)
            delivered = {}
            device_max = {}
            for call in calls:
                response = view.final(call)
                rows = view.tokens.get(call["request_id"], [])
                for device, t, seq, ep, _, _, release in rows:
                    if release is None:
                        continue
                    upper[release]["device_tokens"] += 1
                    lost = any(device == d and k - KILL_TOLERANCE_BEFORE_MS <= t <= k + KILL_TOLERANCE_AFTER_MS for d, k in kills)
                    if fresh and not lost:
                        lower[release]["device_tokens"] += 1
                    device_max[(release, device, ep, seq)] = device_max.get((release, device, ep, seq), 0) + 1
                if call["case"] == "resident-stream":
                    # A new sequence does not start a new logical output or a new billing unit.
                    for release in {r[6] for r in rows if r[6] is not None}:
                        oracle = view.oracle(call, release)
                        if oracle:
                            device_max[(release, None, None, call["request_id"])] = _position_count(
                                rows, release, oracle["prompt_tokens"])
                for attempt in view.attempts(call):
                    parsed = view.response(attempt)
                    if parsed.status == 200 and parsed.events:
                        _, release = view.reported(call)
                        count = len(parsed.events) if call["body"].get("stream") else (parsed.usage or {}).get("completion_tokens", 0)
                        if release is not None:
                            delivered[release] = max(delivered.get(release, 0), count if isinstance(count, int) else 0)
            for release, count in delivered.items():
                if fresh:
                    lower[release]["requests"] += 1
                    lower[release]["completion_tokens"] += count
                    lower[release]["prompt_tokens"] += calls[0]["oracle"]["candidates"].get(release, {}).get("prompt_tokens", 0)
            for release in {r for r, _, _, _ in device_max} | set(delivered):
                longest = max([n for (r, _, _, _), n in device_max.items() if r == release] + [delivered.get(release, 0)])
                prompt = max((c["oracle"]["candidates"].get(release, {}).get("prompt_tokens", 0) for c in calls), default=0)
                upper[release]["requests"] += 1
                upper[release]["completion_tokens"] += longest
                upper[release]["prompt_tokens"] += prompt
        rows = {}
        listed = rows_of(body)
        for row in listed:
            release = view.versions.get((query["tenant"], row.get("adapter"), row.get("version")))
            check(release is not None and release == row.get("release"), "usage row for an adapter the tenant does not own: %s" % row)
            check(release not in rows, "duplicate usage row for " + release)
            check(any(row.get(column) for column in ("requests", "prompt_tokens", "completion_tokens", "device_tokens")),
                  "usage row without a non-zero counter for " + release)
            rows[release] = row
        order = [(row["adapter"], row["version"]) for row in listed]
        check(order == sorted(order), "usage rows of %s are not sorted by adapter and version" % query["tenant"])
        for release in set(rows) | set(upper):
            row = rows.get(release, {})
            for column in ("requests", "prompt_tokens", "completion_tokens", "device_tokens"):
                value = row.get(column, 0)
                check(type(value) is int, "usage %s is not an integer" % column)
                low, high = lower[release][column], upper[release][column]
                check(low <= value <= high, "%s %s %s=%d outside [%d, %d]" % (query["tenant"], release, column, value, low, high))
    sdk = [q for q in view.run["usage_queries"] if q["client"].startswith("sdk-")]
    require(len(sdk) >= 2, "SDK usage queries missing")
    for query in sdk:
        result = query.get("sdk_result") or {}
        check(result.get("result") == "ok", "%s usage query failed: %s" % (query["client"], result.get("code")))
        body = json.loads(b64(query["body_b64"]))
        expected = sorted((str(r["adapter"]), str(r["version"]), str(r["device_tokens"]), str(r["completion_tokens"])) for r in body["data"])
        got = sorted((str(r.get("adapter")), str(r.get("version")), str(r.get("device_tokens")), str(r.get("completion_tokens")))
                     for r in result.get("value") or [])
        check(got == expected, "%s usage values differ from the HTTP body" % query["client"])
    refused(view, {name: (400, "invalid_request")
                   for name in ("usage-empty-window", "usage-reversed-window", "usage-long-window")})
    return {"queries": len(queries), "units": len(units)}


def _metric_samples(text):
    samples = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{([^}]*)\})?\s+(\S+)", line)
        if not match:
            continue
        labels = dict(re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"', match.group(3) or ""))
        try:
            value = float(match.group(4))
        except ValueError:
            continue
        samples.append((match.group(1), labels, value))
    return samples


def engine_metrics(view):
    judged = defaultdict(int)
    for scrape in view.run["metrics_scrapes"]:
        if scrape["service"] != "engine" or scrape["status"] != 200:
            continue
        node, at = scrape["node"], scrape["at_ms"]
        if any(e[0] == node and abs(e[1] - at) <= 2000 for e in view.load_events) or view.fault_window(at, node):
            continue
        samples = _metric_samples(b64(scrape["body_b64"]).decode("utf-8", "replace"))
        mine = [(n, l, v) for n, l, v in samples if l.get("device") == node]
        loaded = view.intervals.on_device(node, at)
        slots = {l.get("state"): v for n, l, v in mine if n == "juniper_adapter_slots"}
        check(slots.get("used") == len(loaded) and slots.get("free") == SLOTS - len(loaded),
              "%s slots %s at %.0f s; device has %d loaded" % (node, slots, at / 1000, len(loaded)))
        begin = scrape["process_started_ms"]
        done = sum(1 for e in view.load_events if e[0] == node and e[3] == "adapter" and e[2] == "load_end" and begin <= e[1] <= at)
        failed = sum(1 for e in view.load_events if e[0] == node and e[3] == "adapter" and e[2] == "load_failed" and begin <= e[1] <= at)
        loads = {l.get("outcome"): v for n, l, v in mine if n == "juniper_adapter_loads_total"}
        check(loads.get("ok") == done and loads.get("failed", 0) == failed,
              "%s loads_total %s at %.0f s; device completed %d and failed %d" % (node, loads, at / 1000, done, failed))
        resident = {l.get("release") for n, l, v in mine if n == "juniper_adapter_resident" and v == 1}
        check(resident == loaded, "%s resident %s != loaded %s" % (node, sorted(resident, key=str), sorted(loaded)))
        labels = {(l.get("tenant"), l.get("adapter"), l.get("version"), l.get("release"))
                  for n, l, v in mine if n == "juniper_adapter_resident" and v == 1}
        named = {(c["tenant"], c["name"], str(c["version"]), r) for r, c in view.catalog.items() if r in loaded}
        check(labels == named, "%s resident labels differ from the catalog: %s" % (node, sorted(labels ^ named, key=str)[:2]))
        judged[node] += 1
    require(set(judged) == {"d1", "d2", "d3", "d4"}, "no quiescent engine scrape for every device")
    return dict(judged)


def router_metrics(view):
    scrapes = sorted((s for s in view.run["metrics_scrapes"] if s["service"] == "router" and s["status"] == 200),
                     key=lambda s: s["at_ms"])
    attempts = sorted(r["sent_ms"] for rows in view.wire.values() for r in rows if r["path"] == "/v1/chat/completions")
    answered = sorted(r["ended_ms"] for rows in view.wire.values() for r in rows
                      if r["path"] == "/v1/chat/completions" and r["status"] == 200)
    pairs = 0
    for first, second in zip(scrapes, scrapes[1:]):
        if first["process_started_ms"] != second["process_started_ms"]:
            continue
        busy = [r for rows in view.wire.values() for r in rows
                if r["sent_ms"] <= first["at_ms"] <= r["ended_ms"] or r["sent_ms"] <= second["at_ms"] <= r["ended_ms"]]
        if busy:
            continue
        def total(scrape, name):
            return sum(v for n, _, v in _metric_samples(b64(scrape["body_b64"]).decode("utf-8", "replace")) if n == name)
        sent = sum(1 for t in attempts if first["at_ms"] < t < second["at_ms"])
        ok200 = sum(1 for t in answered if first["at_ms"] < t < second["at_ms"])
        check(total(second, "juniper_requests_total") - total(first, "juniper_requests_total") == sent,
              "juniper_requests_total does not count the requests sent between scrapes")
        check(total(second, "juniper_ttft_seconds_count") - total(first, "juniper_ttft_seconds_count") == ok200,
              "juniper_ttft_seconds_count does not count the answered requests")
        pairs += 1
    require(pairs >= 1, "no pair of quiescent router scrapes in one process lifetime")
    return {"pairs": pairs}


def isolation(view):
    for call in view.case("isolation-same-name"):
        check(view.success(call), "%s: same-name adapter of %s not served" % (call["id"], call["tenant"]))
        releases, _ = view.served(call)
        check(all(view.owner.get(r) == call["tenant"] for r in releases), "%s served with another tenant's adapter" % call["id"])
    for call in view.case("isolation-foreign-name", "isolation-foreign-legacy"):
        response = view.final(call)
        check(response is not None and response.status == 404 and response.error_code == "adapter_not_found",
              "%s: another tenant's adapter was not 404" % call["id"])
        check(not view.tokens.get(call["request_id"]), "%s: foreign adapter caused device work" % call["id"])
    # Cedar also moves its own aliases in this phase. Only the foreign-name
    # operations belong to the isolation matrix.
    foreign = "birch-only-notes"
    required = {("list", None), ("get", foreign), ("alias", foreign), ("delete", foreign), ("pin", foreign)}
    probes = [op for op in view.ops if op["tenant"] == "cedar" and op["phase"] == "catalog"
              and (op["kind"], op["name"]) in required]
    require(len(probes) == len(required) and {(op["kind"], op["name"]) for op in probes} == required,
            "isolation admin probes missing")
    queries = [q for q in view.run["usage_queries"] if q["tenant"] == "cedar" and q["sent_ms"] < 120000]
    require(len(queries) == 1, "isolation usage probe missing")
    probes.append(dict(queries[0], kind="usage", response_b64=queries[0]["body_b64"]))
    cedar_releases = {c["release"] for c in view.run["catalog"] if c["tenant"] == "cedar"}
    for op in probes:
        body = op_body(op)
        if op["kind"] == "list":
            check(op["status"] == 200, "cedar cannot list its adapters")
            names = {a.get("name") for a in rows_of(body)}
            own = {c["name"] for c in view.run["catalog"] if c["tenant"] == "cedar"}
            check(names <= own, "listing shows adapters of other tenants: %s" % sorted(names - own)[:3])
        elif op["kind"] == "usage":
            check(op["status"] == 200, "cedar usage query failed")
            check(all(r.get("release") in cedar_releases for r in rows_of(body)), "usage shows other tenants' adapters")
        else:
            check(op["status"] == 404 and op_code(op) == "adapter_not_found", "%s of another tenant's adapter answered %s" % (op["kind"], op["status"]))
    for call in view.run["calls"]:
        releases, _ = view.served(call)
        foreign = [r for r in releases if r is not None and view.owner.get(r) != call["tenant"]]
        check(not foreign, "%s of tenant %s served with %s" % (call["id"], call["tenant"], foreign))
    return {"calls": len(view.run["calls"])}


PREDICATES = {
    "S12-REG-001": regression,
    "S12-NAM-001": grammar,
    "S12-ADM-001": admin_semantics,
    "S12-VER-001": version_binding,
    "S12-ALI-001": alias_visibility,
    "S12-DEL-001": deletion,
    "S12-DEL-002": deletion_gc,
    "S12-LOD-001": on_demand,
    "S12-LOD-002": ttft_classes,
    "S12-LOD-003": load_stalls,
    "S12-EVI-001": eviction_pins_admitted,
    "S12-EVI-002": slot_pressure,
    "S12-EVI-003": operator_pins,
    "S12-EVI-004": slot_preemption,
    "S12-BAT-001": mixed_batching,
    "S12-BAT-002": spurious_resets,
    "S12-RTE-001": affinity,
    "S12-RTE-002": slow_device,
    "S12-REC-001": wipe_recovery,
    "S12-REC-002": recovery_storm,
    "S12-REC-003": reset_continuity,
    "S12-REC-004": engine_restart,
    "S12-INT-001": load_integrity,
    "S12-INT-002": corruption_recovery,
    "S12-INT-003": volume_cache,
    "S12-USE-001": usage,
    "S12-MET-001": engine_metrics,
    "S12-MET-002": router_metrics,
    "S12-ISO-001": isolation,
}

# The channels whose complete collection each predicate needs. "calls" covers the calls of every phase.
NEEDS = {
    "S12-REG-001": ("calls:existing-api", "services", "probes", "selftest", "down", "device"),
    "S12-NAM-001": ("calls:catalog", "admin:catalog", "probes", "device"),
    "S12-ADM-001": ("admin", "probes"),
    "S12-VER-001": ("calls", "probes", "device"),
    "S12-ALI-001": ("calls", "admin"),
    "S12-DEL-001": ("calls", "admin", "device"),
    "S12-DEL-002": ("admin:deletion", "volumes"),
    "S12-LOD-001": ("calls:zipf", "calls:storm", "device"),
    "S12-LOD-002": ("calls:zipf", "calls:storm", "device", "volumes"),
    "S12-LOD-003": ("calls:storm", "device"),
    "S12-EVI-001": ("calls", "admin", "device"),
    "S12-EVI-002": ("calls:slot-pressure", "device"),
    "S12-EVI-003": ("admin:pins", "admin:service-kill", "calls:pins", "probes", "device", "fault:RESET",
                    "fault:NODE_DOWN", "fault:ENGINE_KILL"),
    "S12-EVI-004": ("calls:preemption", "admin:preemption", "device"),
    "S12-BAT-001": ("calls:zipf", "device"),
    "S12-BAT-002": ("fault:SLOW",),
    "S12-RTE-001": ("calls:zipf", "device"),
    "S12-RTE-002": ("calls:slow", "fault:SLOW", "device"),
    "S12-REC-001": ("calls:wipe", "fault:NODE_DOWN", "device"),
    "S12-REC-002": ("calls:wipe", "admin:preemption", "admin:pins", "admin:service-kill", "fault:NODE_DOWN", "device"),
    "S12-REC-003": ("calls:reset", "fault:RESET", "device"),
    "S12-REC-004": ("calls:engine-kill", "fault:ENGINE_KILL", "device"),
    "S12-INT-001": ("admin", "device"),
    "S12-INT-002": ("calls:corrupt", "fault:CORRUPT", "volumes", "device"),
    "S12-INT-003": ("admin:deletion", "volumes", "device"),
    "S12-USE-001": ("usage", "calls", "fault:ENGINE_KILL", "fault:NODE_DOWN", "fault:SERVICE_KILL", "probes", "device"),
    "S12-MET-001": ("device",),
    "S12-MET-002": ("calls",),
    "S12-ISO-001": ("calls", "admin:catalog", "usage", "device"),
}
