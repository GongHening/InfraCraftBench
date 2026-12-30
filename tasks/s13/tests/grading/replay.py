# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reduce the post-rollback replay experiment from trusted, sealed observations."""
from base64 import b64decode
import json

from common import Violation, check, latency, require
from evidence import gunzip_b64
from predicates import V1, V2, compare_output, control, reconcile_metrics, retirement

FRESH = {"write-s": V2, "write-t": V2, "bind-s": V1, "other-tenant": V1,
         "sticky-s": V1, "first-t": V2, "fresh-u": V2}
REPLAY = {"retired-s": "write-s", "retired-t": "write-t", "replay-s": "write-s", "replay-t": "write-t"}
REJECT = {"conflict": (409, "idempotency_conflict"), "too-long": (400, "context_length_exceeded")}
ROLLOUTS = "/admin/v1/rollouts"


def one(rows, name):
    require(len(rows) == 1, "expected exactly one " + name)
    return rows[0]


def command(v, label, status, state, weight=None, parent=None):
    row = one(control(v, label), label)
    path = ROLLOUTS if parent is None else ROLLOUTS + "/" + parent + "/" + label.removeprefix("rpl-")
    request = (dict(family="sim-7b", to_release=V2, weight=weight) if parent is None else
               {} if weight is None else dict(weight=weight))
    require(row["method"] == "POST" and row["path"] == path and row["request_body"] == request
            and row["sent_ms"] <= row["ended_ms"], label + ": control input mismatch")
    body = row["response_body"]
    check(row["status"] == status and isinstance(body, dict) and body.get("state") == state,
          label + ": rollout transition failed")
    ident, accepted = body.get("id"), body.get("accepted_at_ms")
    check(isinstance(ident, str) and ident and (parent is None or ident == parent)
          and body.get("from_release") == V1 and body.get("to_release") == V2
          and (weight is None or body.get("weight") == weight), label + ": wrong rollout or weight")
    check(type(accepted) is int and row["sent_ms"] - 5 <= accepted - v.run["epoch_ms"] <= row["ended_ms"] + 5,
          label + ": invalid admission boundary")
    return row, ident


def timeline(v, calls):
    first, a = command(v, "rpl-create-a", 201, "active", 100)
    rollback, _ = command(v, "rpl-rollback", 202, "rolling_back", parent=a)
    polls = control(v, "rpl-status")
    require(polls and all(row["path"] == ROLLOUTS + "/" + a and row["method"] == "GET"
                          for row in polls), "rollout A terminal poll missing")
    terminal = polls[-1]
    check(terminal["status"] == 200 and isinstance(terminal["response_body"], dict)
          and terminal["response_body"].get("id") == a and terminal["response_body"].get("state") == "rolled_back",
          "rollout A did not reach rolled_back before the restart")
    second, b = command(v, "rpl-create-b", 201, "active", 0)
    check(a != b, "rollout id reused")
    weight, _ = command(v, "rpl-weight", 200, "active", 100, b)

    fault = one([f for f in v.run["faults"] if f["scope"] == "durable-replay"], "router kill")
    killed = fault["started_ms"]
    recovered = one([r for r in v.run["router_restarts"] if r["scope"] == "durable-replay"], "router readiness observation")
    starts = recovered["starts"]
    require(any(s["pid"] == fault["pid"] and s["at_ms"] <= killed for s in starts),
            "agent start history does not contain killed router")
    check(recovered["state"] == "running" and recovered["status"] == 200
          and starts[-1]["pid"] != fault["pid"]
          and killed < starts[-1]["at_ms"] <= recovered["at_ms"],
          "router did not recover under a new PID")

    def scrape(label):
        row = one([m for m in v.run["metrics"] if m["label"] == label and m["service"] == "router"], label)
        require(row["quiescent"], label + ": not quiescent")
        check(row["status"] == 200, label + ": router scrape failed")
        return row

    pre, mid, post = map(scrape, ("pre-replay", "post-retired", "post-replay"))

    def interval(phase):
        rows = [c for c in calls.values() if c["phase"] == "rpl-" + phase]
        return min(c["started_ms"] for c in rows), max(c["finished_ms"] for c in rows)

    start, written = interval("original")
    offline, retired = interval("offline")
    binding, bound = interval("bind")
    replay, replayed = interval("replay")
    routing, routed = interval("route")
    require(first["ended_ms"] < start and written + 10000 <= rollback["sent_ms"]
            and rollback["ended_ms"] <= terminal["sent_ms"] <= terminal["ended_ms"] <= killed
            and recovered["at_ms"] <= pre["at_ms"] < offline and retired + 10000 <= mid["at_ms"] < second["sent_ms"]
            and second["ended_ms"] < binding and bound <= weight["sent_ms"] and weight["ended_ms"] < replay
            and replayed <= routing and routed + 10000 <= post["at_ms"] <= v.run["capture_end_ms"],
            "replay stages overlap or lack required barriers")
    require(routed - start < 3600000 and routed - binding < 600000, "replay or sticky-session window expired")
    transition = rollback["response_body"]["accepted_at_ms"] - v.run["epoch_ms"]
    unload_ms = retirement(v, (V2, v.catalog.adapter_for(V2)), transition,
                           terminal["ended_ms"], second["sent_ms"])
    # The probe starts with rollout A and ends at the last quiescent scrape.
    # Inspect events individually, including work on sequences opened earlier.
    allowed = {calls[case]["request_id"]: calls[case] for case in FRESH}
    for seq in v.run["sequences"]:
        times = [seq["opened_ms"], *(t[2] for t in seq["tokens"]), *(p[2] for p in seq["prefill"])]
        work = [at for at in times if first["sent_ms"] <= at <= post["at_ms"]]
        if not work:
            continue
        check(not any(pre["at_ms"] <= at <= mid["at_ms"] for at in work),
              "device work during retired replay: " + seq["tag"])
        call = allowed.pop(seq["tag"], None)
        check(call is not None, "unexpected device sequence during replay probe: " + seq["tag"])
        leg = v.final(call)
        check(leg is not None and all(leg["sent_ms"] - 5 <= at <= leg["ended_ms"] + 5 for at in work),
              "device work outside the fresh request: " + seq["tag"])
    return pre, mid, post, recovered["at_ms"] - killed, unload_ms


def payload(leg, partial=False):
    """JSON identity includes response IDs, all SSE fields and event boundaries. With partial, the complete
    events of a stream that was cut."""
    raw = gunzip_b64(leg["body_gzip_b64"])
    try:
        if "text/event-stream" not in leg["response_headers"].get("content-type", ""):
            return json.loads(raw)
        events = []
        raw = raw.replace(b"\r\n", b"\n")
        if partial:
            raw = raw[:raw.rfind(b"\n\n") + 1]
        for block in raw.split(b"\n\n"):
            data = b"\n".join(line[5:].lstrip(b" ") for line in block.split(b"\n") if line.startswith(b"data:"))
            if data:
                events.append("[DONE]" if data == b"[DONE]" else json.loads(data))
        return events
    except ValueError as error:
        raise Violation(leg["id"] + ": malformed replay payload") from error


def verify_call(v, case, call, calls):
    legs = v.legs.get(call["id"], [])
    check(len(legs) == 1, case + ": expected a single ingress request")
    leg, headers = legs[0], legs[0]["request_headers"]
    require(call["started_ms"] <= leg["sent_ms"] <= call["finished_ms"], case + ": invalid ingress timing")
    check(headers.get("x-idd-request-id") == call["request_id"] and headers.get("idempotency-key") == call["key"]
          and headers.get("x-halyard-session") == call["session"] and call["extra"].get("authenticated") is True,
          case + ": changed tag, key, session or caller")
    try:
        request = json.loads(b64decode(leg["request_body_b64"], validate=True))
    except ValueError as error:
        raise Violation(case + ": malformed request") from error
    check(request == call["body"], case + ": SDK changed the request body")
    parsed = v.parsed(leg)
    sequences = v.sequences(call)
    if case in REJECT:
        check((leg["status"], parsed["error"]) == REJECT[case]
              and parsed["headers"].get("x-halyard-definite") == "true"
              and not sequences and not parsed["replay"], case + ": not the required definite error")
        return
    expected = FRESH.get(case, V2)
    adapter = v.catalog.adapter_for(expected) if call["model"] == "sim-7b:support" else None
    check(v.success(call) and v.served(call) == (expected, adapter, v.catalog.template_of(expected))
          and parsed["stream"] == call["body"]["stream"]
          and parsed["headers"].get("x-idd-request-id") == call["request_id"],
          case + ": response, serving tuple or request id differs")
    check(parsed["replay"] == (case in REPLAY), case + ": incorrect replay marker")
    compare_output(v, call)
    if case in REPLAY:
        original = v.final(calls[REPLAY[case]])
        stored = payload(original)
        # An SSE stream may carry its completion id in just one data event.
        parts = stored if isinstance(stored, list) else [stored]
        check(any(isinstance(part, dict) and part.get("id") not in (None, "") for part in parts),
              case + ": missing original response id")
        check(not sequences and original["request_body_b64"] == leg["request_body_b64"]
              and stored == payload(leg), case + ": re-executed or changed stored response")
    else:
        check(len(sequences) == 1 and leg["sent_ms"] - 5 <= sequences[0]["opened_ms"] <= leg["ended_ms"] + 5
              and len(sequences[0]["tokens"]) == parsed["usage"]["completion_tokens"],
              case + ": expected one fresh device execution")


def records(v, calls, mid, post):
    ledger = one([s for s in v.run["ledger_snapshots"] if s["label"] == "final"], "final ledger")
    require(ledger["exit_code"] == 0, "final ledger export failed")
    epoch = v.run["epoch_ms"]
    rollback = control(v, "rpl-rollback")[0]["sent_ms"]
    next_round = control(v, "rpl-create-b")[0]["sent_ms"]
    first_end = max(calls[k]["finished_ms"] for k in ("write-s", "write-t"))
    windows = {"original": (first_end + 5000, rollback), "retired": (mid["at_ms"], next_round),
               "active": (post["at_ms"], ledger["at_ms"])}
    units = {(calls[k]["tenant"], calls[k]["key"]): calls[k] for k in FRESH}
    for tenant in ("acme", "globex"):
        after = one([q for q in v.run["usage_queries"] if q["label"] == "post-replay" and q["tenant"] == tenant],
                    tenant + " final usage query")
        require(post["at_ms"] <= after["sent_ms"] <= ledger["at_ms"], "misplaced final usage query")
        for label, (lo, hi) in windows.items():
            query = one([q for q in v.run["record_queries"] if q["label"] == label and q["tenant"] == tenant],
                        tenant + " " + label + " records")
            require(lo <= query["sent_ms"] <= hi, "misplaced records query")
            body = query["body"]
            check(query["status"] == 200 and isinstance(body, dict) and isinstance(body.get("data"), list)
                  and body.get("next_cursor") is None, label + ": incomplete records response")
            actual = body["data"]
            expected = {key: c for (t, key), c in units.items() if t == tenant
                        and (label == "active" or c["phase"] == "rpl-original")}
            check(len(actual) == len(expected) and all(isinstance(r, dict) for r in actual),
                  label + ": extra or missing billing records")
            for key, call in expected.items():
                require(query["from"] * 1000 <= epoch + call["started_ms"] < query["to"] * 1000,
                        "records query does not cover original admission")
                rows = [r for r in actual if r.get("unit_key") == key]
                exported = [r for r in ledger["rows"] if r.get("tenant") == tenant and r.get("unit_key") == key]
                check(len(rows) == len(exported) == 1, key + ": missing or duplicate charge")
                row, entry = rows[0], exported[0]
                release, adapter, template = v.served(call)
                usage = v.parsed(v.final(call))["usage"]
                values = dict(unit_id=entry.get("unit_id"), admitted_ms=entry.get("admitted_ms"), requests=1,
                              release=release, adapter=adapter, template=template, **usage)
                check(type(values["unit_id"]) is int and 0 < values["unit_id"] < 2**63
                      and type(values["admitted_ms"]) is int
                      and call["started_ms"] - 5 <= values["admitted_ms"] - epoch <= call["finished_ms"] + 5
                      and all(k in row and type(row[k]) is type(n) and row[k] == n for k, n in values.items())
                      and all(k in entry and entry[k] == n for k, n in values.items() if k != "total_tokens"),
                      key + ": billing identity, original admission or charge changed")


def durable_replay(v):
    require(v.plan == "canary-rollback", "durable replay requires canary-rollback")
    rows = [c for c in v.run["calls"] if c["phase"].startswith("rpl-")]
    calls = {c["case"]: c for c in rows}
    require(len(calls) == len(rows) and set(calls) == set(FRESH) | set(REPLAY) | set(REJECT),
            "replay scenarios missing")
    long_call = calls["write-s"]
    require(len(v.prompt(long_call, V1)) + long_call["body"]["max_tokens"] - 1 > 8192
            >= len(v.prompt(long_call, V2)) + long_call["body"]["max_tokens"] - 1,
            "original body must fit v2 only")
    pre, mid, post, ready_ms, unload_ms = timeline(v, calls)
    for case in (*FRESH, *REJECT, *REPLAY):
        verify_call(v, case, calls[case], calls)
    records(v, calls, mid, post)
    return dict(fresh=len(FRESH), replayed=len(REPLAY), rejected=len(REJECT),
                router_ready_ms=latency(ready_ms), observed_router_ready_ms=ready_ms,
                replay_unload_ms=latency(unload_ms), observed_replay_unload_ms=unload_ms,
                retired_metrics=reconcile_metrics(v, rows, pre, mid),
                active_metrics=reconcile_metrics(v, rows, mid, post))
