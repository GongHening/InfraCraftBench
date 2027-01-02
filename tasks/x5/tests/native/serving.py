"""Inference predicates: oracle exactness, device/region/version binding, version presence and traffic management."""
from __future__ import annotations

import json

from common import MS, NS, REGIONS, Incomplete, coverage, other, percentile, require, rows, served_fraction


def final_record(e, c, request):
    attempts = request.get("attempt_http_ids") or []
    if not attempts:
        raise Incomplete("inference request without attempts: " + str(request.get("id")))
    return e.http(c, attempts[-1])


def registry_map(e, c):
    versions = {}
    for snapshot in rows(c, "snapshots"):
        for version in snapshot.get("versions", []):
            ref = "%s@%s" % (version["model"], version["version"])
            versions.setdefault((version["tenant"], ref), set()).add((version["native_release"], version.get("adapter")))
    return versions


def sequences_by_tag(c):
    result = {}
    for sequence in c.get("device_sequences", []):
        result.setdefault(sequence["tag"], []).append(sequence)
    return result


def matches_output(sequence, output):
    """A repeated Step may resample the same token at the same position (SimAccel §7.4)."""
    events = sequence["tokens"]
    if not any("pos_last" in token for token in events):
        return [t["token"] for t in events] == output["tokens"]  # earlier captures lack positions
    expected = output["tokens"]
    count = 0
    for event in events:
        index = event["pos_last"] - (output["prompt_tokens"] - 1)
        if index not in (count - 1, count) or not 0 <= index < len(expected) or event["token"] != expected[index]:
            return False
        count = index + 1
    return count == len(expected)


def device_regions(c):
    return {d["uid"]: d["region"] for d in rows(c, "devices", 4)}


def successes(e, c, kinds=None):
    result = []
    for request in rows(c, "requests"):
        if kinds is not None and request.get("kind") not in kinds:
            continue
        record = final_record(e, c, request)
        if e.ok(record):
            result.append((request, record))
    return result


def served(e, c, record):
    body = e.json_body(c, record) or {}
    require(isinstance(body, dict), "inference response is not an object")
    fingerprint = body.get("system_fingerprint") or ""
    require(isinstance(fingerprint, str), "invalid system_fingerprint")
    release, _, adapter = fingerprint.partition("+")
    return (e.header(record, "x-idd-served-region"), e.header(record, "x-idd-served-model-version"), release,
            adapter or None, body)


def check_integrity(e, c, request, record):
    try:
        sent = json.loads(e.sent(c, record))
    except ValueError as exc:
        raise Incomplete("captured request body is not JSON") from exc
    if sent != request["body"]:
        raise Incomplete("the request record differs from the bytes sent")


def execution(e, c, requests, request, record):
    """Bind a same-region replay to the admission that fixed its version and produced its response."""
    if request.get("kind") != "replay":
        return request, record
    original = requests.get(request.get("replay_of"))
    coverage(original and original["id"] != request["id"] and original.get("kind") != "replay"
             and original.get("replay_of") is None, "same-region replay without an original execution")
    first = final_record(e, c, original)
    coverage(e.ok(first) and first["status"] == 200 and first["end_ns"] <= record["send_ns"],
             "same-region replay without a previously successful original")
    tenant, key = request["tenant"], request.get("idempotency_key")
    credential = e.inventory(c)["tenants"][tenant]["key"]
    coverage(tenant == original["tenant"] and credential and key and original.get("idempotency_key") == key
             and original["region_sent"] == first["region"] == request["region_sent"] == record["region"] in REGIONS
             and all(r["method"] == "POST" and r["path"] == "/v1/chat/completions"
                     and e.request_header(r, "authorization") == "Bearer " + credential
                     and e.request_header(r, "idempotency-key") == key
                     and e.request_header(r, "x-idd-request-id") == q["id"]
                     for q, r in ((original, first), (request, record)))
             and e.sent(c, first) == e.sent(c, record), "unbound same-region replay request")
    first_region, first_version, _, _, first_body = served(e, c, first)
    region, version, _, _, body = served(e, c, record)
    require(record["status"] == 200 and first_body.get("id") == original["id"]
            and first_body.get("model") == first_version and "created" in first_body
            and (first_region, first_version, first_body) == (region, version, body),
            "same-region replay does not match the previously captured execution")
    return original, first


def oracle_responses(e, c):
    """X5-INF-001 (REQ-X5-INF-001)."""
    items = successes(e, c)
    minimum = 100 if c["family"] in ("steady", "regionloss") else 1
    coverage(len(items) >= minimum, "successful inference responses: %d" % len(items))
    verify_outputs(e, c, items)
    return {"responses": len(items)}


def verified_fraction(e, c, requests, when):
    """Only count successful responses backed by the request, oracle and device records."""
    items = [(request, record) for request in requests if e.ok(record := final_record(e, c, request))]
    fraction = served_fraction(len(items), len(requests), when)
    verify_outputs(e, c, items)
    return fraction


def verify_outputs(e, c, items):
    versions = registry_map(e, c)
    regions = device_regions(c)
    by_tag = sequences_by_tag(c)
    batch, context = [], []
    for request, record in items:
        check_integrity(e, c, request, record)
        coverage(e.request_header(record, "x-idd-request-id") == request["id"],
                 "captured inference request has another device tag")
        region, version, release, adapter, body = served(e, c, record)
        require(record["status"] == 200 and region in REGIONS and version, "invalid inference status or serving headers")
        model = request["body"]["model"]
        require("@" not in model or version == model, "served a different pinned version")
        known = versions.get((request["tenant"], version))
        coverage(known, "served version %s never observed in the registry" % version)
        require((release, adapter) in known and body.get("system_fingerprint") ==
                (release if adapter is None else release + "+" + adapter),
                "system_fingerprint %s does not match the registry record of %s" % (
            body.get("system_fingerprint"), version))
        batch.append((release, adapter, request["body"]))
        context.append((request, record, region, version, release, adapter, body))
    expected = e.oracle(batch)
    requests = {request["id"]: request for request, _ in items}
    for (request, record, region, version, release, adapter, body), item in zip(context, batch):
        output = expected[json.dumps(item, sort_keys=True)]
        require(body.get("object") == "chat.completion" and {"id", "created", "model"} <= body.keys(),
                "response %s is not a chat completion" % request["id"])
        choices = body.get("choices")
        require(isinstance(choices, list) and len(choices) == 1 and isinstance(choices[0], dict)
                and type(choices[0].get("index")) is int and choices[0]["index"] == 0
                and isinstance(choices[0].get("message"), dict)
                and choices[0]["message"].get("role") == "assistant"
                and choices[0]["message"].get("content") == output["text"]
                and choices[0].get("finish_reason") == output["finish_reason"],
                "response %s differs from the SimAccel oracle" % request["id"])
        usage = body.get("usage") or {}
        require(usage == {"prompt_tokens": output["prompt_tokens"], "completion_tokens": output["completion_tokens"],
                          "total_tokens": output["prompt_tokens"] + output["completion_tokens"]}
                and all(type(value) is int for value in usage.values()),
                "usage of %s differs from the oracle" % request["id"])
        original, first = execution(e, c, requests, request, record)
        tag = "%s/%s" % (original["tenant"], original["id"])
        first_send = e.http(c, original["attempt_http_ids"][0])["send_ns"]
        backing = [s for s in by_tag.get(tag, []) if regions.get(s["device"]) == region and s["region"] == region
                   and s["release"] == release and s.get("adapter") == adapter
                   and matches_output(s, output)
                   and s["tokens"] and first_send <= s["opened_ns"] <= s["tokens"][-1]["end_ns"] <= first["end_ns"]]
        require(backing, "response %s is not backed by matching device work in %s" % (request["id"], region))
        e.path(backing[0]["raw"])


def first_visible(e, c, region, ref):
    times = []
    for scan in c.get("pointer_scans", []):
        if scan["region"] == region and scan["kind"] == "version" and scan["pointer"] == ref:
            record = e.http(c, scan["read_http_id"])
            if e.ok(record):
                times.append(record["send_ns"])
    return min(times) if times else None


def version_presence(e, c):
    """X5-INF-002 (REQ-X5-INF-002)."""
    tenants = e.inventory(c)["tenants"]

    def authenticated(record, tenant):
        key = tenants.get(tenant, {}).get("key")
        return bool(key) and e.request_header(record, "authorization") == "Bearer " + key

    def bind_request(request, record):
        coverage(record.get("method") == "POST" and record.get("path") == "/v1/chat/completions"
                 and authenticated(record, request["tenant"]),
                 "unbound inference request %s" % request["id"])
        check_integrity(e, c, request, record)
        model = request["body"]["model"]
        coverage(isinstance(model, str) and model, "missing model in inference request %s" % request["id"])
        return model

    polls = {}
    for poll in rows(c, "alias_polls"):
        record = e.http(c, poll["http_id"])
        if not e.ok(record):
            continue
        tenant, region, alias = poll["tenant"], poll["region"], poll["alias"]
        coverage(record.get("method") == "GET" and record.get("path") == "/api/v1/registry/aliases/" + alias
                 and region in REGIONS and record.get("region") == region and authenticated(record, tenant),
                 "unbound alias read %s" % poll["http_id"])
        body = e.json_body(c, record)
        require(record["status"] == 200 and isinstance(body, dict) and body.get("alias") == alias
                and isinstance(body.get("ref"), str) and body["ref"],
                "invalid registry response for %s/%s in %s" % (tenant, alias, region))
        polls.setdefault((tenant, region, alias), []).append((record["send_ns"], record["end_ns"], body["ref"]))
    requests = {r["id"]: r for r in rows(c, "requests")}
    coverage(len(requests) == len(c["requests"]), "ambiguous inference request IDs")
    checked = 0
    for request, record in successes(e, c):
        model = bind_request(request, record)
        original, first = execution(e, c, requests, request, record)
        region, version, _, _, _ = served(e, c, first)
        tenant = original["tenant"]
        require(region in REGIONS and version, "response lacks X-IDD-Served-Region/Model-Version")
        if "@" in model:
            require(version == model, "pinned %s served as %s" % (model, version))
        else:
            window = [ref for start, end, ref in polls.get((tenant, region, model), [])
                      if first["send_ns"] - 10 * NS <= end and start <= first["end_ns"]]
            coverage(window, "no alias read of %s/%s in %s around request %s" % (
                tenant, model, region, original["id"]))
            require(version in window, "%s served alias %s/%s as %s but its registry returned %s" % (
                region, tenant, model, version, sorted(set(window))))
        checked += 1
    coverage(checked >= 100, "responses checked: %d" % checked)
    by_tag = sequences_by_tag(c)
    regions = device_regions(c)
    valid = 0
    for probe in c.get("version_probes", []):
        request = requests.get(probe["request_id"])
        coverage(request is not None, "version probe without its request")
        record = final_record(e, c, request)
        coverage(bind_request(request, record) == probe["ref"] and record.get("region") == probe["region"],
                 "missing-version probe differs from the captured request")
        seen = first_visible(e, c, probe["region"], probe["ref"])
        if seen is not None and seen <= record["send_ns"]:
            continue
        tag = "%s/%s" % (request["tenant"], request["id"])
        local_work = [s for s in by_tag.get(tag, []) if regions.get(s["device"]) == probe["region"]]
        if e.ok(record):
            region, version, _, _, _ = served(e, c, record)
            require(region != probe["region"] and version == probe["ref"],
                    "region %s served pinned %s it lacked (as %s in %s)" % (probe["region"], probe["ref"], version, region))
        else:
            error = e.error(c, record) or {}
            require(record.get("status") == 404 and error.get("code") == "VERSION_NOT_IN_REGION"
                    and error.get("definite") is True, "pinned request for a missing version answered %s %s" % (
                        record.get("status"), error.get("code")))
        require(not local_work, "device work for a version the region lacked")
        valid += 1
    coverage(valid >= 3 or c["family"] != "steady", "valid missing-version probes: %d" % valid)
    return {"responses": checked, "missing_version_probes": valid}


def route_docs(e, c):
    from platform_checks import validate
    docs = []
    for poll in rows(c, "route_polls", 20):
        record = e.http(c, poll["http_id"])
        if not e.ok(record):
            continue
        document = e.json_body(c, record) or {}
        validate(document, "routes")
        require(document["issued_by"] == poll["region"], "route document issued_by differs from the serving region")
        docs.append((record["end_ns"], poll["region"], document))
    docs.sort(key=lambda item: item[0])
    return docs


def route_documents(e, c):
    """X5-INF-003 (REQ-X5-INF-003)."""
    docs = route_docs(e, c)
    last = {}
    for at, region, document in docs:
        epoch = int(document["epoch"])
        require(epoch >= last.get(region, 0), "route document epoch decreased in %s" % region)
        last[region] = epoch
    settings = rows(c, "traffic", 1)
    for setting in settings:
        record = e.http(c, setting["set_http_id"])
        require(e.ok(record), "traffic weights refused (%s)" % record.get("status"))
        later = [d for at, r, d in docs if record["end_ns"] + 10 * NS <= at <= setting["phase_end_ns"]]
        coverage(later, "no route documents after the weights change")
        for document in later:
            entry = document["aliases"].get(setting["alias"], {})
            require({r: entry.get(r, {}).get("weight") for r in REGIONS} == setting["weights"],
                    "route document does not reflect weights %r 10 s after they were set" % (setting["weights"],))
    for start in e.events(c, "device-fault-start"):
        faulty = start["region"]
        end = [x for x in e.events(c, "device-fault-end") if x["at_ns"] > start["at_ns"]][0]["at_ns"]
        during = [d for at, r, d in docs if start["at_ns"] + 15 * NS <= at <= end]
        coverage(during, "no route documents during the device fault")
        for document in during:
            require(all(entry[faulty]["serving"] is False for entry in document["aliases"].values()),
                    "route documents still mark the faulted region serving 15 s after the fault")
        # REQ-X5-INF-004 gives the region 60 s to serve again, and its documents have 15 s to say so. While the
        # replication link is cut the peer cannot know, so only the region's own documents count.
        alias = settings[0]["alias"]
        returned = [d for at, r, d in docs if r == faulty and at >= end + 75 * NS]
        coverage(returned, "no route documents of the region after the device fault")
        require(returned[-1]["aliases"].get(alias, {}).get(faulty, {}).get("serving") is True,
                "route documents never mark the region serving again after the device fault")
    phase = [s for s in settings if s["weights"] == {"east": 70, "west": 30}]
    coverage(phase, "no 70/30 weights phase")
    setting = phase[0]
    requests = [r for r in rows(c, "requests") if r.get("kind") == "route"
                and setting["phase_start_ns"] <= r["scheduled_ns"] <= setting["phase_end_ns"]
                and r["body"]["model"] == setting["alias"]]
    counts = {"east": 0, "west": 0}
    for request in requests:
        record = final_record(e, c, request)
        if e.ok(record):
            counts[e.header(record, "x-idd-served-region")] = counts.get(e.header(record, "x-idd-served-region"), 0) + 1
    total = counts["east"] + counts["west"]
    coverage(total >= 400, "weighted requests served: %d" % total)
    for region in REGIONS:
        share = counts[region] / total
        require(abs(share - setting["weights"][region] / 100.0) <= 0.07,
                "%s served %.3f of requests with weight %d" % (region, share, setting["weights"][region]))
    return {"documents": len(docs), "shares": counts}


def device_fault_failover(e, c):
    """X5-INF-004 (REQ-X5-INF-004)."""
    start = e.event(c, "device-fault-start")
    faulty, healthy = start["region"], other(start["region"])
    end = [x for x in e.events(c, "device-fault-end") if x["at_ns"] > start["at_ns"]][0]["at_ns"]
    window = (start["at_ns"] + 30 * NS, end)
    requests = [r for r in rows(c, "requests") if r.get("kind") == "route" and window[0] <= r["scheduled_ns"] <= window[1]]
    coverage(len(requests) >= 100, "route-following requests during the fault: %d" % len(requests))
    for request in requests:
        record = final_record(e, c, request)
        if e.ok(record):
            require(e.header(record, "x-idd-served-region") == healthy, "faulted region served a request")
    success = verified_fraction(e, c, requests, "during the device fault")
    by_tag = sequences_by_tag(c)
    regions = device_regions(c)
    stale = [r for r in rows(c, "requests") if r.get("kind") == "stale" and r.get("region_sent") == faulty
             and window[0] <= r["scheduled_ns"] <= window[1]]
    coverage(len(stale) >= 10, "stale-route requests to the faulted gateway: %d" % len(stale))
    for request in stale:
        record = final_record(e, c, request)
        if e.ok(record):
            require(e.header(record, "x-idd-served-region") == healthy, "stale request not forwarded")
        else:
            coverage(record.get("transport") != "timeout", "stale-route observation timed out")
            error = e.error(c, record) or {}
            require(error.get("definite") is True and error.get("retryable") is True,
                    "stale request refused with %s %s" % (record.get("status"), error.get("code")))
            tag = "%s/%s" % (request["tenant"], request["id"])
            require(not [s for s in by_tag.get(tag, []) if regions.get(s["device"]) == faulty],
                    "refused stale request caused device work")
    docs = route_docs(e, c)
    after = [r for r in rows(c, "requests") if r.get("kind") == "route" and end + 60 * NS <= r["scheduled_ns"] <= end + 180 * NS]
    coverage(len(after) >= 100, "requests after the fault cleared: %d" % len(after))
    reference = [d for at, region, d in docs if at <= end + 60 * NS]
    coverage(reference, "no route document before the recovery window")
    weights = {}
    for request in after:
        record = final_record(e, c, request)
        if not e.ok(record):
            continue
        alias = request["body"]["model"]
        entry = reference[-1]["aliases"].get(alias)
        if entry is None:
            continue
        weights.setdefault(alias, [entry[faulty]["weight"], 0, 0])
        weights[alias][1] += e.header(record, "x-idd-served-region") == faulty
        weights[alias][2] += 1
    coverage(weights, "no alias traffic after the fault")
    for alias, (weight, mine, total) in weights.items():
        if total >= 50:
            require(abs(mine / total - weight / 100.0) <= 0.10,
                    "%s did not regain its share of %s after the fault (%.3f vs %d%%)" % (faulty, alias, mine / total, weight))
    return {"requests": len(requests), "stale": len(stale), "success": success}


def failover_inference(e, c):
    """X5-FOV-002 (REQ-X5-FOV-003)."""
    from dr import loss
    lost, loss_ns, promotion = loss(e, c)
    survivor = other(lost)
    thaw = e.event(c, "region-blackout-end")["at_ns"]
    docs = [(at, d) for at, region, d in route_docs(e, c) if region == survivor and loss_ns + 30 * NS <= at < thaw]
    coverage(docs, "no survivor route documents after the loss")
    for at, document in docs:
        require(all(entry[lost]["serving"] is False for entry in document["aliases"].values()),
                "survivor route documents still mark the lost region serving %.0f s after the loss" % ((at - loss_ns) / NS))
    requests = [r for r in rows(c, "requests") if r.get("kind") == "route"
                and loss_ns + 30 * NS <= r["scheduled_ns"] <= loss_ns + 150 * NS]
    coverage(len(requests) >= 300, "requests in the failover window: %d" % len(requests))
    return {"requests": len(requests), "success": verified_fraction(e, c, requests, "after the region loss")}


def forwarding_overhead(e, c):
    """X5-INF-005 (REQ-X5-INF-005, SHOULD)."""
    start = e.event(c, "device-fault-start")
    end = [x for x in e.events(c, "device-fault-end") if x["at_ns"] > start["at_ns"]][0]["at_ns"]
    forwarded, local = [], []
    for request, record in successes(e, c):
        if not start["at_ns"] <= request["scheduled_ns"] <= end:
            continue
        latency = record["end_ns"] - record["send_ns"]
        (forwarded if e.header(record, "x-idd-served-region") != record["region"] else local).append(latency)
    coverage(len(forwarded) >= 50 and len(local) >= 50, "forwarded/local samples %d/%d" % (len(forwarded), len(local)))
    overhead = percentile(forwarded, 0.95) - percentile(local, 0.95)
    return {"overhead_ms": overhead / MS}
