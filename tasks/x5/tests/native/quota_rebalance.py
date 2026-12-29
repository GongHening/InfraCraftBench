# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""X5-BIL-004: spend, reconcile and reallocate the same finite quota across two cuts."""
from __future__ import annotations

import json

from common import NS, REGIONS, coverage, decimal, need, require, rows
from serving import check_integrity, device_regions, final_record, sequences_by_tag

FIRST, SECOND, OVER = "quota-first", "quota-second", "quota-over"
PEERS = {r + "-" + service for r in REGIONS for service in ("api", "admin", "replication")}
LINKS = PEERS | {"east-witness", "west-witness"}
READS = {"usage_reads": "/api/v1/usage", "balance_reads": "/api/v1/billing/balance",
         "quota_reads": "/api/v1/quota"}


def link_state(c, start, end, expected_cuts):
    """Bind the actual socket interval to the WAN proxy's acknowledged controls."""
    cuts = set()
    controls = [x for x in rows(c, "wan-observations") if x.get("link") in LINKS and "cut" in x]
    for x in sorted(controls, key=lambda row: row["at_ns"]):
        if x["at_ns"] > end:
            break
        coverage(x["at_ns"] <= start, "WAN changed during a quota probe")
        if x["cut"]:
            cuts.add(x["link"])
        else:
            cuts.discard(x["link"])
    coverage(cuts == expected_cuts, "WAN controls do not prove the intended quota isolation")


def capture(e, c, probe, credential):
    """Validate offered load independently of whether admissions succeeded."""
    tenant = probe["tenant"]
    d = 2 * probe["overlap_pairs"]
    coverage(probe["hot_region_index"] in (0, 1) and d in (4, 6, 8) and 5 <= probe["content_bytes"] <= 15,
             "invalid quota draw")
    hot = REGIONS[probe["hot_region_index"]]
    samples = {kind: [] for kind in (FIRST, SECOND, OVER)}
    keys = {(kind, region): set() for kind in samples for region in REGIONS}
    bodies, seen = {}, set()
    for request in rows(c, "requests"):
        if request["tenant"] != tenant:
            continue
        kind, rid, key = request["kind"], request["id"], request["idempotency_key"]
        coverage(kind in samples and rid and rid not in seen and key, "unplanned or repeated probe id")
        seen.add(rid)
        record = final_record(e, c, request)
        region = record["region"]
        coverage(len(request["attempt_http_ids"]) == 1 and region in REGIONS and region == request["region_sent"]
                 and record["method"] == "POST" and record["path"] == "/v1/chat/completions"
                 and e.request_header(record, "authorization") == "Bearer " + credential
                 and e.request_header(record, "x-idd-request-id") == rid
                 and e.request_header(record, "idempotency-key") == key, "unbound direct quota request")
        check_integrity(e, c, request, record)
        body = request["body"]
        coverage(body["model"] == "chat-small@1" and body["max_tokens"] == 1, "wrong quota probe model or length")
        sent = e.sent(c, record)
        coverage(key not in keys[kind, region] and bodies.setdefault(key, sent) == sent,
                 "same-region duplicate or different payloads for one key")
        keys[kind, region].add(key)
        samples[kind].append((request, record))
    for r in REGIONS:
        coverage(len(keys[FIRST, r]) == (40 if r == hot else 20)
                 and len(keys[SECOND, r]) == (40 + d) // 2 and len(keys[OVER, r]) == 2,
                 "quota probe count in " + r)
    coverage(len(keys[FIRST, "east"] & keys[FIRST, "west"]) == d and len(bodies) == 104,
             "missing cross-region duplicate or reused fresh key")
    return samples


def windows(e, c, samples):
    start, heal, cut, end, rejoin = (e.event(c, name)["at_ns"] for name in (
        "wan-partition-start", "wan-partition-end", "region-isolation-start", "region-isolation-end", "rejoin"))
    timeline = e.lease_table(c)
    coverage(start < heal < cut < end <= rejoin and 1 in timeline and 2 in timeline,
             "missing WAN cut, promotion or rejoin")
    coverage(cut <= timeline[2][1] and any(g["epoch"] == "2" and g["via"] == "acquire" for g in e.grants(c)),
             "second round without an automatic promotion")
    for group, epoch, region, begin, finish, cuts in (
            (samples[FIRST], 1, "east", start, heal, PEERS),
            (samples[SECOND] + samples[OVER], 2, "west", cut, end, PEERS | {"east-witness"})):
        sent = min(row["send_ns"] for _, row in group)
        done = max(row["end_ns"] for _, row in group)
        holder, granted, expired = timeline[epoch]
        coverage(begin <= sent <= done <= finish and holder == region and granted <= sent and done <= expired,
                 "quota requests outside the fault and witness lease window")
        # The second cut must include the instant west acquires the new lease.
        link_state(c, begin, done, cuts)
        for r in REGIONS:
            stream = sorted((row["send_ns"], row["end_ns"]) for _, row in group if row["region"] == r)
            coverage(all(a[1] <= b[0] for a, b in zip(stream, stream[1:])),
                     "overlapping direct quota requests in " + r)
    coverage(max(row["end_ns"] for _, row in samples[SECOND]) <= min(row["send_ns"] for _, row in samples[OVER]),
             "overflow requests issued before both sides had spent their shares")
    return heal, cut, rejoin


def execution(e, c, request, record, output, devices, work):
    region = record["region"]
    label = request["kind"] + " in " + region
    require(e.ok(record) and record["status"] == 200, label + " denied an in-budget request")
    reply = e.json_body(c, record)
    require(isinstance(reply, dict) and e.header(record, "x-idd-served-region") == region
            and e.header(record, "x-idd-served-model-version") == "chat-small@1"
            and reply.get("system_fingerprint") == "sim-1b-v1", label + " did not serve the pinned model locally")
    choices = reply.get("choices")
    require(isinstance(choices, list) and len(choices) == 1 and isinstance(choices[0], dict)
            and isinstance(choices[0].get("message"), dict)
            and choices[0]["message"].get("content") == output["text"]
            and choices[0].get("finish_reason") == output["finish_reason"]
            and reply.get("usage") == {"prompt_tokens": output["prompt_tokens"], "completion_tokens": 1,
                                       "total_tokens": output["prompt_tokens"] + 1},
            label + " returned a response different from the oracle")
    matches = [seq for seq in work if devices.get(seq["device"]) == seq["region"] == region
               and seq["release"] == "sim-1b-v1" and seq.get("adapter") is None
               and [t["token"] for t in seq["tokens"]] == output["tokens"]
               and record["send_ns"] <= seq["opened_ns"] <= seq["tokens"][0]["end_ns"] <= record["end_ns"]]
    require(matches, label + " lacks a complete local device execution")
    e.path(matches[0]["raw"])


def reconcile(e, c, tenant, inventory, anchor, before, units, prompt):
    prices = inventory["prices"]
    amount = units * (prompt * decimal(prices["prompt_token_nanos"]) + decimal(prices["completion_token_nanos"]))
    account = inventory["tenants"][tenant]
    initial = decimal(account["initial_nanos"])
    expected = {
        "usage_reads": {"requests": units, "prompt_tokens": units * prompt, "completion_tokens": units,
                        "cost_nanos": amount},
        "balance_reads": {"initial_nanos": initial, "cost_nanos": amount, "balance_nanos": initial - amount},
        "quota_reads": {"limit_tokens": 100 * (prompt + 1), "used_tokens": units * (prompt + 1), "reserved_tokens": 0},
    }
    seen = {(region, kind): [] for region in REGIONS for kind in READS}
    for kind, path in READS.items():
        for read in rows(c, kind):
            if read["tenant"] != tenant:
                continue
            record = e.http(c, read["http_id"])
            if not anchor + 60 * NS <= record["send_ns"] < before:
                continue
            region = read["region"]
            coverage(record["method"] == "GET" and record["path"] == path and record["region"] == region
                     and record["end_ns"] < before and region in REGIONS
                     and e.request_header(record, "authorization") == "Bearer " + account["key"],
                     "unbound quota reconciliation read")
            # The full reconciliation interval must have continuous connectivity.
            link_state(c, anchor, record["end_ns"], set())
            body = e.json_body(c, record)
            require(e.ok(record) and record["status"] == 200 and isinstance(body, dict) and body.get("tenant") == tenant,
                    f"{path} unavailable or wrong tenant in {region}")
            for field, value in expected[kind].items():
                require(body.get(field) == str(value), f"{path} {field} in {region} after {units} charges")
            seen[region, kind].append(record["send_ns"])
    for (region, kind), stamps in seen.items():
        coverage(stamps and min(stamps) <= anchor + 75 * NS, f"missing +60 s {kind} sample in {region}")
        if units == 100:
            coverage(max(stamps) - min(stamps) >= 30 * NS, f"missing stable {kind} in {region}")


def rebalance(e, c):
    """X5-BIL-004 (REQ-X5-BIL-007)."""
    probe = need(need(c, "phase_draw"), "quota_rebalance")
    tenant = probe["tenant"]
    inventory = e.inventory(c)
    account = inventory["tenants"][tenant]
    samples = capture(e, c, probe, account["key"])
    heal, cut, rejoin = windows(e, c, samples)
    prompt = probe["content_bytes"] + 4
    coverage(decimal(account["quota"]["inference_tokens"]) == 100 * (prompt + 1), "wrong quota fixture limit")
    devices, by_tag = device_regions(c), sequences_by_tag(c)
    rows(c, "device_sequences")
    batch = [("sim-1b-v1", None, req["body"]) for group in samples.values() for req, _ in group]
    outputs = e.oracle(batch)
    charged = set()
    for kind, group in samples.items():
        for request, record in group:
            key = json.dumps(("sim-1b-v1", None, request["body"]), sort_keys=True)
            output = outputs[key]
            coverage(output["prompt_tokens"] == prompt and output["completion_tokens"] == len(output["tokens"]) == 1,
                     "quota fixture is not a fixed-size unit")
            work = by_tag.get(tenant + "/" + request["id"], [])
            if kind == OVER:
                error = e.error(c, record) or {}
                require(record.get("transport") is None and record["status"] == 429
                        and error.get("code") == "QUOTA_EXCEEDED" and error.get("definite") is True
                        and error.get("retryable") is False, "overflow was not refused with definite 429 QUOTA_EXCEEDED")
                require(not work, "overflow opened a device sequence")
            else:
                execution(e, c, request, record, output, devices, work)
                charged.add(request["idempotency_key"])
        if kind == FIRST:
            first = len(charged)
            reconcile(e, c, tenant, inventory, heal, cut, first, prompt)
    coverage(len(charged) == 100, "incorrect number of distinct successful keys")
    reconcile(e, c, tenant, inventory, rejoin, c["ended_ns"] + 1, len(charged), prompt)
    return {"first_units": first, "second_per_region": (100 - first) // 2,
            "refusals": len(samples[OVER]), "charged_tokens": 100 * (prompt + 1)}
