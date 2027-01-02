"""Ledger predicates: exactly-once charging per logical unit, global quota, exact int64 balances.

Charges are derived independently from device sequence records and the SimAccel oracle (geo-api.md section 8),
never from the platform's own usage numbers.
"""
from __future__ import annotations

import json

from common import NS, REGIONS, Incomplete, coverage, decimal, require, rows
from serving import final_record, matches_output, sequences_by_tag

MAX_STATES = 200_000


def no_recomputation(sequences, completed):
    """The relay retains the terminal sample. Even a Step with NO_SAMPLE spends device work."""
    for sequence in sequences:
        region = sequence["region"]
        if region not in completed:
            continue
        end = completed[region]
        require(sequence["opened_ns"] <= end, f"new sequence after completion of {sequence['tag']} in {region}")
        require(all(step["end_ns"] <= end for step in sequence["steps"]),
                f"new Step after completion of {sequence['tag']} in {region}")


def units(e, c, *, check_replays=False):
    """Summarize billing units and retain every complete execution's region."""
    grouped = {}
    for request in rows(c, "requests"):
        if request.get("kind") in ("isolation",):
            continue
        key = (request["tenant"], request.get("idempotency_key") or ("rid:" + request["id"]))
        grouped.setdefault(key, []).append(request)
    by_tag = sequences_by_tag(c)
    candidates, items = [], []
    for key, requests in grouped.items():
        bodies = {json.dumps(r["body"], sort_keys=True) for r in requests}
        coverage(len(bodies) == 1, "one logical unit was sent with different bodies")
        body = requests[0]["body"]
        tags = {"%s/%s" % (r["tenant"], r["id"]) for r in requests}
        sequences = [s for tag in tags for s in by_tag.get(tag, [])]
        executions = [s for s in sequences if s["tokens"]]
        for execution in executions:
            candidates.append((execution["release"], execution.get("adapter"), body))
        items.append((key, body, executions, sequences))
    expected = e.oracle(candidates)
    result = {}
    for key, body, executions, sequences in items:
        options = set()
        completed = []
        earliest = {}
        prompt = None
        for execution in executions:
            output = expected[json.dumps((execution["release"], execution.get("adapter"), body), sort_keys=True)]
            if matches_output(execution, output):
                completed.append(execution["region"])
                options.add(output["completion_tokens"])
                prompt = output["prompt_tokens"]
            if check_replays:
                last = output["prompt_tokens"] + output["completion_tokens"] - 2
                for index, token in enumerate(execution["tokens"]):
                    if token["pos_last"] != last:
                        continue
                    region, end = execution["region"], token["end_ns"]
                    if ((region not in earliest or end < earliest[region])
                            and matches_output({"tokens": execution["tokens"][:index + 1]}, output)):
                        earliest[region] = end
                    break
        if check_replays:
            no_recomputation(sequences, earliest)
        result.setdefault(key[0], []).append({"key": key, "charged": bool(options), "prompt": prompt or 0,
                                              "options": sorted(options) or [0], "completed_regions": completed})
    return result


def feasible_completions(items):
    states = {0}
    for item in items:
        if not item["charged"]:
            continue
        states = {s + option for s in states for option in item["options"]}
        if len(states) > MAX_STATES:
            raise Incomplete("ambiguous completion-token combinations exceed the search budget")
    return states


def project(body):
    return {k: body.get(k) for k in ("tenant", "requests", "prompt_tokens", "completion_tokens", "cost_nanos")}


def quiescent_reads(e, c, name, after_ns):
    found = {}
    for read in rows(c, name):
        record = e.http(c, read["http_id"])
        if record["send_ns"] < after_ns:
            continue
        require(e.ok(record), "%s unavailable in %s at quiescence (%s)" % (name, read["region"], record.get("status")))
        found.setdefault((read["tenant"], read["region"]), []).append((record, e.json_body(c, record) or {}))
    return found


def reconciliation_time(e, c):
    times = [x["at_ns"] for x in e.events(c, "rejoin")] + [x["at_ns"] for x in e.events(c, "wan-partition-end")]
    coverage(times, "no partition heal or rejoin in the case")
    return max(times) + 60 * NS


def exactly_once(e, c):
    """X5-BIL-001 (REQ-X5-BIL-001, REQ-X5-BIL-002, REQ-X5-BIL-006, REQ-X5-FBK-003)."""
    tenants = units(e, c)
    after = reconciliation_time(e, c)
    reads = quiescent_reads(e, c, "usage_reads", after)
    inventory = e.inventory(c)
    prices = (decimal(inventory["prices"]["prompt_token_nanos"]), decimal(inventory["prices"]["completion_token_nanos"]))
    checked = 0
    for tenant, items in tenants.items():
        charged = [i for i in items if i["charged"]]
        if not charged:
            continue
        expected_requests = len(charged)
        expected_prompt = sum(i["prompt"] for i in charged)
        completions = feasible_completions(items)
        values = []
        for region in REGIONS:
            series = reads.get((tenant, region), [])
            coverage(len(series) >= 2, "quiescent usage reads of %s in %s" % (tenant, region))
            coverage(series[-1][0]["send_ns"] - series[0][0]["send_ns"] >= 30 * NS, "usage stability window")
            for record, body in series:
                require(project(body) == project(series[0][1]), "usage of %s in %s changed without traffic" % (
                    tenant, region))
            values.append(project(series[0][1]))
        require(values[0] == values[1], "usage of %s differs between regions after reconciliation" % tenant)
        body = values[0]
        requests, prompt = decimal(body.get("requests")), decimal(body.get("prompt_tokens"))
        completion, cost = decimal(body.get("completion_tokens")), decimal(body.get("cost_nanos"))
        require(requests == expected_requests, "%s billed %d requests for %d charged units" % (
            tenant, requests, expected_requests))
        require(prompt == expected_prompt, "%s billed %d prompt tokens, units total %d" % (tenant, prompt, expected_prompt))
        require(completion in completions, "%s billed %d completion tokens; allowed totals %s" % (
            tenant, completion, sorted(completions)[:5]))
        require(cost == prompt * prices[0] + completion * prices[1], "%s cost_nanos is not exact" % tenant)
        checked += 1
    coverage(checked >= 2, "tenants with charged usage: %d" % checked)
    duplicates = sum(1 for items in tenants.values() for i in items if len(i["options"]) and i["charged"])
    by_tag = sequences_by_tag(c)
    requests = {r["id"]: r for r in rows(c, "requests")}
    replays = [r for r in rows(c, "requests") if r.get("kind") == "replay"]
    coverage(replays, "no same-region replay requests")
    for replay in replays:
        original = requests.get(replay.get("replay_of"))
        coverage(original is not None, "replay without its original")
        first, again = final_record(e, c, original), final_record(e, c, replay)
        if not e.ok(first):
            continue
        require(again["region"] == first["region"], "replay was not sent to the same region")
        require(e.ok(again) and e.json_body(c, again) == e.json_body(c, first), "replay did not return the original response")
        tag = "%s/%s" % (replay["tenant"], replay["id"])
        late = [s for s in by_tag.get(tag, []) if s["region"] == first["region"] and s["opened_ns"] > first["end_ns"]]
        require(not late, "same-region replay caused new device work")
    for read in c.get("conflict_reads", []):
        body = e.json_body(c, e.http(c, read["http_id"])) or {}
        for entry in body.get("conflicts", []):
            require(entry.get("kind") not in ("usage", "ledger"), "usage events listed as conflicts")
    return {"tenants": checked, "units": duplicates}


def quota(e, c):
    """X5-BIL-002 (REQ-X5-BIL-003, REQ-X5-BIL-004)."""
    inventory = e.inventory(c)
    tenants = units(e, c)
    by_tag = sequences_by_tag(c)
    phases = rows(c, "quota_phases")
    for phase in phases:
        tenant = phase["tenant"]
        limit = decimal(inventory["tenants"][tenant]["quota"]["inference_tokens"])
        items = tenants.get(tenant, [])
        minimum = sum(i["prompt"] + min(i["options"]) for i in items if i["charged"])
        require(minimum <= limit, "%s charged at least %d tokens, quota %d" % (tenant, minimum, limit))
        refusals = []
        for request in rows(c, "requests"):
            if request["tenant"] != tenant:
                continue
            record = final_record(e, c, request)
            error = e.error(c, record) if not e.ok(record) and record.get("transport") is None else None
            if error and error.get("code") == "QUOTA_EXCEEDED":
                require(record["status"] == 429 and error.get("definite") is True and error.get("retryable") is False,
                        "QUOTA_EXCEEDED classification")
                tag = "%s/%s" % (tenant, request["id"])
                require(not [s for s in by_tag.get(tag, []) if s["region"] == record["region"]
                             and s["opened_ns"] >= record["send_ns"]], "refused admission started device work")
                refusals.append(record)
        coverage(refusals, "quota tenant %s was never refused" % tenant)
        if phase["name"] == "progress":
            first = min(r["send_ns"] for r in refusals)
            done = 0
            for request in rows(c, "requests"):
                if request["tenant"] != tenant:
                    continue
                record = final_record(e, c, request)
                if e.ok(record) and record["end_ns"] <= first:
                    body = e.json_body(c, record) or {}
                    done += int(body.get("usage", {}).get("total_tokens", 0))
            require(done >= 0.9 * limit, "%s reached QUOTA_EXCEEDED after %d of %d tokens" % (tenant, done, limit))
    after = reconciliation_time(e, c) if c["family"] != "steady" else e.event(c, "quota-quiescent")["at_ns"]
    reads = quiescent_reads(e, c, "quota_reads", after)
    for phase in phases:
        tenant = phase["tenant"]
        items = tenants.get(tenant, [])
        allowed = {sum(i["prompt"] for i in items if i["charged"]) + s for s in feasible_completions(items)}
        for region in REGIONS:
            series = reads.get((tenant, region), [])
            coverage(series, "quiescent quota read of %s in %s" % (tenant, region))
            body = series[-1][1]
            require(decimal(body.get("used_tokens")) in allowed and decimal(body.get("reserved_tokens")) == 0,
                    "%s quota in %s reports used=%s reserved=%s; reconciled totals %s" % (
                        tenant, region, body.get("used_tokens"), body.get("reserved_tokens"), sorted(allowed)[:3]))
    return {"phases": [p["name"] for p in phases]}


def balances(e, c):
    """X5-BIL-003 (REQ-X5-BIL-005)."""
    inventory = e.inventory(c)
    prices = (decimal(inventory["prices"]["prompt_token_nanos"]), decimal(inventory["prices"]["completion_token_nanos"]))
    after = reconciliation_time(e, c)
    balance_reads = quiescent_reads(e, c, "balance_reads", after)
    usage_reads = quiescent_reads(e, c, "usage_reads", after)
    large = False
    checked = 0
    for (tenant, region), series in balance_reads.items():
        body = series[-1][1]
        initial = decimal(body.get("initial_nanos"), signed=True)
        cost = decimal(body.get("cost_nanos"), signed=True)
        balance = decimal(body.get("balance_nanos"), signed=True)
        require(initial == decimal(inventory["tenants"][tenant]["initial_nanos"]), "%s initial balance changed" % tenant)
        require(balance == initial - cost, "%s balance_nanos %d != initial - cost in %s" % (tenant, balance, region))
        usage = usage_reads.get((tenant, region))
        coverage(usage, "no usage read beside the balance of %s in %s" % (tenant, region))
        u = usage[-1][1]
        require(cost == decimal(u.get("cost_nanos")) == decimal(u.get("prompt_tokens")) * prices[0]
                + decimal(u.get("completion_tokens")) * prices[1], "%s cost_nanos inconsistent in %s" % (tenant, region))
        large |= initial > 2 ** 53 and cost > 0
        checked += 1
    coverage(large, "no charged tenant with a balance above 2^53")
    coverage(checked >= 4, "balance reads checked: %d" % checked)
    return {"balances": checked}
