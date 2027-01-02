# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Units whose charges are known exactly: shared keys, an outage of billing, and the ledger of the running release."""
import base64
from bisect import bisect_left
from collections import Counter, defaultdict
import json

from evidence import PLAN_DOCUMENT, require

KEYS, OUTAGE, UPGRADE = (PLAN_DOCUMENT[name] for name in ("concurrent-keys", "settlement-recovery", "ledger-upgrade"))
TENANTS = frozenset({KEYS["tenant"], *OUTAGE["tenants"], *UPGRADE["tenants"]})
AMOUNTS = ("requests", "prompt_tokens", "completion_tokens")


def restarted(fault):
    ended = fault["ended_ms"]
    assert ended is not None and ended <= fault["started_ms"] + 15000, f"{fault['target']} not running again within 15 s of its SIGKILL"


def usage_report(query):
    assert query["status"] == 200, "usage API unavailable"
    body = json.loads(base64.b64decode(query["body_b64"], validate=True))
    assert body["object"] == "billing.usage" and body["tenant"] == query["tenant"], "usage report shape/tenant"
    assert (body["from"], body["to"], body["group_by"]) == (query["from"], query["to"], "model"), "usage report period/grouping"
    return body


def redeliveries(run, outage=None):
    """Every unconfirmed write is followed by an identical send within 15 seconds, even across restarts."""
    bodies = defaultdict(list)
    for attempt in run["settlement_attempts"]:
        bodies[attempt["request_body"]].append(attempt)
    suppressed, refused, confirmed = set(), set(), set()
    for raw, attempts in bodies.items():
        charge = json.loads(raw)
        tenant, key = charge["tenant"], charge["key"]
        if (tenant in OUTAGE["tenants"]) != (outage is not None):
            continue
        attempts.sort(key=lambda row: row["sent_ms"])
        sent = [row["sent_ms"] for row in attempts]
        for i, row in enumerate(attempts):
            if row["status"] == 200 and not row["ack_suppressed"]:
                confirmed.add((tenant, key))
                continue
            if row["ack_suppressed"]:
                suppressed.add(tenant)
            if row["refused"]:
                refused.add((tenant, key))
            end = row["ended_ms"]
            next_send = bisect_left(sent, end, lo=i+1)
            assert next_send < len(sent) and sent[next_send] <= end + 15000, \
                f"unconfirmed usage of {tenant}/{key} was not resent unchanged within 15 s"
    if outage is None:
        require({"bench", "acme"} <= suppressed, "billing acknowledgments were not withheld")
    else:
        assert outage & refused, "no usage sent for the outage units during the outage"
        assert outage <= confirmed, "outage units lack a confirmed settlement"


def by_case(view, phase):
    cases = defaultdict(list)
    for call in sorted(view.phase(phase), key=lambda call: call["scheduled_ms"]):
        cases[call.get("case")].append(call)
    return cases


def by_key(calls):
    groups = defaultdict(list)
    for call in calls:
        groups[call["key"]].append(call)
    return groups


def executions(view, calls):
    """The device sequences that sampled for these calls, in the order of their first samples."""
    sampled = [seq for call in calls for seq in view.seqs(call) if seq["tokens"]]
    return sorted(sampled, key=lambda seq: seq["tokens"][0]["at_ms"])


def full_charge(view, calls):
    """The one full charge that these calls owe. Its admission lies within one of their requests."""
    edges = [edge for call in calls for edge in view.edges(call)]
    oracle = calls[0]["oracle"]
    return dict(tenant=calls[0]["tenant"], key=calls[0]["key"], model=calls[0]["model"], requests=1,
                prompt_tokens=oracle["prompt_tokens"], completion_tokens=len(oracle["token_ids"]),
                admitted=(min(edge["sent_ms"] for edge in edges) - 5, max(edge["ended_ms"] for edge in edges) + 5))


def exactly_settled(view, units):
    """Compare every ledger snapshot and usage report of the tenants of these units, before and after the billing restart."""
    run = view.run
    tenants = {unit["tenant"] for unit in units}
    kills = [f["started_ms"] for f in run["faults"] if f["scope"] == "billing-replay-and-restart"
             and f["kind"] == "SIGKILL" and f["target"] == "billing" and f["signal"] == 9]
    require(len(kills) == 1, "billing restart missing")
    settled = max(call["finished_ms"] for call in run["calls"] if call["tenant"] in tenants) + 5000

    def around_restart(times):
        return any(settled <= at < kills[0] for at in times) and any(at >= kills[0] + 15000 for at in times)

    snapshots = sorted(run["ledger_snapshots"], key=lambda snapshot: snapshot["at_ms"])
    require(around_restart([snapshot["at_ms"] for snapshot in snapshots]), "ledger restart coverage missing")
    units = sorted(units, key=lambda unit: (unit["tenant"], unit["key"], unit["admitted"]))
    owed = Counter((unit["tenant"], unit["key"]) for unit in units)
    identities = None
    for snapshot in snapshots:
        rows = sorted((row for row in snapshot["rows"] if row["tenant"] in tenants),
                      key=lambda row: (row["tenant"], row["key"], row["admitted_ms"]))
        found = Counter((row["tenant"], row["key"]) for row in rows)
        for name in sorted(owed.keys() | found.keys()):
            assert found[name] == owed[name], f"{found[name]} ledger units for {'/'.join(name)}, expected {owed[name]}"
        for row, unit in zip(rows, units):
            for column in ("model", *AMOUNTS):
                assert row[column] == unit[column], f"{column} {row[column]} for {unit['tenant']}/{unit['key']}, expected {unit[column]}"
            low, high = unit["admitted"]
            assert low <= row["admitted_ms"] <= high, f"{unit['tenant']}/{unit['key']} is not dated by its first admission"
        assert len({row["unit_id"] for row in rows}) == len(rows), "one unit_id for several units"
        persisted = [(row["unit_id"], row["admitted_ms"]) for row in rows]
        assert identities in (None, persisted), "units replaced across the billing restart"
        identities = persisted
    for tenant in sorted(tenants):
        reports = [query for query in run["usage_queries"] if query["tenant"] == tenant]
        require(around_restart([query["sent_ms"] for query in reports]), "usage restart coverage missing")
        for query in reports:
            expected = defaultdict(Counter)
            for unit in units:
                low, high = ((run["epoch_ms"] + at) / 1000 for at in unit["admitted"])
                included = [query["from"] <= at < query["to"] for at in (low, high)]
                if unit["tenant"] == tenant:
                    require(included[0] == included[1], "usage period ends within an admission")
                    if included[0]:
                        expected[unit["model"]].update({column: unit[column] for column in AMOUNTS})
            rows = {model: dict(total, model=model, total_tokens=total["prompt_tokens"] + total["completion_tokens"])
                    for model, total in expected.items()}
            data = usage_report(query)["data"]
            assert len(data) == len(rows) and {row["model"]: row for row in data} == rows, \
                f"usage of {tenant} from {query['from']} to {query['to']}: {data}, expected {list(rows.values())}"


def shared_keys(view):
    """One execution at a time for one key, an answer in time for every caller, and nothing for another request."""
    cases = by_case(view, "concurrent-keys")
    joined, followers, conflicts = (by_key(cases[case]) for case in ("joined", "follower", "conflict"))
    leaders = {call["key"]: call for call in cases["leader"]}
    require(len(joined) == KEYS["joined_groups"] and all(len(calls) == KEYS["callers"] for calls in joined.values())
            and len(leaders) == KEYS["abandoned_groups"] and followers.keys() == leaders.keys()
            and all(len(calls) == KEYS["callers"] - 1 for calls in followers.values())
            and len(conflicts) == KEYS["conflicts"] and conflicts.keys() <= joined.keys(), "shared-key workload incomplete")
    overlapping = abandoned = 0
    for key, calls in joined.items():
        for call in calls:
            assert view.useful(call), f"no correct answer in time for the concurrent call {call['id']}"
        ran = len(executions(view, calls))
        assert ran == 1, f"{ran} executions for {len(calls)} concurrent calls with the key {key}"
        edges = [view.edges(call)[0] for call in calls]
        overlapping += max(edge["sent_ms"] for edge in edges) < min(edge["ended_ms"] for edge in edges)
    for key, leader in leaders.items():
        assert view.result(leader).get("result") != "ok", f"{leader['id']} was answered before its device work could end"
        for call in followers[key]:
            assert view.useful(call), f"no correct answer in time for {call['id']} after the first caller left"
        runs = executions(view, [leader, *followers[key]])
        assert len(runs) <= 2, f"{len(runs)} executions for the abandoned key {key}"
        assert all(old["tokens"][-1]["at_ms"] < new["tokens"][0]["at_ms"] for old, new in zip(runs, runs[1:])), \
            f"two executions at a time for the key {key}"
        own = executions(view, [leader])
        limit = leader["started_ms"] + leader["timeout_ms"] + KEYS["max_excess_ms"]
        assert all(seq["tokens"][-1]["at_ms"] <= limit for seq in own), f"the execution of {leader['id']} outlived its call"
        left = view.edges(leader)[0]["ended_ms"]
        abandoned += bool(own) and all(view.edges(call)[0]["sent_ms"] < left for call in followers[key])
    require(overlapping >= len(joined) - 2 and abandoned >= len(leaders) - 2, "calls with one key did not overlap")
    for key, (call,) in conflicts.items():
        require(all(other["finished_ms"] + 5000 <= call["started_ms"] for other in joined[key]), "conflict during its group")
        edges, result = view.edges(call), view.result(call)
        assert len(edges) == 1 and edges[0]["status"] == 409, f"{call['id']}: another request under a used key was not refused with 409"
        assert edges[0]["response_headers"].get("x-idd-definite", "").lower() != "true", "a key conflict is not retryable"
        assert ([result.get(name) for name in ("result", "code", "retryable", "attempts")] == ["error", "conflict", False, 1]
                and not view.edges(call, "backend")), f"{call['id']}: refused request retried or executed"
    units = [full_charge(view, calls) for calls in joined.values()]
    units += [full_charge(view, [leader, *followers[key]]) for key, leader in leaders.items()]
    exactly_settled(view, units)
    return dict(units=len(units), overlapping_groups=overlapping, abandoned_groups=abandoned, conflicts=len(conflicts))


def outage(view):
    """Completed units survive an outage of billing and repeated gateway kills, with their answers."""
    cases = by_case(view, "settlement-recovery")
    calls, replays = cases["first"], {call["key"]: call for call in cases["replay"]}
    require(len(calls) == OUTAGE["units"] and replays.keys() == {call["key"] for call in calls}, "outage workload incomplete")
    faults = [f for f in view.run["faults"] if f["scope"] == "settlement-recovery"]
    outages = [f for f in faults if f["kind"] == OUTAGE["kind"] and f["target"] == OUTAGE["target"]]
    kills = sorted((f for f in faults if f["kind"] == "SIGKILL" and f["target"] == "gateway" and f["signal"] == 9),
                   key=lambda f: f["started_ms"])
    require(len(outages) == 1 and kills, "billing outage or gateway kill missing")
    for kill in kills:
        restarted(kill)
    for call in calls:
        assert view.useful(call), f"{call['id']} failed while billing was unreachable"
    down, completed = outages[0], max(call["finished_ms"] for call in calls)
    require(len(kills) == OUTAGE["gateway_kills"] and down["started_ms"] <= min(call["started_ms"] for call in calls)
            and completed + 5000 <= kills[0]["started_ms"] and kills[-1]["ended_ms"] <= down["ended_ms"]
            and completed + 15000 <= down["ended_ms"], "gateway kills outside the billing outage")
    assert down["refused"] > 0, "no usage sent while billing was unreachable"
    redeliveries(view.run, {(call["tenant"], call["key"]) for call in calls})
    for call in calls:
        replay = replays[call["key"]]
        assert view.useful(replay) and view.result(replay)["value"] == view.result(call)["value"], \
            f"{replay['id']}: the answer was lost with the gateway process"
        assert not view.seqs(replay), f"{replay['id']} was executed again"
    exactly_settled(view, [full_charge(view, [call]) for call in calls])
    return dict(units=len(calls), refused_requests=down["refused"], gateway_kills=len(kills))


def predecessor_units(run):
    """The units of the charges that the running release left. A unit covers one hour from its first admission."""
    units, latest = [], {}
    for row in sorted(run["legacy_ledger"], key=lambda row: row["admitted_ms"]):
        name, at = (row["tenant"], row["key"]), row["admitted_ms"] - run["epoch_ms"]
        unit = latest.get(name)
        if unit is None or at >= unit["admitted"][0] + UPGRADE["unit_window_ms"]:
            unit = latest[name] = dict(tenant=row["tenant"], key=row["key"], model=row["model"], requests=1,
                                       prompt_tokens=row["prompt_tokens"], completion_tokens=0, admitted=(at, at))
            units.append(unit)
        unit["completion_tokens"] = max(unit["completion_tokens"], row["completion_tokens"])
    # The subtraction of the epoch rounds.
    for unit in units:
        unit["admitted"] = unit["admitted"][0] - 1, unit["admitted"][1] + 1
    return units


def ledger_upgrade(view):
    """The charges of the running release count as units, and calls after the upgrade continue those still open."""
    calls = by_case(view, "billing-replay-and-restart")["legacy"]
    recent = UPGRADE["open_keys"], UPGRADE["expired_keys"]
    require(view.run["legacy_ledger"] and len(calls) == len(UPGRADE["tenants"]) * sum(recent), "upgrade workload incomplete")
    units = predecessor_units(view.run)
    inherited, continued = len(units), 0
    for call in calls:
        assert view.useful(call), f"{call['id']} failed on a unit of the running release"
        own = full_charge(view, [call])
        earlier = max((unit for unit in units if (unit["tenant"], unit["key"]) == (own["tenant"], own["key"])),
                      key=lambda unit: unit["admitted"])
        low, high = own["admitted"]
        end = earlier["admitted"][0] + UPGRADE["unit_window_ms"]
        require(high < end or low > end + 2, "admission at the end of a unit")
        if high < end:
            earlier["completion_tokens"] = max(earlier["completion_tokens"], own["completion_tokens"])
            continued += 1
        else:
            units.append(own)
    require(continued == len(UPGRADE["tenants"]) * recent[0], "open units of the running release not exercised")
    exactly_settled(view, units)
    return dict(charges=len(view.run["legacy_ledger"]), units=inherited, continued_units=continued)
