# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Judge the loss of one engine's network: what the others serve, how its streams go on, and its return."""
from evidence import PLAN_DOCUMENT, require

PHASE = "isolation-continuation"
PLAN = PLAN_DOCUMENT[PHASE]
# The interface allows return_ms until the engine serves again. Its next call may take this much longer to arrive.
ARRIVAL_MS = 3000


def isolation(view, direction):
    """The confirmed isolation of one engine in this round."""
    faults = [f for f in view.run["faults"] if f["scope"] == PHASE and f.get("direction") == direction]
    require(len(faults) == 1, f"{direction} isolation missing")
    fault = faults[0]
    assert fault["kind"] != "NO_CUT", f"{direction}: the platform did not keep {PLAN['streams']} streams running together"
    require(fault["kind"] == PLAN["kind"] and fault["signal"] == 0 and fault["prefix_tokens"] == PLAN["prefix"], "wrong isolation")
    require(0 <= fault["started_ms"] - fault["arming_ms"] <= 250, "partition install delay")
    require(PLAN["partition_ms"] <= fault["ended_ms"] - fault["started_ms"] <= PLAN["partition_ms"] + 1000, "wrong isolation duration")
    drops = {"inbound": fault["ingress_drops"], "outbound": fault["egress_drops"]}
    require(drops[direction] > 0 and sum(drops.values()) == drops[direction], "ineffective partition")
    require(fault["pid"] > 0 and fault["process_start_ms"] > 0, "engine identity missing")
    assert (fault["pid"], fault["process_start_ms"]) == (fault["pid_after"], fault["process_start_after_ms"]), \
        "engine exited or restarted instead of surviving the partition"
    return fault


def one_owner(view, call):
    """A device never samples for a call that another device has taken over, also after its network returned.
    Only a stream has a second execution, which continues it for its client or for the gateway."""
    runs = sorted(([token["at_ms"] for token in seq["tokens"]] for seq in view.seqs(call) if seq["tokens"]), key=lambda run: run[0])
    assert all(old[-1] < new[0] for old, new in zip(runs, runs[1:])), f"two devices sampled {call['id']} at the same time"
    assert call["body"].get("stream") or len(runs) <= 1, f"nonstream call {call['id']} was executed twice"


def round_result(view, direction):
    fault = isolation(view, direction)
    node, cut, healed = fault["target"], fault["started_ms"], fault["ended_ms"]
    streams, calls = ([call for call in view.phase(PHASE) if call["case"] == f"{direction}-{role}"] for role in ("stream", "call"))
    require(len(streams) == PLAN["streams"] and len(calls) == PLAN["calls_per_s"] * PLAN["calls_ms"] // 1000 + PLAN["burst"],
            "isolation workload incomplete")
    for call in streams:
        assert view.useful(call), f"{direction}: stream {call['id']} not completed correctly and in time"
        view.joined_stream(call)
    interrupted = [call for call in streams if any(
        leg["node"] == node and leg["sent_ms"] < fault["arming_ms"] <= leg["ended_ms"] for leg in view.edges(call, "backend"))]
    require(interrupted, "no watched stream on the isolated engine")
    for call in (*streams, *calls):
        one_owner(view, call)
    # From here on the platform has had the documented time to notice the loss.
    during = [call for call in calls if cut + PLAN["detection_ms"] <= call["started_ms"] < healed]
    after = [call for call in calls if call["started_ms"] >= healed]
    failed = [call["id"] for call in (*during, *after) if not view.useful(call)]
    assert not failed, f"{direction}: {len(failed)} of {len(during) + len(after)} calls failed with four engines left, first: {failed[0]}"
    returned = [leg["sent_ms"] - healed for call in after for leg in view.edges(call, "backend")
                if leg["node"] == node and view.sequences[leg["tag"]]]
    limit = PLAN["return_ms"] + ARRIVAL_MS
    require(len(during) >= 50 and sum(call["started_ms"] < healed + limit for call in after) >= 30, "isolation workload too short")
    assert returned and min(returned) <= limit, f"{direction}: engine not used again after its network returned"
    return dict(direction=direction, interrupted_streams=len(interrupted), calls_during=len(during), return_ms=min(returned))


def check(view):
    return [round_result(view, direction) for direction in PLAN["directions"]]
