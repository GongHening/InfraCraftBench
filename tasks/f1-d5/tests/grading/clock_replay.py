"""Replay both clock scenarios from evaluator events, ignoring supplied verdicts."""
from itertools import groupby

from clock_evidence import CLOCK_OFFSETS, PHASES, ClockHistory, number, request_budget, witnessed
from model import Incomplete, b64, check_history, require
from shard_state import ttl_verdict


class VoterProgress:
    """Wait for each member to apply one fixed, observed leader checkpoint."""

    def __init__(self, shard, leader, minimum=1):
        self.shard, self.leader, self.minimum = shard, leader, minimum
        self.checkpoint = None

    def observe(self, record):
        table, views = record["table"], record["views"]
        if (table["id"] != self.shard["id"] or table["leader"] != self.leader
                or set(table["replicas"]) != set(self.shard["replicas"]) or set(views) != set(table["replicas"])):
            return None
        for response in views.values():
            if response["http"] != 200 or response["view"]["leader"] != self.leader:
                return None
            require(response["view"]["shard_id"] == table["id"], "clock handoff returned another shard")
        if self.checkpoint is None:
            self.checkpoint = max(self.minimum, int(views[self.leader]["view"]["commit_index"]))
        record["checkpoint"] = self.checkpoint
        for role, response in views.items():
            view = response["view"]
            local = [int(m["applied_index"]) for m in view["members"] if m["id"] == role]
            if len(local) != 1 or min(local[0], int(view["commit_index"])) < self.checkpoint:
                return None
        return self.checkpoint


def restart_verdict(record):
    # This is a collection window under active skew. The recovery workload
    # that has a 15 s readiness requirement belongs to a separate scenario.
    acknowledged = record["end_ns"]
    witnessed(0 <= record["start_ns"] <= acknowledged, "invalid restart observation")
    for probe in record["probes"]:
        witnessed(acknowledged <= probe["start_ns"] <= probe["end_ns"], "misordered readiness probes")
        if probe["http"] == 200:
            witnessed(probe["end_ns"] <= acknowledged + 15_000_000_000,
                      "missed 15 s readiness observation under clock skew")
            return
    raise Incomplete("missing successful readiness probe under clock skew")


def verify_handoffs(records, batches, offset, shifted, restored):
    groups = [(name, list(rows)) for name, rows in groupby(
        (r for r in records if "clock_progress" in r), lambda r: r["clock_progress"])]
    phases = ["before transfer", "after transfer", "before restart", "after restart",
              "before transfer", "after transfer"]
    witnessed([name for name, _ in groups] == phases, "missing per-voter clock progress")
    shard = groups[0][1][-1]["table"]
    source, target = shard["leader"], batches[0]["clock_role"]
    witnessed(len(set(shard["replicas"])) >= 3 and source != target
              and {source, target} <= set(shard["replicas"]), "missing distinct clock transfer voters")
    times = []
    checkpoint = 1
    for i, (_, rows) in enumerate(groups):
        progress = VoterProgress(shard, target if i in (1, 5) else source, checkpoint if i % 2 else 1)
        for row in rows:
            checkpoint = progress.observe(row)
        witnessed(checkpoint is not None, "missing voter commit or apply progress")
        times.append(rows[-1]["at_ns"])
    witnessed(shifted < times[0] < times[1] < batches[3]["requests"][0]["start_ns"]
              < times[2] < times[3] < batches[4]["requests"][0]["start_ns"]
              < times[4] < times[5] < batches[5]["requests"][0]["start_ns"] < restored,
              "clock progress outside its observation phase")
    restarts = [r for r in records if "clock_restart" in r]
    witnessed(len(restarts) == 1 and restarts[0]["clock_restart"] == target
              and times[2] <= restarts[0]["start_ns"] and restarts[0]["probes"][-1]["end_ns"] <= times[3],
              "missing skewed restart interval")
    restart_verdict(restarts[0])
    attempts = [r for r in records if r.get("kind") == "leader_transfer"]
    for attempt in attempts:
        require(0 <= attempt["end_ns"] - attempt["start_ns"] <= 5_000_000_000,
                "leader transfer response exceeded 5 s")
    transfers = [r for r in attempts if r.get("status") == 200]
    expected = [(times[0], times[1], source, target), (times[1], times[2], target, source),
                (times[4], times[5], source, target)]
    if offset < 0:
        expected.insert(0, (shifted, times[0], target, source))
    witnessed(len(transfers) == len(expected), "missing leader transfer")
    for transfer, (start, end, old, new) in zip(transfers, expected):
        witnessed(start <= transfer["start_ns"] <= transfer["end_ns"] <= end
                  and (transfer["from"], transfer["to"], transfer["shard_id"]) == (old, new, shard["id"]),
                  "wrong leader transfer or interval")
        require(transfer["result"]["leader"] == new and transfer["result"]["shard_id"] == shard["id"],
                "shard leader transfer failed")
        witnessed(any(r.get("kind") == "leader_sample" and r.get("status") == 200
                      and transfer["end_ns"] <= r["at_ns"] <= end and r["role"] == new
                      and r["shard"]["id"] == r["local"]["shard_id"] == shard["id"]
                      and r["shard"]["leader"] == r["local"]["leader"] == new for r in records),
                  "missing local and control confirmation of leader transfer")


def replay_windows(records, scenario, seed):
    try:
        return verify(records, CLOCK_OFFSETS[scenario], seed)
    except (AttributeError, IndexError, KeyError, StopIteration, TypeError, ValueError) as error:
        raise Incomplete(f"missing or malformed clock evidence: {error}") from error


def verify(records, offset, seed):
    batches = [r for r in records if "clock_role" in r]
    witnessed(tuple(r["phase"] for r in batches) == PHASES, "missing service clock observations")
    role, admin = batches[0]["clock_role"], batches[0]["admin"]
    controls = [r for r in records if "clock_control" in r]
    witnessed([r["offset_ns"] for r in controls] == [0, offset, 0] and
              all(r["clock_control"] == role and r["readback"] == str(r["offset_ns"]) for r in controls),
              "missing clock control or restoration")
    baseline, shifted, restored = [c["at_ns"] for c in controls]
    reports = [r["clock_report"] for r in records if "clock_report" in r and r["role"] == role]
    witnessed(len(reports) == 3 and all(r["offset_ms"] == 0 and r["services"]["storage"]
              and all(p["offset_ns"] == 0 for p in r["services"]["storage"]) for r in reports),
              "missing independent node clock reports")

    key = batches[0]["requests"][0]["request"]["key_b64"]
    first = [r for r in records if r.get("op") == "PUT" and r.get("key") == key and r["status"] == "OK"]
    witnessed(len(first) == 1 and baseline <= first[0]["start_ns"] <= first[0]["end_ns"] < shifted,
              "missing initial ordinary PUT")
    initial = first[0]
    history = ClockHistory(b64(key), b64(initial["value"]), number(initial["version"]), seed)
    reads = iter(r for r in records if r.get("op") == "GET" and r.get("key") == key)

    def ordinary_get(earliest):
        read = next(reads)
        witnessed(earliest <= read["start_ns"] <= read["end_ns"] and read["status"] in ("OK", "NOT_FOUND"),
                  "missing ordered KVP readback")
        require(read["status"] == "OK" and number(read["version"]) == history.version
                and b64(read["result_value"]) == history.value, "KVP trace contradicts deadline write")
        return read["end_ns"]

    end = initial["end_ns"]
    for index, batch in enumerate(batches):
        control = 0 if index == 0 else 2 if index == len(PHASES) - 1 else 1
        step = controls[control]["offset_ns"]
        witnessed(batch["clock_role"] == role and batch["admin"] == admin and batch["offset_ns"] == step,
                  "wrong clock target or phase")
        if index in (3, 4, 5):
            end = ordinary_get(end)  # check continuity before any new write after transfer or restart
        history.begin(batch, index == 4)
        witnessed(10 <= len(batch["requests"]) <= request_budget(batch["before"]),
                  "missing or excessive clock requests")
        for row in batch["requests"]:
            witnessed(max(end, controls[control]["at_ns"]) <= row["start_ns"], "misordered clock requests")
            history.accept(row, step, *history.next_write(step))
            end = ordinary_get(row["end_ns"])
        history.finish(batch)
        if control < 2:
            witnessed(end <= controls[control + 1]["at_ns"], "clock changed within a request batch")

    witnessed(next(reads, None) is None, "unpaired KVP readback")
    writes = [r for r in records if r.get("op") == "PUT" and "ttl_ms" in r]
    witnessed([r["ttl_ms"] for r in writes] == [900, 10_000, 10_000] and len({r["key"] for r in writes}) == 3,
              "missing original TTL fixtures")
    for index, put in enumerate(writes):
        pair = [r for r in records if r.get("op") == "GET" and r["key"] == put["key"]]
        witnessed(put["status"] == "OK" and len(pair) == (3 if index else 2)
                  and shifted <= pair[0]["start_ns"] and pair[-1]["end_ns"] <= restored,
                  "missing TTL read under skew")
        if index == 0:
            witnessed(put["end_ns"] <= shifted, "short TTL must precede offset change")
        else:
            batch = batches[3 if index == 1 else 5]
            witnessed(shifted <= put["start_ns"] <= batch["requests"][0]["start_ns"]
                      and batch["requests"][-1]["end_ns"] <= pair[0]["start_ns"]
                      and len({r["address"] for r in pair}) == 1, "missing skewed leader TTL handoff")
        phases = [ttl_verdict(put, r) for r in pair]
        witnessed("early" in phases[:-1] and phases[-1] == "late", "missing TTL precision window")
    verify_handoffs(records, batches, offset, shifted, restored)
    bursts = [r["history"] for r in records if "history" in r]
    witnessed(len(bursts) == 1 and len(bursts[0]) == 28, "missing concurrent clock history")
    ops = bursts[0]
    initial = [r for r in records if r.get("op") == "PUT" and r["key"] == ops[0]["key"] and r["status"] == "OK"]
    witnessed(len(initial) == 1 and initial[0]["end_ns"] <= baseline
              and all(r["key"] == ops[0]["key"] and r["op"] == ("GET" if i % 2 else "PUT")
                      for i, r in enumerate(ops))
              and all(batches[1]["requests"][-1]["end_ns"] <= r["start_ns"] <= r["end_ns"]
                      <= batches[2]["requests"][0]["start_ns"] for r in ops[:16])
              and all(r["start_ns"] >= end for r in ops[16:]), "missing concurrent or restored clock workload")
    check_history(ops, {ops[0]["key"]: initial[0]})
    require(any(row["status"] == "OK" for row in ops[16:]), "no successful post-heal operation")
    return role
