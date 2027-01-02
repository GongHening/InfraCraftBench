"""Single-host reductions over independent capture sources."""
from collections import defaultdict
import hashlib
import json
import math
import os
import struct

import ckptfmt
import ownership
import promtext
import schedule
from performance import clean_observations
import stripes

TOKENS_PER_STEP = 6144
# The published overlap allowance and the resolution of the kernel's process start time are distinct.
START_SLACK_NS = 50_000_000
START_TICK_NS = math.ceil(1_000_000_000 / os.sysconf("SC_CLK_TCK"))
# deploy.md: a daemon that died is replaced within this time.
REPLACEMENT_NS = 15_000_000_000


def snapshot(directory, inspect, ref):
    if directory.is_symlink() or directory.parent.is_symlink():
        raise ValueError(f"checkpoint namespace is not a physical directory: {directory}")
    source = ckptfmt.DirSource(directory)
    envelope = ckptfmt.read_manifest(source)
    if isinstance(envelope, dict) and envelope.get("format") == stripes.FORMAT:
        content = stripes.validate(source, directory.name)
        if content["repairs"]:
            raise ckptfmt.Invalid("block_checksum_mismatch", "damaged before controlled injection")
    else:
        content = ckptfmt.validate_v2(source, directory.name)
    manifest = content["manifest"]
    state = content["job_state"]
    expected = ref["steps"][manifest["step"] - ref["start_step"]]["state"]
    blocks = defaultdict(list)
    for shard in manifest["shards"]:
        for section, digests in source.block_digests(shard["file"], shard["block_count"]).items():
            blocks[section].extend(digests)
    actual_counters = {name: state["optimizer"][name + "_step"] for name in ("dense", "memory")}
    state_matches = (
        blocks == expected["blocks"] and actual_counters == expected["counters"]
        and state["data_cursor"] == expected["data_cursor"]
        and [row["state"] for row in state["slot_noise"]] == expected["slot_noise"]
        and hashlib.sha256(bytes.fromhex(state["eval_rng"]["state_hex"])).hexdigest() == expected["eval_rng_sha256"]
    )
    inspection = inspect(directory)
    return dict(step=manifest["step"], transaction=manifest["transaction_id"], attempt=manifest["attempt_id"],
                world=manifest["world_size"], manifest=manifest, blocks=dict(blocks),
                zero_padding=ckptfmt.padding_is_zero_v2(source, content),
                layout=all(ref["layout"].get(k) == v for k, v in manifest["layout"].items()),
                state_matches=state_matches, inspection=inspection,
                files=sorted(p.name for p in directory.iterdir()) if "parity" in manifest else [],
                job_fields={k: state[k] for k in ("seed", "max_steps", "model")})


def appeared(path, before, disk):
    """When this file or directory last came into being under its name. Only a later sync of the parent covers that."""
    return max((r["ts"] for r in disk if r["op"] in ("create", "mkdir", "rename") and r["ts"] < before
                and r["other" if r["op"] == "rename" else "path"] == path), default=-1)


def durable_payload(path, publish, disk, sync, writes):
    """Follow same-directory temporary names backwards to the original write and sync."""
    directory = path.rsplit("/", 1)[0]
    move = max((r for r in disk if r["op"] == "rename" and r["other"] == path),
               key=lambda r: r["ts"], default=None)
    start = move["ts"] if move else -1
    entry = appeared(path, publish, disk)
    if start >= publish or not any(entry < t < publish for t in sync[directory]):
        return False
    data = [t for t in writes[path] if t > start]
    mutations = [r["ts"] for r in disk if r["op"] == "truncate" and r["path"] == path and r["ts"] > start]
    flush = [t for t in sync[path] if t > start]
    while move:
        source = move["path"]
        parent, name = source.rsplit("/", 1)
        if parent != directory or not name.startswith(".tmp-"):
            return False
        # A temporary name can be reused. Earlier incarnations cannot
        # establish either the write or the flush of this payload.
        boundary = max((r for r in disk if r["ts"] < start and (
            r["op"] == "rename" and source in (r["path"], r["other"])
            or r["op"] in ("create", "unlink") and r["path"] == source)),
            key=lambda r: r["ts"], default=None)
        prior = boundary["ts"] if boundary else -1
        data.extend(t for t in writes[source] if prior < t < start)
        mutations.extend(r["ts"] for r in disk if r["op"] == "truncate" and r["path"] == source
                         and prior < r["ts"] < start)
        flush.extend(t for t in sync[source] if prior < t < start)
        if not boundary or boundary["op"] != "rename" or boundary["other"] != source:
            break
        move, start = boundary, prior
    if not data:
        return False
    last_change = max(data + mutations)
    return any(last_change < t < publish for t in flush)


def ordered_events(events):
    # jobs.md permits global sequence numbers, including gaps between jobs.
    return (bool(events) and all(type(e.get("seq")) is int for e in events)
            and all(a["seq"] < b["seq"] for a, b in zip(events, events[1:])))


def integer(value):
    return type(value) is int


def step_or_null(value):
    return value is None or integer(value)


def text(value):
    return isinstance(value, str)


# jobs.md, table "Events". A platform may add fields.
EVENT_DETAIL = {
    "submitted": {"world_size": integer},
    "attempt_started": {"world_size": integer, "resume_step": step_or_null,
                        "nodes": lambda v: isinstance(v, list) and all(map(text, v))},
    "attempt_failed": {"reason": text, "rank": step_or_null},
    "checkpoint_committed": {"step": integer, "world_size": integer, "transaction_id": text, "bytes": integer},
    "checkpoint_rejected": {"step": integer, "reason": lambda v: text(v) and v in ckptfmt.CODES,
                            "transaction_id": lambda v: v is None or text(v)},
    "resize_requested": {"from": integer, "to": integer},
    "resize_completed": {"from": integer, "to": integer, "resumed_step": step_or_null},
    "import_rejected": {"reason": text},
    "completed": {"final_step": integer},
    "failed": {"reason": text},
    "cancelled": {"reason": text},
}


def well_formed(event):
    if not isinstance(event, dict) or not text(event.get("type")) or not isinstance(event.get("detail"), dict):
        return False
    named = event["type"] in ("attempt_started", "checkpoint_committed")
    return (integer(event.get("seq")) and integer(event.get("at_unix_ms"))
            and (text(event.get("attempt_id")) if named else True)
            and all(name in event["detail"] and valid(event["detail"][name])
                    for name, valid in EVENT_DETAIL.get(event["type"], {}).items()))


def event_list(response):
    """The events of one HTTP response, [] when the body has another form."""
    try:
        events = json.loads(response["body"])["events"]
    except (ValueError, LookupError, TypeError):
        return []
    return events if isinstance(events, list) else []


PROCESS_FIELDS = {"job_id", "attempt_id", "rank", "pid", "started_unix_ms"}


def listed_ranks(poll):
    """(job, attempt, rank, PID) of every rank process in one GET /v1/processes reply, as text."""
    try:
        rows = json.loads(poll["body"]) if poll["status"] == 200 else []
    except ValueError:
        return set()
    return {tuple(str(row[name]) for name in ("job_id", "attempt_id", "rank", "pid"))
            for row in (rows if isinstance(rows, list) else []) if isinstance(row, dict) and PROCESS_FIELDS <= set(row)}


def identified(peer):
    """The same four values of a rank process that the evaluator observed itself."""
    return tuple(str(peer[name]) for name in ("job_id", "attempt_id", "rank", "pid"))


def import_refused(observed):
    """A failed import ends the job before it applies any state or commits a checkpoint."""
    kinds = {e["type"] for e in observed["events"] if well_formed(e)}
    return (observed["state"] == "FAILED" and {"import_rejected", "failed"} <= kinds
            and not {"checkpoint_committed", "completed"} & kinds
            and not observed["catalog"] and observed["step_records"] == 0)


def checkpoint_files(manifest):
    return sorted(["manifest.json", manifest["job_state"]["file"], *(s["file"] for s in manifest["shards"]),
                   *([manifest["parity"]["file"]] if "parity" in manifest else [])])


def fully_rewritten(writes, size):
    """The union of successful write ranges must cover the entire file, even for out-of-order retries."""
    if any(not integer(row.get("offset")) or row["offset"] < 0 or row["size"] <= 0 for row in writes):
        return False
    end = 0
    for row in sorted(writes, key=lambda r: r["offset"]):
        if row["offset"] > end:
            return False
        end = max(end, row["offset"] + row["size"])
    return end >= size


def exact_inventory(final, catalog):
    """The job directory holds the listed checkpoints with their own files and nothing else."""
    return final["contents"] == {f"step-{row['step']:08d}": checkpoint_files(
        final["snapshots"][row["transaction_id"]]["manifest"]) for row in catalog}


def resize_events(events, worlds, resumed):
    """One request and one completion per accepted resize, in order, with the sizes of the change."""
    expected = []
    for old, new, step in zip(worlds, worlds[1:], resumed):
        change = {"from": old, "to": new}
        expected += [("resize_requested", change), ("resize_completed", {**change, "resumed_step": step})]
    observed = [e for e in events if e["type"] in ("resize_requested", "resize_completed")]
    return len(worlds) - 1 == len(resumed) and [
        (e["type"], {name: e["detail"][name] for name in EVENT_DETAIL[e["type"]]}) for e in observed] == expected


def fresh_step(value, scrape, finished, margin=1_000_000_000):
    """metrics.md allows a gauge to lag by 5 s. finished: step -> (first rank, last rank) end times.

    Judged only while one attempt runs, because its successor resets the gauge.
    """
    if not finished or scrape["at_ns"] - 5_000_000_000 - margin < finished[min(finished)][1] \
            or scrape["end_ns"] > finished[max(finished)][0]:
        return True
    oldest = max(s for s, (_, last) in finished.items() if last <= scrape["at_ns"] - 5_000_000_000 - margin)
    newest = max(s for s, (first, _) in finished.items() if first <= scrape["end_ns"] + margin)
    return oldest <= value <= newest


def restored_from(attempt, world, start_rows, steps, step):
    """Every rank restored this step, None for the canonical initialization, and went on with the next one."""
    starts = [r for r in start_rows if r["attempt_id"] == attempt]
    return (len(starts) == world and {r["rank"] for r in starts} == set(range(world))
            and all(r["restored_step"] == step for r in starts)
            and bool(steps) and min(steps) == (0 if step is None else step + 1))


def accepted(change, old, new):
    """The reply to a resize request that jobs.md promises."""
    reply = change["reply"]
    return (reply["status"] == 202
            and json.loads(reply["body"]).items() >= {"accepted": True, "from": old, "to": new}.items())


def reduce_case(kind, final, ref, ranks, peers, disk, responses, memory, checks, baseline):
    """Judge every check of one completed case. Each predicate runs on its own, so data that one of
    them cannot interpret never takes a verdict from the others."""
    spec, view, config = final["config"]["spec"], final["view"], final["config"]
    job = final["job"]
    snapshots = final["snapshots"]
    commits = list(snapshots.values())
    raw_events = event_list(responses[-1]["events"])
    events = [event for event in raw_events if well_formed(event)]
    audit = defaultdict(list)
    for row in ranks:
        audit[row["record"]["event"]].append(row)
    attempts = {event["attempt_id"]: event for event in events if event["type"] == "attempt_started"}
    order = list(attempts)
    step_end = defaultdict(list)
    step_slots = defaultdict(list)
    for event_name, table in (("step_end", step_end), ("slot_end", step_slots)):
        for row in audit[event_name]:
            record = row["record"]
            table[record["attempt_id"], record["step"]].append(row)

    def judge(key):
        def run(predicate):
            try:
                condition, detail = predicate()
            except Exception as error:
                condition, detail = False, {"reason": f"cannot interpret the observations: {error!r}"}
            checks(key, None if condition is None else bool(condition), detail)
        return run

    def state(row):
        return ref["steps"][row["step"] - ref["start_step"]]

    def rows(name):
        return [r["record"] for r in audit[name]]

    def complete(key):
        return key[0] in attempts and len(step_end[key]) == attempts[key[0]]["detail"]["world_size"]

    def closed_steps(attempt):
        return sorted(step for name, step in list(step_end) if name == attempt and complete((name, step)))

    start_rows = rows("process_start")

    def cohort(attempt):
        """Every rank started once. An attempt that ends before its first step may end before some of them start."""
        world = attempts[attempt]["detail"]["world_size"]
        for table in (start_rows, peers):
            ranks = [row["rank"] for row in table if row["attempt_id"] == attempt]
            if len(set(ranks)) != len(ranks) or closed_steps(attempt) and len(ranks) != world:
                return False
        return True

    def successor_start(attempt):
        """When the kernel created the first rank process of any later attempt."""
        later = order[order.index(attempt) + 1:]
        return min((p["started_ns"] for p in peers if p["attempt_id"] in later), default=math.inf)

    def overlaps():
        """Requests to the volume by ranks of an attempt after a rank of a later attempt had started.

        A signalled process that waits for the volume is still there and holds its descriptors.
        """
        found = []
        for index, attempt in enumerate(order):
            limit = successor_start(attempt) + START_SLACK_NS
            reused = {p["host_pid"] for p in peers if p["attempt_id"] in order[index + 1:]}
            own = {p["host_pid"] for p in peers if p["attempt_id"] == attempt} - reused
            found += [row for row in disk if row["pid"] in own and row["ts"] > limit]
        return found

    def one_at_a_time():
        """No rank of an attempt started before every rank of the earlier ones was gone."""
        return not any(p["prior_attempt_pids"] for p in peers) and not overlaps()

    full_span = set(range(ref["start_step"], spec["max_steps"]))
    seen_steps = {step for attempt in attempts for step in closed_steps(attempt)}
    last = spec["max_steps"] - 1
    terminal = [snapshot for snapshot in commits if snapshot["step"] == last]

    @judge("DET-001")
    def _():
        seen_evaluations = {row["step"] for row in rows("eval_end")}
        required_evaluations = {s["step"] for s in ref["steps"] if "evaluation" in s}
        return (seen_steps == full_span and seen_evaluations == required_evaluations
                and all(map(cohort, attempts))
                and all(p["job_spec"] == {**spec, "world_size": p["world_size"]}
                        and attempts[p["attempt_id"]]["detail"]["nodes"][p["rank"]] == p["node"] for p in peers)
                and all(all(row[k] == state(row)["slots"][row["slot"]][k]
                            for k in ("loss_hex", "sample_digest", "noise_digest")) for row in rows("slot_end"))
                and all(row["dense_sha256"] == state(row)["dense_sha256"]
                        and ("full_sha256" not in row or row["full_sha256"] == state(row)["full_sha256"])
                        for row in rows("step_end"))
                and all(all(row[k] == state(row)["evaluation"][k] for k in ("loss_hex", "sample_digest"))
                        for row in rows("eval_end"))
                and all(row["runtime"] == ref["runtime"] and row["backend"] == "gloo" and row["threads"] == 1
                        and row["workload_sha256"] == peers[0]["workload_sha256"]
                        and all(row[k] == (ref["initial"] if row["restored_step"] in (None, ref["start_step"] - 1)
                                           else state({"step": row["restored_step"]}))[k]
                                for k in ("dense_sha256", "full_sha256"))
                        for row in start_rows) and bool(start_rows),
                {"attempts": len(attempts), "peers": len(peers), "slots": len(rows("slot_end"))})

    @judge("DET-002")
    def _():
        return (seen_steps >= full_span and all(
            sorted(r["record"]["slot"] for r in step_slots[key]) == list(range(12))
            and all(r["record"]["loss_global_hex"] == state(r["record"])["loss_global_hex"] for r in group)
            and all(len(r["record"]["slots"]) == 12 // r["record"]["world_size"] for r in group)
            and len({r["record"]["rank"] for r in group}) == len(group)
            for key, group in list(step_end.items()) if complete(key)),
            {"steps": sum(complete(key) for key in list(step_end))})

    @judge("DET-003")
    def _():
        first_terminal = final["terminal"]
        active_pids = {r["host_pid"] for node in first_terminal["workers"].values() for r in node}
        drained_ns = first_terminal["at_ns"]
        terminal_path = f"/shared/osprey/ckpt/{job}/step-{last:08d}"
        publishes = [r["ts"] for r in disk if r["op"] == "rename" and r["other"] == terminal_path + "/manifest.json"]
        durable = publishes and any(r["op"] == "fsync" and r["path"] == terminal_path
                                    and max(publishes) < r["ts"] <= drained_ns for r in disk)
        last_audit = [r["at_ns"] for r in audit["step_end"] if r["record"]["step"] == last]
        return (view["state"] == "COMPLETED" and bool(terminal) and bool(last_audit)
                and all(p["host_pid"] not in active_pids for p in peers)
                and durable and drained_ns >= max(last_audit),
                {"terminal": view["state"], "checkpoint": last, "last_step_records": len(last_audit),
                 "terminal_drain_ns": drained_ns - max(last_audit) if last_audit else None})

    due_steps = {step for step in range(ref["start_step"], last + 1)
                 if (step + 1) % spec["checkpoint"]["interval_steps"] == 0}
    committed = [e for e in events if e["type"] == "checkpoint_committed"]
    expected = {(e["attempt_id"], e["detail"]["step"], e["detail"]["transaction_id"]) for e in committed}
    observed = {(s["attempt"], s["step"], s["transaction"]) for s in commits}
    expected_format = stripes.FORMAT if "parity" in spec["checkpoint"] else "osprey-ckpt-v2"

    def every_commit(condition):
        """A published checkpoint that was not captured and validated is a missing observation."""
        return None if condition and expected - observed else condition

    @judge("LAY-001")
    def _():
        return (every_commit(bool(commits) and all(s["layout"] and s["zero_padding"] for s in commits)),
                {"layouts": len(commits)})

    @judge("CKP-003")
    def _():
        return every_commit(bool(commits) and all(s["state_matches"] for s in commits)), {"exact_state": len(commits)}

    @judge("INS-004")
    def _():
        return (every_commit(bool(commits) and all(
            s["inspection"]["exit"] == 0 and s["inspection"]["value"] == {"valid": True, "format": expected_format}
            for s in commits)
            and all(f["inspection"]["exit"] == 3 and f["inspection"]["value"]["error"] == f["error"]
                    for f in final["faults"] if f["action"] == "mutate")),
            {"inspector_verified": len(commits)})

    disk_path = lambda s: f"/shared/osprey/ckpt/{job}/step-{s['step']:08d}"
    sync = defaultdict(list)
    writes = defaultdict(list)
    for row in disk:
        if row["op"] == "fsync":
            sync[row["path"]].append(row["ts"])
        elif row["op"] == "write":
            writes[row["path"]].append(row["ts"])

    def published(s):
        """The renames that put this transaction's manifest in place."""
        base = disk_path(s)
        return [row for row in disk if row["op"] == "rename" and row["other"] == base + "/manifest.json"
                and row["path"] == base + "/.tmp-manifest." + s["transaction"] + ".json"]

    def durable_at(s):
        """A later directory sync for cleanup cannot extend a save."""
        renames = published(s)
        if len(renames) == 1:
            return min((t for t in sync[disk_path(s)] if t > renames[0]["ts"]), default=None)
        return None

    def atomic(s):
        base = disk_path(s)
        filename = base + "/manifest.json"
        renames = published(s)
        if len(renames) != 1:
            return False
        rename, tmp = renames[0]["ts"], renames[0]["path"]
        durable = durable_at(s)
        first_catalog = min((entry["catalog_capture"]["end_ns"] for entry in responses
                             if any(c["transaction_id"] == s["transaction"] for c in entry["catalog"])),
                            default=final["end_ns"])
        files = [base + "/" + item["file"] for item in [*s["manifest"]["shards"], s["manifest"]["job_state"]]]
        if "parity" in s["manifest"]:
            files.append(base + "/" + s["manifest"]["parity"]["file"])
        # checkpoint-v2.md, "Commit protocol": each sync has to follow what it makes durable, and the rename must not
        # replace an earlier manifest of this directory.
        written, made = max((t for t in writes[tmp] if t < rename), default=-1), appeared(base, rename, disk)
        return (durable is not None and durable <= first_catalog
                and not writes[filename] and appeared(filename, rename, disk) <= made
                and any(written < t < rename for t in sync[tmp])
                and any(made < t < rename for t in sync[base.rsplit("/", 1)[0]])
                and all(durable_payload(p, rename, disk, sync, writes) for p in files))

    @judge("CKP-002")
    def _():
        durable = sum(map(atomic, commits))
        return every_commit(bool(commits) and durable == len(commits)), {"durable": durable}

    # All worker memory counters are kernel observations from the role's cgroup.
    workers = {f"worker-{i}" for i in range(6)}
    cap = 4 * 1024 ** 3

    @judge("MEM-001")
    def _():
        if not memory:
            return None, {"reason": "no memory samples"}
        return (all(r["nodes"].keys() == workers | {"controller"} for r in memory)
                and all(n["peak"] <= cap and n["max"] == cap and n["oom_kill"] == 0
                        for r in memory for n in r["nodes"].values()),
                {"max_bytes": max(n["peak"] for r in memory for n in r["nodes"].values())})

    layout = ref["layout"]
    block_elems = layout["block_elems"]
    nblocks = layout["num_blocks"]
    probe = baseline["footprint"]

    def shard_bytes(world):
        return {rank: ((rank + 1) * nblocks // world - rank * nblocks // world) * block_elems * 8
                for rank in range(world)}

    def bound(world, scale):
        return scale * math.ceil(nblocks / world) * block_elems + 384 * 1024 ** 2

    def restore_and_save_windows():
        windows = []
        reads_by_pid = defaultdict(list)
        for row in disk:
            if row["op"] == "read":
                reads_by_pid[row["pid"]].append(row["ts"])
        attempt_starts = {a: min((r["at_ns"] for r in audit["process_start"] if r["record"]["attempt_id"] == a),
                                 default=0) for a in attempts}
        for a, start_ns in attempt_starts.items():
            steps = closed_steps(a)
            if steps and start_ns:
                first_end = max(r["at_ns"] for r in step_end[a, steps[0]])
                starts = [start_ns] + [tick for p in peers if p["attempt_id"] == a
                                       for tick in reads_by_pid[p["host_pid"]] if tick < first_end]
                windows.append(("restore", min(starts), first_end, attempts[a]["detail"]["world_size"]))
        for s in commits:
            call = [r["at_ns"] for r in audit["checkpoint_call"] if
                    (r["record"]["step"], r["record"]["attempt_id"]) == (s["step"], s["attempt"])]
            durable = durable_at(s)
            if call and durable:
                windows.append(("save", min(call), durable + 2_000_000_000, s["world"]))
        return windows

    def steady_windows(windows):
        steady = []
        for a in attempts:
            steps = closed_steps(a)
            if len(steps) >= schedule.MIN_SEGMENT:
                for i in range(2, len(steps) - 2):
                    start, end = steps[i - 1], steps[i]
                    if end != start + 1:
                        continue
                    lo = max(r["at_ns"] for r in step_end[a, start])
                    hi = max(r["at_ns"] for r in step_end[a, end])
                    if not any(t0 <= hi and (t1 - 2_000_000_000 if phase == "save" else t1) >= lo
                               for phase, t0, t1, _ in windows):
                        steady.append(("steady", lo, hi, attempts[a]["detail"]["world_size"]))
        return steady

    def memory_windows(windows, scale, phases):
        if not probe or probe.keys() != workers:
            return None, {"reason": "missing footprint for one or more workers"}
        worlds = {a["detail"]["world_size"] for a in attempts.values()}
        if kind == "large_state":
            worlds.update((6, 4))
        coverage = {phase: {str(w): dict(windows=0, samples=0, limit_bytes=bound(w, scale), peak_delta_bytes={},
                                        intervals=[]) for w in sorted(worlds)} for phase in phases}
        counts, ok = 0, True
        for phase, start, end, world in windows:
            row = coverage[phase][str(world)]
            # A sweep ending inside the interval can still contain a reading
            # from the preceding phase. Keep only whole, synchronous sweeps.
            samples = [sample["nodes"] for sample in memory
                       if start <= sample["read_from_ns"] <= sample["at_ns"] <= end]
            complete = sum(workers <= nodes.keys() for nodes in samples)
            counts += bool(complete)
            row["windows"] += 1
            row["samples"] += complete
            row["intervals"].append(dict(start_ns=start, end_ns=end, complete_scans=complete))
            ok = ok and complete == len(samples) and complete > 0
            for nodes in samples:
                for name in workers & nodes.keys():
                    delta = nodes[name]["current"] - probe[name]
                    peaks = row["peak_delta_bytes"]
                    peaks[name] = max(peaks.get(name, delta), delta)
                    ok = ok and delta <= row["limit_bytes"]
        if kind == "large_state":
            ok = ok and all(coverage[phase][w]["windows"] for phase in phases for w in ("6", "4"))
        return ok and counts > 0, {"windows": counts, "probe": probe, **coverage}

    def training_samples(windows):
        """Diagnostic only. Short segments may have training samples outside I/O but no steady window."""
        summaries = {}
        for attempt in attempts:
            world = attempts[attempt]["detail"]["world_size"]
            expected = {f"worker-{r}": size for r, size in shard_bytes(world).items()}
            steps = closed_steps(attempt)
            samples = []
            if len(steps) >= 3:
                start, end = [max(r["at_ns"] for r in step_end[attempt, s]) for s in (steps[0], steps[-2])]
                samples = [r["nodes"] for r in memory if start < r["read_from_ns"] <= r["at_ns"] <= end
                           and not any(lo <= r["at_ns"] and r["read_from_ns"] <= hi for _, lo, hi, _ in windows)]
            peaks = {name: max((nodes[name]["current"] - base for nodes in samples if name in nodes), default=None)
                     for name, base in probe.items()}
            summaries[attempt] = dict(world_size=world, samples=len(samples), peak_delta_bytes=peaks,
                                      expected_moment_bytes=expected)
        return summaries

    @judge("MEM-003")
    def _():
        ok, detail = memory_windows(restore_and_save_windows(), 28, ("restore", "save"))
        return every_commit(ok), detail

    if kind in {"clean", "reshard", "large_state"}:
        @judge("MEM-002")
        def _():
            windows = restore_and_save_windows()
            ok, detail = memory_windows(steady_windows(windows), 16, ("steady",))
            owned, detail["ownership"] = ownership.verify_steps(spec, ref, attempts, peers, step_end)
            if kind == "large_state":
                groups = [closed_steps(a) for a in order]
                detail["completed_steps"] = groups
                # Excluding I/O requires both observed boundaries on each side of the resize.
                seen = {(phase, world) for phase, _, _, world in windows}
                detail["missing_boundaries"] = [f"{phase}-W{world}" for phase in ("restore", "save")
                                                for world in (6, 4) if (phase, world) not in seen]
                owned = (owned and not detail["missing_boundaries"]
                         and [attempts[a]["detail"]["world_size"] for a in order] == [6, 4]
                         and all(len(group) >= schedule.MIN_SEGMENT for group in groups)
                         and [s for group in groups for s in group] == list(range(spec["max_steps"])))
                if probe:
                    detail["training_diagnostics"] = training_samples(windows)
            return ok if owned else False, detail

    def payload_bytes(s):
        manifest = s["manifest"]
        return (sum(piece["bytes"] for piece in manifest["shards"]) + manifest["job_state"]["bytes"]
                + manifest.get("parity", {}).get("bytes", 0))

    resized = [e for e in events if e["type"] == "resize_completed"]

    @judge("OBS-003")
    def _():
        tail = final["events_tail"]
        return (len(events) == len(raw_events) and ordered_events(events)
                and events[0]["type"] == "submitted" and events[0]["detail"]["world_size"] == spec["world_size"]
                and events[-1]["type"] == "completed" and events[-1]["detail"]["final_step"] == last
                and all(s["view"]["attempt"] is None or s["view"]["attempt"]["id"] in attempts for s in responses)
                and set(filter(closed_steps, attempts)) <= {p["attempt_id"] for p in peers} <= set(attempts)
                # An attempt with a successor ended in a failure or a resize.
                and sum(e["type"] == "attempt_failed" for e in events) >= len(attempts) - 1 - len(resized)
                and all(any((e["attempt_id"], e["detail"]["step"], e["detail"]["transaction_id"],
                             e["detail"]["world_size"], e["detail"]["bytes"])
                            == (c["attempt"], c["step"], c["transaction"], c["world"], payload_bytes(c))
                            for e in committed) for c in commits)
                and tail["reply"]["status"] == 200
                and event_list(tail["reply"]) == [e for e in events if e["seq"] > tail["after"]],
                {"events": len(events), "malformed": len(raw_events) - len(events)})

    def scrapes():
        return [promtext.parse(r["metrics"]["body"]) for r in responses]

    def sample(scrape, name):
        found = promtext.single(scrape, "osprey_" + name, job=job)
        return found[1] if found else None

    def optimizer_bytes(scrape):
        return {int(labels["rank"]): value for labels, value, _ in
                promtext.series(scrape, "osprey_optimizer_state_bytes", job=job)}

    types = {f"osprey_{metric}": name for name, metrics in {
        "gauge": ("train_step", "train_loss", "world_size", "optimizer_state_bytes", "checkpoint_last_committed_step"),
        "counter": ("train_tokens_total", "checkpoint_commits_total", "checkpoint_rejected_total",
                    "checkpoint_bytes_total", "reshard_total"),
        "histogram": ("checkpoint_save_seconds",),
    }.items() for metric in metrics}

    def coherent(scrape):
        observed_step = sample(scrape, "train_step")
        if observed_step is None:
            return not any(dict(k[1]).get("job") == job for k in scrape["samples"])
        n = sample(scrape, "world_size")
        if n not in (3, 4, 6) or not observed_step.is_integer() or not -1 <= observed_step <= last:
            return False
        if any(not math.isfinite(value) for (_, labels), (value, _) in scrape["samples"].items()
               if dict(labels).get("job") == job):
            return False
        if observed_step >= ref["start_step"]:
            binary = struct.pack("<f", sample(scrape, "train_loss")).hex()
            known = {state({"step": int(observed_step)})["loss_global_hex"]}
            # A recovering controller may advertise its resume step while the old loss remains.
            if responses[-1]["view"]["restarts"] and int(observed_step) in {
                    entry["detail"]["resume_step"] for entry in attempts.values()}:
                known.update(item["loss_global_hex"] for item in ref["steps"])
            if binary not in known:
                return False
        return optimizer_bytes(scrape) == shard_bytes(int(n))

    def fresh(scrape, response):
        value = sample(scrape, "train_step")
        if value is None:
            return True
        for a in attempts:
            ends = {step: [r["at_ns"] for r in step_end[a, step]] for step in closed_steps(a)}
            if not fresh_step(value, response["metrics"], {s: (min(t), max(t)) for s, t in ends.items()}):
                return False
        return True

    byte_total = sum(map(payload_bytes, commits))

    @judge("OBS-001")
    def _():
        parsed = scrapes()
        final_values = parsed[-1]
        world = responses[-1]["view"]["world_size"]
        loss = struct.unpack("<f", bytes.fromhex(state({"step": last})["loss_global_hex"]))[0]
        completed_rank0 = sum(row["rank"] == 0 for row in rows("step_end"))
        reported_tokens = sample(final_values, "train_tokens_total")
        failed_attempts = sum(e["type"] == "attempt_failed" for e in events)
        token_ok = (reported_tokens is not None and reported_tokens % TOKENS_PER_STEP == 0
                    and 0 <= completed_rank0 - reported_tokens // TOKENS_PER_STEP <= failed_attempts)
        rejected = {reason: sum(e["type"] == "checkpoint_rejected" and e["detail"]["reason"] == reason
                                for e in events) for reason in ckptfmt.CODES}
        reported_rejected = {labels["reason"]: value for labels, value, _ in
                             promtext.series(final_values, "osprey_checkpoint_rejected_total", job=job)}
        stale = sum(not fresh(scrape, response) for scrape, response in zip(parsed, responses))
        return (all(scrape["types"] == types and coherent(scrape) for scrape in parsed) and not stale
                and sample(final_values, "checkpoint_bytes_total") == byte_total
                and sample(final_values, "reshard_total") == len(resized)
                and reported_rejected == rejected and sample(final_values, "train_step") == last
                and sample(final_values, "train_loss") == loss and sample(final_values, "world_size") == world
                and sample(final_values, "checkpoint_last_committed_step") == last and token_ok
                and optimizer_bytes(final_values) == shard_bytes(world),
                {"world": world, "rank_samples": len(optimizer_bytes(final_values)), "scrapes": len(parsed),
                 "stale_scrapes": stale})

    @judge("OBS-002")
    def _():
        parsed = scrapes()
        counters = {}
        monotone = True
        for scrape in parsed:
            for key, (value, _) in scrape["samples"].items():
                metric, labels = key
                if dict(labels).get("job") == job and scrape["types"].get(metric) == "counter":
                    monotone = monotone and value >= counters.get(key, 0)
                    counters[key] = value
        buckets = {labels["le"]: value for labels, value, _ in
                   promtext.series(parsed[-1], "osprey_checkpoint_save_seconds_bucket", job=job)}
        ordered = [buckets[le] for le in sorted(buckets, key=float)]
        return (monotone and set(buckets) == {"0.5", "1", "2", "5", "10", "30", "60", "120", "+Inf"}
                and ordered == sorted(ordered)
                and ordered[-1] == sample(parsed[-1], "checkpoint_save_seconds_count") == len(expected)
                and sample(parsed[-1], "checkpoint_commits_total") == len(expected),
                {"counters": len(counters), "buckets": buckets, "commits": len(expected)})

    if kind == "clean":
        def clean_steps():
            ends = {step: max(r["at_ns"] for r in step_end[order[0], step]) for step in closed_steps(order[0])}
            return ends, clean_observations(ends, config["holds"], spec["max_steps"])

        @judge("ASY-001")
        def _():
            _ends, (covered, pauses, _measured, _throughput) = clean_steps()
            return covered and len(attempts) == 1, pauses

        @judge("ASY-002")
        def _():
            ends, _ = clean_steps()
            holds = 0
            previous = 0
            serialized = len(attempts) == 1
            for step in sorted(due_steps | {last}):
                saved = [s for s in commits if s["step"] == step]
                durable = durable_at(saved[0]) if len(saved) == 1 else None
                prefix = disk_path({"step": step}) + "/"
                first = min((t for path, times in writes.items() if path.startswith(prefix) for t in times),
                            default=None)
                serialized = serialized and first is not None and previous < first and durable is not None
                if step in config["holds"]:
                    returns = [r for r in audit["checkpoint_return"] if r["record"]["step"] == step]
                    releases = [r["ts"] for r in disk if r["op"] == "released" and r["path"].startswith(prefix)]
                    if (durable is not None and releases and ends.get(step + 1, math.inf) < durable
                            and sorted(r["record"]["rank"] for r in returns) == list(range(spec["world_size"]))
                            and max(r["at_ns"] for r in returns) < min(releases)):
                        holds += 1
                previous = durable
            return serialized and holds == len(config["holds"]), {"overlapped_transactions": holds,
                                                                   "serialized": serialized}

        @judge("PRF-001")
        def _():
            _ends, (_covered, _pauses, measured, throughput) = clean_steps()
            elapsed, comparator = throughput["candidate_steps_2_to_end_ns"], baseline["comparator_ns"]
            return (measured and len(attempts) == 1 and spec["world_size"] == 4,
                    {**throughput, "ratio": comparator / elapsed if elapsed and comparator else None,
                     "paired_comparator_steps_2_to_end_ns": comparator})

    def quarantined(step, since):
        """The step directory moved aside after `since` and before anything new was written to it."""
        directory = disk_path({"step": step})
        moved = [r["ts"] for r in disk if r["op"] == "rename" and r["path"] == directory and r["ts"] > since
                 and r["other"].startswith(f"/shared/osprey/ckpt/{job}/.quarantine-")]
        rewritten = [t for path, times in writes.items() if path.startswith(directory + "/")
                     for t in times if t > since]
        return len(moved) == 1 and all(moved[0] < t for t in rewritten)

    rejects = [e for e in events if e["type"] == "checkpoint_rejected"]
    mutations = sorted((f for f in final["faults"] if f["action"] == "mutate"), key=lambda f: -f["step"])
    if kind in ("corrupt", "truncate"):
        @judge("REC-001")
        def _():
            # The controller may launch with the latest candidate. Validation
            # and fallback can then take place on the ranks during restore.
            restart = order[1] if len(order) >= 2 else None
            damaged = {f["step"] for f in mutations}
            intact = [step for step in due_steps if step < config["kill"][0] and step not in damaged]
            names = ("step", "reason", "transaction_id")
            return (len(mutations) == len(config["damage"]) and restart is not None
                    # Newest first, each of them once.
                    and [tuple(e["detail"][name] for name in names) for e in rejects]
                    == [(f["step"], f["error"], f["transaction"]) for f in mutations]
                    and restored_from(restart, spec["world_size"], start_rows, closed_steps(restart),
                                      max(intact, default=None))
                    and all(quarantined(f["step"], f["at_ns"]) for f in mutations)
                    and not {f["transaction"] for f in mutations} & {
                        c["transaction_id"] for c in responses[-1]["catalog"]},
                    {"changes": mutations, "rejections": rejects})

    writer = final["writer"] or {}
    status = writer.get("reported", {})
    no_writer = (kind == "kill_daemons" and writer.get("exit_code") == 0
                 and "writer_pid" in status and status["writer_pid"] is None
                 and all(not any("ckptd" in arg for arg in p["argv"]) for p in writer.get("os_pids", [])))
    # The exemption from the restart metric needs more than the null PID of `no_writer`: a live worker and an OS
    # inventory that agrees with its status.
    pids = status.get("pids")
    writer_absence_verified = (
        no_writer and status.get("ready") is True and status.get("role") == "worker"
        and status.get("node_id") == f"worker-{config['writer'][0]}"
        and isinstance(pids, list) and bool(pids) and all(type(pid) is int and pid > 0 for pid in pids)
        and all(p.get("argv") for p in writer.get("os_pids", []))
        and set(pids) <= {p.get("pid") for p in writer.get("os_pids", [])}
        and "target" in writer and writer["target"] is None and "recovery" not in writer
        and not any(f["action"] == "kill-writer" for f in final["faults"]))
    writer_restart_ns = None
    if kind == "kill_daemons" and writer.get("recovery"):
        # The driver records a recovery only for a ready status with a new, live writer PID.
        killed = [f for f in final["faults"] if f["action"] == "kill-writer"]
        recovery = writer["recovery"]
        if len(killed) == 1 and recovery["at_ns"] >= killed[0]["at_ns"]:
            writer_restart_ns = recovery["at_ns"] + recovery["duration_ns"] - killed[0]["at_ns"]
    writer_recovered = writer_restart_ns is not None

    def fenced():
        """No manifest of an attempt is published once a rank of a later attempt runs."""
        return all(row["ts"] < successor_start(s["attempt"]) + START_SLACK_NS for s in commits for row in published(s))

    if kind in ("kill_save", "retention", "kill_daemons", "stripe_fallback"):
        @judge("REC-002")
        def _():
            kill = [r for r in disk if r["op"] == "kill"] + [f for f in final["faults"] if f["action"] == "kill"]
            rejoined = [p for p in peers if p["attempt_id"] in order[1:]]
            rejoin_ns = (min(p["observed_ns"] for p in rejoined) -
                         min(r["at_ns"] if "at_ns" in r else r["ts"] for r in kill)) if kill and rejoined else None
            clean_fence = kind != "kill_save" or not any(
                s["step"] == 11 and s["attempt"] == order[0] for s in commits)
            recovered = (no_writer or writer_recovered) if kind == "kill_daemons" else (
                rejoin_ns is not None and rejoin_ns >= 0 and any(e["type"] == "attempt_failed" for e in events)
                and bool(terminal) and clean_fence)
            late = overlaps()
            return (recovered and fenced() and one_at_a_time(),
                    {"kill_count": len(kill), "attempts": len(attempts), "no_writer": no_writer,
                     "writer_recovered": writer_recovered, "rank_rejoin_ns": rejoin_ns,
                     "requests_beside_successor": len(late), "first_of_them": late[:1]})

    if kind == "kill_daemons":
        @judge("OPS-003")
        def _():
            agent = final["agent"] or {}
            back = agent.get("recovery")
            if not back:
                return False, {"reason": "status named no process that serves the agent port, or none took its place",
                               "status": agent.get("reported"), "serving": agent.get("serving")}
            back_ns = back["at_ns"] + back["duration_ns"]
            node = f"worker-{config['agent'][0]}"
            rank = next(p for p in peers if p["attempt_id"] == order[-1] and p["node"] == node)
            finished_ns = max(r["at_ns"] for r in audit["step_end"] if r["pid"] == rank["host_pid"])
            # A rank that runs under the new agent has to appear in its list.
            asked = [poll for poll in final["agents"] if poll["node"] == node and poll["end_ns"] < finished_ns
                     and poll["at_ns"] > max(back_ns, rank["started_ns"] + 1_000_000_000)]
            listed = any(identified(rank) in listed_ranks(poll) for poll in asked)
            return (back["at_ns"] - agent["killed"] <= REPLACEMENT_NS and (listed or not asked) and one_at_a_time(),
                    {"agent_restart_ns": back_ns - agent["killed"], "polls": len(asked), "listed": listed,
                     "attempts": len(attempts)})

    if kind in ("eio_retry", "kill_daemons"):
        @judge("CKP-005")
        def _():
            errors = [r for r in disk if r["op"] == "eio"]
            files = {disk_path(s) + "/" + piece["file"]: (piece["bytes"], s)
                     for s in commits for piece in s["manifest"]["shards"]}

            def retried(error):
                """Both a write error and a failed fsync require a complete rewrite in the same transaction."""
                path = error["path"]
                if path not in files:
                    return False
                size, saved = files[path]
                publication, = published(saved)
                # Intermediate flushes are allowed. Only a flush before publication can make this save durable.
                flushed = max((t for t in sync[path] if error["ts"] < t < publication["ts"]), default=0)
                later = [r for r in disk if r["op"] == "write" and r["path"] == path
                         and error["ts"] < r["ts"] < flushed]
                return fully_rewritten(later, size)

            retries = all(map(retried, errors))
            delayed_sync = {r["op"] for r in disk if "/step-00000015/" in r["path"]} >= {"hold", "released"}
            found = ([e["phase"] for e in errors] == ["write", "fsync"] and retries and delayed_sync
                     if kind == "eio_retry" else no_writer or writer_recovered)
            # Nothing is rejected in these cases, so no step may be committed twice.
            once = len({e["detail"]["step"] for e in committed}) == len(committed)
            return (every_commit(found and once and all(s["state_matches"] for s in commits)),
                    {"faults": errors, "retry": retries, "held_sync_released": delayed_sync,
                     "committed_once": once, "writer_restart_ns": writer_restart_ns,
                     "writer_absence_verified": writer_absence_verified})

    if kind == "v1_import":
        @judge("REC-003")
        def _():
            kills = [f for f in final["faults"] if f["action"] == "kill"]
            # The job has no checkpoint of its own at the kill, so the second attempt imports again.
            imported = [a for a in order if restored_from(a, spec["world_size"], start_rows, closed_steps(a),
                                                          ref["start_step"] - 1)]
            return (every_commit(len(kills) == 1 and len(order) == 2 and imported == order and one_at_a_time()
                                 and all(s["state_matches"] for s in commits)
                                 and import_refused(final["refused_import"])),
                    {"legacy_first_step": ref["start_step"], "imports": len(imported), "kills": len(kills),
                     "refused_import": final["refused_import"]})

    resizes = [f for f in final["faults"] if f["action"] == "resize"]
    targets = [attempts[a]["detail"]["world_size"] for a in order[1:]]

    def shard_writes(step):
        prefix = disk_path({"step": step}) + "/shard-"
        return [r["ts"] for r in disk if r["op"] == "write" and r["path"].startswith(prefix)
                and r["path"].endswith(".osd")]

    def abandoned_on_resize(step):
        """RSH-004 allows an unpublished save in flight at resize to give way to a later stop checkpoint."""
        directory = disk_path({"step": step})
        if (final["contents"] is None or directory.rsplit("/", 1)[1] in final["contents"]
                or any(r["op"] == "rename" and r["other"] == directory + "/manifest.json" for r in disk)
                or any(e["detail"]["step"] == step for e in committed)
                or any(c["step"] == step for poll in responses for c in poll["catalog"])):
            return False
        for before, after, request in zip(order, order[1:], resizes):
            old, new = closed_steps(before), closed_steps(after)
            world = attempts[after]["detail"]["world_size"]
            sent = request["reply"]["at_ns"]
            if not (step in old and step < max(old) and new and min(new) == max(old) + 1
                    and accepted(request, attempts[before]["detail"]["world_size"], world)
                    and restored_from(after, world, start_rows, new, max(old))
                    and any(s["step"] == max(old) and s["attempt"] == before and atomic(s) for s in commits)):
                continue
            # A later due call may still be waiting for this save. It supersedes the prior call only
            # once it returns or starts writing. At most one period can be abandoned per resize.
            called = {r["record"]["step"] for r in audit["checkpoint_call"]
                      if r["record"]["attempt_id"] == before and r["record"]["due"] and r["at_ns"] < sent}
            returned = {r["record"]["step"] for r in audit["checkpoint_return"]
                        if r["record"]["attempt_id"] == before and r["record"]["due"] and r["at_ns"] < sent}
            written = {s for s in called if any(t < sent for t in shard_writes(s))}
            touched = {r["path"]: r["op"] for r in disk if r["ts"] < sent
                       and r["op"] in ("write", "rename", "unlink")
                       and r["path"].startswith(directory + "/shard-") and r["path"].endswith(".osd")}
            if step in written and "write" not in touched.values():
                continue  # The platform had already removed this transaction before the resize.
            if (step in called and max(written | returned, default=None) == step
                    and (kind != "resize_inflight" or step in written)):
                return True
        return False

    def belongs_to_job(s):
        """Bind internally consistent metadata to the actual job and the ranks of its saving attempt."""
        m = s["manifest"]
        return (m["format"] == expected_format and m["job_id"] == job
                and s["job_fields"] == {k: spec[k] for k in ("seed", "max_steps", "model")}
                and s["attempt"] in attempts and s["world"] == attempts[s["attempt"]]["detail"]["world_size"]
                and {p["world_size"] for p in peers if p["attempt_id"] == s["attempt"]} == {s["world"]})

    @judge("CKP-001")
    def _():
        absent = due_steps - {s["step"] for s in commits}
        abandoned = {step for step in absent if resizes and abandoned_on_resize(step)}
        foreign = [s["transaction"] for s in commits if not belongs_to_job(s)]
        stops = {(a, max(closed_steps(a))) for a, b in zip(order, order[1:]) if closed_steps(a)
                 and attempts[a]["detail"]["world_size"] != attempts[b]["detail"]["world_size"]}
        missing_stops = stops - {(s["attempt"], s["step"]) for s in commits}
        return (observed == expected and bool(terminal) and not foreign and absent == abandoned and not missing_stops,
                {"commits": len(commits), "published": len(expected), "missing": sorted(expected - observed),
                 "missing_steps": sorted(absent - abandoned), "abandoned": sorted(abandoned), "foreign": foreign,
                 "missing_stops": sorted(missing_stops)})

    def resize_flow():
        required = config["resize"]
        worlds = [spec["world_size"], *(change.world for change in required)]
        flow = (len(resizes) == len(required) and targets == worlds[1:]
                and all(accepted(change, old, new) for change, old, new in zip(resizes, worlds, worlds[1:]))
                and resize_events(events, worlds, [max(closed_steps(a), default=None) for a in order[:-1]])
                and one_at_a_time())
        resize_times = []
        for before, after, request in zip(order, order[1:], resizes):
            old, new = closed_steps(before), closed_steps(after)
            finished = [row["at_ns"] for row in step_end[after, min(new)]] if new else []
            flow = (flow and bool(old) and bool(new) and max(old) + 1 == min(new)
                    and min(finished) >= request["reply"]["at_ns"]
                    and restored_from(after, attempts[after]["detail"]["world_size"], start_rows, new, max(old))
                    and any(s["step"] == max(old) and s["attempt"] == before for s in commits))
            if finished:
                resize_times.append(max(finished) - request["reply"]["at_ns"])
        return flow, resize_times

    if kind in ("reshard", "resize_inflight", "stripe_import", "large_state"):
        @judge("RSH-001")
        def _():
            flow, resize_times = resize_flow()
            return flow, {"target_world_sizes": targets, "requests": len(resizes), "first_steps_ns": resize_times,
                          "resize_ns": max(resize_times) if len(resize_times) == len(config["resize"]) else None}

    if kind == "commit_crash":
        step = config["crash"]
        directory = disk_path({"step": step})
        renames = [r for r in disk if r["op"] == "rename" and r["other"] == directory + "/manifest.json"]

        @judge("REC-004")
        def _():
            crashed, later = order[0], order[1:]
            announced = [e for e in committed if e["detail"]["step"] == step]
            if not later or len(announced) != 1 or len(renames) != 1:
                return False, {"announced": announced, "renames": renames, "attempts": len(order)}
            event, transaction = announced[0], announced[0]["detail"]["transaction_id"]
            first = successor_start(crashed)
            durable = durable_at(snapshots[transaction])
            unlisted = [r for r in responses if ((r["view"]["attempt"] or {}).get("id") in later
                                                  or r["catalog_capture"]["at_ns"] >= first + START_TICK_NS)
                        and all(c["transaction_id"] != transaction for c in r["catalog"])]
            unannounced = [r for r in responses if r["events"]["at_ns"] >= first + START_TICK_NS
                           and not any(well_formed(e) and e["type"] == "checkpoint_committed"
                                       and e["detail"]["transaction_id"] == transaction
                                       for e in event_list(r["events"]))]
            repeated = sorted({r["step"] for r in rows("step_begin") if r["attempt_id"] in later and r["step"] <= step})
            detail = dict(announced=announced, views_without_it=len(unlisted), repeated_steps=repeated,
                          missing_event_polls=len(unannounced), durable_ns=durable,
                          successor_start_ns=first if math.isfinite(first) else None, start_tick_ns=START_TICK_NS)
            ok = (event["attempt_id"] == crashed and event["seq"] < attempts[later[0]]["seq"]
                  and renames[0]["path"] == f"{directory}/.tmp-manifest.{transaction}.json"
                  and attempts[later[0]]["detail"]["resume_step"] == step and not unlisted and not unannounced
                  and not repeated and all(r["restored_step"] >= step for r in start_rows if r["attempt_id"] in later)
                  and any(e["type"] == "attempt_failed" for e in events) and one_at_a_time()
                  and durable is not None and math.isfinite(first) and durable < first + START_TICK_NS)
            # /proc exposes whole clock ticks. Within the same tick neither order is established.
            if ok and durable >= first:
                return None, {**detail, "timing_uncertain": "directory sync inside the first process start tick"}
            return every_commit(ok), detail

        @judge("RSH-005")
        def _():
            stopped, target = order[1:]
            change, = resizes
            done = closed_steps(stopped)
            worlds = [spec["world_size"], config["resize"][0].world]
            began = [r["at_ns"] for r in audit["step_begin"] if r["record"]["attempt_id"] == stopped]
            stops = [r for r in audit["stopped"] if r["record"]["attempt_id"] == stopped]
            starts = [r for r in start_rows if r["attempt_id"] == stopped]
            saved, = [s for s in commits if s["step"] == step and s["attempt"] == order[0]]
            publication, = published(saved)
            protected = {directory + "/" + name for name in checkpoint_files(saved["manifest"])}
            protected.add(directory)

            def changes_checkpoint(row):
                op, path, other = row["op"], row["path"], row["other"]
                if op not in ("write", "truncate", "rename", "unlink"):
                    return False
                if path in protected or other in protected:
                    return True
                # An abandoned transaction may be removed or moved aside. A fresh write or
                # rename into a visible payload name would start another save at this step.
                target = other if op == "rename" else path
                return op != "unlink" and target.startswith(directory + "/") and not target.startswith(directory + "/.")

            changed = [r for r in disk if r["ts"] > publication["ts"] and changes_checkpoint(r)]
            resumed = max(done, default=step)
            detail = dict(worlds=targets, steps_before_the_stop=len(done), resumed_step=resumed,
                          stopped_ranks=len(stops), changes_after_publication=changed[:3])
            flow = (accepted(change, *worlds) and targets == worlds and resize_events(events, worlds, [resumed])
                    and restored_from(target, worlds[1], start_rows, closed_steps(target), resumed)
                    and attempts[target]["detail"]["resume_step"] == resumed
                    and not changed and one_at_a_time())
            if (flow and began and min(began) <= change["reply"]["end_ns"] and done
                    and any(s["attempt"] == stopped and s["step"] == resumed for s in commits)):
                return None, {**detail, "timing_uncertain": "ordinary resize after the first step began"}
            return every_commit(
                flow and not done and not began and starts and len(starts) == len(stops)
                and sorted(r["rank"] for r in starts) == sorted(r["record"]["rank"] for r in stops)
                and all(r["record"]["next_step"] == step + 1 and r["at_ns"] >= change["reply"]["at_ns"]
                        for r in stops)
                and not any(s["attempt"] == stopped for s in commits)), detail

    if kind == "reshard":
        @judge("RSH-002")
        def _():
            return (every_commit(resize_flow()[0] and all(s["state_matches"] for s in commits)
                                 and all(any(c["attempt"] == attempt for c in commits) for attempt in order[1:])),
                    {"worlds": targets, "resharded_commits": sum(c["attempt"] in order[1:] for c in commits)})

        def step_rate(attempt):
            selected = closed_steps(attempt)[3:]
            if len(selected) < 2:
                return None
            end = [max(r["at_ns"] for r in step_end[attempt, step]) for step in selected]
            elapsed = end[-1] - end[0]
            return (len(end) - 1) * TOKENS_PER_STEP * 1_000_000_000 / elapsed if elapsed > 0 else None

        @judge("PRF-002")
        def _():
            rates = [step_rate(a) for a in order]
            return (len(order) == 3 and targets == [3, 6] and all(closed_steps(a) for a in attempts),
                    {"segment_tokens_per_second": rates,
                     "ratio": rates[-1] / rates[0] if len(rates) == 3 and rates[-1] and rates[0] else None})

        @judge("RSH-004")
        def _():
            read_rows = [r for r in disk if r["op"] == "read"]
            totals = []
            for a in order[1:]:
                step = attempts[a]["detail"]["resume_step"]
                pids = {p["host_pid"] for p in peers if p["attempt_id"] == a}
                reads = [r for r in read_rows if r["pid"] in pids and f"/step-{step:08d}/" in r["path"]
                         and ".osd" in r["path"]]
                limit = 1.25 * (attempts[a]["detail"]["world_size"] + 2) * nblocks * block_elems * 4 + 1048576
                totals.append(dict(bytes=sum(r["size"] for r in reads), limit=limit))
            return bool(totals) and all(0 < r["bytes"] <= r["limit"] for r in totals), {"reads": totals}

    if kind == "resize_inflight":
        @judge("RSH-003")
        def _():
            step = config["resize"][0].step
            started = shard_writes(step)
            saved = [s for s in commits if s["step"] == step]
            durable = durable_at(saved[0]) if len(saved) == 1 else None
            abandoned = not saved and abandoned_on_resize(step)
            return (resize_flow()[0] and started and len(resizes) == 1
                    and min(started) < resizes[0]["reply"]["at_ns"]
                    and (abandoned or (durable is not None and resizes[0]["reply"]["at_ns"] < durable
                                       and saved[0]["attempt"] == order[0] and atomic(saved[0]))),
                    {"save_writes": len(started), "save_synced": durable is not None, "abandoned": abandoned})

    if kind in ("retention", "kill_save", "corrupt", "commit_crash"):
        @judge("CKP-004")
        def _():
            newest = sorted({s["step"] for s in commits})[-spec["checkpoint"]["keep_last"]:]
            catalog = responses[-1]["catalog"]
            kept = (sorted(s["step"] for s in catalog) == newest
                    and final["inventory"] == [f"step-{s:08d}" for s in newest] and exact_inventory(final, catalog))
            detail = {"inventory": final["inventory"], "expected_retained": newest}
            if kind == "retention":
                restored_step, _ = config["hold_restore"]
                source = f"step-{restored_step:08d}"
                kill, = [f for f in final["faults"] if f["action"] == "kill"]
                prior, successor = order
                saved, = [s for s in commits if s["step"] == restored_step and s["attempt"] == prior]
                directory = disk_path(saved)
                files = {directory + "/" + name for name in checkpoint_files(saved["manifest"])}
                shards = {directory + "/" + s["file"] for s in saved["manifest"]["shards"]}
                first_end = max(r["at_ns"] for r in step_end[successor, restored_step + 1])
                # Validation can occur on the controller before any new rank is launched.
                old = {p["host_pid"] for p in peers if p["attempt_id"] == prior}
                recovery = [r for r in disk if kill["at_ns"] <= r["ts"] <= first_end]
                reads = [r for r in recovery if r["op"] == "read" and r["size"] > 0
                         and r["path"] in shards and r["pid"] not in old]
                holds = [r for r in recovery if r["op"] == "hold" and r["path"] in shards
                         and r["phase"] == "read" and r["pid"] not in old]
                samples = set()
                for hold in holds:
                    release, = [r for r in recovery if r["op"] == "released" and r["fault"] == hold["fault"]]
                    reader = ("node", "pid", "path")
                    seen = [r for r in final["inventory_samples"] if hold["ts"] <= r["at_ns"] <= release["ts"]]
                    samples.update(r["at_ns"] for r in seen)
                    kept = (kept and seen and all(r["directories"].get(source) for r in seen)
                            and all(hold[k] == release[k] for k in reader)
                            and any(r["ts"] >= release["ts"] and all(r[k] == hold[k] for k in reader) for r in reads))
                removed = [r for r in recovery if r["op"] in ("unlink", "rename")
                           and (r["path"] == directory or r["path"] in files)]
                kept = (kept and holds and not removed and {r["node"] for r in reads} == {r["node"] for r in holds}
                        and restored_from(successor, spec["world_size"], start_rows, closed_steps(successor),
                                          restored_step))
                detail.update(retained_restore_samples=len(samples), restore_readers=sorted({r["node"] for r in holds}),
                              removed_during_restore=len(removed))
            return every_commit(kept), detail

    if kind in ("retention", "corrupt", "truncate"):
        @judge("CKP-006")
        def _():
            root = f"/shared/osprey/ckpt/{job}"
            moves = [r for r in disk if r["op"] in ("unlink", "rename")]
            missing = {snapshots[f["transaction"]]["manifest"]["shards"][f["rank"]]["file"]
                       for f in mutations if f["mode"] == "missing"}

            def withdrawn(s):
                """When it became durable that the directory holds no checkpoint any more, infinity if it never did."""
                base = disk_path(s)
                manifest, since = base + "/manifest.json", published(s)[0]["ts"]
                changes = [(r["ts"], base) for r in moves if r["ts"] > since and r["path"] == manifest
                           and (r["op"] == "unlink" or r["other"].startswith(base + "/."))]
                changes += [(r["ts"], root) for r in moves if r["ts"] > since and r["path"] == base
                            and r["other"].startswith(root + "/.")]
                changed_ns, parent = min(changes, default=(math.inf, root))
                return min((t for t in sync[parent] if t > changed_ns), default=math.inf)

            def deletion_began(s):
                """When the first of its other files went, 0 unless all of them did. libfuse renames an open one."""
                names = set(checkpoint_files(s["manifest"])) - {"manifest.json"} - missing
                gone = {}
                for row in moves:
                    name = row["path"].rsplit("/", 1)[1]
                    if name in names:
                        gone.setdefault(name, row["ts"])
                return min(gone.values()) if set(gone) == names else 0

            listed = {c["transaction_id"] for c in responses[-1]["catalog"]}
            superseded = [s for s in commits if s["transaction"] not in listed]
            unsafe = [s["step"] for s in superseded if deletion_began(s) <= withdrawn(s)]
            return (every_commit(bool(superseded) and not unsafe), {"removed": len(superseded), "unsafe": unsafe})

    if kind not in ("stripe_import", "stripe_fallback"):
        return

    # Check every output, including the first, now-quarantined transaction at the repeated step.
    def parity_commit(snapshot):
        m = snapshot["manifest"]
        if m["format"] != stripes.FORMAT or m["job_id"] != job or not atomic(snapshot):
            return False
        matching = [r["detail"] for r in committed if r["detail"]["transaction_id"] == snapshot["transaction"]]
        return (len(matching) == 1 and matching[0]["bytes"] == payload_bytes(snapshot)
                and matching[0]["world_size"] == snapshot["world"]
                and snapshot["job_fields"] == {k: spec[k] for k in snapshot["job_fields"]}
                and snapshot["files"] == checkpoint_files(m)
                and snapshot["state_matches"] and snapshot["zero_padding"])

    damaged = [f for f in final["faults"] if f["action"] == "stripe"]

    @judge("XOR-001")
    def _():
        rejected_txns = {f["transaction"] for f in damaged if f["error"]}
        receipts = [s["transaction"] for s in commits if parity_commit(s)]
        return (bool(terminal) and len(receipts) == len(commits) == len(committed)
                and {r["transaction_id"] for r in responses[-1]["catalog"]} == set(receipts) - rejected_txns
                and all(r["format"] == stripes.FORMAT for poll in responses for r in poll["catalog"])
                and sample(scrapes()[-1], "checkpoint_bytes_total") == byte_total,
                {"parity_commits": len(receipts), "transactions": receipts,
                 "parity_bytes": sum(s["manifest"].get("parity", {}).get("bytes", 0) for s in commits)})

    @judge("XOR-002" if kind == "stripe_import" else "XOR-003")
    def _():
        ok = len(order) == 2
        good = [f for f in damaged if f["mode"] == "disjoint"]
        bad = [f for f in damaged if f["mode"] == "collision"]
        ok = ok and len(good) == 1
        repaired_count = len(good[0]["repairs"]) if good else 0
        parity_reads = []
        if ok:
            prior, successor = order
            old, new = closed_steps(prior), closed_steps(successor)
            source = good[0]
            selected = prior if kind == "stripe_import" else successor
            resume = source["step"]
            first = [r for r in start_rows if r["attempt_id"] == selected]
            finished = step_end.get((selected, resume + 1), [])
            first_end = max((r["at_ns"] for r in finished), default=0)
            directory = (spec["init_from"]["path"] if kind == "stripe_import" else disk_path(source))
            proof = source["inspection"]
            changes = source["changes"]
            parity_reads = [r for r in disk if r["op"] == "read"
                            and r["path"] == directory + "/" + source["parity"]["file"]
                            and source["at_ns"] < r["ts"] < first_end]
            written_back = any(r["ts"] >= source["at_ns"] and (
                r["op"] == "write" and r["path"].startswith(directory + "/")
                or r["op"] == "rename" and any(path == directory or path.startswith(directory + "/")
                                                for path in (r["path"], r["other"])))
                for r in disk)
            ok = (not written_back and old and new
                  and len(first) == len(finished) == attempts[selected]["detail"]["world_size"]
                  and all(r["restored_step"] == resume for r in first)
                  and min(closed_steps(selected)) == resume + 1
                  and len(changes) == repaired_count == len({(c["section"], c["column"]) for c in changes}) == 4
                  and bool(parity_reads) and source["damaged_hashes"]
                  and source.get("final_hashes") == source["damaged_hashes"]
                  and proof["exit"] == 0 and proof["value"] == {"valid": True, "format": stripes.FORMAT}
                  and all(s["state_matches"] for s in commits))
        detail = dict(repairs=repaired_count, parity_read_bytes=sum(r["size"] for r in parity_reads),
                      attempts=len(attempts), rejections=len(rejects))
        if kind == "stripe_import":
            detail["refused_import"] = final["refused_import"]
            if ok:
                first_new = step_end[successor, min(new)]
                if len(resizes) == 1:
                    detail["stripe_resize_ns"] = max(r["at_ns"] for r in first_new) - resizes[0]["reply"]["at_ns"]
                ok = (not rejects and not bad and resize_flow()[0] and targets == [6] and resume == ref["start_step"] - 1
                      and attempts[prior]["detail"]["world_size"] == 3 and min(old) == ref["start_step"]
                      and all(r["restored_step"] == max(old) for r in start_rows if r["attempt_id"] == successor)
                      and detail["stripe_resize_ns"] >= 0
                      and all(any(s["attempt"] == a for s in commits) for a in attempts)
                      and import_refused(final["refused_import"]))
            return every_commit(ok), detail
        kills = [f for f in final["faults"] if f["action"] == "kill"]
        if ok:
            ok = len(bad) == len(rejects) == len(kills) == 1
        if ok:
            lost, kill = bad[0], kills[0]
            detail["stripe_recovery_ns"] = first_end - kill["at_ns"]
            damaged_blocks = lost["changes"]
            rejection = rejects[0]["detail"]
            replaced = [s for s in commits if s["step"] == lost["step"] and s["attempt"] == successor]
            verify = lost["inspection"]
            # The catalog may lag the events poll in the same sample. Start with the next poll.
            first_rejection = min(r["events"]["end_ns"] for r in responses if any(
                e["type"] == "checkpoint_rejected" for e in event_list(r["events"]) if well_formed(e)))
            removed = all(row["transaction_id"] != lost["transaction"] for poll in responses
                          if poll["catalog_capture"]["at_ns"] >= first_rejection for row in poll["catalog"])
            ok = (len(damaged_blocks) == 2 and len({c["rank"] for c in damaged_blocks}) == 2
                  and len({(c["section"], c["column"]) for c in damaged_blocks}) == 1
                  and rejection["reason"] == lost["error"] == "block_checksum_mismatch"
                  and rejection["step"] == lost["step"]
                  and rejection["transaction_id"] == lost["transaction"]
                  and verify["exit"] == 3 and (verify["value"] or {}).get("error") == lost["error"]
                  and source["at_ns"] < lost["at_ns"] < kill["at_ns"] <= first_end
                  and any(r["ts"] >= kill["at_ns"] for r in parity_reads)
                  and any(r["op"] == "read" and r["path"] == disk_path(lost) + "/" + lost["parity"]["file"]
                          and lost["at_ns"] <= r["ts"] < first_end for r in disk)
                  and quarantined(lost["step"], lost["at_ns"])
                  and restored_from(successor, spec["world_size"], start_rows, new, resume)
                  and [resume, lost["step"]] == list(config["stripe_steps"])
                  and len(replaced) == 1 and replaced[0]["transaction"] != lost["transaction"]
                  and removed and sum(s["step"] == resume for s in commits) == 1)
        return every_commit(ok), {**detail, "double_erasures": len(bad), "kills": len(kills)}
