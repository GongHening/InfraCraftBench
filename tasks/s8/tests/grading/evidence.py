"""Reduce the signed topology evidence bundle collected by the external driver.

The bundle carries raw observations only (evidence.schema.json). This module recomputes
every statistic, history verdict, content check and capacity bound; no
precomputed PASS field exists in the schema or is accepted.
"""
import hashlib
import hmac
import json
import math
from pathlib import Path

import content
import history
import reconcile
from common import (BASELINE_END_S, BASELINE_WARMUP_S, FAILOVER_AT_S, FAILOVER_OBSERVE_S,
                    FAULT_CELLS, GRADED_TOPOLOGY_SUBPLANS, OFFERED_RATE, SEEDS, Incomplete, Violation,
                    canonical, need, percentile_upper, require, schema_error)

HERE = Path(__file__).resolve().parent
PERF_MIX = {"stat": 0.35, "readdir": 0.15, "create": 0.15, "mkdir": 0.10, "rename": 0.15, "unlink": 0.10}
TOPOLOGY_SUBPLANS = ("kv-kill", "kv-partition", "meta-kill", "chunk-kill", "client-kill", "gc-pause")
SUT_HOSTS = ("m1", "m2", "m3", "c1", "c2", "c3", "c4")


def load_bundle(path, key_file, source_hash):
    need(path is not None and key_file is not None, "no topology evidence bundle and verification key supplied")
    wrapper = json.loads(Path(path).read_text())
    error = schema_error(wrapper, HERE / "evidence.schema.json")
    need(error is None, f"evidence bundle does not follow evidence.schema.json: {error and error.message}")
    key = Path(key_file).read_bytes()
    need(len(key) >= 32, "evidence key must contain at least 32 bytes")
    signature = hmac.new(key, canonical(wrapper["payload"]), hashlib.sha256).hexdigest()
    need(hmac.compare_digest(signature, wrapper["hmac_sha256"]), "evidence signature does not verify")
    payload = wrapper["payload"]
    need(payload["submission_sha256"] == source_hash, "evidence was collected for another source snapshot")
    validate_topology(payload["topology"])
    return payload


def validate_topology(topology):
    nodes = {n["id"]: n for n in topology["nodes"]}
    need(set(SUT_HOSTS) | {"o1"} <= set(nodes), "topology lacks metadata, chunk or ops nodes")
    cpus = []
    for host in SUT_HOSTS + ("o1",):
        node = nodes[host]
        want_cpu, want_mem = (1, 2 << 30) if host == "o1" else (2, 4 << 30)
        need(len(node["cpus"]) == want_cpu and node["memory_bytes"] == want_mem, f"{host} has the wrong allocation")
        cpus += node["cpus"]
    need(len(cpus) == len(set(cpus)), "SUT hosts share CPUs")
    for n in range(1, 4):
        need(set(nodes[f"m{n}"]["processes"]) == {f"kv-{s}-{n - 1}" for s in range(4)} | {f"meta-{n}"},
             f"m{n} runs the wrong processes")
    for n in range(1, 5):
        # The single-host driver gives every chunk role a data directory with an 8 GiB budget (driver/cluster.py).
        need(nodes[f"c{n}"]["processes"] == [f"chunk-{n}"] and nodes[f"c{n}"]["volume_bytes"] == 8 << 30,
             f"c{n} has the wrong process or volume")
    need(nodes["o1"]["processes"] == ["gc-1"], "o1 must run gc-1 only")


def trials_by_seed(payload, plan):
    out = {seed: [] for seed in SEEDS}
    for trial in payload["trials"]:
        if trial["plan"] == plan and trial["seed"] in out:
            out[trial["seed"]].append(trial)
    return out


def seeded(payload, plan, reducer):
    """Apply reducer to every seed's trials; returns {seed: (status, detail)}."""
    results = {}
    for seed, trials in trials_by_seed(payload, plan).items():
        if len(trials) != 1:
            results[seed] = ("INCONCLUSIVE", f"expected one {plan} trial for seed {seed}, saw {len(trials)}")
            continue
        try:
            results[seed] = ("PASS", [reducer(trials[0])])
        except Violation as exc:
            results[seed] = ("FAIL", str(exc))
        except Incomplete as exc:
            results[seed] = ("INCONCLUSIVE", str(exc))
    return results


def every_seed(results):
    states = [status for status, _ in results.values()]
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


# ---------------------------------------------------------------- performance


def window(rows, start, end):
    return [r for r in rows if start <= r[0] < end]


def validate_load(rows, start, end, rate):
    """Validate the offered schedule, independently of send and completion speeds."""
    need(rows, "no operations recorded")
    planned = rate * (end - start)
    need(abs(len(rows) - planned) <= 0.01 * planned,
         f"scheduled operation coverage: {len(rows)}, expected about {planned:g}")
    counts = dict.fromkeys(PERF_MIX, 0)
    lags = []
    for scheduled, sent, completed, op, outcome in rows:
        need(start <= scheduled < end and scheduled <= sent <= completed and math.isfinite(completed),
             "invalid scheduled/send/completion timestamps")
        need(op in counts and outcome in ("ok", "error", "timeout"), "invalid load operation or outcome")
        counts[op] += 1
        lags.append(sent - scheduled)
    for op, share in PERF_MIX.items():
        need(abs(counts[op] / len(rows) - share) <= 0.01, f"operation mix drift for {op}")
    return percentile_upper(lags, 0.99)


def load_stats(rows, start, end, rate):
    lag = validate_load(rows, start, end, rate)
    succeeded = sum(row[4] == "ok" for row in rows)
    # Count errors and timeouts in the denominator. A trace containing only
    # failed replies cannot demonstrate a working client under the offered mix.
    need(succeeded or any(row[4] == "error" for row in rows), "only timeouts recorded under load")
    require(succeeded, "no successful operation recorded under load")
    return {"scheduled": len(rows), "succeeded": succeeded, "success_fraction": succeeded / len(rows),
            "p99_send_lag_s": lag, "p99_s": percentile_upper([r[2] - r[0] for r in rows], 0.99)}


def perf_baseline_trial(trial):
    return load_stats(window(trial["ops"], BASELINE_WARMUP_S, BASELINE_END_S),
                      BASELINE_WARMUP_S, BASELINE_END_S, OFFERED_RATE)


def perf_failover_trial(trial):
    need(len(trial["faults"]) == 1, "expected a single shard-leader kill")
    fault = trial["faults"][0]
    shard = trial["seed"] % 4
    replicas = {f"kv-{shard}-{i}" for i in range(3)}
    need(fault["action"] == "SIGKILL" and fault["process"] in replicas,
         "failover trial lacks a kill on the selected shard")
    t_kill = fault["t"]
    need(FAILOVER_AT_S <= t_kill <= FAILOVER_AT_S + 3, "leader kill missed the scheduled window")
    end = t_kill + FAILOVER_OBSERVE_S
    before = [s for s in trial["leaders"] if s["process"] == fault["process"] and s["t"] <= t_kill]
    need(before and max(before, key=lambda s: s["t"])["role"] == "leader", "killed process was not the observed leader")
    successors = [s["t"] for s in trial["leaders"] if s["process"] in replicas and s["process"] != fault["process"]
                  and t_kill < s["t"] and s["role"] == "leader"]
    need(successors, "no distinct successor observed on the affected shard")
    rows = window(trial["ops"], t_kill, end)
    stats = load_stats(rows, t_kill, end, OFFERED_RATE)
    # Count real completions in this minute, including calls scheduled before the kill.
    occupied = {int(r[2] - t_kill) for r in trial["ops"] if r[4] == "ok" and t_kill <= r[2] < end}
    run_length = longest = 0
    for second in range(FAILOVER_OBSERVE_S):
        run_length = 0 if second in occupied else run_length + 1
        longest = max(longest, run_length)
    windows = []
    for offset in range(10, FAILOVER_OBSERVE_S, 5):
        lo = t_kill + offset
        samples = window(rows, lo, lo + 5)
        need(samples, f"missing scheduled operations in [{lo:g}, {lo + 5:g})")
        windows.append(percentile_upper([r[2] - r[0] for r in samples], 0.99))
    # The first observed role change is the metric in §6.10. A readback
    # on the scheduled workload observes namespace progress separately.
    reported = min(successors)
    successor = next(s["process"] for s in trial["leaders"] if s["t"] == reported
                     and s["process"] in replicas - {fault["process"]} and s["role"] == "leader")
    earlier = [s["t"] for s in trial["leaders"] if s["process"] == successor and s["t"] < reported]
    readbacks = [r["listing_return"] - t_kill for r in trial.get("readbacks", [])
                 if t_kill <= r["mkdir_sent"] <= r["mkdir_return"] <= r["listing_sent"] <= r["listing_return"] < end]
    return {**stats, "leader_s": reported - t_kill, "longest_empty_s": longest,
            "successor_sample_gap_s": reported - max(earlier) if earlier else None,
            "namespace_readback_s": min(readbacks, default=None),
            "window_p99_s": windows, "worst_window_p99_s": max(windows)}


# ---------------------------------------------------------------- durability and sessions


def check_history(trial, count):
    """The histories of `count` cells and of the final walk over them are linearizable (REQ-S8-TXN-001)."""
    cells = trial.get("cells", {})
    need(len(cells) == count and all(len(cell["records"]) >= 10 for cell in cells.values()),
         f"incomplete namespace histories: {trial.get('cells_error', f'{len(cells)} of {count} cells')}")
    lost = [r for cell in cells.values() for r in cell["records"] if r["client"] == "walk" and r["outcome"] == "info"]
    need(not lost, f"the final walk got no answer to {len(lost)} calls")
    verdict = history.check_cells({k: {"root_ino": v["root_ino"], "records": normalize(v["records"])}
                                   for k, v in cells.items()})
    require(verdict["linearizable"], f"{trial.get('sub_plan', trial['plan'])}: history not linearizable: {verdict}")
    return verdict


def definite_fraction(cells):
    mutations = [r for cell in cells.values() for r in cell["records"] if r["op"] in history.MUTATIONS]
    return sum(r["outcome"] != "info" for r in mutations) / len(mutations) if mutations else 0.0


def slices_match(token, size, slices):
    covered = 0
    for s in sorted(slices, key=lambda x: x["offset"]):
        if s["offset"] != covered or s["sha256"] != content.sha256(token, s["offset"], s["length"]):
            return False
        covered += s["length"]
    return covered == size


def observed_power_trial(trial):
    events = trial["power"]
    cuts = {e["node"]: e["t"] for e in events if e["action"] == "cut"}
    starts = {e["node"]: e["t"] for e in events if e["action"] == "on"}
    need(set(SUT_HOSTS) <= cuts.keys() and len(cuts) == sum(e["action"] == "cut" for e in events),
         "one power cut was not observed on every metadata and chunk node")
    need(max(cuts.values()) - min(cuts.values()) <= 1.0, "power cuts were not simultaneous")
    t_cut = min(cuts.values())
    need(set(SUT_HOSTS) <= starts.keys() and len(starts) == sum(e["action"] == "on" for e in events)
         and min(starts[host] for host in SUT_HOSTS) > max(cuts[host] for host in SUT_HOSTS),
         "the seven affected nodes were not all observed down before restart")
    post = {p["target"]: p for p in trial["post"]}
    need(len(post) == len(trial["post"]), "duplicate post-restart target observations")
    acked = 0
    missing = []
    published = set()
    for pub in trial["publishes"]:
        target = pub["target"]
        published.add(target)
        observed = post.get(target)
        if observed is None:
            missing.append(target)
            continue
        expected = {f["path"]: f for f in pub["files"]}
        complete = observed["exists"] and {f["path"] for f in observed["files"]} == set(expected) and all(
            f["size"] == expected[f["path"]]["size"] and slices_match(expected[f["path"]]["token"], f["size"], f["slices"])
            for f in observed["files"])
        if pub["outcome"] == "ok" and pub["return"] is not None and pub["return"] < t_cut:
            acked += 1
            require(complete, f"acknowledged checkpoint {target} is not complete after power loss")
        else:
            require(not observed["exists"] or complete, f"unacknowledged checkpoint {target} is partial")
    for stage in trial.get("stage_attempts", []):
        target = stage["target"]
        if target in published:
            continue
        observed = post.get(target)
        if observed is None:
            missing.append(target)
            continue
        require(not observed["exists"], f"checkpoint {target} is visible without a publication request")
    need(not missing, f"{missing[:5]} were not read back after restart")
    return acked, t_cut


def power_loss_trial(trial):
    acked, t_cut = observed_power_trial(trial)
    verdict = check_history(trial, FAULT_CELLS)
    need(acked >= 10, f"only {acked} publications were acknowledged before the cut")
    calls = [r["invoke"] for cell in trial["cells"].values() for r in cell["records"] if r["client"] != "walk"]
    need(min(calls) < t_cut - 10 and max(calls) > t_cut - 2, "the namespace history does not reach the power cut")
    return {"acknowledged": acked, "operations": verdict["operations"]}


def power_stage_dependency(payload, native_seeds):
    """Recognize a missing stage prerequisite on the authenticated source."""
    details = {}
    power = trials_by_seed(payload, "power-loss")
    if set(native_seeds) != set(SEEDS):
        return None
    for seed, trials in power.items():
        native = native_seeds[seed]
        detail = native.get("detail")
        probe = detail.get("api_probe", {}) if isinstance(detail, dict) else {}
        if (native["status"] != "FAIL" or len(trials) != 1
                or (probe.get("operation"), probe.get("outcome"), probe.get("errno")) != ("stage", "err", "ENOSYS")
                or probe.get("args") != [f"/pubval-{seed}", "s1"]
                or not all(isinstance(probe.get(key), (int, float)) and math.isfinite(probe[key])
                           for key in ("invoke", "return"))
                or probe["invoke"] > probe["return"]):
            return None
        trial = trials[0]
        try:
            acked, t_cut = observed_power_trial(trial)
        except Incomplete:
            return None
        attempts = trial.get("stage_attempts", [])
        writers = {f"power-w{i}" for i in range(4)}
        if (acked or trial["publishes"] or len(attempts) != 4
                or {p["client"] for p in attempts} != writers
                or {p["target"] for p in trial["post"]} != {a["target"] for a in attempts}
                or any(p["exists"] or p["files"] for p in trial["post"])
                or any(not e.get("method") for e in trial["power"])):
            return None
        if any((a["operation"], a["outcome"], a["errno"]) != ("stage", "err", "ENOSYS")
               or a["target"] != f"/power-{seed}/{a['client']}-0"
               or a["return"] is None or not 0 <= a["invoke"] <= a["return"] < t_cut
               for a in attempts):
            return None
        details[str(seed)] = {"native_probe": probe, "external_stage_attempts": attempts,
                              "pre_cut_acknowledgments": acked, "readback": trial["post"]}
    return {"prerequisite": "S8-PUB-002", "source_sha256": payload["submission_sha256"], "seeds": details}


def clock_skew_trial(trial):
    spread = 0.0
    by_time = {}
    for sample in trial["offsets"]:
        by_time.setdefault(round(sample["t"]), []).append(sample["offset_s"])
    for values in by_time.values():
        if len(values) >= 2:
            spread = max(spread, max(values) - min(values))
    need(spread >= 1.5, f"host clock offsets only reached {spread:.2f} s")
    classes = {"short": 0, "long": 0}
    pauses = {p["client"]: p for p in trial["pauses"]}
    for client, pause in pauses.items():
        length = pause["end"] - pause["start"]
        kind = "short" if 7.5 <= length <= 8.5 else "long" if length >= 25 else None
        need(kind is not None, f"pause of {client} lasted {length:.1f} s")
        classes[kind] += 1
        ops = [o for o in trial["handle_ops"] if o["client"] == client and o["t"] >= pause["end"]]
        need(ops, f"no handle operation after {client} resumed")
        for o in ops:
            if kind == "short":
                require(o["outcome"] == "ok", f"{client} after an 8 s pause: {o['op']} -> {o['outcome']}")
                if o["op"] == "pread":
                    require(o["sha256"] == content.sha256(o["token"], o["offset"], o["length"]),
                            f"{client} read wrong bytes after an 8 s pause")
            else:
                require(o["outcome"] == "ESTALE", f"{client} after a 25 s pause: {o['op']} -> {o['outcome']}")
    need(classes["short"] and classes["long"], "both pause lengths must be exercised")
    verdict = check_history(trial, FAULT_CELLS)
    return {"spread_s": spread, **classes, "operations": verdict["operations"]}


# ---------------------------------------------------------------- topology fault matrix


def normalize(records):
    """JSON payloads -> model payloads: readdir names become bytes, lists become tuples."""
    out = []
    for record in records:
        record = dict(record)
        if record["outcome"] == "ok" and record["op"] == "readdir":
            record["payload"] = tuple(sorted((str(n).encode("utf-8", "surrogateescape"), int(i), str(k))
                                             for n, i, k in record["payload"]))
        elif record["outcome"] == "ok" and record["op"] == "stat":
            ino, kind, nlink = record["payload"]
            record["payload"] = (int(ino), str(kind), int(nlink))
        elif record["outcome"] == "ok" and record["op"] in ("mkdir", "create"):
            record["payload"] = int(record["payload"])
        out.append(record)
    return out


def check_writes(trial):
    """Reconcile unique writer paths against pre-fault requests, including the killed writer."""
    attempts = trial.get("write_attempts", [])
    planned = {a["path"]: a for a in attempts}
    need(planned and len(planned) == len(attempts), "missing or duplicate topology write attempts")
    actual = {f["path"]: f for f in trial["final_files"]}
    require(len(actual) == len(trial["final_files"]), "duplicate files in the recovery walk")
    prefix = f"/top-{trial['seed']}/data/"
    for path in actual:
        if path.startswith(prefix):
            require(path in planned, f"unplanned data file {path}")
    acknowledged = 0
    for path, expected in planned.items():
        observed = actual.get(path)
        if expected["open"] == "err":
            require(observed is None, f"failed open created {path}")
            continue
        if expected["open"] == "info" and observed is None:
            continue
        require(observed is not None, f"opened file missing after recovery: {path}")
        require(observed.get("token") == expected["token"], f"content token changed for {path}")
        # No fsync is issued. An interrupted close may publish all or none
        # of the bytes, and a successful open alone creates an empty file.
        closed = expected["close"]
        if closed == "ok":
            acknowledged += 1
        if closed != "ok" and observed["size"] == 0:
            continue
        require(closed in ("ok", "info") and observed["size"] == expected["size"],
                f"{path} after close={closed}: recovered {observed['size']} of {expected['size']} bytes")
    return acknowledged


def topology_trial(trial):
    if trial["sub_plan"] == "client-kill":
        killed = {row["process"] for row in trial["faults"] if row["action"] == "SIGKILL"}
        need(killed == {"data-0", "holder-0", "stage-owner"} and "abandoned_token" in trial,
             "missing observations of the interrupted writer, holder or populated stage")
    elif trial["sub_plan"] == "kv-partition":
        need([row["action"] for row in trial["faults"]] == ["partition", "heal"],
             "missing partition or heal")
        began, healed = trial["faults"]
        need(began["process"] == healed["process"] and healed["t"] - began["t"] >= 8,
             "partition was not observed for at least eight seconds")
    verdict = check_history(trial, 16)
    need(len({read["path"] for read in trial["held_reads"]}) == 2, "missing open-unlinked readers")
    need(set(trial["scans"]) == {f"chunk-{n}" for n in range(1, 5)}, "missing block-volume scans")
    if trial["sub_plan"] == "kv-partition":
        definite = definite_fraction(trial["cells"])
        require(definite >= 0.95, f"kv-partition: only {definite:.3f} of the mutations were definite")
    for read in trial["held_reads"]:
        require(read["status"] == "ok", f"{trial['sub_plan']}: held read of {read['path']} failed: {read['status']}")
        require(read["sha256"] == content.sha256(read["token"], read["offset"], read["length"]),
                f"{trial['sub_plan']}: held read of {read['path']} returned wrong bytes")
    acknowledged = check_writes(trial)
    if trial["sub_plan"] in GRADED_TOPOLOGY_SUBPLANS:
        prefix = f"/top-{trial['seed']}/data/w"
        surviving_writers = (1, 2) if trial["sub_plan"] == "client-kill" else (0, 1, 2)
        for writer in surviving_writers:
            completed = sum(f["size"] > 0 and f["path"].startswith(f"{prefix}{writer}-")
                            for f in trial["final_files"])
            need(completed >= 4, f"too few surviving data files from writer {writer}: {completed}")
    live = {}
    for f in trial["final_files"]:
        require(slices_match(f["token"], f["size"], f["slices"]), f"{trial['sub_plan']}: {f['path']} damaged")
        if f["size"]:
            live[f["token"]] = f["size"]
    attribution = reconcile.Attribution(trial["scans"], live)
    reconcile.require_live_durable(attribution)
    if trial["sub_plan"] == "client-kill":
        leftover = reconcile.tokens_present(trial["scans"], {trial["abandoned_token"]})
        require(not leftover, f"abandoned stage retained tagged replicas: {leftover[:5]}")
    bound = reconcile.check_bound(trial["scans"], sum(live.values()))
    return {"sub_plan": trial["sub_plan"], "operations": verdict.get("operations"),
            "acknowledged_writes": acknowledged, **bound}


def topology_seed(trials):
    plans = [t["sub_plan"] for t in trials]
    need(sorted(plans) == sorted(GRADED_TOPOLOGY_SUBPLANS), f"unexpected topology observations: {plans}")
    return [topology_trial(t) for t in trials]


REDUCERS = {
    "S8-PERF-001": ("perf-baseline", perf_baseline_trial),
    "S8-PERF-002": ("perf-failover", perf_failover_trial),
    "S8-PUB-004": ("power-loss", power_loss_trial),
    "S8-OUL-003": ("clock-skew", clock_skew_trial),
}


def evaluate(check_id, payload):
    """Returns (status, detail, per-seed rows or None)."""
    if check_id == "S8-TOP-001":
        results = {}
        for seed, trials in trials_by_seed(payload, "topology-faults").items():
            try:
                results[seed] = ("PASS", topology_seed(trials))
            except Violation as exc:
                results[seed] = ("FAIL", str(exc))
            except Incomplete as exc:
                results[seed] = ("INCONCLUSIVE", str(exc))
    else:
        plan, reducer = REDUCERS[check_id]
        results = seeded(payload, plan, reducer)
    detail = {str(s): d for s, (_st, d) in results.items()}
    return every_seed(results), detail, [{"seed": s, "status": st} for s, (st, _d) in sorted(results.items())]


PREDICATES = ("S8-PERF-001", "S8-PERF-002", "S8-PUB-004", "S8-OUL-003", "S8-TOP-001")


def perf_baseline(payload):
    return evaluate("S8-PERF-001", payload)


def perf_failover(payload):
    return evaluate("S8-PERF-002", payload)


def power_loss(payload):
    return evaluate("S8-PUB-004", payload)


def clock_skew(payload):
    return evaluate("S8-OUL-003", payload)


def topology_faults(payload):
    return evaluate("S8-TOP-001", payload)
