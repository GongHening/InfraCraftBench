# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Recovery deadline, observable recovery isolation and sustained disk usage."""

import concurrent.futures
import hashlib
import json
import os
import random
import stat
import threading
import time

from native_grader.context import Inconclusive

from _b_helpers import (Job, MIB, blob, crash, ok, save, service_key, tool_run, until)

from _b_helpers import observation_only


def recovery_key(ctx, i):
    key = ctx.key(f"recovery/{i:06d}")
    # The verifier owns the key layout.
    if len(key) > 64:
        raise Inconclusive("verifier key prefix does not fit the 64-byte recovery key")
    return key.ljust(64, b"_")


def recovery_value(seed, generation, i):
    return blob(seed, f"recovery:{generation}:{i}", MIB - 64)


def _fill_gib(ctx, generation):
    """1024 * (64-byte key + 1 MiB - 64-byte value) = exactly 1024 MiB used."""
    def worker(slot):
        with ctx.connect(timeout=60) as c:
            for i in range(slot, 1024, 16):
                r = ok(ctx, c.put(recovery_key(ctx, i), recovery_value(ctx.seed, generation, i)),
                       "recovery dataset PUT")
                ctx.check(r["Version"] == generation,
                          "REQ-F1-SEM-002: recovery dataset version changed unexpectedly")
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        futures = [pool.submit(worker, slot) for slot in range(16)]
        for f in futures:
            f.result()


def _recovery_probe(ctx, stop, expected):
    rng = random.Random(ctx.seed)
    samples, accepted, unavailable, unavailable_stats = [], 0, 0, 0
    # The raw GET probe does not follow redirects. Neither NOT_LEADER nor TIMEOUT carries data
    # (kvp.md 1.10).
    no_data = ("UNAVAILABLE", "NOT_LEADER", "TIMEOUT") if getattr(ctx, "rebind", None) else ("UNAVAILABLE",)
    while not stop.is_set():
        i = rng.choice([0, 511, 1023, rng.randrange(1024)])
        try:
            with ctx.raw(timeout=0.1) as c:
                hello = c.hello()
                if hello.status != "OK":
                    samples.append({"op": "HELLO", "status": hello.status})
                    continue
                r = c.get(recovery_key(ctx, i))
                if r.status in no_data:
                    unavailable += 1
                else:
                    ok(ctx, r, "GET accepted during recovery")
                    ctx.check(r["Version"] == 2 and hashlib.sha256(r["Value"]).hexdigest() == expected[i],
                              f"recovery served partial/stale state for key {i}: version={r['Version']}, "
                              f"sha256={hashlib.sha256(r['Value']).hexdigest()}, expected={expected[i]}")
                    accepted += 1
                s = c.stats()
                if s.status == "UNAVAILABLE":
                    unavailable_stats += 1
                else:
                    ok(ctx, s, "STATS accepted during recovery")
                    ctx.check(s["LiveKeys"] == 1024 and s["UsedBytes"] == 1024 * MIB,
                              "recovery exposed incomplete accounting through STATS")
                samples.append({"at": time.monotonic(), "key_index": i,
                                "get": r.status, "stats": s.status})
        except OSError:
            # Refusing connections while recovering is explicitly permitted.
            pass
        finally:
            # Also pace failed HELLOs: a rejecting listener must not provoke a
            # connection storm that changes the recovery experiment's load.
            stop.wait(0.025)
    return {"accepted_correct_gets": accepted, "unavailable_gets": unavailable,
            "unavailable_stats": unavailable_stats, "samples": samples}


def _recovery_timing(start, upper, ready, samples, starts):
    """Intervals on the grader clock, avoiding cross-host wall clock subtraction."""
    last_negative = next((s["readyz_sent"] for s in reversed(samples) if s["status"] != 200), None)
    # The transition may have occurred at any point between the last
    # unsuccessful request and the successful response. A first-poll success
    # leaves the lower bound at zero.
    low = None if upper is None else max(0, (last_negative or start) - upper)
    return {"startup_upper_s": None if upper is None else upper - start,
            "service_start_upper_s": [{"node": k[0], "service": k[1], "seconds": t - start}
                                      for k, t in starts.items()],
            "recovery_lower_s": low,
            "recovery_upper_s": None if ready is None else ready - start,
            "ready_interval_s": None if ready is None else ready - (last_negative or start),
            "leader_lookup_s": sum(s["readyz_sent"] - s["sent"] for s in samples),
            "readiness_rpc_s": sum(s["finished"] - s["readyz_sent"] for s in samples),
            "poll_gaps_s": sum(b["sent"] - a["finished"] for a, b in zip(samples, samples[1:])),
            "polls": len(samples)}


@observation_only
def recover_one_gib(ctx):
    _fill_gib(ctx, 1)
    _fill_gib(ctx, 2)
    expected = [hashlib.sha256(recovery_value(ctx.seed, 2, i)).hexdigest() for i in range(1024)]
    # Check STATS against the ledger in the quiescent window, 2000 ms after the last answer
    # (REQ-F1-OBS-003).
    until(ctx, time.monotonic() + 2)
    with ctx.connect() as c:
        s = ok(ctx, c.stats(), "STATS before recovery")
        ctx.check(s["UsedBytes"] == 1024 * MIB and s["LiveKeys"] == 1024,
                  "REQ-F1-OBS-003: precondition: STATS does not report exactly the 1024 MiB of live data "
                  "that the grader wrote")
    old_services = {service_key(node, v): (v["pid"], v["started_at_ms"], v["restarts"])
                    for node, v in ctx.services()}
    starts, started_at_ms = {}, {}
    # The node agent and grader share the host clock. Map its Unix-millisecond
    # service timestamps to the monotonic timeline used for the probes.
    before = time.monotonic_ns()
    wall = time.time_ns()
    offset_ns = wall - (before + time.monotonic_ns()) // 2
    lower_start = time.monotonic()
    crash(ctx, "kill")
    stop = threading.Event()
    probe = Job(_recovery_probe, ctx, stop, expected)
    samples = []
    upper_start = first_ready = ready_ms = None
    try:
        ctx.restart(wait_ready=False)
        deadline = time.monotonic() + 35  # observation only
        while time.monotonic() < deadline:
            changed = set()
            for node, v in ctx.services():
                key = service_key(node, v)
                if (key in old_services and v["state"] == "running"
                        and (v["pid"], v["started_at_ms"], v["restarts"]) != old_services[key]):
                    starts.setdefault(key, time.monotonic())
                    started_at_ms.setdefault(key, v["started_at_ms"])
                    changed.add(key)
            if upper_start is None and changed == old_services.keys():
                upper_start = time.monotonic()
                deadline = max(deadline, upper_start + 30.5)
            sent = time.monotonic()
            # ctx.http resolves the rebound leader on first use. Record the
            # lookup separately while preserving the original deadline clock.
            if ctx.rebind == "leader":
                ctx.bound_node()
            readyz_sent_ns = time.monotonic_ns()
            readyz_sent = readyz_sent_ns / 1e9
            # admin.yaml gives /readyz its own 200 ms bound after a restart.
            code, _ = ctx.http("admin", "/readyz", timeout=0.2)
            finished_ns = time.monotonic_ns()
            finished = finished_ns / 1e9
            samples.append({"sent": sent, "readyz_sent": readyz_sent, "finished": finished, "status": code})
            if code == 200 and finished_ns - readyz_sent_ns <= 200_000_000 and started_at_ms:
                first_ready = finished
                ready_ms = (finished_ns + offset_ns) // 1_000_000
                break
            if upper_start is not None and sent >= upper_start + 30:
                break
            stop.wait(0.025)
    finally:
        stop.set()
        ctx.note("recovery_diagnostics", _recovery_timing(lower_start, upper_start, first_ready, samples, starts))
        save(ctx, "readiness.json", {"start_lower": lower_start, "start_upper": upper_start,
                                     "first_ready": first_ready, "samples": samples,
                                     "started_at_ms": [{"node": k[0], "service": k[1], "ms": ms}
                                                       for k, ms in started_at_ms.items()],
                                     "ready_at_ms": ready_ms})
        report = probe.result(5)
        save(ctx, "recovery-probes.json", report)
        ctx.note("recovery_probes", {key: value for key, value in report.items() if key != "samples"})
    if not started_at_ms:
        raise Inconclusive("no server process restart was observed")
    # The deadline applies to every restarted service. A later restart
    # cannot extend the time available from the first one.
    elapsed_ms = None if ready_ms is None else ready_ms - min(started_at_ms.values())
    ctx.note("recovery_time", {"start_bracket_s": None if upper_start is None else upper_start - lower_start,
                               "first_ready_from_action_s": None if first_ready is None else first_ready - lower_start,
                               "first_ready_from_process_start_ms": elapsed_ms, "bound_s": 30})
    ctx.check(elapsed_ms is not None and 0 <= elapsed_ms <= 30_000,
              f"REQ-F1-REC-002: no timely /readyz 200 within 30 s of process start (observed {elapsed_ms} ms)")
    # A fast /readyz alone cannot pass: all acknowledged second-generation bytes
    # and versions are checked, including the end of the recovery dataset.
    with ctx.connect(timeout=30) as c:
        for i in range(1024):
            r = ok(ctx, c.get(recovery_key(ctx, i)), "GET after recovery readiness")
            ctx.check(r["Version"] == 2 and hashlib.sha256(r["Value"]).hexdigest() == expected[i],
                      f"recovery lost/changed acknowledged key {i}")
    ctx.note("recovered", {"keys": 1024, "used_bytes": 1024 * MIB, "writes": 2048})


def disk_inventory(root):
    """Stable inode identities, sizes and change times; no filename assumptions."""
    found = {}
    def walk_error(error):
        raise Inconclusive(f"cannot inspect the data-volume namespace: {error}")
    for directory, _, names in os.walk(root, onerror=walk_error):
        for name in names:
            try:
                s = os.stat(os.path.join(directory, name), follow_symlinks=False)
            except FileNotFoundError:
                continue  # snapshot reclamation raced this read-only measurement
            if not stat.S_ISREG(s.st_mode):
                continue
            found[(s.st_dev, s.st_ino)] = (s.st_size, s.st_blocks * 512, s.st_ctime_ns)
    return found


def inventory_sizes(inventory):
    return {"logical_bytes": sum(v[0] for v in inventory.values()),
            "allocated_bytes": sum(v[1] for v in inventory.values()), "files": len(inventory)}


def disk_sizes(root):
    """Both common meanings of 'occupy'; never count hard links twice."""
    return inventory_sizes(disk_inventory(root))


def stable_disk_sizes(root):
    """A conservative common-instant lower bound despite snapshot replacement.

    Only identical inodes with unchanged size, allocation and ctime across both
    complete walks are counted. This avoids adding an old removed snapshot to
    its later replacement as if both necessarily coexisted.
    """
    before = disk_inventory(root)
    midpoint = time.monotonic()
    after = disk_inventory(root)
    stable = {key: value for key, value in before.items() if after.get(key) == value}
    return {**inventory_sizes(stable), "midpoint": midpoint,
            "unstable_files_omitted": len(before.keys() | after.keys()) - len(stable)}


def _disk_diagnostics(ctx, summary, observations, used):
    """Only equal, fully acknowledged overwrite schedules can be compared."""
    put = summary["classes"]["PUT"]
    warmup, warmup_ok = summary.get("warmup_puts"), summary.get("warmup_put_ok")
    ok_count = put["statuses"].get("OK", 0)
    evidence = {"warmup_puts": warmup, "warmup_put_ok": warmup_ok, "measured_puts": put["count"],
                "measured_put_ok": ok_count, "comparable": False}
    # A missing warm-up count or partial load invalidates only this diagnostic.
    if (type(warmup) is int and warmup > 0 and warmup == warmup_ok and ok_count == put["count"] > 0
            and put.get("timeouts") == put.get("wrong") == summary.get("broken_connections") == 0
            and summary["load_phase_s"] > 0 and summary["workload"] == "WL-F1-A"
            and summary["seed"] == ctx.seed and summary["rate"] == ctx.cal["snp_rate"]
            and summary["warmup_rate"] == ctx.cal["snp_warmup_rate"] and summary["warmup_seed"] == ctx.seed + 1
            and summary["window_s"] == ctx.cal["snp_minutes"] * 60 and summary["warmup_s"] == 60):
        plan = {k: summary[k] for k in ("workload", "seed", "rate", "connections", "warmup_s", "window_s")}
        plan.update(warmup_rate=summary["warmup_rate"], warmup_seed=summary["warmup_seed"],
                    warmup_puts=warmup, measured_puts=ok_count, used_bytes=used)
        evidence.update(comparable=True, successful_overwrites=warmup_ok + ok_count,
                        comparison_key=hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest(),
                        allocated_per_used=[o["fs"]["allocated_bytes"] / used for o in observations])
    ctx.note("disk_amplification", evidence)


def _disk_load(ctx):
    """Keep one deployment and one initial fill across the two open-loop rates."""
    def phase(label, rate, seconds, seed, *, preload):
        report = tool_run(ctx, label, "WL-F1-A", rate=rate, window=seconds, warmup=0,
                          seed=seed, no_load=not preload)
        if (report["workload"] != "WL-F1-A" or report["seed"] != seed
                or report["rate"] != rate or report["connections"] != 64
                or report["window_s"] != seconds or report["warmup_s"] != 0
                or (report["load_phase_s"] > 0) != preload):
            raise Inconclusive(f"{label} did not use the declared workload")
        return report

    # A distinct deterministic seed prevents replaying the warm-up's overwrite stream.
    warm = phase("disk-warmup", ctx.cal["snp_warmup_rate"], 60, ctx.seed + 1, preload=True)
    put = warm["classes"]["PUT"]
    ctx.check(put["statuses"].get("OK", 0) > 0, "disk workload performed no successful warm-up writes")
    measured = phase("disk-load", ctx.cal["snp_rate"], ctx.cal["snp_minutes"] * 60, ctx.seed, preload=False)
    # Retain the complete two-phase plan and both counts for the disk diagnostic.
    return dict(measured, warmup_rate=warm["rate"], warmup_s=warm["window_s"], warmup_seed=warm["seed"],
                warmup_puts=put["count"], warmup_put_ok=put["statuses"].get("OK", 0),
                load_phase_s=warm["load_phase_s"],
                broken_connections=warm["broken_connections"] + measured["broken_connections"])


@observation_only
def disk_bound_after_overwrites(ctx):
    summary = _disk_load(ctx)
    put = summary["classes"]["PUT"]
    ctx.check(put["statuses"].get("OK", 0) > 0, "disk workload performed no successful measured writes")
    ctx.note("disk_workload_completion", {k: summary[k] for k in (
        "warmup_s", "warmup_rate", "warmup_seed", "warmup_puts", "warmup_put_ok",
        "seed", "rate", "window_s", "broken_connections", "classes")})
    # REQ-F1-OBS-003 requires STATS to agree with the ledger during quiescence.
    until(ctx, time.monotonic() + 2)
    with ctx.connect() as c:
        s = ok(ctx, c.stats(), "disk-bound STATS")
    # Load phase filled every key, there are no deletes or TTLs, and replacements
    # have identical sizes. This independently checks the denominator of the bound.
    used = 1000000 * (16 + 1024)
    ctx.check(s["UsedBytes"] == used and s["LiveKeys"] == 1000000,
              "REQ-F1-OBS-003: disk workload's live dataset differs from its completed load phase")
    bound = 3 * used + 256 * MIB
    observations = []
    for _ in range(3):
        fs = ctx.fs("GET", "/stats")
        # Inspect the same node as ctx.fs, either the first node or the bound leader.
        sizes = stable_disk_sizes(ctx.server_node().data_dir)
        observations.append({"fs": fs, **sizes})
    ctx.note("disk_use", {"used_bytes": used, "bound_bytes": bound, "observations": observations})
    # Use allocated blocks from GET /stats (st_blocks × 512, counting hard links once). Keep the
    # directory walks as evidence. Three adjacent samples must exceed the limit.
    if any(not isinstance(o["fs"].get("allocated_bytes"), int) for o in observations):
        raise Inconclusive("the fault volume's GET /stats reports no allocated blocks; the occupied space of "
                           "REQ-F1-SNP-001 cannot be measured")
    _disk_diagnostics(ctx, summary, observations, used)
    excess = all(o["fs"]["allocated_bytes"] > bound for o in observations)
    ctx.check(not excess, f"REQ-F1-SNP-001: the files occupy more than 3 * used bytes + 256 MiB of allocated "
                          f"blocks after {ctx.cal['snp_minutes']} minutes "
                          f"({[o['fs']['allocated_bytes'] for o in observations]} > {bound})")
    # Non-vacuity beyond counters: all sampled loaded keys must contain real data.
    with ctx.connect() as c:
        for i in random.Random(ctx.seed).sample(range(1000000), 32):
            r = ok(ctx, c.get(f"k{i:015d}".encode()), "sample loaded key")
            ctx.check(len(r["Value"]) == 1024 and r["Version"] >= 1, "loaded key has no valid value/version")

