# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Recovery deadline, observable recovery isolation and sustained disk usage."""

import concurrent.futures
import hashlib
import http.client
import json
import os
import random
import stat
import threading
import time

from cbtools import kvp
from native_grader.context import Inconclusive
from _d4_helpers import http_node, views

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
            # This probe must not bind a leader or hold up the independent
            # readiness deadline while an election is still in progress.
            leader = ctx.leader(timeout=0)
            if leader is None:
                continue
            with kvp.Conn(ctx.schema, ctx.node_addr(leader), timeout=0.1) as c:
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


def _ready_sample(ctx, name):
    sent = time.monotonic_ns()
    try:
        code, _, _ = http_node(ctx, name, "admin", "/readyz", timeout=0.2)
    except (OSError, http.client.HTTPException):
        code = 0  # A partially written response is not a complete ready reply.
    finished = time.monotonic_ns()
    # admin.yaml applies the 200 ms limit to the entire readiness reply.
    return {"node": name, "sent": sent / 1e9, "finished": finished / 1e9, "status": code,
            "ready": code == 200 and finished - sent <= 200_000_000}


def _measure_recovery(ctx, old_services):
    """Observe each node from its own process start, including automatic restarts."""
    nodes = set(ctx.node_names())
    if {name for name, _ in old_services} != nodes:
        raise Inconclusive("no pre-crash service identity for every node")
    starts, ready, samples = {}, {}, []
    # The agent and grader share a host clock. Only the service processes
    # can see injected offsets. Convert the agent's Unix milliseconds once.
    offset = time.monotonic() - time.time()
    until_started = time.monotonic() + 35
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            while ready.keys() != nodes:
                if len(starts) < len(old_services):
                    for node, v in ctx.services():
                        key = service_key(node, v)
                        if (key in old_services and v["state"] == "running" and
                                (v["pid"], v["started_at_ms"], v["restarts"]) != old_services[key]):
                            starts.setdefault(key, v["started_at_ms"] / 1000 + offset)
                    if len(starts) < len(old_services) and time.monotonic() >= until_started:
                        raise Inconclusive("did not observe a replacement process for every service")
                pending = {name for name in nodes - ready.keys()
                           if all(k in starts for k in old_services if k[0] == name)}
                for sample in pool.map(lambda name: _ready_sample(ctx, name), sorted(pending)):
                    samples.append(sample)
                    name = sample["node"]
                    started = min(t for (n, _), t in starts.items() if n == name)
                    sample["elapsed_s"] = sample["finished"] - started
                    if sample["ready"]:
                        ready[name] = sample["finished"]
                    elif sample["sent"] >= started + 30.001:
                        ctx.fail(f"{name}: readiness still not 200 more than 30 s after process start")
                if ready.keys() != nodes:
                    time.sleep(0.025)
    finally:
        timings = [{"node": name, "service": service, "started": start,
                    "ready": ready.get(name), "elapsed_s": ready[name] - start if name in ready else None}
                   for (name, service), start in starts.items()]
        save(ctx, "readiness.json", {"services": timings, "samples": samples})
        ctx.note("recovery_time", {"bound_s": 30, "services": timings})
    for row in timings:
        if row["elapsed_s"] > 30:
            raise Inconclusive(f"{row['node']}: first successful poll straddles the 30 s deadline")
    return max(ready.values())


def _leader_after_ready(ctx, members, ready_at):
    """REP-004 requires every running member to report the same leader."""
    deadline = ready_at + ctx.cal.get("t_recover_ms", 10000) / 1000
    while True:
        snapshot = views(ctx, members)
        now = time.monotonic()
        leaders = {(snapshot[node] or {}).get("leader") for node in members}
        agreed = len(leaders) == 1 and next(iter(leaders)) in members
        if agreed or now >= deadline:
            ctx.note("recovery_leader", {"views": snapshot, "seconds_after_ready": now - ready_at})
            ctx.check(agreed and now <= deadline,
                      "not all members reported one leader after recovery within the REQ-F1-REP-004 interval")
            return
        time.sleep(min(0.025, deadline - now))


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
    members = ctx.members()
    old_services = {service_key(node, v): (v["pid"], v["started_at_ms"], v["restarts"])
                    for node, v in ctx.services() if v["state"] == "running"}
    crash(ctx, "kill")
    stop = threading.Event()
    probe = Job(_recovery_probe, ctx, stop, expected)
    try:
        ctx.restart(wait_ready=False)
        ready_at = _measure_recovery(ctx, old_services)
        stop.set()
        _leader_after_ready(ctx, members, ready_at)
    finally:
        stop.set()
        report = probe.result(10)
        save(ctx, "recovery-probes.json", report)
        ctx.note("recovery_probes", {key: value for key, value in report.items() if key != "samples"})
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
            and summary["window_s"] == ctx.cal["snp_minutes"] * 60 and summary["warmup_s"] == 60):
        plan = {k: summary[k] for k in ("workload", "seed", "rate", "connections", "warmup_s", "window_s")}
        plan.update(warmup_puts=warmup, measured_puts=ok_count, used_bytes=used)
        evidence.update(comparable=True, successful_overwrites=warmup_ok + ok_count,
                        comparison_key=hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest(),
                        allocated_per_used=[o["fs"]["allocated_bytes"] / used for o in observations])
    ctx.note("disk_amplification", evidence)


@observation_only
def disk_bound_after_ten_minutes(ctx):
    # Exact named keyspace and key lengths: prefixing these million keys could
    # itself violate the default 1 GiB capacity, so this test always redeploys.
    # Use the task's snapshot rate and duration from ctx.cal.
    summary = tool_run(ctx, "disk-load", "WL-F1-A", rate=ctx.cal["snp_rate"],
                       window=ctx.cal["snp_minutes"] * 60, warmup=60)
    put = summary["classes"]["PUT"]
    ctx.check(put["statuses"].get("OK", 0) > 0, "disk workload performed no successful measured writes")
    ctx.note("disk_workload_completion", {"broken_connections": summary["broken_connections"],
                                         "classes": summary["classes"]})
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

