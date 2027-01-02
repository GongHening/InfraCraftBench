"""Collect open-loop baseline and leader-failover trials from the two client VMs."""

from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
import json
import os
from shutil import copyfile
import sys
import time

from clock_trial import collect, NS
from cluster import OPENER
from common import (BASELINE_END_S, FAILOVER_AT_S, FAILOVER_OBSERVE_S, FAILOVER_TAIL_S,
                    OFFERED_RATE)


def wait_until(target_ns):
    time.sleep(max(0, (target_ns - time.monotonic_ns()) / NS))


def setup_files(cluster, seed):
    label = "perf-fixtures"
    guest = cluster.client("l1", label, 0, kind="c")
    base = f"/perf-{seed}"

    def required(op, path):
        result = guest.request("call", process=label, op=op, args=[path])
        if result["outcome"] != "ok":
            raise RuntimeError(f"performance fixture {op} {path}: {result}")

    required("mkdir", base)
    for i in range(512):
        directory = f"{base}/d{i}"
        required("mkdir", directory)
        for j in range(2):
            required("create", f"{directory}/initial-{j}")
    return base


def leaders(cluster, shard, origin):
    samples = []
    for process, row in cluster.processes.items():
        if row.get("shard") != shard:
            continue
        try:
            with OPENER.open(f"http://{row['host']}:{row['http_port']}/status", timeout=0.25) as response:
                state = json.load(response)
        except (OSError, ValueError, HTTPException):
            continue
        if (isinstance(state, dict) and state.get("role") in ("leader", "follower", "candidate")
                and isinstance(state.get("term"), int)):
            samples.append({"t": (time.monotonic_ns() - origin) / NS, "process": process,
                            "role": state["role"], "term": state["term"]})
    return samples


def kill_leader(cluster, seed, origin):
    shard = seed % 4
    samples = []
    for offset in range(FAILOVER_AT_S - 30, FAILOVER_AT_S + 1):
        wait_until(origin + offset * NS)
        observed = leaders(cluster, shard, origin)
        samples.extend(observed)
    candidates = [row for row in observed if row["role"] == "leader"]
    # One slow or stale status reply must not cost the trial: sample again within the 3 s the kill may take.
    while len(candidates) != 1 and time.monotonic_ns() < origin + (FAILOVER_AT_S + 2) * NS:
        time.sleep(0.2)
        observed = leaders(cluster, shard, origin)
        samples.extend(observed)
        candidates = [row for row in observed if row["role"] == "leader"]
    if len(candidates) != 1:
        raise RuntimeError(f"could not select exactly one observed shard {shard} leader at t={FAILOVER_AT_S} s: {candidates}")
    victim = candidates[0]["process"]
    guest = cluster.guests[cluster.process_hosts[victim]]
    event = guest.request("signal", process=victim, signal="SIGKILL")
    killed = time.monotonic_ns()
    fault = {"t": (killed - origin) / NS, "process": victim, "action": "SIGKILL", "pid": event["pid"]}
    def restart():
        wait_until(killed + 3 * NS)
        cluster.launch(victim)

    with ThreadPoolExecutor(max_workers=1) as pool:
        restarted = pool.submit(restart)
        for offset in range(FAILOVER_AT_S + 1, FAILOVER_AT_S + FAILOVER_OBSERVE_S + 1):
            wait_until(origin + offset * NS)
            samples.extend(leaders(cluster, shard, origin))
        restarted.result()
    return fault, samples


def read_disk(guest, name, destination):
    guest.request("detach_volume", process="perf-runner")
    guest.power_cut()
    copyfile(guest.disk / "evaluator" / name, destination)


def trial(cluster, seed, plan):
    all_cpus = [cpu for node in cluster.nodes for cpu in node["cpus"]]
    if len(all_cpus) != len(set(all_cpus)):
        raise RuntimeError("performance trials need disjoint CPU sets across all ten guests")
    fixture = os.environ.get("S8_SHORT_PERF_FIXTURE") == "1"
    per_site = int(os.environ["S8_RATE_PER_SITE"])
    duration = 24 if fixture else BASELINE_END_S if plan == "perf-baseline" else (
        FAILOVER_AT_S + FAILOVER_OBSERVE_S + FAILOVER_TAIL_S
    )
    base = setup_files(cluster, seed)
    sites = ("l1", "l2")
    alignment = {host: cluster.guests[host].clock_alignment() for host in sites}
    origin = time.monotonic_ns() + (8 if fixture else 30) * NS
    for side, host in enumerate(sites):
        settings = {"origin_ns": origin - alignment[host]["offset_ns"], "base": base,
                    "seed": f"perf:{seed}:{side}", "rate": per_site, "duration": duration,
                    "observe_from": FAILOVER_AT_S if plan == "perf-failover" else None,
                    "fixed_arrival": per_site * 2 != OFFERED_RATE,
                    "indexes": list(range(side * 16, side * 16 + 16)), "spec": cluster.spec(side)}
        cluster.guests[host].request("perf_start", process="perf-runner", settings=settings)
    for host in sites:
        guest = cluster.guests[host]
        while time.monotonic_ns() < origin:
            status = guest.request("perf_status", process="perf-runner")
            if status["exit"] is not None:
                raise RuntimeError(f"{host} load generator exited: {guest.request('log', process='perf-runner')}")
            if status["ready"]:
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"{host} load generator was not ready at the scheduled start")
    capture = {"plan": plan, "seed": seed, "backing": os.environ.get("S8_TIMING_STORAGE", "bind"), "offered_per_second": per_site * 2}
    if plan == "perf-failover":
        fault, samples = kill_leader(cluster, seed, origin)
        capture.update(faults=[fault], leaders=samples)
    wait_until(origin + (duration + 12) * NS)
    rows = []
    for host in sites:
        guest = cluster.guests[host]
        deadline = time.monotonic() + 10
        while True:
            status = guest.request("perf_status", process="perf-runner")
            if status["exit"] == 0:
                break
            if status["exit"] is not None or time.monotonic() >= deadline:
                raise RuntimeError(f"{host} load generator did not finish: {guest.request('log', process='perf-runner')}")
            time.sleep(0.1)
        target = (cluster.work / f"{host}-ops.jsonl").resolve()
        read_disk(guest, "ops.jsonl", target)
        scheduler = cluster.work / f"{host}-scheduler.json"
        copyfile(guest.disk / "evaluator/scheduler.json", scheduler)
        counts = json.loads(scheduler.read_text())
        if plan == "perf-failover":
            capture.setdefault("readbacks", []).extend(counts["readbacks"])
        before = len(rows)
        with target.open() as observed:
            rows.extend(json.loads(line) for line in observed)
        if counts["unsent"] or len(rows) - before != counts["scheduled"]:
            raise RuntimeError(f"{host} incomplete load capture: {counts}")
    rows.sort(key=lambda row: row[0])
    capture["ops"] = rows
    if fixture:
        from evidence import load_stats
        steady = [row for row in rows if 4 <= row[0] < duration]
        stats = load_stats(steady, 4, duration, per_site * 2)
        (cluster.work / "open-loop-fixture.json").write_text(json.dumps({
            "seconds_measured": duration - 4, "issued": len(steady), "backing": capture["backing"],
            **stats,
        }, indent=2) + "\n")
    return capture, alignment


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in ("perf-baseline", "perf-failover"):
        raise SystemExit("usage: perf_trial.py {perf-baseline,perf-failover} COLLECTOR_ARGS")
    mode = sys.argv.pop(1)
    collect(lambda cluster, seed: trial(cluster, seed, mode), f"s8-dev-{mode}-v1", __doc__)
