"""Drive one of the six S8 topology fault sub-plans on the ten-guest cluster."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import random
import sys
import threading
import time

from clock_trial import collect, MIB, NS
from cells import ClientTopology, history_rows
from perf_trial import leaders
from power_trial import read_publication

import reconcile
from common import TOPOLOGY_QUIET_S
from evidence import TOPOLOGY_SUBPLANS
from workload import CellRun

EMPTY = hashlib.sha256(b"").hexdigest()


def ok(reply):
    if not reply.ok:
        raise RuntimeError(reply.describe())
    return reply.values


def write_token(testee, path, token, length, active=None, attempt=None):
    opened = testee.call("open", path, "w")
    if attempt is not None:
        attempt["open"] = opened.outcome
    fd, = ok(opened)
    if active is not None:
        active.set()
    for offset in range(0, length, MIB):
        n = min(MIB, length - offset)
        written, = ok(testee.call("pwrite", fd, offset, n, token))
        if int(written) != n:
            raise RuntimeError(f"short write {written} for {path}")
    closed = testee.call("close", fd)
    if attempt is not None:
        attempt["close"] = closed.outcome
    ok(closed)


def signal(cluster, process, sig, origin):
    host = cluster.guests[cluster.process_hosts[process]]
    result = host.request("signal", process=process, signal=sig)
    return {"t": time.monotonic() - origin, "action": sig, "process": process, "pid": result["pid"]}


def restart(cluster, process, origin):
    observed = cluster.launch(process)
    return {"t": time.monotonic() - origin, "action": "start", "process": process, "pid": observed["pid"]}


def replicate_partition(cluster, process, origin):
    victim = cluster.processes[process]
    port = victim["port"]
    a = cluster.guests[cluster.process_hosts[process]]
    b = [cluster.guests[cluster.process_hosts[row["id"]]]
         for row in cluster.inventory["processes"] if row.get("shard") == victim["shard"] and row["id"] != process]
    changes = []
    actions = []
    try:
        for peer in b:
            for src, dst in ((a, peer), (peer, a)):
                for key, address in (("dport", dst.address.split("/")[0]), ("sport", dst.peer)):
                    reply = src.request("peer_rule", direction=key, address=address, port=port, enabled=True)
                    changes.append((src, key, address))
                    actions.append({"guest": src.work.name, "rules": reply["rules"]})
        began = time.monotonic() - origin
        destination = a.address.split("/")[0]
        probes = {str(peer): b[0].request("peer_probe", address=destination, port=port, peer=peer)
                  for peer in (True, False)}
        (cluster.work / "partition-probes.json").write_text(json.dumps(probes, indent=2) + "\n")
        if probes["True"]["exit"] == 0 or probes["False"]["exit"] != 0:
            raise RuntimeError(f"peer filtering could not be verified: {probes}")
        time.sleep(max(0, origin + began + 8 - time.monotonic()))
    finally:
        for guest, key, address in reversed(changes):
            guest.request("peer_rule", direction=key, address=address, port=port, enabled=False)
    (cluster.work / "partition-rules.json").write_text(json.dumps(actions, indent=2) + "\n")
    return [{"t": began, "action": "partition", "process": process},
            {"t": time.monotonic() - origin, "action": "heal", "process": process}]


def wait_dead(cluster, process):
    guest = cluster.guests[cluster.process_hosts[process]]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if guest.request("status", process=process)["exit"] is not None:
            return
        time.sleep(0.05)
    raise RuntimeError(f"{process} did not exit after SIGKILL")


def raw_volumes(cluster):
    scanned = {}
    root = cluster.work / "physical"
    root.mkdir()
    for process, row in cluster.processes.items():
        if row["role"] != "chunk":
            continue
        guest = cluster.guests[cluster.process_hosts[process]]
        signal(cluster, process, "SIGKILL", time.monotonic())
        wait_dead(cluster, process)
        guest.request("detach_volume", process=process)
        guest.power_cut()
        volume = guest.disk / "volume"
        if not volume.is_dir():
            raise RuntimeError(f"could not read the evaluator volume for {process}")
        scanned[process] = reconcile.scan_volume(volume)
        (root / f"{process}.json").write_text(json.dumps(scanned[process], indent=2) + "\n")
    return scanned


def read_final_tree(cluster):
    namespace_testee, data_testee = "top-final-namespace", "top-final"
    guest = cluster.client("l1", namespace_testee, 0, kind="c")
    cluster.client("l1", data_testee, 0, kind="py")
    try:
        return read_publication(guest, "/", namespace_testee, data_testee)
    finally:
        guest.request("testee_close", process=data_testee)
        guest.request("testee_close", process=namespace_testee)


def trial(cluster, seed, subplan):
    origin = time.monotonic() - 0.1
    alignment = {h: cluster.guests[h].clock_alignment() for h in ("l1", "l2")}
    clients = ClientTopology(cluster, alignment)
    base = f"/top-{seed}"
    cells = CellRun(clients, f"{base}/cells", 16, f"top{seed}")
    cells.setup()
    rng = random.Random(f"topology:{seed}:{subplan}")
    setup = clients.testee("py", "top-fixtures")
    data = base + "/data"
    ok(setup.call("mkdir", data))
    attempts = {}
    writes = [clients.testee("py", f"data-{k}", rotate=k) for k in range(3)]
    holder_info = []
    for k in range(2):
        testee = clients.testee("py", f"holder-{k}", rotate=k)
        path, token = f"{base}/held-{k}", rng.getrandbits(48)
        write_token(setup, path, token, MIB)
        fd, = ok(testee.call("open", path, "r"))
        ok(setup.call("unlink", path))
        holder_info.append((testee, path, fd, token))
    stager = None
    abandoned_token = None
    if subplan == "client-kill":
        stager = clients.testee("py", "stage-owner")
        stage, = ok(stager.call("stage", base, "abandoned"))
        abandoned_token = rng.getrandbits(48)
        write_token(stager, stage + "/part", abandoned_token, 16 * MIB)
    setup.close()
    work_start = stop_at = 0.0
    errors, held, faults = [], [], []
    writing = [threading.Event() for _ in writes]
    fault_finished = threading.Event()
    forced_client_kills = set()

    def writer(actor, k):
        randomizer = random.Random(f"top-data:{seed}:{k}")
        sequence = 0
        while time.monotonic() < stop_at and not actor.dead:
            path = f"{data}/w{k}-{sequence}"
            sequence += 1
            token = randomizer.getrandbits(48)
            length = randomizer.randint(MIB, 4 * MIB)
            attempt = {"path": path, "token": token, "size": length, "close": "not-issued"}
            attempts[path] = attempt
            try:
                write_token(actor, path, token, length, active=writing[k], attempt=attempt)
            except RuntimeError as error:
                errors.append({"actor": actor.name, "path": path, "error": str(error)})
            finally:
                writing[k].clear()
            time.sleep(randomizer.uniform(0.12, 0.25))
        actor.close()

    def holder(entry):
        actor, path, fd, token = entry
        while time.monotonic() < stop_at and not actor.dead:
            reply = actor.call("pread", fd, 0, MIB)
            if reply.lost and actor.name in forced_client_kills:
                errors.append({"actor": actor.name, "path": path, "error": "read interrupted by planned client kill"})
                break
            if reply.ok:
                length, digest, _head = reply.values
            else:
                length, digest = 0, EMPTY
            held.append(dict(path=path, status="ok" if reply.ok and int(length) == MIB else reply.errname or "short-or-lost-read",
                             token=token, offset=0, length=int(length), sha256=digest))
            time.sleep(0.5)
        if not actor.dead:
            actor.call("close", fd)
        actor.close()

    def active_fault():
        time.sleep(max(0, work_start + rng.uniform(5, 9) - time.monotonic()))
        if subplan in ("kv-kill", "kv-partition"):
            give_up = time.monotonic() + 5
            while True:  # one slow or stale status reply must not cost the trial
                samples = leaders(cluster, seed % 4, round(origin * NS))
                leaders_found = [row for row in samples if row["role"] == "leader"]
                if len(leaders_found) == 1 or time.monotonic() >= give_up:
                    break
                time.sleep(0.2)
            if len(leaders_found) != 1:
                raise RuntimeError(f"could not identify exactly one shard leader: {samples}")
            (cluster.work / "fault-leaders.json").write_text(json.dumps(samples, indent=2) + "\n")
            process = leaders_found[0]["process"]
            if subplan == "kv-partition":
                faults.extend(replicate_partition(cluster, process, origin))
                return
            delay = 3
        elif subplan == "client-kill":
            if not writing[0].wait(timeout=8):
                raise RuntimeError("no write activity observed at the client fault point")
            for actor in (writes[0], holder_info[0][0], stager):
                forced_client_kills.add(actor.name)
                reported = actor.signal("SIGKILL")
                faults.append({"t": time.monotonic() - origin, "action": "SIGKILL",
                               "process": actor.name, "pid": reported["pid"]})
            stager.close()
            return
        elif subplan == "gc-pause":
            while time.monotonic() < stop_at:
                faults.append(signal(cluster, "gc-1", "SIGSTOP", origin))
                time.sleep(rng.uniform(10, 45))
                faults.append(signal(cluster, "gc-1", "SIGCONT", origin))
                time.sleep(rng.uniform(5, 8))
            return
        else:
            role = "meta" if subplan == "meta-kill" else "chunk"
            process = rng.choice([p for p, row in cluster.processes.items() if row["role"] == role])
            delay = 30 if role == "meta" else 60
        fault = signal(cluster, process, "SIGKILL", origin)
        faults.append(fault)
        wait_dead(cluster, process)
        time.sleep(max(0, origin + fault["t"] + delay - time.monotonic()))
        faults.append(restart(cluster, process, origin))

    def record_leaders():
        samples = []
        next_sample = work_start + 3
        while not fault_finished.is_set():
            time.sleep(max(0, next_sample - time.monotonic()))
            samples.extend(leaders(cluster, seed % 4, round(origin * NS)))
            next_sample += 1
        for _ in range(5):
            time.sleep(max(0, next_sample - time.monotonic()))
            samples.extend(leaders(cluster, seed % 4, round(origin * NS)))
            next_sample += 1
        (cluster.work / "leader-series.json").write_text(json.dumps(samples, indent=2) + "\n")

    def exercise_data():
        nonlocal work_start, stop_at
        work_start = time.monotonic()
        stop_at = work_start + 40
        with ThreadPoolExecutor(max_workers=6) as pool:
            jobs = [pool.submit(writer, actor, k) for k, actor in enumerate(writes)]
            jobs.extend(pool.submit(holder, info) for info in holder_info)
            if subplan in ("kv-kill", "kv-partition"):
                jobs.append(pool.submit(record_leaders))
            try:
                active_fault()
            finally:
                fault_finished.set()
            for job in jobs:
                job.result()

    cells.run(writers=2, readers=1, duration=40, side=exercise_data)
    cluster.ready()
    if {row["path"] for row in held} != {path for _, path, _, _ in holder_info}:
        raise RuntimeError("read observations for one or more holders are missing")
    time.sleep(TOPOLOGY_QUIET_S)
    cells.walk()
    observed = read_final_tree(cluster)
    if not observed["exists"]:
        raise RuntimeError("root namespace is unreadable after the topology fault")
    files = []
    for row in observed["files"]:
        path = "/" + row["path"]
        if path not in attempts and row["size"] != 0:
            raise RuntimeError(f"found non-empty file outside the known workload {path}")
        files.append({**row, "path": path, "token": attempts.get(path, {}).get("token", 0)})
    (cluster.work / "data-errors.json").write_text(json.dumps(errors, indent=2) + "\n")
    signal(cluster, "gc-1", "SIGSTOP", origin)
    history = history_rows(cells, origin)
    trial = {"plan": "topology-faults", "sub_plan": subplan, "seed": seed, "faults": faults,
             "cells": history, "held_reads": held, "write_attempts": list(attempts.values()),
             "final_files": files, "scans": raw_volumes(cluster)}
    if abandoned_token is not None:
        trial["abandoned_token"] = abandoned_token
    return trial, alignment


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in TOPOLOGY_SUBPLANS:
        raise SystemExit("usage: topology_trial.py SUB_PLAN COLLECTOR_ARGS")
    mode = sys.argv.pop(1)
    collect(lambda cluster, seed: trial(cluster, seed, mode), f"s8-dev-{mode}-v1", __doc__,
            separate_peer_routes=mode == "kv-partition")
