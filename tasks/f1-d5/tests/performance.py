"""Deterministic scaled D5 workloads and same-host calibration."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import random
import json
import os
from pathlib import Path
import sqlite3
import socket
import tempfile
import threading
import time

from evidence import quantile
from model import require
from probes import dec, enc, http, require_snapshot_deadline, shard_of
from workload import schedule

FIXTURES = Path("/grader/workload-fixtures")
RATE = {"A": 40, "B": 40, "A5": 100, "E": 25, "idle": 40, "snapshot": 40, "disk_bound": 25}
LATENCY = {"A": 25, "B": 15, "W": 250, "A5": 35, "E": 25, "idle": 50, "snapshot": 75}
WINDOWS = {"A": 2, "B": 13, "W": 3, "A5": 1, "idle": 2, "snapshot": 2, "disk_bound": 1, "E": 1}
CLIENTS = 8
KEY_COUNT = 32
WINDOW_S = 4
WARMUP_S = 1


def calibration(path, workload):
    with sqlite3.connect(path / "comparison.sqlite") as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE IF NOT EXISTS kv (k BLOB PRIMARY KEY, v BLOB)")
        for operation, key, size in workload:
            value = b"c" * size
            db.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", (key, value))
        db.commit()
        cpython = []
        for operation, key, size in workload:
            begin = time.monotonic_ns()
            if operation == "GET":
                db.execute("SELECT v FROM kv WHERE k = ?", (key,)).fetchone()
            elif operation == "SCAN":
                db.execute("SELECT k,v FROM kv WHERE k >= ? ORDER BY k LIMIT 100", (key,)).fetchall()
            else:
                db.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", (key, b"c" * size))
                db.commit()
            cpython.append({"op": operation, "ns": time.monotonic_ns() - begin})
    with open(path / "posix-sync.dat", "wb", buffering=0) as stream:
        native = []
        for _ in range(10):
            begin = time.monotonic_ns()
            stream.write(b"x" * 1024)
            os.fsync(stream.fileno())
            native.append(time.monotonic_ns() - begin)
    return {"cpython_sqlite_full_sync": cpython, "posix_fsync": native}


def plans_for(descriptor, scenario, seed):
    """Fix all windows and offsets before the first request, independent of results."""
    def plan(seconds, sub_seed):
        fixture = dict(descriptor, window_s=seconds)
        return {"seed": sub_seed, "seconds": seconds,
                "arrivals": list(schedule(fixture, sub_seed)) if fixture["mode"] == "open_loop" else None}

    # At seed 17, B needs 13 windows for 106 PUTs. A and its variants need two.
    # The single warmup is never pooled into a measured percentile.
    return [plan(WARMUP_S, seed if scenario == "W" else seed + 101)] + [
        plan(WINDOW_S, seed if scenario == "W" else seed + i) for i in range(WINDOWS[scenario])]


def workload_digest(scenario, descriptor, plans):
    # Only relative offsets are hashed. W has a fixed generator, not a fixed
    # completion count. No namespace, run clock or observed value is an input.
    workload = {"scenario": scenario, "fixture": descriptor, "windows": plans,
                "target": "leader" if scenario == "B" else "router",
                "value_generator": "tagged-overwrites-v1"}
    if scenario == "W":
        workload["key_sequence"] = "continuous-client-zipf-v1"
    if scenario == "idle":
        workload.update(idle_connections=24, partial_greetings=2)
    if scenario in ("snapshot", "disk_bound"):
        workload.update(snapshot_interval_ms=1000)
    return hashlib.sha256(json.dumps(workload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def value_for(suffix, window, identity, size):
    # Tag each overwrite identically in both deployments, excluding the
    # runtime namespace. Keep the specified length and record only hashes.
    tag = hashlib.sha256(suffix + f"/{window}/{identity}".encode()).digest()
    return tag[:size].ljust(size, b"c")


def check_arrivals(rows, plan, start_ns):
    require(rows, "empty workload window")
    require(all(row["scheduled_ns"] <= row["start_ns"] <= row["end_ns"] for row in rows),
            "invalid workload clock order")
    if plan["arrivals"] is not None:
        observed = [dict(id=row["id"], op=row["op"], key=row["key"], value_bytes=row["value_bytes"],
                         scheduled_ns=row["scheduled_ns"] - start_ns) for row in rows]
        require(observed == plan["arrivals"], "dropped, duplicated or changed scheduled arrival")
    else:
        # Every connection must participate, independently of its completion rate.
        indices = [0] * CLIENTS
        for row in rows:
            client = row["client"]
            index = indices[client]
            require(row["id"] == f"{client}-{index}" and row["op"] == "PUT" and
                    start_ns <= row["scheduled_ns"] < start_ns + plan["seconds"] * 1_000_000_000,
                    "invalid closed-loop request")
            indices[client] += 1
        require(all(indices), "closed-loop client sent no requests")


def perform(connection, item, descriptor, prefix, window):
    operation = item["op"]
    suffix = dec(item["key"])
    key = prefix + suffix
    fields = {"Key": key}
    row = dict(item)
    if operation == "PUT":
        value = value_for(suffix, window, item["id"], item["value_bytes"])
        fields["Value"] = value
        row["value_sha256"] = hashlib.sha256(value).hexdigest()
    if operation == "SCAN":
        fields = {"Start": key, "End": prefix + b"\xff", "Limit": descriptor["scan_limit"], "Cursor": b""}
    row["start_ns"] = time.monotonic_ns()
    try:
        response = connection.call(operation, fields)
    except (OSError, ValueError) as error:
        row.update(end_ns=time.monotonic_ns(), status="transport_error", exception=repr(error))
    else:
        row.update(end_ns=time.monotonic_ns(), status=response.status)
        require(response.message == operation, "workload response has the wrong opcode")
        if response.ok and operation in ("GET", "PUT"):
            row["version"] = response["Version"]
            if operation == "GET":
                row["value_sha256"] = hashlib.sha256(response["Value"]).hexdigest()
    return row


def closed_keys(descriptor, seed, client):
    """A continuous, independent Zipf stream per connection, including warm-up."""
    rng = random.Random(f"{seed}/{client}")
    keys = [enc(b"kvload00" + rank.to_bytes(8, "big")) for rank in range(descriptor["key_count"])]
    weights = [(rank + 1) ** -descriptor["zipf_theta"] for rank in range(len(keys))]
    while True:
        yield from rng.choices(keys, weights=weights, k=256)


def run_closed_windows(probe, descriptor, plans, prefix, endpoint, timing):
    """Classify by dispatch time. A late reply never delays the next window boundary."""
    runs = [[] for plan in plans]

    def begin():
        start = time.monotonic_ns()
        for plan in plans:
            end = start + plan["seconds"] * 1_000_000_000
            timing.append({"seed": plan["seed"], "start_ns": start, "end_ns": end})
            start = end

    ready = threading.Barrier(CLIENTS, action=begin, timeout=10)

    def serve(client):
        keys = closed_keys(descriptor, plans[0]["seed"], client)
        with probe.conn(endpoint) as conn:
            ready.wait()
            for window, bounds in enumerate(timing):
                index = 0
                while (now := time.monotonic_ns()) < bounds["end_ns"]:
                    item = {"id": f"{client}-{index}", "client": client, "key": next(keys),
                            "op": "PUT", "scheduled_ns": now, "value_bytes": descriptor["value_bytes"]}
                    runs[window].append(perform(conn, item, descriptor, prefix, window))
                    index += 1

    with ThreadPoolExecutor(max_workers=CLIENTS) as pool:
        list(pool.map(serve, range(CLIENTS)))
    for rows, plan, bounds in zip(runs, plans, timing, strict=True):
        rows.sort(key=lambda row: (row["scheduled_ns"], row["id"]))
        check_arrivals(rows, plan, bounds["start_ns"])
    return runs


def run_window(probe, descriptor, plan, prefix, endpoint, window, timing):
    start = time.monotonic_ns() + 200_000_000
    rows = []
    end = start + plan["seconds"] * 1_000_000_000
    timing.append({"seed": plan["seed"], "start_ns": start, "end_ns": end})

    def open_loop(items):
        with probe.conn(endpoint) as conn:
            for item in items:
                scheduled = start + item["scheduled_ns"]
                delay = (scheduled - time.monotonic_ns()) / 1e9
                if delay > 0:
                    time.sleep(delay)
                rows.append(perform(conn, dict(item, scheduled_ns=scheduled), descriptor, prefix, window))

    with ThreadPoolExecutor(max_workers=CLIENTS) as pool:
        requests = plan["arrivals"]
        list(pool.map(open_loop, [requests[index::CLIENTS] for index in range(CLIENTS)]))
    rows.sort(key=lambda row: (row["scheduled_ns"], row["id"]))
    check_arrivals(rows, plan, start)
    return rows


def verify_values(preloaded, runs, final):
    """Check all acknowledged versions and read bytes, including final independent GETs."""
    by_key = {key: [] for key in preloaded}
    for run in runs:
        for row in run:
            by_key[row["key"]].append(row)
    require(final.keys() == preloaded.keys(), "missing final workload reads")
    for key, rows in by_key.items():
        writes = {1: preloaded[key]}
        # A timeout may or may not have committed a write in W's one bad window.
        # A definite rejection cannot account for a missing version.
        uncertain = set()
        successful = []
        for row in rows:
            if row["status"] != "OK":
                if row["op"] == "PUT" and row["status"] in ("TIMEOUT", "UNAVAILABLE", "INTERNAL", "transport_error"):
                    uncertain.add(row["value_sha256"])
                continue
            version = row["version"]
            require(type(version) is int and version > 0, "invalid workload version")
            if row["op"] == "PUT":
                require(version not in writes, "duplicate acknowledged write version")
                writes[version] = row["value_sha256"]
            successful.append(row)

        # Versions order writes, followed by all reads of that version. Respect
        # real-time order even when different connections complete out of order.
        last_start = 0
        for row in sorted(successful, key=lambda r: (r["version"], r["op"] == "GET", r["start_ns"])):
            require(last_start <= row["end_ns"], "workload served a stale version")
            last_start = max(last_start, row["start_ns"])
        last = final[key]
        require(max(writes) <= last["version"] <= len(writes) + len(uncertain),
                "acknowledged writes do not match the final version")
        for row in [r for r in successful if r["op"] == "GET"] + [last]:
            version, value = row["version"], row["value_sha256"]
            require(1 <= version <= last["version"], "impossible read version")
            if version not in writes:
                require(value in uncertain, "read a value never sent by the grader")
                uncertain.remove(value)
                writes[version] = value
            require(value == writes[version], "GET value disagrees with acknowledged version")


def snapshot_sync(events, path, start_ns, rename_ns):
    """Find a completed sync still valid when this temporary file reaches rename."""
    for event in reversed(events):
        if event["errno"] or not start_ns <= event["t_ns"] < rename_ns:
            continue
        op = event["op"]
        if op in ("rename", "link") and event.get("to") == path:
            return None
        if event["path"] != path:
            continue
        if op == "fsync":
            return event
        if op in ("write", "truncate", "create", "unlink", "rename") or (
                op == "open" and event.get("flags", 0) & os.O_TRUNC):
            return None
    return None


def snapshot_witness(snapshots, windows, events, shard_id):
    """A successful admin reply must cover a synced publication on the measured shard."""
    for snap in snapshots:
        require_snapshot_deadline(snap)
    for snap in snapshots:
        if snap["status"] != 200:
            continue
        for event in events:
            if event["op"] != "rename" or event["errno"] or shard_id not in event["path"]:
                continue
            if not snap["start_ns"] <= event["t_ns"] <= snap["end_ns"]:
                continue
            synced = snapshot_sync(events, event["path"], snap["start_ns"], event["t_ns"])
            # The log timestamps successful rename completion. Its preceding
            # sync must already have completed before the 6 s invocation limit.
            if synced is None or synced["t_ns"] > snap["start_ns"] + 6_000_000_000:
                continue
            if any(synced["t_ns"] < w["end_ns"] and event["t_ns"] >= w["start_ns"] for w in windows):
                return {"fsync": synced, "rename": event}
    raise AssertionError("no successful snapshot with a synced rename in the observation window")


def summarize(scenario, runs):
    """Record the per-window absolute speed predicates as diagnostics."""
    minimum = 40 if scenario == "W" else 0
    limit = LATENCY.get(scenario)
    classes = ("SCAN",) if scenario == "E" else ("PUT",) if scenario in ("W", "snapshot") else ("GET", "PUT")
    summaries = []
    pooled = {op: [] for op in classes}
    require(len(runs) == WINDOWS[scenario] and all(runs), "missing required workload window")
    for run in runs:
        latencies = {}
        for row in run:
            latency = row["end_ns"] - row["scheduled_ns"]
            latencies.setdefault(row["op"], []).append(latency)
        p99 = {op: quantile(values) / 1e6 for op, values in latencies.items()}
        for op in classes:
            pooled[op].extend(latencies.get(op, ()))
        errors = sum(row["status"] != "OK" for row in run)
        rate = (len(run) - errors) / WINDOW_S
        passed = errors == 0 and rate >= minimum and (
            limit is None or all(p99.get(op, float("inf")) <= limit for op in classes)
        )
        summaries.append({"p99_ms": p99, "errors": errors, "ops_per_second": rate, "pass": passed,
                          "counts": {op: len(values) for op, values in latencies.items()}})
    if scenario == "W":
        require(sum(s["errors"] == 0 for s in summaries) >= 2, "W needs two error-free windows")
        legacy = sum(s["pass"] for s in summaries) >= 2
    else:
        require(not any(s["errors"] for s in summaries), "non-OK workload response")
        # The single-window diagnostic uses the first 4 s window.
        legacy = summaries[0]["pass"]
    report = {"windows": summaries, "legacy_pass": legacy, "legacy_min_ops_s": minimum,
              "legacy_limit_ms": limit}
    if scenario == "E":
        require(legacy, "diagnostic SCAN latency exceeded 25 ms")
    elif scenario not in ("W", "disk_bound"):
        require(all(len(values) >= 100 for values in pooled.values()), "insufficient planned p99 samples")
        report["pooled_p99_ms"] = {op: quantile(values) / 1e6 for op, values in pooled.items()}
    return report


def performance(probe, storage, scenario, trial):
    from external import data_endpoint

    descriptor_name = scenario if scenario in {"A", "B", "W", "A5", "E"} else "A"
    original = FIXTURES / f"WL-F1-{descriptor_name}.json"
    descriptor = json.loads(original.read_text())
    descriptor.update(clients=CLIENTS, key_count=KEY_COUNT, window_s=WINDOW_S, warmup_s=WARMUP_S,
                      rate_ops_s=RATE.get(scenario))
    prefix = probe.prefix + f"load-{scenario}-{trial}-".encode()
    plans = plans_for(descriptor, scenario, probe.seed)
    require(probe.inv["config"]["sync"] == descriptor["sync"] == "always", "unexpected workload sync mode")
    preloaded = {}
    for rank in range(KEY_COUNT):
        suffix = b"kvload00" + rank.to_bytes(8, "big")
        key = prefix + suffix
        value = value_for(suffix, -1, rank, descriptor["value_bytes"])
        response = probe.put(key, value)
        require(response.ok and response.message == "PUT" and response["Version"] == 1,
                "measurements require fresh preloaded keys")
        preloaded[enc(suffix)] = hashlib.sha256(value).hexdigest()
    endpoint = None
    if scenario in ("B", "A5", "snapshot", "disk_bound"):
        table = probe.table()
        if scenario == "A5":
            require(sum(n["state"] == "active" for n in table["nodes"]) == 4, "A5 requires four active nodes")
        else:
            shard = shard_of(table, prefix + b"kvload00" + bytes(8))
            require(len(shard["replicas"]) == len(set(shard["replicas"])) == 3 and
                    shard["leader"] in shard["replicas"], "expected a three-voter workload shard")
            require(all(shard_of(table, prefix + dec(k))["id"] == shard["id"] for k in preloaded),
                    "workload keys not covered by the target shard")
            if scenario == "B":
                endpoint = data_endpoint(probe, shard["leader"])
    before = []
    background = None
    snapshots = []
    held = []
    partial = []
    stop = threading.Event()

    def snapshot_loop(shard, address):
        while not stop.is_set():
            start = time.monotonic_ns()
            code, result = http(address, "/admin/v1/snapshot?shard_id=" + shard, "POST", {}, timeout=8)
            snapshots.append({"start_ns": start, "end_ns": time.monotonic_ns(), "status": code, "result": result})
            stop.wait(1)

    conditions = {}
    try:
        if scenario == "idle":
            from probes import SCHEMA
            held = [probe.conn() for _ in range(24)]
            host, _, port = probe.e["kv"][0].rpartition(":")
            hello = SCHEMA.request("HELLO", 1, {
                "MinVersion": 1, "MaxVersion": 1, "Capabilities": 31, "ClientName": b"partial-regression",
            })
            for _ in range(2):
                pending = socket.create_connection((host, int(port)), timeout=2)
                partial.append(pending)
                pending.sendall(hello[:8])
            conditions.update(idle_connections=len(held), partial_greetings=len(partial))
        if scenario in ("snapshot", "disk_bound"):
            admin = data_endpoint(probe, shard["leader"], "admin")
            background = ThreadPoolExecutor(max_workers=1)
            task = background.submit(snapshot_loop, shard["id"], admin)
            before = {role: storage.disk(role, "stats") for role in shard["replicas"]}
        timing = []
        if scenario == "W":
            warmup, *runs = run_closed_windows(probe, descriptor, plans, prefix, endpoint, timing)
        else:
            warmup = run_window(probe, descriptor, plans[0], prefix, endpoint, 0, timing)
            runs = [run_window(probe, descriptor, plan, prefix, endpoint, i, timing)
                    for i, plan in enumerate(plans[1:], 1)]
    finally:
        stop.set()
        if background is not None:
            background.shutdown()
            task.result()
        if scenario == "idle":
            def live(conn):
                try:
                    return conn.ping().ok
                except OSError:
                    return False

            def partial_open(conn):
                conn.setblocking(False)
                try:
                    return bool(conn.recv(1, socket.MSG_PEEK))
                except BlockingIOError:
                    return True
                except OSError:
                    return False

            conditions.update(idle_connected_after_load=sum(live(conn) for conn in held),
                              partial_connected_after_load=sum(partial_open(conn) for conn in partial))
        for conn in held + partial:
            conn.close()
    final = {}
    record = {"fixture": descriptor, "upstream_sha256": hashlib.sha256(original.read_bytes()).hexdigest(),
              "warmup": warmup, "runs": runs, "timing": timing, "snapshots": snapshots,
              "prefix_b64": enc(prefix), "preloaded": preloaded, "final": final,
              "disk_before": before, "conditions": conditions,
              "workload_sha256": workload_digest(scenario, descriptor, plans)}
    storage.events.append(record)
    report = summarize(scenario, runs)
    if scenario == "idle":
        require(conditions == {"idle_connections": 24, "partial_greetings": 2,
                               "idle_connected_after_load": 24, "partial_connected_after_load": 2},
                f"idle workload socket condition was not maintained: {conditions!r}")
    if scenario == "disk_bound":
        after = {}
        for role in before:
            code, logical = http(data_endpoint(probe, role, "admin"), "/admin/v1/stats")
            require(code == 200 and logical is not None, "could not measure live bytes against allocation")
            after[role] = {"allocated": storage.disk(role, "stats")["allocated_bytes"],
                           "logical": int(logical["used_bytes"])}
        storage.events.append({"disk_after": after})
        require(all(0 <= row["logical"] <= probe.inv["config"]["capacity_bytes"] and
                    row["allocated"] <= 3 * row["logical"] + (512 << 20) for row in after.values()),
                "physical allocation exceeds the contract disk bound")
    if scenario in ("snapshot", "disk_bound"):
        events = storage.syscalls(shard["leader"], timing[0]["start_ns"] - 200_000_000)
        record["snapshot_witness"] = snapshot_witness(snapshots, timing[1:], events, shard["id"])

    if scenario != "E":
        for key in preloaded:
            response = probe.get(prefix + dec(key))
            require(response.ok and response.message == "GET", "final workload read did not succeed")
            final[key] = {"version": response["Version"],
                          "value_sha256": hashlib.sha256(response["Value"]).hexdigest()}
        verify_values(preloaded, [warmup, *runs], final)

    # Environmental calibrations can explain noise, but are never a reference or a gate.
    report.update(scenario=scenario, workload_sha256=record["workload_sha256"])
    try:
        with tempfile.TemporaryDirectory(dir="/observations") as directory:
            baseline_data = [(row["op"], dec(row["key"]), row["value_bytes"]) for row in runs[0][:64]]
            calibrations = calibration(Path(directory), baseline_data)
    except (OSError, sqlite3.Error) as error:
        report["calibration_error"] = record["calibration_error"] = repr(error)
        return report
    record["independent_same_host_calibration"] = calibrations
    baseline = calibrations["cpython_sqlite_full_sync"]
    same_host = {operation: quantile([row["ns"] / 1e6 for row in baseline if row["op"] == operation])
                 for operation in {row["op"] for row in baseline}}
    report.update(calibration_operations=len(baseline), independent_same_host_p99_ms=same_host)
    return report
