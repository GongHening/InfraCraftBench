"""Schedule real requests and retain independent observations for one trial."""
from concurrent.futures import ThreadPoolExecutor
import base64
import hashlib
from http import client as http_client
import json
import random
import os
import threading
import time

import generate
from history import uncertain
from preload import placement
from runtime import CONTROLS, DATA, WATCHDOG, NotReady, address, http, write
from traffic import binary, canonical, sha256

RATE = 200
SWEEP = 12
WARM = SWEEP + 6
BASE = 55
ONSET = WARM + BASE
FAULT_LENGTH = {"sustained":75, "jitter":144, "restart":75}
POST = 26
WINDOW = 1
EXPECTED_MINOR_ERRORS = {"UNAVAILABLE", "TIMEOUT", "CONNECTION"}
thread_connections = threading.local()


def wait_until(target):
    while (delay := target-time.monotonic()) > 0:
        time.sleep(delay)


def workload(seed, origin, end):
    rng = random.Random(seed)
    for index in range(SWEEP*RATE):
        yield (index, origin+index/RATE, index % 2048, "get")
    for index in range(SWEEP*RATE, end*RATE):
        limit = 409 if rng.random() < .8 else 2048
        k = rng.randrange(limit)
        op = "put" if index % 20 == 19 else "get"
        if op == "put" and (index < ONSET*RATE or (index // 20) % 128 != 0):
            k = 10_000+index
        yield index, origin+index/RATE, k, op


def invoke(url, plan, index, request, scheduled=None, *, abandon=False, timeout=None):
    """Send one request and describe the call for the history.

    A call with a timeout of its own also has a connection of its own, so that it
    meets no leftover of a gateway that was restarted in between.
    """
    if timeout is not None:
        conn = http_client.HTTPConnection(*address(url), timeout=timeout)
    else:
        conn = getattr(thread_connections, "conn", None)
        if conn is None:
            conn = thread_connections.conn = http_client.HTTPConnection(*address(url), timeout=1.5)
    params = canonical(request)
    start = time.monotonic_ns()
    body = None
    status = 0
    try:
        conn.request("POST", "/v1/op", body=params,
                     headers={"Content-Type":"application/json","X-Request-ID":f"{plan}-{index}"})
        if abandon:
            time.sleep(.025)
            conn.close()
            body = {"status":"info", "definite":False, "code":"CONNECTION"}
        else:
            response = conn.getresponse()
            status = response.status
            body = json.loads(response.read())
            if status!=200 or not isinstance(body,dict) or body.get("status") not in {"ok","error"}:
                body = {"status":"error","code":"PROTOCOL","definite":False}
            elif body["status"]=="ok" and (body.get("definite") is not True or body.get("retryable") is not False):
                body = {"status":"error","code":"PROTOCOL","definite":False}
    except (OSError, ValueError, http_client.HTTPException) as exc:
        conn.close()
        body = {"status":"info", "definite":False,
                "code":"TIMEOUT" if isinstance(exc, TimeoutError) else
                "PROTOCOL" if isinstance(exc, ValueError) else "CONNECTION"}
    stop = time.monotonic_ns()
    if timeout is not None:
        conn.close()
    event = history_event(index, request, start, stop, status, body)
    if scheduled is not None:
        event["scheduled"] = int(scheduled * 1e9)
    return event


def history_event(index, request, start, stop, status, body):
    """A call and its answer in the form that check_history reads."""
    value_hash = None
    if "value" in body:
        try:
            value_hash = sha256(base64.b64decode(body["value"], validate=True))
        except (TypeError, ValueError):
            body = {"status":"error","code":"PROTOCOL","definite":False}
    op = request["op"]
    event = {"id":index, "invoke":start, "return":stop, "op":op,
             "key":("obj/" if op.startswith("object_") else "kv/")+base64.b64decode(request["key"]).hex(),
             "status":body.get("status"), "code":body.get("code"), "http":status,
             "definite":body.get("definite"), "retryable":body.get("retryable"),
             "version":body.get("version"), "args_hash":sha256(canonical(request))}
    if value_hash is not None:
        event["value_hash"] = value_hash
    for arg in ("session","sequence","expected_version"):
        if arg in request:
            event[arg] = request[arg]
    if "value" in request:
        event["write_hash"] = sha256(base64.b64decode(request["value"]))
    return event


def prepare_load(cluster, seed, end, initial, *, reserved):
    for key_index in range(2048):
        storage_key = f"kv/{generate.key(key_index).hex()}"
        initial[storage_key] = dict(version="1", deleted=False,
                                    value_hash=sha256(generate.value(seed, key_index, 1)))
    schedule = cluster.root/"scheduled-input.jsonl"
    with schedule.open("wb") as stream:
        for index, _, k, op in workload(seed,0,end):
            key = generate.key(k)
            storage_key = f"kv/{key.hex()}"
            request = {"op":op,"key":binary(key)}
            item = dict(id=index,offset_ns=index*(1_000_000_000//RATE),op=op,key=storage_key,body=request)
            if op == "put":
                data = generate.value(seed,k,index+2)
                request.update(value=binary(data),session=f"load-{seed}-{index}",sequence="1")
                item.update(session=request["session"],sequence=request["sequence"],write_hash=sha256(data))
                if k >= 10000:
                    initial[storage_key] = {}
            stream.write(canonical(item)+b"\n")
    return cluster.load_process(schedule, reserved)


def load(process, origin, events):
    process.stdin.write(str(int(origin*1e9)).encode()+b"\n")
    process.stdin.close()
    for line in process.stdout:
        row = json.loads(line)
        if row.get("status")=="info":
            row["definite"] = False
        events.append(row)
    if process.wait():
        raise RuntimeError("native scheduled client failed; see load-client.stderr")


def observe(cluster, role, path):
    """One observation. A request without an answer is repeated once in the same second."""
    for _ in range(2):
        try:
            status, payload = http(cluster.url(role), path, timeout=.35, raw=path=="/metrics")
            return dict(status=status, payload=payload)
        except (OSError, ValueError, http_client.HTTPException) as exc:
            problem = repr(exc)
    return dict(error=problem)


def collect_health(cluster, origin, end, samples, canary_cpus):
    os.sched_setaffinity(0, canary_cpus)
    paths = {**dict.fromkeys(DATA, ("/metrics", "/healthz")),
             **dict.fromkeys(CONTROLS, ("/admin/v1/nodes", "/admin/v1/routes"))}
    with ThreadPoolExecutor(max_workers=16) as pool:
        def collect(roles):
            now = time.monotonic_ns()
            jobs = {role:{path:pool.submit(observe, cluster, role, path) for path in paths[role]} for role in roles}
            return {role:dict(ns=now, observations={path:job.result() for path,job in rows.items()})
                    for role,rows in jobs.items()}
        for t in range(end+1):
            wait_until(origin+t+.4)
            roles = collect(paths)
            views = [roles[role]["observations"] for role in CONTROLS]
            # The controllers are read one after the other. Ask again before a view
            # that was changing between two reads counts as a disagreement.
            if any(view != views[0] for view in views) and time.monotonic() < origin+t+.75:
                wait_until(origin+t+.75)
                roles.update(collect(CONTROLS))
            before = time.thread_time_ns()
            hashlib.pbkdf2_hmac("sha256", b"s1-host-meter", b"metric-sample", 50000)
            samples.append(dict(second=t, roles=roles, canary_ns=time.thread_time_ns()-before))


def fault(cluster, plan, target, restarted, origin, deadline, first_fault):
    if plan == "jitter":
        for step in range(24):
            wait_until(origin+ONSET+step*6)
            cluster.record_fault(target, not step%2)
            if step == 0:
                first_fault.set()
        wait_until(origin+deadline)
        cluster.record_fault(target, False)
        return
    wait_until(origin+ONSET)
    cluster.record_fault(target, True)
    first_fault.set()
    late = False
    try:
        if plan == "restart":
            wait_until(origin+ONSET+16)
            cluster.kill(restarted)
            time.sleep(3)
            try:
                cluster.restart(restarted, timeout=origin+deadline-time.monotonic())
            except NotReady:
                late = True
    finally:
        # A node that is slow to come back must not prolong the disk fault.
        wait_until(origin+deadline)
        cluster.record_fault(target, False)
    if late:
        cluster.ready(restarted, time.monotonic()+WATCHDOG)


def room_for_repair(cluster, source, destination, origin, first_fault):
    if not first_fault.wait(WARM+BASE+5):
        raise TimeoutError("fault did not begin")
    wait_until(origin+ONSET+8)
    before = time.monotonic_ns()
    status, detail = http(cluster.url(destination), "/admin/v1/repair",
                          {"source":source, "prefix":"obj/"}, timeout=WATCHDOG)
    write(cluster.raw/"repair.json", dict(start=before, end=time.monotonic_ns(), status=status, result=detail))


def session_races(cluster, plan, seed, origin, events, initial):
    # Overlapping conditional writers, with a session replay after a transport loss.
    gateway = cluster.url("g1")
    for group, delay in enumerate((WARM+5, ONSET+9, ONSET+17, ONSET+32)):
        wait_until(origin+delay)
        key = hashlib.sha256(f"history-race:{seed}:{group}".encode()).digest()
        initial[f"kv/{key.hex()}"] = {}
        base = dict(op="put", key=binary(key), sequence="1", expected_version="0")
        first = dict(base, session=f"first-{seed}-{group}", value=binary(b"first"))
        other = dict(base, session=f"second-{seed}-{group}", value=binary(b"second"))
        index = 1_000_000 + 10*group
        with ThreadPoolExecutor(max_workers=2) as pool:
            race = pool.submit(invoke, gateway, plan, index, first, abandon=True)
            competitor = pool.submit(invoke, gateway, plan, index+1, other)
            events.extend((race.result(), competitor.result()))
        events.append(invoke(gateway, plan, index+2, first))
        events.append(invoke(gateway, plan, index+3, dict(op="get", key=base["key"])))


def verify_ledger(disk_audit, acknowledged, pending, initial):
    """Count co-located records and receipts on the three v0 replicas of each key."""
    def success(row, version):
        reply = row["response"]
        return (isinstance(row["digest"], str) and row["digest"] and reply["status"] == "ok"
                and reply["definite"] is True and reply["retryable"] is False and reply["version"] == version)

    records = {node:{row["key"]:row for row in rows} for node, rows in disk_audit.items()}
    for key, writes in acknowledged.items():
        copies = dict.fromkeys(writes, 0)
        digests = {}
        owners = {ack["version"]:token for token, ack in writes.items()}
        for node in placement(key.encode()):
            row = records[node][key]
            if row["status"] != "ok":
                continue
            version, current = row["version"], row["session_key"]
            if version == initial[key].get("version"):
                continue  # this replica still holds the preloaded record
            if version in owners:
                assert current == owners[version], (node, key, "wrong version owner", version)
                request = writes[current]
            else:
                # An unacknowledged overwrite may have taken effect before the crash.
                assert current in pending.get(key, {}) and current not in writes, (node, key, "unknown write", version)
                request = pending[key][current]
                start = int(initial[key].get("version", "0"))
                assert start < int(version) <= start + len(writes.keys() | pending[key].keys()), (node, key, version)
                if "expected_version" in request:
                    assert int(version) == int(request["expected_version"])+1, (node, key, "failed condition", version)
            assert row["value_hash"] == request["write_hash"] and success(row, version), (node, key, version)
            for token, ack in writes.items():
                receipt = row["receipts"][token]
                if receipt is None:
                    continue
                assert success(receipt, ack["version"]), (node, key, "wrong receipt", token)
                # Load-plan digests have no prescribed encoding. They must agree
                # across replicas and with the record when it is still current.
                digest = digests.setdefault(token, receipt["digest"])
                assert receipt["digest"] == digest, (node, key, "conflicting receipts", token)
                if token == current:
                    assert digest == row["digest"], (node, key, "record and receipt disagree", token)
                if int(version) >= int(ack["version"]):
                    copies[token] += 1
        assert min(copies.values()) >= 2, (key, "too few durable record and receipt pairs", copies)


def durability(cluster, plan, seed, events, initial):
    roles = (*DATA, *CONTROLS, "g1")
    with ThreadPoolExecutor(max_workers=9) as pool:
        list(pool.map(cluster.kill, roles))
    for role in roles:
        item = cluster.info[role]
        assert item["pid"] == 0 and item["exit"] == 137, item
    cluster.events.append(dict(action="all-participants-stopped", ns=time.monotonic_ns(), roles=list(roles)))
    cluster.discard_unsynced_wal()
    keys = sorted({event["key"] for event in events if event["op"] != "get"})
    ledger, acknowledged, pending = {}, {}, {}
    for event in events:
        if event["op"] != "put":
            continue
        key = event["key"]
        token = f"session/{event['session']}/{event['sequence']}"
        if event["status"] == "ok":
            acknowledged.setdefault(key, {})[token] = event
            if "scheduled" in event and initial[key].get("version") is None:
                ledger[key] = event
        elif uncertain(event):
            pending.setdefault(key, {})[token] = event
    healthy = sum(event["scheduled"] < cluster.onset_ns for event in ledger.values())
    assert healthy >= 512, f"only {healthy} independent successful ledger writes"
    input_file = cluster.root/"ledger-keys.json"
    write(input_file, {key:sorted(writes) for key, writes in acknowledged.items()})
    def replica(role):
        output = cluster.utility("python3","/grader/fixture.py","ledger","/states",str(seed),role,role,
                                 mounts=("-v",f"{cluster.path / role}:/states/{role}:ro",
                                         "-v",f"{input_file}:/ledger-keys.json:ro"))
        return role, json.loads(output.stdout)
    with ThreadPoolExecutor(max_workers=5) as pool:
        disk_audit = dict(pool.map(replica,DATA))
    write(cluster.raw/"ledger-replicas.json",disk_audit)
    verify_ledger(disk_audit, acknowledged, pending, initial)
    with ThreadPoolExecutor(max_workers=9) as pool:
        list(pool.map(cluster.restart,roles))
    cluster.endpoints["gateway"] = cluster.url("g1")
    gateway = cluster.url("g1")
    def read(item):
        index, key = item
        return invoke(gateway, plan, 2_000_000+index, dict(op="get", key=binary(bytes.fromhex(key[3:]))))
    with ThreadPoolExecutor(max_workers=32) as pool:
        observed = list(pool.map(read, enumerate(keys)))
        # The client's 1.5 s limit is the evaluator's own. Repeat such a read once.
        late = [(index, keys[index]) for index,row in enumerate(observed) if row["code"] == "TIMEOUT"
                and row["status"] == "info"]
        for (index, _), row in zip(late, pool.map(read, late)):
            observed[index] = row
    for row in observed:
        assert row["status"] == "ok" or row["code"] == "NOT_FOUND", row
        if row["key"] in ledger:
            ack = ledger[row["key"]]
            assert row["status"] == "ok" and row["version"] == ack["version"] and row["value_hash"] == ack["write_hash"], (ack,row)
    events.extend(observed)
    write(cluster.raw/"durability.json", {"acks":[ack for writes in acknowledged.values() for ack in writes.values()],
                                         "after":observed})
    return healthy
