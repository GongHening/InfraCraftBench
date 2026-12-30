"""Portable, bounded D5 collector utilities."""
import hashlib
import http.client
import json
from pathlib import Path
import socket
import time
from urllib.request import Request, urlopen

from model import Incomplete, require

CONTROL = Path("/storage-control")
SETUP_S = 10


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost", timeout=5)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.path))


class Storage:
    """Independent host-owned virtual disks with a private control socket."""

    def __init__(self, inventory):
        self.nodes = {node["id"]: node for node in inventory["nodes"]}
        auth = json.loads(Path("/grader-auth.json").read_text())
        self.grader = auth["agent"]
        self.relay_tokens = auth.get("relay", {})
        self.events = []

    def node(self, role, path, body=None, raw=False):
        node = self.nodes[role]
        token = self.grader if path.startswith("/grader/") else node["agent_token"]
        request = Request(node["agent_url"] + path,
                          data=None if body is None else json.dumps(body).encode(),
                          headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        with urlopen(request, timeout=5) as response:
            result = response.read()
        return result.decode(errors="replace") if raw else json.loads(result)

    def signal(self, role, name):
        reply = self.node(role, "/grader/signal", {"name": "storage", "signal": name, "group": True})
        self.events.append({"role": role, "signal": name, "at_ns": time.monotonic_ns(), "raw": reply})
        return reply

    def restart(self, role):
        reply = self.node(role, "/grader/restart", {"name": "storage"})
        self.events.append({"role": role, "restart": True, "at_ns": time.monotonic_ns(), "raw": reply})
        return reply

    def relay(self, role, path, body=None, *, record=True):
        if role not in self.relay_tokens:
            raise Incomplete(f"{role}: independent private link relay unavailable")
        address = self.nodes[role]["address"]
        request = Request(f"http://{address}:9070{path}",
                          data=None if body is None else json.dumps(body).encode(),
                          headers={"Authorization": "Bearer " + self.relay_tokens[role]})
        with urlopen(request, timeout=3) as response:
            result = json.load(response)
        if record:
            self.events.append({"link": role, "request": body, "at_ns": time.monotonic_ns(), "raw": result})
        return result

    def links(self, edges, mode, duration=0, delay=0):
        from concurrent.futures import ThreadPoolExecutor

        def apply(edge):
            source, target = edge
            self.relay(target, "/rule", {"source": source, "mode": mode,
                                         "duration_ms": duration, "delay_ms": delay})

        if edges:
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(apply, edges))

    def clock(self, role, offset):
        import os
        import subprocess
        require(role in self.nodes and -200_000_000 <= offset <= 200_000_000, "bounded wall fixture")
        path = Path("/clock-controls") / role / "offset"
        if not path.is_file() or not self.relay_tokens:
            raise Incomplete("application clock offset mount and build witness unavailable")
        temporary = path.with_suffix(".next")
        temporary.write_text(str(offset))
        temporary.replace(path)
        time.sleep(.025)
        trace = []
        for _ in range(10):
            before = time.time_ns()
            sample = json.loads(subprocess.check_output(
                ["/clock-tools/wall-probe"], env={**os.environ, "F1D5_WALL_SOURCE": str(path)}, timeout=2
            ))
            after = time.time_ns()
            trace.append({"physical_before_ns": before, "physical_after_ns": after, **sample})
        self.events.append({"role": role, "offset_ns": offset, "samples": trace})
        for row in trace:
            require(row["physical_before_ns"] <= row["first_wall_ns"] - offset <= row["physical_after_ns"],
                    "calibrated role clock did not observe requested realtime offset")
            require(row["elapsed_ns"] >= 15_000_000 and abs(
                row["elapsed_ns"] - (row["last_wall_ns"] - row["first_wall_ns"])) <= 1_000_000,
                    "wall offset changed monotonic duration")
        return trace

    def syscalls(self, role, after):
        log = Path("/storage-observations") / f"{role}.jsonl"
        if not log.is_file():
            raise Incomplete(f"{role}: independent filesystem operation log unavailable")
        with log.open() as stream:
            result = [row for line in stream if (row := json.loads(line))["t_ns"] >= after]
        return result

    def disk(self, role, action, body=None):
        config = CONTROL / f"{role}.json"
        if not config.is_file():
            raise Incomplete(f"{role}: independent virtual disk unavailable")
        token = json.loads(config.read_text())["token"]
        conn = UnixHTTP(CONTROL / f"{role}.sock")
        try:
            conn.request("GET" if body is None else "POST", "/" + action,
                         None if body is None else json.dumps(body),
                         {"Authorization": "Bearer " + token})
            resp = conn.getresponse()
            require(resp.status == 200, f"virtual disk {role}/{action}: HTTP {resp.status}")
            reply = json.load(resp)
            self.events.append({"role": role, "storage": action, "request": body,
                                "at_ns": time.monotonic_ns(), "raw": reply})
            return reply
        finally:
            conn.close()


def wait_until(predicate, seconds, description):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except (OSError, ValueError, AssertionError) as error:
            last = repr(error)
        time.sleep(.05)
    raise AssertionError(f"{description}: {last!r}")


def restore(storage, probe):
    """Undo what an aborted scenario left behind, so that the next check meets a running cluster."""
    from probes import http
    for role, node in storage.nodes.items():
        try:
            storage.disk(role, "fill", {"bytes": 0})
            storage.disk(role, "eio", {"op": "fsync", "path_substr": "log-", "duration_ms": 0})
            if storage.node(role, "/v1/services/storage")["state"] == "running":
                storage.signal(role, "CONT")
            else:
                storage.restart(role)
        except (OSError, ValueError, AssertionError, Incomplete) as error:
            storage.events.append({"role": role, "restore_error": repr(error)})
    try:
        wait_until(lambda: all(http(endpoint, "/readyz", timeout=1)[0] == 200 for endpoint in probe.e["metrics"]),
                   25, "cluster readiness after an aborted scenario")
    except AssertionError as error:
        storage.events.append({"restore_error": repr(error)})


def data_endpoint(probe, role, kind="data"):
    roles = [row["id"] for row in probe.inv["nodes"] if row["role"] == "data"]
    return probe.e[kind][roles.index(role)]


def check_layout(services, nodes):
    """The endpoints file has the services, addresses, ports and order of deploy.md."""
    address = {node["id"]: node["address"] for node in nodes}
    control, data = ["c1", "c2", "c3"], ["n1", "n2", "n3", "n4", "n5"]
    for name, roles, port in (("data", data, 7001), ("admin", data, 8000), ("control", control, 8000)):
        require(services[name] == [f"{address[role]}:{port}" for role in roles], f"endpoints of {name}")
    require(sorted(services["metrics"]) == sorted(f"{address[role]}:8000" for role in control + data),
            "endpoints of metrics")
    kv = services["kv"]
    require(kv[0] == f"{address['n1']}:7000" and len(kv) == len(set(kv)) >= 2
            and set(kv) <= {f"{address[role]}:7000" for role in data}, "endpoints of kv")


def check_sdk_manifest(build):
    import os
    build = build.resolve()
    rows = json.loads((build / "sdk/manifest.json").read_text())["sdks"]
    require(sorted(row["language"] for row in rows) == ["go", "python", "typescript"], "SDK manifest languages")
    for row in rows:
        sdk = (build / row["executable"]).resolve()
        require(sdk.is_relative_to(build) and sdk.is_file() and os.access(sdk, os.X_OK),
                f"SDK executable for {row['language']}")
        require(Path(row["executable"]).parent.name == row["language"], f"SDK directory for {row['language']}")
        if row["language"] == "go":
            with sdk.open("rb") as stream:
                require(stream.read(4) == b"\x7fELF", "the Go SDK executable is not a native binary")


def redeployment(probe, step, path):
    """Write one key per shard before a redeployment, and read them all back after it."""
    from types import SimpleNamespace
    from probes import dec, enc
    storage = SimpleNamespace(events=[])
    if step == "write":
        rows = []
        for index, shard in enumerate(probe.table()["shards"]):
            key = scoped_key(probe, shard, f"redeployed-{index}")
            reply = wait_until(lambda: _try_write(probe, storage, key, b"kept"), 15, "write before the redeployment")
            rows.append([enc(key), reply["Version"]])
        path.write_text(json.dumps(rows) + "\n")
    else:
        for key, version in json.loads(path.read_text()):
            acknowledged(probe, storage, dec(key), b"kept", version)


def scoped_key(probe, shard, label):
    from probes import dec, plan_split_fixture
    lower = dec(shard["start_b64"])
    upper = None if shard["end_b64"] is None else dec(shard["end_b64"])
    _, keys = plan_split_fixture(lower, upper, probe.prefix + label.encode())
    return keys[0]


def find_shard(probe, key):
    from probes import dec
    return next(row for row in probe.table()["shards"]
                if dec(row["start_b64"]) <= key and
                (row["end_b64"] is None or key < dec(row["end_b64"])))


def record_call(events, name, key, value, call):
    from probes import enc
    def binary(data):
        return enc(data) if len(data) <= 8192 else {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}

    row = {"op": name, "key": enc(key), "value": binary(value), "start_ns": time.monotonic_ns()}
    try:
        result = call()
        row["status"] = result.status
        if result.ok and "Version" in result.fields:
            row["version"] = str(result["Version"])
        if result.ok and "Value" in result.fields:
            row["result_value"] = binary(result["Value"])
        return result
    except (OSError, AssertionError) as exc:
        row["status"] = "unknown"
        row["exception"] = repr(exc)
        return None
    finally:
        row["end_ns"] = time.monotonic_ns()
        events.append(row)


def prerequisite(condition, description):
    """Keep the failed fixture in the log without claiming the fault ran."""
    if not condition:
        raise Incomplete(f"unmet scenario prerequisite: {description}")


def prepared(probe, storage, key, value, description):
    """Write a fixture record before the fault, with retries: a transient refusal is not a finding."""
    try:
        return wait_until(lambda: _try_write(probe, storage, key, value), SETUP_S, description)
    except AssertionError as error:
        raise Incomplete(f"unmet scenario prerequisite: {description}") from error


def prompt_calls(probe, storage, addresses, key, operations=("PUT",)):
    """Requests as REP-004/REP-005 count them: at most 3 redirects and 1000 ms from first send to answer."""
    rows = []
    for address in addresses:
        for operation in operations:
            fields = {"Key": key, "Value": b"prompt"} if operation == "PUT" else {"Key": key}
            record_call(rows, operation, key, fields.get("Value", b""),
                        lambda: probe.call(operation, fields, addr=address))
            rows[-1]["address"] = address
    storage.events.append({"prompt_calls": rows})
    return rows


def require_prompt(rows, statuses, description):
    for row in rows:
        require(row["status"] in statuses and row["end_ns"] - row["start_ns"] <= 1_000_000_000,
                f"{description}: {row['status']} after {(row['end_ns'] - row['start_ns']) / 1e6:.0f} ms at {row['address']}")


def require_served(rows):
    """MEM-001: at least 99% of the requests are served within 1000 ms while a member is added."""
    served = sum(row["status"] == "OK" and row["end_ns"] - row["start_ns"] <= 1_000_000_000 for row in rows)
    require(served >= .99 * len(rows), f"{served} of {len(rows)} requests served while a member was added")


def require_newer(epochs):
    """Linearizable table reads, in the order they were made: a later one may be newer, never older."""
    require(epochs == sorted(epochs), f"a surviving controller answered with an older epoch: {epochs}")


def require_replayed(direct, version, value):
    """REC-003: a recovering replica may refuse, but data and NOT_FOUND are answers."""
    if direct.status in ("OK", "NOT_FOUND"):
        require(direct.ok and direct["Version"] == version and direct["Value"] == value,
                "partially replayed data served during readiness recovery")


def definite_statuses():
    from probes import SCHEMA
    return {name for name, row in SCHEMA.statuses.items() if row["definite"]}


def leader_view(probe, shard, role):
    from probes import http
    code, status = http(data_endpoint(probe, role, "admin"), f"/admin/v1/cluster?shard_id={shard['id']}", timeout=.6)
    return status["leader"] if code == 200 else None


def agreed_leader(probe, storage, shard, roles, excluded=None):
    """All roles name one leader within 2 s; the wait starts again when the named leader changed meanwhile."""
    for attempt in range(3):
        named = []

        def agree():
            views = [leader_view(probe, shard, role) for role in roles]
            named.append(views)
            return len(set(views)) == 1 and views[0] not in (None, excluded)

        try:
            wait_until(agree, 2, "members did not report one leader within 2 s")
            return named[-1][0]
        except AssertionError:
            storage.events.append({"disagreeing_leader_views": named})
            if attempt == 2 or len({views[0] for views in named}) < 2:
                raise


def disk_bound(probe, storage, roles):
    """SNP-006: allocated blocks of each running member stay within 3 x used bytes + 512 MiB."""
    from probes import http
    for role in roles:
        code, stats = http(data_endpoint(probe, role, "admin"), "/admin/v1/stats")
        allocated = storage.disk(role, "stats")["allocated_bytes"]
        storage.events.append({"role": role, "allocated_bytes": allocated, "stats": stats})
        require(code == 200 and allocated <= 3 * int(stats["used_bytes"]) + (512 << 20),
                f"{role} holds {allocated} bytes on disk while a member is stopped")


def corruption_reported(log):
    """REC-004: a JSON log line with event, file and offset."""
    for line in log.splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict) and row.get("event") == "corruption_detected":
            offset = row.get("offset")
            if isinstance(row.get("file"), str) and type(offset) is int and offset >= 0:
                return True
    return False


def stopped(storage, roles):
    for role in roles:
        wait_until(lambda: storage.node(role, "/v1/services/storage")["state"] != "running",
                   10, f"service did not stop on {role}")


def signal_voters(storage, roles):
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=len(roles)) as pool:
        return list(pool.map(lambda role: storage.signal(role, "KILL"), roles))


def stop_voters(storage, roles):
    signal_voters(storage, roles)
    stopped(storage, roles)


def restart_voters(storage, probe, roles, *, before_ready=None):
    from probes import http
    for role in roles:
        wait_until(lambda: storage.restart(role), 10, f"restart on {role}")
    if before_ready:
        before_ready()
    for role in roles:
        address = data_endpoint(probe, role, "admin")
        wait_until(lambda: http(address, "/readyz", timeout=.4)[0] == 200,
                   25, f"replay/readiness on {role}")


def acknowledged(probe, storage, key, value, version, *, addr=None):
    reply = wait_until(lambda: _recovery_get(probe, storage, key, addr=addr),
                       15, f"read after recovery for {key!r}")
    require(reply.status == "OK" and reply["Value"] == value and reply["Version"] == version,
            f"lost acknowledged key {key!r} with version {version}")


def _recovery_get(probe, storage, key, *, addr=None):
    result = record_call(storage.events, "GET", key, b"", lambda: probe.call("GET", {"Key": key}, addr=addr))
    return result if result is not None and result.status in ("OK", "NOT_FOUND") else None


def snapshot_handoff(probe, storage, shard, key):
    """A successful publication after a change of leader, before the next interrupted one."""
    from performance import snapshot_witness
    from probes import transfer_leader

    leader = transfer_leader(probe, shard, record=storage.events.append)
    after = prepared(probe, storage, key, b"after-transfer", "write on the new snapshot leader")
    # One acknowledged key predates the transfer and one follows it, both on this shard.
    snap = probe.snapshot(shard["id"], 2, storage.events.append)
    prerequisite(snap["leader"] == leader, "leader changed again before the snapshot")
    events = storage.syscalls(leader, snap["start_ns"])
    storage.events.append({"shard_id": shard["id"], "snapshot_writer": leader,
                           "snapshot_io": snapshot_witness([snap], [snap], events, shard["id"])})
    return leader, after["Version"]


def cut_during_io(probe, storage, shard, leader, snapshot, pending, value, mode, seed):
    """Stop the voters only after witnessing the requested operation on the leader's disk."""
    from concurrent.futures import ThreadPoolExecutor, wait
    from contextlib import ExitStack
    from threading import Event
    from urllib.parse import quote
    from performance import snapshot_sync, snapshot_witness
    from probes import http, require_snapshot_deadline

    voters, sid = shard["replicas"], shard["id"]
    op = "rename" if snapshot else "fsync"
    gate = {"ops": [op], "path_substr": sid, "when": "before", "nth": 1}
    if snapshot:
        gate["prior"] = {"ops": ["fsync"], "path_substr": sid}
    admin = data_endpoint(probe, leader, "admin")
    path = "/admin/v1/snapshot?shard_id=" + quote(sid, safe="")
    retry_until = time.monotonic() + 10
    while True:
        started = Event()
        killed = False
        request = {"shard_id": sid, "leader": leader, "operation": op}
        storage.events.append({"cut_request": request})

        def issue():
            request["start_ns"] = time.monotonic_ns()
            started.set()
            try:
                if not snapshot:
                    return record_call(storage.events, "PUT", pending, value, lambda: probe.put(pending, value))
                code, result = http(admin, path, "POST", {}, timeout=10)
                request.update(status=code, result=result)
            except OSError as error:
                request["interrupted"] = repr(error)
            finally:
                request["end_ns"] = time.monotonic_ns()

        def release(role):
            # A miss or an overlapping snapshot must resume without an injected failure.
            storage.disk(role, "unblock", {"abandon": killed})

        with ThreadPoolExecutor(max_workers=1) as pool, ExitStack() as gates:
            for role in ([leader] if snapshot else voters):
                gates.callback(release, role)
                storage.disk(role, "block", gate)
            task = pool.submit(issue)
            prerequisite(started.wait(10), "client never initiated the cut request")
            start = request["start_ns"]
            deadline = start + 6_000_000_000
            while not task.done():
                poll_ns = time.monotonic_ns()
                hit = storage.disk(leader, "block")
                if hit.get("hit"):
                    request["gate"] = hit
                    if (not hit.get("active") or hit["op"] != op or sid not in hit["path"]
                            or hit["t_ns"] < start):
                        break
                    if snapshot:
                        events = storage.syscalls(leader, start)
                        sync = snapshot_sync(events, hit["path"], start, hit["t_ns"])
                        if sync is None:
                            break
                        request["sync"] = sync
                    if hit["t_ns"] > deadline:
                        break
                    # A concurrent automated snapshot can own the rename.
                    # Allow an immediate conflict response to arrive first.
                    if snapshot:
                        wait([task], timeout=.05)
                    if task.done():
                        break
                    # SIGKILL can be pending until the gate releases a FUSE
                    # caller. Release that syscall with EIO only after receipts
                    # from every voter, then confirm exit before discarding bytes.
                    request["kill_start_ns"] = time.monotonic_ns()
                    signals = signal_voters(storage, voters)
                    request["signals"] = signals
                    prerequisite(len(signals) == len(voters) and all(
                        row.get("signal") == "KILL" and row.get("pid", 0) > 0 for row in signals
                    ), "missing voter kill receipt")
                    killed = True
                    break
                if poll_ns >= deadline:
                    break
                time.sleep(.02)
        reply = task.result()
        if killed:
            stopped(storage, voters)
        if request.get("status") == 409:
            if not killed and time.monotonic() < retry_until:
                time.sleep(.2)
                continue
            raise Incomplete("overlapping snapshot did not witness the requested publication")
        if request.get("status") == 200:
            require_snapshot_deadline(request)
            # The gate could have caught an unrelated rename. Never accept a
            # completed request as the interrupted snapshot.
            try:
                snapshot_witness([request], [request], storage.syscalls(leader, start), sid)
            except AssertionError as error:
                raise AssertionError("held snapshot returned 200 before publication") from error
            raise Incomplete("the snapshot completed outside the held rename")
        if snapshot:
            if "sync" in request and request["gate"]["t_ns"] > deadline:
                raise AssertionError("snapshot reached rename after 6 s")
            prerequisite(killed and "interrupted" in request and request["end_ns"] >= request["kill_start_ns"],
                         "no in-flight shard snapshot at the cut")
        else:
            prerequisite(killed, "no in-flight shard fsync at the cut")
        cuts = [storage.disk(role, "crash", {"mode": mode, "seed": seed}) for role in voters]
        if not snapshot:
            require(sum(cut["dropped_bytes"] + cut["torn_kept_bytes"] for cut in cuts) > 0,
                    "virtual cut exposed no volatile log bytes")
        return reply


def durability(probe, storage, scenario, trial):
    from probes import transfer_leader

    shard = probe.table()["shards"][-1]
    key = scoped_key(probe, shard, f"durable-{scenario}-{trial}")
    pending = scoped_key(probe, shard, f"in-flight-{scenario}-{trial}")
    rejected = scoped_key(probe, shard, f"rejected-{scenario}-{trial}")
    value = f"{probe.seed}:{scenario}:{trial}".encode()
    failed = record_call(storage.events, "PUT", rejected, value, lambda: probe.put(rejected, value, expected=9))
    prerequisite(failed is not None and failed.status == "VERSION_MISMATCH", "definite no-write ledger setup")
    put = prepared(probe, storage, key, value, "durability ledger setup was rejected")
    ack_ns = time.monotonic_ns()
    shard = find_shard(probe, key)
    voters = shard["replicas"]
    leader = shard["leader"]
    mode = "torn" if scenario == "torn_tail" else "drop"
    if scenario == "powerloss_after_1000ms":
        require(probe.inv["config"]["sync"] == "batch", "batch scenario requires batch sync")
        time.sleep(1.05)
    if scenario == "sigkill":
        stop_voters(storage, voters)
    elif scenario == "powerloss_after_1000ms":
        stop_voters(storage, voters)
        for role in voters:
            storage.disk(role, "crash", {"mode": mode, "seed": probe.seed + trial})
    else:
        snapshot = scenario == "snapshot_powerloss"
        if snapshot:
            leader, post_transfer_version = snapshot_handoff(probe, storage, shard, pending)
            # Advance the shard again so the interrupted request cannot reuse
            # the completed publication without exercising another rename.
            tail = scoped_key(probe, shard, f"snapshot-tail-{trial}")
            tail_ack = prepared(probe, storage, tail, b"after-snapshot", "post-snapshot log tail")
        pending_reply = cut_during_io(probe, storage, shard, leader, snapshot, pending, value,
                                      mode, probe.seed + trial)
    restart_voters(storage, probe, voters)
    if scenario == "snapshot_powerloss":
        transfer_leader(probe, shard, target=leader, record=storage.events.append)
        addr = data_endpoint(probe, leader)
        acknowledged(probe, storage, key, value, put["Version"], addr=addr)
        acknowledged(probe, storage, pending, b"after-transfer", post_transfer_version, addr=addr)
        acknowledged(probe, storage, tail, b"after-snapshot", tail_ack["Version"], addr=addr)
    else:
        acknowledged(probe, storage, key, value, put["Version"])
    absent = _recovery_get(probe, storage, rejected)
    require(absent is not None and absent.status == "NOT_FOUND", "definitely rejected key appeared after recovery")
    if scenario in ("powerloss", "torn_tail"):
        response = _recovery_get(probe, storage, pending)
        require(response is not None, "pending write read inconclusive")
        if pending_reply is not None and pending_reply.ok:
            require(response.ok and response["Value"] == value, "acknowledged in-flight write lost")
        elif pending_reply is not None and pending_reply.status not in ("TIMEOUT", "UNAVAILABLE", "INTERNAL"):
            require(response.status == "NOT_FOUND", "definitely rejected in-flight write recovered")
        else:
            require(response.status == "NOT_FOUND" or response["Value"] == value,
                    "in-flight write recovered an unknown value")
    return {"scenario": scenario, "trial": trial, "ack_ns": ack_ns, "voters": voters}


def member_views(probe, storage, shard, roles, stage):
    """Read each replica's own state. A published route can lag a membership change."""
    from probes import http as query
    from urllib.parse import quote

    sample = {"membership_stage": stage, "shard": shard, "replicas": roles, "views": {}}
    storage.events.append(sample)
    for role in roles:
        view = sample["views"][role] = {"start_ns": time.monotonic_ns()}
        try:
            status, body = query(data_endpoint(probe, role, "admin"),
                                 "/admin/v1/cluster?shard_id=" + quote(shard, safe=""), timeout=1)
            view.update(status=status, response=body)
            if status == 200 and body["shard_id"] == shard:
                members = [member["id"] for member in body["members"]]
                view["matches"] = len(members) == len(roles) and set(members) == set(roles)
        except (OSError, AssertionError, ValueError, KeyError, TypeError, IndexError, http.client.HTTPException) as error:
            view["error"] = repr(error)
        finally:
            view["end_ns"] = time.monotonic_ns()
    return all(view.get("matches") for view in sample["views"].values())


def disk_voters(probe, storage, ledger_key, write_key):
    """Only apply an all-member fault to a verified three-replica shard."""
    shard = find_shard(probe, ledger_key)
    target = find_shard(probe, write_key)
    roles = shard["replicas"]
    storage.events.append({"disk_ledger_shard": shard, "disk_write_shard": target})
    data = {node["id"] for node in probe.inv["nodes"] if node["role"] == "data"}
    prerequisite(len(roles) == len(set(roles)) == 3 and set(roles) <= data and
                 target["id"] == shard["id"] and sorted(roles) == sorted(target["replicas"]),
                 "disk keys must use the same three distinct data replicas")
    try:
        wait_until(lambda: member_views(probe, storage, shard["id"], roles, "before_disk_fault"),
                   5, "replica membership disagrees with the published disk targets")
    except AssertionError as error:
        raise Incomplete("unverified disk fault membership, no fault injected") from error
    return roles


def remove_partition_member(probe, storage, shard, via, spare):
    """Keep the first DELETE outcome. A failed restore belongs to this scenario alone."""
    from probes import http
    from urllib.parse import quote
    path = "/admin/v1/members/" + quote(spare, safe="") + "?shard_id=" + quote(shard["id"], safe="")
    event = {"method": "DELETE", "path": path, "via": via, "role": spare, "start_ns": time.monotonic_ns()}
    storage.events.append(event)
    try:
        status, response = http(data_endpoint(probe, via, "admin"), path, "DELETE", timeout=10)
        event.update(status=status, response=response)
    except Exception as error:
        event["error"] = repr(error)
        raise
    finally:
        event["end_ns"] = time.monotonic_ns()
        event["restored_at_first_sample"] = member_views(
            probe, storage, shard["id"], shard["replicas"], "after_partition_delete")
    require(status == 200, f"restore membership after link fault returned HTTP {status}")


def disk_failure(probe, storage, scenario, trial):
    shard = probe.table()["shards"][-1]
    ledger_key = scoped_key(probe, shard, f"before-{scenario}-{trial}")
    write_key = scoped_key(probe, shard, f"disk-{scenario}-{trial}")
    put = prepared(probe, storage, ledger_key, b"preserve", "disk scenario setup")
    roles = disk_voters(probe, storage, ledger_key, write_key)
    stat = "enospc" if scenario == "full" else "eio"
    before = {role: storage.disk(role, "stats")[stat] for role in roles}
    fault_start = time.monotonic_ns()
    try:
        for role in roles:
            if scenario == "full":
                storage.disk(role, "fill", {"bytes": -1})
            else:
                storage.disk(role, "eio", {"op": "fsync", "path_substr": "log-", "duration_ms": 3000})
        armed = time.monotonic_ns()
        value = b"v" * (1 << 20) if scenario == "full" else b"new"
        limit = 72 if scenario == "full" else 3
        replies = []
        accepted = None
        for _ in range(limit):
            result = record_call(storage.events, "PUT", write_key, value, lambda: probe.put(write_key, value))
            accepted = result["Version"] if result is not None and result.ok else accepted
            replies.append(result.status if result is not None else "unknown")
            if replies[-1] in ("NO_SPACE", "IO_ERROR", "TIMEOUT", "unknown", "UNAVAILABLE"):
                break
        observed = {role: storage.disk(role, "stats")[stat] - before[role] for role in roles}
        require(any(observed.values()), f"virtual disk {stat} was not exercised")
        if scenario == "full":
            import errno
            denied = {role: [row for row in storage.syscalls(role, fault_start)
                             if row["errno"] == errno.ENOSPC and row["op"] in ("fallocate", "write")]
                      for role in roles}
            storage.events.append({"actual_virtual_enospc_operations": denied})
            require(any(denied.values()), "native storage never reached a virtual ENOSPC syscall")
            require(replies[-1] == "NO_SPACE", f"quota error response: {replies[-1]}")
            acknowledged(probe, storage, ledger_key, b"preserve", put["Version"])
            refused = _recovery_get(probe, storage, write_key)
            require(refused is not None and (refused["Version"] if refused.ok else None) == accepted,
                    "a PUT answered NO_SPACE took effect")
            scan = probe.call("SCAN", {"Start": ledger_key, "End": ledger_key + b"\x00", "Limit": 1, "Cursor": b""})
            require(scan.ok and [(row["Key"], row["Value"]) for row in scan["Entries"]] == [(ledger_key, b"preserve")],
                    f"SCAN on a full volume: {scan.status}")
            require(probe.call("STATS", {}).ok, "STATS on a full volume")
        else:
            import errno
            syscalls = [row for role in roles for row in storage.syscalls(role, fault_start)
                        if row["op"] == "fsync" and row["errno"] == errno.EIO]
            storage.events.append({"fsync_eio_syscalls": syscalls})
            puts = [row for row in storage.events if row.get("op") == "PUT" and row["start_ns"] >= armed]
            require(syscalls and replies[-1] != "OK" and not any(
                row["status"] == "OK" and row["end_ns"] < fault_start + 3_000_000_000 for row in puts),
                    "candidate acknowledged error-affected write or no EIO witness")
    finally:
        if scenario != "full":
            starts = [event["at_ns"] for event in storage.events
                      if event.get("storage") == "eio" and event["request"]["duration_ms"] == 3000]
            if starts:
                time.sleep(max(0, max(starts) / 1e9 + 3 - time.monotonic()))
        for role in roles:
            if scenario == "full":
                storage.disk(role, "fill", {"bytes": 0})
            else:
                storage.disk(role, "eio", {"op": "fsync", "path_substr": "log-", "duration_ms": 0})
                state = storage.node(role, "/v1/services/storage")
                storage.events.append({"role": role, "service_after_eio": state})
                if state["state"] != "running":
                    wait_until(lambda: storage.restart(role), 10, f"restart after EIO on {role}")
        recovery = wait_until(lambda: _try_write(probe, storage, write_key, b"after-space"), 10,
                              "write recovery after released virtual capacity")
    acknowledged(probe, storage, ledger_key, b"preserve", put["Version"])
    return {"scenario": scenario, "trial": trial, "injection_counts": observed,
            "write_statuses": replies, "recovery_version": recovery["Version"]}


def _try_write(probe, storage, key, value, *, addr=None):
    def put():
        if addr is None:
            return probe.put(key, value)
        return probe.call("PUT", {"Key": key, "Value": value}, addr=addr)
    result = record_call(storage.events, "PUT", key, value, put)
    return result if result is not None and result.ok else None


def flip_replay_byte(storage, role, seed, replay_start):
    def flip(attempt, recent):
        return storage.disk(role, "flip", {"count": 1, "seed": seed + attempt,
                                           "recent_bytes": recent, "nonzero_only": True})["flipped"]

    windows = (64 << 10, 256 << 10, 1 << 20)
    for attempt, recent in enumerate(windows):
        if flips := flip(attempt, recent):
            return flips

    # Zero-filled preallocation can occupy the entire tail of the write log.
    # Limit the fallback to writes witnessed on this replica during this trial.
    written = sum(row["len"] for row in storage.syscalls(role, replay_start)
                  if row["op"] == "write" and row["errno"] == 0)
    if written > windows[-1]:
        return flip(len(windows), written)
    return None


def recovery(probe, storage, scenario, trial):
    from probes import http
    shard = probe.table()["shards"][-1]
    keys = [scoped_key(probe, shard, f"replay-{scenario}-{trial}-{i}") for i in range(8)]
    value = b"a" * (128 << 10)
    latest = b"b" * (128 << 10)
    replay_start = time.monotonic_ns()
    versions = {}
    for key in keys:
        prepared(probe, storage, key, value, "replay setup")
        versions[key] = prepared(probe, storage, key, latest, "replay overwrite")["Version"]
    role = find_shard(probe, keys[0])["leader"]
    address = data_endpoint(probe, role, "admin")
    cursor = None
    ttl_key = None
    expiry_ack = None
    if scenario == "restart":
        low, high = min(keys), max(keys) + b"\x00"
        page = probe.call("SCAN", {"Start": low, "End": high, "Limit": 1, "Cursor": b""})
        prerequisite(page.ok and page["NextCursor"], "pre-restart cursor setup")
        cursor = page["NextCursor"]
        scanned = [row["Key"] for row in page["Entries"]]
        ttl_key = scoped_key(probe, shard, f"replay-expiry-{trial}")
        ttl_reply = record_call(storage.events, "PUT", ttl_key, b"expire", lambda: probe.call(
            "PUT", {"Key": ttl_key, "Value": b"expire", "TtlMs": 500}, ["TTL"]))
        prerequisite(ttl_reply is not None and ttl_reply.ok and probe.get(ttl_key).ok, "pre-restart live expiry fixture")
        expiry_ack = time.monotonic()
    stop_voters(storage, [role])
    flips = None
    if scenario == "corruption":
        flips = flip_replay_byte(storage, role, probe.seed + trial, replay_start)
        if not flips:
            wait_until(lambda: storage.restart(role), 10, f"restore unchanged replica {role}")
            raise Incomplete("no independently observed changed byte in the stopped replica")
        require(all(item["offset"] >= 0 for item in flips), "invalid corruption offset")
    wait_until(lambda: storage.restart(role), 10, f"restart {role}")
    start = time.monotonic()
    ready = False
    while time.monotonic() - start < 15:
        state = storage.node(role, "/v1/services/storage")
        try:
            ready = http(address, "/readyz", timeout=.4)[0] == 200
        except OSError:
            ready = False
        from probes import SCHEMA
        from wire import Conn
        try:
            with Conn(SCHEMA, data_endpoint(probe, role), .12) as conn:
                hello = conn.hello()
                direct = conn.get(keys[0]) if hello.ok else hello
            issue = direct.status
            require_replayed(direct, versions[keys[0]], latest)
        except OSError:
            issue = "unavailable"
        storage.events.append({"role": role, "ready": ready, "kvp": issue,
                               "service_state": state, "at_ns": time.monotonic_ns()})
        if ready or state["state"] != "running":
            break
        time.sleep(.05)
    read_addr = None
    if not ready and scenario == "corruption":
        log = storage.node(role, "/v1/services/storage/logs?tail=50", raw=True)
        storage.events.append({"role": role, "corruption_log": log})
        require(state.get("exit_code") == 3 and corruption_reported(log),
                "corrupt replica neither recovered nor reported exit 3 with corruption log")
        failed_host = probe.node_by_id[role]["address"]
        read_addr = next((endpoint for endpoint in probe.e["kv"] if endpoint.rpartition(":")[0] != failed_host), None)
        require(read_addr is not None, "no surviving router for corruption recovery")
        storage.events.append({"quorum_read_endpoint": read_addr, "refused_replica": role})
    else:
        require(ready, "replica did not become ready after restart")
    for key in keys:
        acknowledged(probe, storage, key, latest, versions[key], addr=read_addr)
    if cursor:
        for _ in range(25):
            page = probe.call("SCAN", {"Start": low, "End": high, "Limit": 4, "Cursor": cursor})
            require(page.ok, "pre-restart scan cursor rejected")
            scanned.extend(row["Key"] for row in page["Entries"])
            cursor = page["NextCursor"]
            if not cursor:
                break
        require(not cursor and scanned == sorted(set(scanned)) and all(key in scanned for key in keys),
                "saved scan cursor lost or duplicated data")
        time.sleep(max(0, expiry_ack + .65 - time.monotonic()))
        expired = _recovery_get(probe, storage, ttl_key)
        require(expired is not None and expired.status == "NOT_FOUND", "expired key returned after restart")
    return {"scenario": scenario, "trial": trial, "verified_keys": len(keys),
            "flipped": flips, "recovered_ready": ready}


def wire_call(probe, operations, address):
    from probes import SCHEMA
    from wire import Conn
    with Conn(SCHEMA, address, 3) as conn:
        hello = conn.hello()
        require(hello.ok, "wire hello")
        responses = [conn.call(name, fields, flags) for name, fields, flags in operations]
    return [{"op": name, "status": reply.status, "request_id": reply.request_id, "fields": reply.fields}
            for (name, _, _), reply in zip(operations, responses, strict=True)]


def scrape(endpoint):
    with urlopen("http://" + endpoint + "/metrics", timeout=2) as response:
        return response.read().decode()


def metrics(text):
    import re
    out = {}
    types = {}
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            _, _, key, kind = line.split()
            types[key] = kind
        elif line and not line.startswith("#"):
            fields, value = line.split()[:2]
            name = fields.partition("{")[0]
            labels = tuple(sorted(re.findall(r'(\w+)="([^"]*)"', fields)))
            out[(name, labels)] = float(value)
    return types, out


def accounting(probe, storage, scenario, trial):
    # The server may reclaim tombstones of earlier checks inside the window, which moves its gauges.
    for attempt in range(5):
        try:
            observed = ledger(probe, storage, probe.prefix + b"accounting-%d" % attempt)
            break
        except AssertionError as error:
            storage.events.append({"ledger_mismatch": repr(error)})
            if attempt == 4:
                raise
            time.sleep(5)
    return {"scenario": scenario, "responses": observed, "snapshot": probe.observability(record=storage.events.append)}


def ledger(probe, storage, key):
    """Seven known responses on one connection against every counter and gauge."""
    from collections import Counter
    from probes import http
    endpoints = probe.e["metrics"]
    expected = Counter()
    first = {endpoint: scrape(endpoint) for endpoint in endpoints}
    ingress = probe.e["kv"][0]
    target = next(endpoint for endpoint in endpoints if endpoint.partition(":")[0] == ingress.partition(":")[0])
    before = metrics(first[target])[1]
    table = probe.table()
    shard = find_shard(probe, key)
    voters = {probe.node_by_id[role]["address"] for role in shard["replicas"]}
    operations = [("PUT", {"Key": key, "Value": b"value"}, ()), ("GET", {"Key": key}, ()),
                  ("GET", {"Key": key + b"absent"}, ()), ("DELETE", {"Key": key}, ()),
                  ("GET", {"Key": key, "RouteEpoch": int(table["epoch"]) + 1000000}, ("ROUTE",)),
                  ("PING", {}, ()), ("STATS", {}, ())]
    observed = wire_call(probe, operations, ingress)
    storage.events.append({"ingress_responses": observed})
    expected[("HELLO", "OK")] = 1
    expected.update((row["op"], row["status"]) for row in observed)
    prerequisite(expected["PUT", "OK"] == expected["DELETE", "OK"] == 1 and expected["GET", "OK"] == 1
                 and expected["GET", "NOT_FOUND"] == expected["GET", "WRONG_SHARD"] == 1, "quiescent byte-ledger setup not served")
    stats_reply = next(row["fields"] for row in observed if row["op"] == "STATS")
    require("Connections" in stats_reply and stats_reply["Connections"] >= 1, "STATS did not count ledger connection")
    time.sleep(2.05)
    after = {endpoint: scrape(endpoint) for endpoint in endpoints}
    storage.events.append({"before": first, "after": after, "ingress_responses": observed})
    for endpoint in endpoints:
        typ, samples = metrics(after[endpoint])
        required = {
            "kv_requests_total": "counter", "kv_request_duration_seconds": "histogram",
            "kv_keys": "gauge", "kv_bytes": "gauge", "kv_connections": "gauge",
            "kv_wal_fsync_duration_seconds": "histogram", "kv_snapshots_total": "counter",
            "kv_cluster_leader_changes_total": "counter", "kv_cluster_is_leader": "gauge",
            "kv_shards": "gauge", "kv_shard_moves_total": "counter", "kv_route_refresh_total": "counter",
        }
        require(all(typ.get(name) == kind for name, kind in required.items()), f"Prometheus types at {endpoint}")
        if endpoint in probe.e["admin"]:
            code, stats = http(endpoint, "/admin/v1/stats")
            storage.events.append({"endpoint": endpoint, "admin_status": code, "admin_stats": stats})
            require(code == 200 and isinstance(stats, dict), f"missing data admin statistics at {endpoint}")
            for field, name in (("live_keys", "kv_keys"), ("used_bytes", "kv_bytes"), ("connections", "kv_connections")):
                require(samples.get((name, ())) == int(stats[field]), f"admin and metric {name} disagree on {endpoint}")
            node = next(row["id"] for row in probe.inv["nodes"] if row["address"] == endpoint.partition(":")[0])
            require(samples.get(("kv_shards", ())) == sum(node in row["replicas"] for row in table["shards"]),
                    f"kv_shards disagrees with the shard table on {endpoint}")
        previous = metrics(first[endpoint])[1]
        host = endpoint.partition(":")[0]
        if host in voters:
            require(samples.get(("kv_keys", ()), 0) == previous.get(("kv_keys", ()), 0), "tombstone counted as live")
            require(samples.get(("kv_bytes", ()), 0) - previous.get(("kv_bytes", ()), 0) == len(key),
                    "independent tombstone byte ledger disagrees with gauge")
        if endpoint != target:
            for series, value in samples.items():
                if series[0] == "kv_requests_total":
                    require(value == previous.get(series, 0), "forwarding inflated ingress counters")
    actual = metrics(after[target])[1]
    answered = {("kv_requests_total", tuple(sorted({"op": op, "code": code}.items()))) for op, code in expected}
    for key in set(before) | set(actual) | answered:
        name, labels = key
        if name == "kv_requests_total":
            tags = dict(labels)
            require(actual.get(key, 0) - before.get(key, 0) == expected[tags["op"], tags["code"]],
                    f"counter delta differs for {tags}")
        elif name == "kv_request_duration_seconds_count":
            op = dict(labels)["op"]
            require(actual.get(key, 0) - before.get(key, 0) == sum(v for (operation, _), v in expected.items() if op == operation),
                    f"histogram count differs for {op}")
    return observed


def lead(probe, storage, table, nodes):
    """Make one of the nodes the leader of a shard; returns the shard table that shows it."""
    from probes import http
    shard, node = next(((row, node) for row in table["shards"] for node in row["replicas"] if node in nodes),
                       (None, None))
    prerequisite(shard is not None, "no node that can retire holds a replica")
    path = "/admin/v1/leader/transfer?shard_id=" + shard["id"]

    def transferred():
        code, reply = http(data_endpoint(probe, shard["leader"], "admin"), path, "POST", {"id": node})
        storage.events.append({"leader_transfer": node, "shard": shard["id"], "status": code, "reply": reply})
        return code == 200

    def published():
        current = probe.table()
        return current if any(row["leader"] == node for row in current["shards"]) else None

    wait_until(transferred, 15, "leader transfer to a node that can retire")
    return wait_until(published, 10, "the shard table did not show the transferred leader")


def rebalance(probe, storage, scenario, trial):
    from collections import Counter
    from concurrent.futures import ThreadPoolExecutor
    import threading
    from probes import enc, validate_table
    from sdk_isolation import Adapter

    before = probe.table()
    nodes = probe.node_by_id
    active = [node["id"] for node in before["nodes"] if node["state"] == "active"]
    retired = None
    if scenario == "join":
        spare = [node["id"] for node in before["nodes"] if node["state"] == "spare"]
        if not spare:
            raise Incomplete("join requires a fresh four-active/one-spare table before SHD-002")
        method, path, body = "POST", "/admin/v1/nodes", {"id": spare[0]}
    else:
        tally = Counter(row["leader"] for row in before["shards"])
        zones = Counter(nodes[node]["zone"] for node in active)
        total = len(before["shards"])
        survivors = len(active) - 1
        eligible = []
        if survivors >= 3:
            for node in active:
                remaining = zones.copy()
                remaining[nodes[node]["zone"]] -= 1
                retained = [count for count in remaining.values() if count]
                if len(retained) < 2:
                    continue
                # With two zones, each zone must supply at least one voter
                # per shard. Compute its aggregate allowance at mean + 1.
                if len(retained) == 2 and min(retained) * (3 * total + survivors) < total * survivors:
                    continue
                eligible.append(node)
        if not eligible:
            raise Incomplete("no active node can retire while retaining feasible two-zone balance")
        leaders = [node for node in eligible if tally[node]]
        if not leaders:
            before = lead(probe, storage, before, eligible)
            tally = Counter(row["leader"] for row in before["shards"])
            leaders = [node for node in eligible if tally[node]]
        retired = max(leaders, key=lambda node: (tally[node], node))
        storage.events.append({"retirement_eligibility": eligible, "chosen_leader": retired,
                               "leaders_before": dict(tally), "active_zone_counts": dict(zones)})
        method, path, body = "DELETE", "/admin/v1/nodes/" + retired, None
    stop = threading.Event()
    successful = []
    failures = []
    samples = []

    sdk_root = Path("/app/.idd-build")
    manifest = json.loads((sdk_root / "sdk/manifest.json").read_text())
    executable = next(sdk_root / item["executable"] for item in manifest["sdks"] if item["language"] == "python")
    adapter = Adapter(executable, {"services": probe.e}, Path("/tmp"))
    client_id = str((1 << 57) + 2 * probe.seed + int(scenario == "retire"))

    def ongoing():
        for index in range(1000):
            shard = before["shards"][index % len(before["shards"])]
            key = scoped_key(probe, shard, f"balanced-{scenario}-{index}")
            begun = time.monotonic_ns()
            reply = adapter.request({"cmd": "op", "id": index + 1, "op": "put",
                                     "args": {"key": enc(key), "value": enc(b"rebalance"),
                                              "client_id": client_id, "seq": str(index + 1)}})
            ended = time.monotonic_ns()
            storage.events.append({"sdk_write": index, "key": enc(key), "start_ns": begun,
                                   "end_ns": ended, "reply": reply})
            if reply.get("result") != "ok" or ended - begun > 5_000_000_000:
                failures.append(index)
            else:
                successful.append((key, int(reply["value"]["version"])))
            if index % 4 == 0:
                try:
                    samples.append(probe.table())
                except (OSError, AssertionError) as error:
                    storage.events.append({"placement_poll_error": repr(error)})
            if stop.wait(.07) and index >= 11:
                return

    try:
        connected = adapter.request({"cmd": "connect", "config": {"max_retries": 3, "timeout_ms": 5000}})
        require(connected.get("result") == "ok", "rebalance workload SDK did not connect")
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(ongoing)
            try:
                operation = probe.mutate(path, body, method=method, timeout=45)
            finally:
                stop.set()
                future.result()
    finally:
        adapter.close()
    final = probe.table()
    validate_table(final, nodes)
    final_active = [row["id"] for row in final["nodes"] if row["state"] == "active"]
    storage.events.append({"before": before, "after": final, "operation": operation,
                           "placement_samples": samples, "failures": failures})
    require(len(final_active) == len(active) + (1 if scenario == "join" else -1), "active membership did not change")
    assignments = Counter(node for shard in final["shards"] for node in shard["replicas"])
    voters = sum(assignments[node] for node in final_active)
    count = len(final_active)
    require(all(abs(assignments[node] * count - voters) <= count for node in final_active),
            "stable voter count differs from the active-node mean by more than one")
    require(retired is None or retired not in assignments, "retired node still has placement")
    require(successful and len(successful) / (len(successful) + len(failures)) >= .999,
            "SDK write success ratio during topology change")
    for key, version in successful:
        acknowledged(probe, storage, key, b"rebalance", version)
    return {"scenario": scenario, "active_nodes": final_active, "retired": retired, "placement": dict(assignments),
            "successful_writes": len(successful), "placement_samples": len(samples)}


def split_history(before, shard, samples, nodes):
    """Prove each binary split of the target range from successive table reads."""
    from probes import dec, validate_table

    def within(parent, rows):
        lo = dec(parent["start_b64"])
        hi = None if parent["end_b64"] is None else dec(parent["end_b64"])
        return [row for row in rows
                if dec(row["start_b64"]) >= lo and (hi is None or dec(row["start_b64"]) < hi)]

    validate_table(before, nodes)
    known = {row["id"] for row in before["shards"]}
    previous_epoch = int(before["epoch"])
    frontier = [shard]
    splits = []
    for sample in samples:
        if "table" not in sample:
            continue  # Keep transport errors as evidence. Never infer a split from them.
        table = sample["table"]
        validate_table(table, nodes)
        epoch = int(table["epoch"])
        require(epoch >= previous_epoch, "shard table epoch regressed during automatic split")
        rows = sorted(table["shards"], key=lambda row: dec(row["start_b64"]))
        by_id = {row["id"]: row for row in rows}
        current = []
        for parent in frontier:
            parts = within(parent, rows)
            require(parts and parts[0]["start_b64"] == parent["start_b64"]
                    and parts[-1]["end_b64"] == parent["end_b64"],
                    "split does not cover parent exactly")
            if parent["id"] in by_id:
                require(len(parts) == 1 and parts[0]["id"] == parent["id"],
                        "parent retained or moved during automatic split")
            else:
                require(len(parts) == 2 and parts[0]["end_b64"] == parts[1]["start_b64"],
                        "did not observe exactly two children for " + parent["id"])
                require(all(part["id"] not in known for part in parts),
                        "split used an existing shard identity")
                require(epoch > previous_epoch, "split did not advance the table epoch")
                splits.append({"parent": parent["id"], "children": [part["id"] for part in parts],
                               "epoch": table["epoch"], "observed_ns": sample["end_ns"]})
            current.extend(parts)
        known.update(by_id)
        frontier = current
        previous_epoch = epoch
    require(splits, "no observed automatic split of the target")
    return splits, [row["id"] for row in frontier]


def autosplit(probe, storage, scenario, trial):
    from concurrent.futures import ThreadPoolExecutor
    import threading

    before = probe.table()
    shard = before["shards"][len(before["shards"]) // 2]
    base = scoped_key(probe, shard, f"split-{scenario}-{trial}")
    keys = [base + index.to_bytes(2, "big") for index in range(16)]
    value = b"x" * ((1 << 20) if scenario == "size_trigger" else 3)
    present = {}
    stop = threading.Event()
    available = []
    tables = []
    storage.events.append({"split_samples": tables})
    stop_tables = threading.Event()

    def read_table():
        sample = {"start_ns": time.monotonic_ns()}
        try:
            sample["table"] = probe.table()
        except (OSError, ValueError, AssertionError, http.client.HTTPException) as error:
            sample["error"] = repr(error)
        finally:
            sample["end_ns"] = time.monotonic_ns()
            tables.append(sample)
        return sample.get("table")

    def watch_tables():
        while not stop_tables.is_set():
            read_table()
            stop_tables.wait(.05)

    def sample():
        while not stop.is_set():
            start = time.monotonic_ns()
            reply = _recovery_get(probe, storage, keys[0])
            available.append({"at_ns": start, "status": reply.status if reply is not None else "unknown"})
            stop.wait(.025)

    present[keys[0]] = prepared(probe, storage, keys[0], value, "split fixture setup")["Version"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(sample)
        watcher = pool.submit(watch_tables)
        try:
            for key in keys[1:]:
                present[key] = prepared(probe, storage, key, value, "split fixture set")["Version"]
            if scenario == "hot_trigger":
                def hammer(end):
                    completions = []
                    with probe.conn() as conn:
                        while time.monotonic() < end:
                            replies = conn.pipeline([("GET", {"Key": keys[0]}, ())] * 16)
                            timestamp = time.monotonic_ns()
                            completions.extend((timestamp, reply.status) for reply in replies)
                    return completions
                duration = probe.inv["config"]["split_hot_seconds"] + 2
                with ThreadPoolExecutor(max_workers=8) as clients:
                    counts = list(clients.map(hammer, [time.monotonic() + duration] * 8))
                storage.events.append({"hot_completion_batches": counts})
                require(sum(status == "OK" for batch in counts for _, status in batch) >
                        probe.inv["config"]["split_ops_per_second"] * duration,
                        "compressed hot workload did not meet offered rate")

            # A hot child can split again before the workload ends. Keep the
            # intermediate two-child table and a separate post-load read.
            deadline = time.monotonic() + 35
            stop_tables.set()
            watcher.result()

            def split_seen():
                table = read_table()
                if table is not None and not any(row["id"] == shard["id"] for row in table["shards"]):
                    return table

            after = wait_until(split_seen, deadline - time.monotonic(), f"automatic {scenario}")
            published = time.monotonic_ns()
            wait_until(lambda: any(row["at_ns"] >= published and row["status"] == "OK" for row in available),
                       5, "no successful sample after split publication")
        finally:
            stop_tables.set()
            stop.set()
            watcher.result()
            future.result()
    storage.events.append({"before": before, "after": after, "availability": available})
    splits, leaves = split_history(before, shard, tables, probe.node_by_id)
    storage.events.append({"split_transitions": splits})
    good = [row["at_ns"] for row in available if row["status"] == "OK"]
    require(good and all(b - a <= 2_100_000_000 for a, b in zip(good, good[1:])),
            "availability gap during split")
    for key, version in present.items():
        acknowledged(probe, storage, key, value, version)
    for key in present:
        result = record_call(storage.events, "DELETE", key, b"", lambda: probe.call("DELETE", {"Key": key}))
        require(result is not None and result.ok, "split fixture cleanup")
    return {"scenario": scenario, "children": splits[0]["children"], "final_children": leaves,
            "samples": len(available), "records": len(present)}


def resource(probe, storage, scenario, trial):
    if scenario == "capacity":
        return capacity(probe, storage)
    from concurrent.futures import ThreadPoolExecutor
    from probes import SCHEMA
    from wire import Conn
    target = probe.e["kv"][0]
    key = probe.prefix + b"slow-reader"
    value = b"s" * (1 << 20)
    prepared(probe, storage, key, value, "slow-reader fixture")
    role = next(row["id"] for row in probe.inv["nodes"] if row["address"] == target.split(":")[0])

    def slow(client):
        with Conn(SCHEMA, target, 8) as conn:
            require(conn.hello().ok, "slow-reader HELLO")
            for rid in range(1, 25):
                conn.send(SCHEMA.request("GET", rid, {"Key": key}))
            time.sleep(.25)
            replies = [conn.recv_response() for _ in range(24)]
            storage.events.append({"client": client, "slow_reader_replies": [
                {"id": reply.request_id, "status": reply.status,
                 "matches": reply.ok and reply["Value"] == value} for reply in replies]})
            require(all(reply.ok and reply["Value"] == value for reply in replies), "slow reader lost data")
            require(sorted(reply.request_id for reply in replies) == list(range(1, 25)), "pipeline response identity")
            return len(replies)

    proc = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(slow, index) for index in range(8)]
        while not all(job.done() for job in futures):
            proc.append(storage.node(role, "/grader/procstat"))
            time.sleep(.1)
    storage.events.append({"process_samples": proc})
    count = sum(job.result() for job in futures)
    require(count == 192 and proc, "slow reader pipeline did not run")
    rss_limit = probe.inv["config"]["capacity_bytes"] + 8 * (16 << 20) + (512 << 20)
    require(all(row["total_rss_bytes"] <= rss_limit for row in proc), "slow reader exceeded memory limit")
    node = probe.node_by_id[role]
    backpressure(storage, f"{node.get('actual_address', node['address'])}:7000", key, value)
    return {"scenario": scenario, "role": role, "responses": count, "samples": len(proc)}


def backpressure(storage, address, key, value, reads=40, extra=32, stall_s=1.5):
    """RES-003: with 40 MiB of answers unread, the server stops reading and later serves every request."""
    import threading
    from probes import SCHEMA
    from wire import Conn
    # Answered KEY_TOO_LARGE: 1 MiB of request bytes each, without any storage work.
    frames = [SCHEMA.request("GET", rid, {"Key": key}) for rid in range(1, reads + 1)]
    frames += [SCHEMA.request("GET", rid, {"Key": bytes(1 << 20)}) for rid in range(reads + 1, reads + extra + 1)]
    data = memoryview(b"".join(frames))
    with Conn(SCHEMA, address, 20) as conn:
        require(conn.hello().ok, "backpressure HELLO")
        for option in (socket.SO_SNDBUF, socket.SO_RCVBUF):
            conn.sock.setsockopt(socket.SOL_SOCKET, option, 256 << 10)
        conn.sock.sendall(data[:-extra * len(frames[-1])])
        time.sleep(1)       # the server produces the answers before more request bytes arrive
        conn.sock.settimeout(stall_s)
        sent = len(data) - extra * len(frames[-1])
        try:
            while sent < len(data):
                sent += conn.sock.send(data[sent:sent + (64 << 10)])
        except TimeoutError:
            pass
        storage.events.append({"backpressure_bytes": len(data), "accepted_bytes": sent})
        require(sent < len(data), f"the server read {sent} bytes while {reads} MiB of responses were unread")
        conn.sock.settimeout(20)
        failure = []

        def finish():
            try:
                conn.sock.sendall(data[sent:])
            except OSError as error:
                failure.append(error)

        writer = threading.Thread(target=finish)
        writer.start()
        try:
            replies = [conn.recv_response() for _ in range(reads + extra)]
        finally:
            conn.sock.shutdown(socket.SHUT_RDWR)
            writer.join()
        require(not failure, f"the connection broke while its backlog drained: {failure}")
    require(sorted(reply.request_id for reply in replies) == list(range(1, reads + extra + 1)),
            "a backlogged request was not answered exactly once")
    require(all(reply.ok and reply["Value"] == value if reply.request_id <= reads else reply.status == "KEY_TOO_LARGE"
                for reply in replies), "a backlogged request got a wrong answer")


def robustness(probe, storage, scenario, trial):
    import random
    from probes import SCHEMA
    from wire import Conn
    endpoint = probe.e["kv"][0]
    role = next(row["id"] for row in probe.inv["nodes"] if row["address"] == endpoint.split(":")[0])
    before = storage.node(role, "/v1/services/storage")
    baseline_proc = storage.node(role, "/grader/procstat")
    states = []
    if scenario == "fuzz":
        rng = random.Random(probe.seed)
        with probe.conn() as conn:
            for index in range(128):
                # Small malformed PING bodies are bounded protocol regression cases.
                body = rng.randbytes(rng.randint(1, 32))
                conn.send(SCHEMA.frame(2, index + 10, body))
                reply = conn.recv_response()
                require(reply.status == "BAD_REQUEST", "invalid PING body was accepted")
                require(conn.ping().ok, "valid request after reject failed")
                states.append({"request": index + 10, "body": body.hex(), "reply": reply.status})
    else:
        for index in range(5):
            opening = storage.node(role, "/grader/procstat")
            for _ in range(64):
                with probe.conn() as conn:
                    require(conn.ping().ok, "connection cycle PING")
            time.sleep(.25)
            states.append({"cycle": index, "opening": opening, "proc": storage.node(role, "/grader/procstat"),
                           "metrics": scrape(data_endpoint(probe, role, "admin"))})
    after = storage.node(role, "/v1/services/storage")
    ending_proc = storage.node(role, "/grader/procstat")
    storage.events.append({"before": before, "after": after, "cycles": states,
                           "baseline_process": baseline_proc, "ending_process": ending_proc})
    if scenario == "connection_cycles":
        # The server's own files and peer connections come and go, so one clean cycle shows that it closes
        # client sockets; a leak grows in every cycle.
        require(any(row["proc"]["total_fds"] <= row["opening"]["total_fds"] for row in states),
                "fd count grew in every connection cycle")
        require(min(row["proc"]["total_fds"] for row in states[-2:]) < baseline_proc["total_fds"] + len(states),
                "connection-cycle fd count grew")
        require(ending_proc["total_rss_bytes"] <= baseline_proc["total_rss_bytes"] + (64 << 20),
                "connection-cycle RSS exceeded retained growth bound")
        last_metrics = metrics(states[-1]["metrics"])[1]
        require(last_metrics.get(("kv_connections", ())) == 0, "connection gauge did not drain")
    require(after["pid"] == before["pid"] and after["restarts"] == before["restarts"], "process restarted in robustness check")
    return {"scenario": scenario, "samples": len(states)}


def shutdown(probe, storage, scenario, trial):
    from probes import SCHEMA, http
    from wire import Conn
    role = "n1"
    host = probe.node_by_id[role].get("actual_address", probe.node_by_id[role]["address"])
    endpoint = f"{host}:7000"
    address = f"{host}:8000"
    replies = []
    with Conn(SCHEMA, endpoint, 2) as conn:
        require(conn.hello().ok, "shutdown HELLO")
        request_ids = list(range(1, 25))
        for rid in request_ids:
            conn.send(SCHEMA.request("PING", rid))
        begin = time.monotonic()
        storage.signal(role, "TERM")
        # Read at most one extra response to detect duplicates after the expected drain.
        for _ in range(len(request_ids) + 1):
            try:
                reply = conn.recv_response()
                replies.append(reply.request_id)
            except (OSError, EOFError):
                break
    samples = []
    try:
        while time.monotonic() - begin <= 5:
            state = storage.node(role, "/v1/services/storage")
            try:
                response = http(address, "/readyz", timeout=.2)[0]
            except OSError:
                response = None
            try:
                with socket.create_connection((host, 7000), timeout=.2):
                    accepts = True
            except OSError:
                accepts = False
            samples.append({"at_ns": time.monotonic_ns(), "readiness": response, "new_connection": accepts, "state": state})
            if state["state"] != "running":
                break
            time.sleep(.05)
        storage.events.append({"submitted_ids": request_ids, "reply_ids": replies, "samples": samples})
        require(state["state"] != "running" and state.get("exit_code", state.get("code")) == 0,
                "SIGTERM did not exit successfully within 5 seconds")
        require(sorted(replies) == request_ids, "in-flight request responses were missing, repeated or unknown")
        require(not samples[-1]["new_connection"] and samples[-1]["readiness"] != 200, "shutdown listener remained open")
        require(all(row["readiness"] != 200 for row in samples
                    if row["at_ns"] / 1e9 - begin >= .5), "readiness persisted after TERM grace")
    finally:
        if storage.node(role, "/v1/services/storage")["state"] != "running":
            restart_voters(storage, probe, [role])
    return {"scenario": scenario, "replies": len(replies), "samples": len(samples)}


def peer_reconnected(effects):
    # link_effects already restricts source and destination to the targeted
    # replica edges and timestamps to the active fault window. Match the
    # relay's exact recovery flow, including its direction and internal port.
    def flow(event):
        return event["source"], event["role"], event["port"], event["direction"]

    drops = {(flow(event), event["at_ns"]) for event in effects
             if event["kind"] == "drop" and (event["port"] == 8050 or 11000 <= event["port"] <= 11064)}
    return any(event["kind"] == "resume" and event["drop_at_ns"] < event["at_ns"]
               and (flow(event), event["drop_at_ns"]) in drops for event in effects)


def replication(probe, storage, scenario, trial):
    from concurrent.futures import ThreadPoolExecutor
    from model import check_history
    from probes import enc, http

    clock_fault = scenario in ("leader_clock_back", "follower_clock_forward")
    links = scenario in ("leader_partition", "minority_partition", "bridge_partition", "flapping_partition",
                         "loss_delay", "partition_membership", "combined")
    if links and not storage.relay_tokens:
        raise Incomplete(f"{scenario} requires private per-link relay")
    stable = probe.table()["shards"][-1]
    key = scoped_key(probe, stable, f"replication-{scenario}")
    baseline = prepared(probe, storage, key, b"before", "replication history setup")
    shard = find_shard(probe, key)
    leader = shard["leader"]
    initial_process = storage.node(leader, "/v1/services/storage")
    observer = next(role for role in shard["replicas"] if role != leader)
    address = data_endpoint(probe, observer, "admin")
    voters = shard["replicas"]
    isolated = observer if scenario in ("minority_partition", "partition_membership") else leader
    remaining = [role for role in voters if role != isolated]
    edges = [(source, target) for source in voters for target in voters
             if source != target and (source == isolated or target == isolated)]
    if scenario == "bridge_partition":
        edges = [(leader, observer), (observer, leader)]
    if scenario == "loss_delay":
        edges = [(leader, observer), (observer, leader)]
    mode = "flap" if scenario == "flapping_partition" else "loss-delay" if scenario == "loss_delay" else "drop"
    peers = []
    histories = []
    call_address = next((endpoint for endpoint in probe.e["kv"]
                         if endpoint.split(":")[0] != probe.node_by_id[leader]["address"]), probe.e["kv"][0])

    def burst(count):
        def one(index):
            local = []
            operation = "GET" if index % 2 else "PUT"
            value = str(index).encode() if operation == "PUT" else b""
            args = {"Key": key, "Value": value} if operation == "PUT" else {"Key": key}
            record_call(local, operation, key, value, lambda: probe.call(operation, args, addr=call_address))
            row = local[0]
            row["id"] = str(len(histories)) + "-" + str(index)
            if row["status"] == "unknown":
                row["status"] = "UNAVAILABLE"
            return row
        with ThreadPoolExecutor(max_workers=8) as clients:
            histories.extend(clients.map(one, range(count)))

    link_start = None
    link_end = None

    def link_effects():
        roles = sorted({target for _, target in edges})
        effects = [
            event for role in roles
            for event in storage.relay(role, f"/events?since_ns={link_start}", record=False)
            if (event.get("source"), event.get("role")) in edges
            and event.get("kind") in ("drop", "reject", "close", "delay", "resume")
            and link_start <= event["at_ns"]
            and (link_end is None or event["at_ns"] < link_end)
            and (event["kind"] != "resume" or event["drop_at_ns"] >= link_start)
        ]
        return effects

    def majority_writes():
        """REP-005: from 5 s after the leader is lost, every majority member gets a PUT done within 1 s."""
        time.sleep(max(0, fault_begun + 5.1 - time.monotonic()))
        if links and time.monotonic() > fault_begun + 6.5:
            raise Incomplete("the majority writes missed the 8 s link fault")
        require_prompt(prompt_calls(probe, storage, [data_endpoint(probe, role) for role in remaining] * 2,
                                    key + b"majority"), ("OK",), "PUT to the majority 5 s after the leader fault")

    spare = None
    fault_start = time.monotonic_ns()
    clock_role = leader if scenario == "leader_clock_back" else observer
    expires = None
    if clock_fault:
        storage.clock(clock_role, 0)
        ttl = key + b"ttl"
        ttl_response = record_call(storage.events, "PUT", ttl, b"clock-scope", lambda: probe.call(
            "PUT", {"Key": ttl, "Value": b"clock-scope", "TtlMs": 900}, ["TTL"]))
        prerequisite(ttl_response is not None and ttl_response.ok, "skew TTL fixture not stored")
        expires = time.monotonic() + 1.05
    try:
        if clock_fault:
            storage.clock(clock_role, -180_000_000 if scenario == "leader_clock_back" else 180_000_000)
            early = _recovery_get(probe, storage, ttl)
            require(early is not None and early.ok, "wall movement caused premature expiry")
        if links:
            link_start = time.monotonic_ns()
            storage.links(edges, mode, 8000, 60 if mode == "loss-delay" else 0)
        fault_begun = time.monotonic()
        if scenario == "loss_delay":
            # A 16-operation burst can finish before the next heartbeat. Use
            # part of the existing fault window to establish both effects.
            def loss_and_latency():
                effects = link_effects()
                return {"delay", "drop"} <= {event["kind"] for event in effects}

            try:
                wait_until(loss_and_latency, 2.5, "loss and delay relay effects")
            except AssertionError as error:
                storage.events.append({"link_window_start_ns": link_start, "link_effects": link_effects()})
                raise Incomplete("the bounded relay did not exercise both loss and delay") from error
        if scenario == "flapping_partition":
            try:
                wait_until(lambda: peer_reconnected(link_effects()), 2.5,
                           "a scoped flapping stream to disconnect and resume")
            except AssertionError as error:
                storage.events.append({"link_window_start_ns": link_start, "link_effects": link_effects()})
                raise Incomplete("the bounded flap did not witness peer disconnection and recovery") from error
        if scenario == "leader_kill":
            stop_voters(storage, [leader])
            fault_begun = time.monotonic()
        elif scenario == "leader_freeze":
            storage.signal(leader, "STOP")
            fault_begun = time.monotonic()
        elif scenario in ("slow_disk", "combined"):
            for role in voters:
                storage.disk(role, "delay", {"ops": ["fsync"], "ms": 120, "duration_ms": 2500})
        if scenario in ("leader_kill", "leader_freeze", "leader_partition", "combined"):

            start = time.monotonic()

            def elected():
                code, status = http(address, f"/admin/v1/cluster?shard_id={shard['id']}", timeout=.6)
                peers.append({"http": code, "at_ns": time.monotonic_ns(), "view": status})
                return code == 200 and status["leader"] not in (None, leader)

            wait_until(elected, 5, "majority failed to elect replacement")
            require(time.monotonic() - start <= 5, "election exceeded deadline")
            agreed_leader(probe, storage, shard, remaining, excluded=leader)
        if scenario == "partition_membership":
            spare = next(item["id"] for item in probe.table()["nodes"]
                         if item["id"] not in voters and item["state"] != "retired")
            code, reply = http(data_endpoint(probe, leader, "admin"),
                               f"/admin/v1/members?shard_id={shard['id']}", "POST", {"id": spare}, timeout=8)
            storage.events.append({"partition_membership": reply, "code": code})
            require(code == 200 and spare in [item["id"] for item in reply["members"]],
                    "majority membership mutation failed")

        def minority_write():
            from probes import SCHEMA
            from wire import Conn
            with Conn(SCHEMA, data_endpoint(probe, isolated), 4) as conn:
                require(conn.hello().ok, "isolated-node KVP HELLO")
                try:
                    status = conn.put(key + b"minority", b"uncommitted").status
                except OSError as error:
                    status = repr(error)
            answered = time.monotonic_ns()
            storage.events.append({"minority_role": isolated, "write_reply": status, "at_ns": answered})
            # The relays cut the links for 8 s; an acknowledgment after that is legal.
            require(status != "OK" or answered >= link_start + 8_000_000_000, "minority acknowledged a new write")

        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(burst, 16)]
            if scenario in ("leader_partition", "minority_partition", "combined", "partition_membership"):
                jobs.append(pool.submit(minority_write))
            if scenario in ("leader_kill", "leader_freeze", "leader_partition", "combined"):
                majority_writes()
            for job in jobs:
                job.result()
        if clock_fault:
            time.sleep(max(0, expires - time.monotonic()))
            late = _recovery_get(probe, storage, ttl)
            require(late is not None and late.status == "NOT_FOUND", "wall movement extended monotonic expiry")
    finally:
        if clock_fault:
            storage.clock(clock_role, 0)
        if links:
            link_end = time.monotonic_ns()
            storage.links(edges, "healthy")
        if spare is not None:
            remove_partition_member(probe, storage, shard, remaining[0], spare)
        if scenario == "leader_kill":
            restart_voters(storage, probe, [leader])
        elif scenario == "leader_freeze":
            storage.signal(leader, "CONT")
            require(storage.node(leader, "/v1/services/storage")["pid"] == initial_process["pid"],
                    "resume replaced service process")
    healed = time.monotonic()
    burst(12)
    storage.events.append({"history": histories, "leader_views": peers})
    if scenario in ("leader_partition", "leader_freeze", "combined"):
        time.sleep(max(0, healed + 10.1 - time.monotonic()))
        agreed_leader(probe, storage, shard, voters)
        require_prompt(prompt_calls(probe, storage, [data_endpoint(probe, role) for role in voters],
                                    key + b"settled", ("PUT", "GET")),
                       definite_statuses(), "request 10 s after the last fault")
    if scenario in ("slow_disk", "combined"):
        delays = []
        for role in voters:
            latest = {}
            for row in storage.syscalls(role, fault_start):
                if row["op"] == "write":
                    latest[row.get("h")] = row
                elif row["op"] == "fsync" and (write := latest.pop(row.get("h"), None)) is not None:
                    delays.append({"role": role, "write": write, "sync": row,
                                   "elapsed_ns": row["t_ns"] - write["t_ns"]})
        storage.events.append({"fsyncs_during_slow_disk": delays})
        require(any(row["elapsed_ns"] >= 90_000_000 for row in delays),
                "timed filesystem fault had no 90 ms matching write/fsync interval")
    if links:
        observed = link_effects()
        storage.events.append({"link_window_start_ns": link_start, "link_window_end_ns": link_end,
                               "link_effects": observed})
        if not observed:
            raise Incomplete("no scoped relay effect was observed during this fault")
        if scenario == "flapping_partition" and not peer_reconnected(observed):
            raise Incomplete("paired replica disconnection and recovery were not retained for this fault")
        if scenario == "loss_delay" and not {"delay", "drop"} <= {event["kind"] for event in observed}:
            raise Incomplete("loss or delay witness was not retained for this fault")
    verdict = check_history(histories, {enc(key): {"version": str(baseline["Version"]), "value": enc(b"before")}})
    require(any(row["status"] == "OK" for row in histories[16:]), "no successful post-heal operation")
    return {"scenario": scenario, "history": verdict, "faulted_role": leader, "leader_views": len(peers)}


def membership(probe, storage, scenario, trial, *, isolated=False):
    from urllib.parse import quote
    from probes import http

    selected = probe.table()["shards"][-1]
    key = scoped_key(probe, selected, f"membership-{scenario}")
    baseline = prepared(probe, storage, key, b"preserve", "membership ledger setup")
    shard = find_shard(probe, key)
    leader = shard["leader"]
    followers = [role for role in shard["replicas"] if role != leader]
    spare = next(node["id"] for node in probe.table()["nodes"]
                 if node["id"] not in shard["replicas"] and node["state"] != "retired")
    admin = data_endpoint(probe, leader, "admin")
    query = "?shard_id=" + quote(shard["id"])
    members = "/admin/v1/members"
    fallen = None
    # A follower can also be the default client router. Keep the same victim
    # and send fixture traffic through a different published client endpoint.
    router = None
    if scenario in ("catchup", "replace_failed"):
        host = probe.node_by_id[followers[0]]["address"]
        router = next((addr for addr in probe.e["kv"] if addr.rpartition(":")[0] != host), None)
        prerequisite(router, "no surviving client router for membership fault")
        storage.events.append({"stopped_follower": followers[0], "membership_router": router})
    writes = []
    start = time.monotonic()

    def change(method, name, addr=admin):
        suffix = "" if method == "POST" else "/" + name
        body = {"id": name} if method == "POST" else None
        code, result = http(addr, members + suffix + query, method, body, timeout=10)
        storage.events.append({"method": method, "role": name, "response": result, "status": code})
        require(code == 200, f"membership {method} {name} returned {code}")
        return result

    try:
        if scenario == "catchup":
            fallen = followers[0]
            stop_voters(storage, [fallen])
            from concurrent.futures import ThreadPoolExecutor

            def write(index):
                response = _try_write(probe, storage, key, str(index).encode(), addr=router)
                return (response["Version"], index) if response is not None else None

            with ThreadPoolExecutor(max_workers=16) as clients:
                writes = [item for item in clients.map(write, range(1100)) if item is not None]
            require(len(writes) > 1000, "lag fixture gains at most 1000 committed writes")
            disk_samples = {role: storage.disk(role, "stats") for role in shard["replicas"]}
            storage.events.append({"disk_samples_while_member_stopped": disk_samples})
            disk_bound(probe, storage, [role for role in shard["replicas"] if role != fallen])
            restart_voters(storage, probe, [fallen])
            healthy = fallen
            fallen = None
        else:
            change("POST", spare)
            healthy = spare
            if scenario == "add":
                rows = prompt_calls(probe, storage, probe.e["kv"][:1] * 50, key, ("GET", "GET"))
                require_served(rows)
            if scenario == "replace_failed":
                fallen = followers[0]
                stop_voters(storage, [fallen])
                change("DELETE", fallen)
            elif scenario == "remove_leader":
                change("DELETE", leader)
                removed_at = time.monotonic()
                probe.get(key)
                remaining = followers + [spare]

                def delisted():
                    views = [http(data_endpoint(probe, role, "admin"), "/admin/v1/cluster" + query, timeout=1)
                             for role in remaining]
                    return all(code == 200 and leader not in [item["id"] for item in view["members"]]
                               for code, view in views)

                wait_until(delisted, 5, "a remaining member still lists the removed leader")
                time.sleep(max(0, removed_at + 5.1 - time.monotonic()))
                require_prompt(prompt_calls(probe, storage, [data_endpoint(probe, role) for role in remaining],
                                            key + b"removed"), ("OK",), "PUT 5 s after the leader was removed")
        address = data_endpoint(probe, healthy, "admin")

        def caught_up():
            code, state = http(address, "/admin/v1/cluster" + query, timeout=2)
            if code != 200:
                return None
            storage.events.append({"member_sample": state})
            applied = {item["id"]: int(item["applied_index"]) for item in state["members"]}
            return state if applied.get(healthy, 0) > 0 and int(state["commit_index"]) - applied[healthy] <= 1000 else None

        final = wait_until(caught_up, 30, "new or lagged voter did not catch up")
        if scenario != "catchup":
            acknowledged(probe, storage, key, b"preserve", baseline["Version"], addr=router)
        else:
            require(len(writes) > 1000, "catch-up gap did not exceed 1000 acknowledged writes")
            version, index = max(writes)
            acknowledged(probe, storage, key, str(index).encode(), version, addr=router)
        if scenario == "remove_leader":
            require(leader not in [node["id"] for node in final["members"]], "removed leader remains a member")
        return {"scenario": scenario, "role": healthy, "member_state": final,
                "elapsed_s": time.monotonic() - start, "lag_fixture_writes": len(writes)}
    finally:
        def restore_members():
            try:
                code, final = http(data_endpoint(probe, spare, "admin"), "/admin/v1/cluster" + query, timeout=2)
                if code == 200:
                    current = [node["id"] for node in final["members"]]
                    for node in shard["replicas"]:
                        if node not in current:
                            change("POST", node, data_endpoint(probe, spare, "admin"))
                    if spare in current:
                        change("DELETE", spare, data_endpoint(probe, spare, "admin"))
            except (OSError, AssertionError) as error:
                storage.events.append({"membership_cleanup_error": repr(error)})

        # A dedicated deployment ends here. Re-adding a deliberately removed
        # voter is a new mutation and must not change this scenario's verdict.
        # Only ad hoc collections sharing the deployment need the original roster.
        if not isolated:
            if fallen is not None:
                restart_voters(storage, probe, [fallen],
                               before_ready=restore_members if scenario == "replace_failed" else None)
            elif scenario != "catchup":
                restore_members()


def control(probe, storage, scenario, trial):
    from probes import dec, enc, http, plan_split_fixture, session_result, split_fixture_epoch
    if scenario in ("move_partition", "stale_route_storm"):
        from sdk_migration import collect_migration
        return collect_migration(probe, storage, scenario)
    role = "c1" if scenario == "controller_kill" else "n1"
    endpoints = dict(probe.e)
    shards = probe.table()["shards"]
    selected = shards[0]
    split = None
    if scenario == "router_restart":
        # The routing process shares a data voter's lifetime in this deployment.
        # Move the cursor across a genuine split on a still-connected range.
        selected = next((shard for shard in shards if role not in shard["replicas"]), None)
        if selected is None:
            raise Incomplete("no shard independent of the stopped router's data role")
        lower = dec(selected["start_b64"])
        upper = None if selected["end_b64"] is None else dec(selected["end_b64"])
        split, keys = plan_split_fixture(lower, upper, probe.prefix + b"router-cursor")
        scan_keys = [keys[0], keys[4], keys[5]]
        key = scan_keys[0]
    else:
        key = scoped_key(probe, selected, "control-" + scenario)
        scan_keys = sorted([key, key + b"/next", key + b"/last"])
    token = ((1 << 56) + 2 * probe.seed + int(scenario == "router_restart"), 47)
    try:
        # The same session tuple may be sent again until it is answered OK.
        saved = wait_until(lambda: (reply := probe.put(key, b"session", session=token)).ok and reply,
                           SETUP_S, "pre-fault session reply")
    except AssertionError as error:
        raise Incomplete("unmet scenario prerequisite: pre-fault session reply") from error
    versions = {scan_key: prepared(probe, storage, scan_key, b"cursor", "pre-fault scan key setup")["Version"]
                for scan_key in scan_keys if scan_key != key}
    scan = {"Start": scan_keys[0], "End": scan_keys[-1] + b"\x00", "Limit": 1, "Cursor": b""}
    start = probe.call("SCAN", scan)
    prerequisite(start.ok and start["NextCursor"], "pre-fault scan must produce a cursor")
    require([row["Key"] for row in start["Entries"]] == scan_keys[:1], "pre-fault first page")
    continuation = {**scan, "Limit": 2, "Cursor": start["NextCursor"]}

    def collect_cursor():
        request = continuation
        rows = []
        for _ in range(128):
            def read_page():
                page = probe.call("SCAN", request)
                storage.events.append({"resumed_cursor_status": page.status})
                return page if page.ok else None

            page = wait_until(read_page, 5, "routing endpoint did not resume the saved cursor")
            rows.extend((row["Key"], row["Version"], row["Value"]) for row in page["Entries"])
            if not page["NextCursor"]:
                storage.events.append({"resumed_cursor_rows": [
                    {"key": enc(row[0]), "version": row[1], "value": enc(row[2])} for row in rows]})
                return rows
            request = {**request, "Cursor": page["NextCursor"]}
        raise AssertionError("saved cursor did not terminate")

    expected = collect_cursor()
    expected_keys = [row[0] for row in expected]
    require(expected_keys == sorted(set(expected_keys)), "pre-fault cursor order")
    require(all((scan_key, version, b"cursor") in expected for scan_key, version in versions.items()), "pre-fault cursor fixture incomplete")

    def resume_cursor():
        actual = collect_cursor()
        actual_keys = [row[0] for row in actual]
        require(actual_keys == sorted(set(actual_keys)), "saved cursor omitted or repeated records")
        require(actual == expected, "saved cursor data changed")
        return len(actual)

    stop_voters(storage, [role])
    nodes = probe.inv["nodes"]
    addr = next(node["address"] for node in nodes if node["id"] == role)
    try:
        if scenario == "controller_kill":
            probe.e = {**endpoints, "control": [endpoint for endpoint in endpoints["control"]
                                                 if not endpoint.startswith(addr + ":")]}
            tables = [wait_until(lambda endpoint=endpoint: probe.table(endpoint), 10,
                                 "control quorum did not preserve metadata")
                      for endpoint in probe.e["control"]]
            storage.events.append({"control_tables_while_stopped": tables})
            tables.append(probe.table(probe.e["control"][0]))
            require_newer([int(table["epoch"]) for table in tables])
            live = probe.get(key)
            require(live.ok and live["Value"] == b"session", "service unavailable during controller failure")
            storage.events.append({"in_fault_catalog_change": probe.reshard(session_client=(1 << 55) + probe.seed, check_state=False)})
        else:
            probe.e = {**endpoints, "kv": [endpoint for endpoint in endpoints["kv"]
                                            if not endpoint.startswith(addr + ":")]}
            epoch = split_fixture_epoch(probe.table(), selected)
            operation = probe.mutate(f"/admin/v1/shards/{selected['id']}/split",
                                     {"split_key_b64": enc(split), "expected_epoch": epoch})
            placed = probe.table()
            require(all(shard["id"] != selected["id"] for shard in placed["shards"]),
                    "split parent remained routed during router restart")
            storage.events.append({"in_fault_catalog_change": operation, "table_after_split": placed})
            resume_cursor()
    finally:
        probe.e = endpoints
        wait_until(lambda: storage.restart(role), 10, f"restart {role}")
        wait_until(lambda: http(addr + ":8000", "/readyz", timeout=.4)[0] == 200, 15, f"readiness {role}")
    replay = probe.put(key, b"session", session=token)
    require(session_result(replay) == session_result(saved), "session response changed after restart")
    cursor = resume_cursor()

    return {"scenario": scenario, "role": role, "session_version": replay["Version"],
            "cursor_records": cursor}


def recommended_eio(probe, storage, scenario, trial):
    summary = disk_failure(probe, storage, scenario, trial)
    exits = [{"role": event["role"], "state": event["service_after_eio"]}
             for event in storage.events if "service_after_eio" in event]
    storage.events.append({"exit_events": exits})
    require(any(event["state"].get("exit_code") == 4 for event in exits), "recommended EIO exit 4 was not observed")
    return summary


def collect(check, probe, output, scenarios=None, *, isolated=False):
    from functools import partial
    import traceback
    from performance import performance
    function = {
        "durability": durability, "batch": durability, "disk": disk_failure,
        "recovery": recovery, "replication": replication, "membership": partial(membership, isolated=isolated),
        "control": control, "autosplit": autosplit, "rebalance": rebalance,
        "resources": resource, "robustness": robustness, "shutdown": shutdown,
        "performance": performance, "recommended_eio": recommended_eio, "accounting": accounting,
    }[check["reducer"]]
    scenarios = check["scenarios"] if scenarios is None else scenarios
    observations = []
    for scenario in scenarios:
        storage = Storage(probe.inv)
        evidence = output / f"{check['id']}-{probe.seed}-{scenario}.json"
        try:
            if check["reducer"] == "batch" and probe.inv["config"]["sync"] != "batch":
                raise Incomplete("batch sync fixture requires its own inventory")
            summary = function(probe, storage, scenario, 0)
            status = "PASS"
        except Exception as error:
            traceback.print_exc()
            summary = {"detail": str(error) or repr(error)}
            status = "INCONCLUSIVE" if isinstance(error, Incomplete) else "FAIL"
            restore(storage, probe)
        evidence.write_text(json.dumps(storage.events, default=repr) + "\n")
        observations.append({"scenario": scenario, "status": status, "evidence": evidence.name, **summary})
    statuses = {row["status"] for row in observations}
    status = "FAIL" if "FAIL" in statuses else "INCONCLUSIVE" if "INCONCLUSIVE" in statuses else "PASS"
    return {"status": status, "scenarios": observations}


def capacity(probe, storage):
    from probes import http
    configured = probe.inv["config"]["capacity_bytes"]
    if configured > (1 << 20) or probe.inv["config"]["automatic_split"]:
        raise Incomplete("capacity requires isolated small logical inventory")
    initial = probe.table()["shards"]
    # Any two shards with a common voter share its capacity; the initial placement has pairs with equal voters.
    shard, sibling = max(((a, b) for i, a in enumerate(initial) for b in initial[i + 1:]),
                         key=lambda pair: len(set(pair[0]["replicas"]) & set(pair[1]["replicas"])))
    separate_key = scoped_key(probe, sibling, "capacity-second-shard")
    first = scoped_key(probe, shard, "capacity-first")
    second = scoped_key(probe, shard, "capacity-second")
    ttl = scoped_key(probe, shard, "capacity-ttl")
    roles = shard["replicas"]
    url = f"/admin/v1/stats?shard_id={shard['id']}"
    expected_used = 0

    def observe():
        nonlocal expected_used
        for role in roles:
            addr = data_endpoint(probe, role, "admin")
            def sampled():
                code, stats = http(addr, url)
                storage.events.append({"role": role, "stats": stats, "status": code})
                return code == 200 and int(stats["used_bytes"]) == expected_used
            wait_until(sampled, 5, f"exact used-byte accounting at {role}")

    def submit(key, amount, wanted, *, expiry=None):
        data = bytes(amount)
        def execute():
            if expiry:
                return probe.call("PUT", {"Key": key, "Value": data, "TtlMs": expiry}, ["TTL"])
            return probe.put(key, data)
        result = record_call(storage.events, "PUT", key, data, execute)
        require(result is not None and result.status == wanted, f"expected {wanted} at {amount}-byte capacity boundary")
        return result

    submit(first, configured - len(first), "OK")
    expected_used = configured
    observe()
    submit(second, 1, "NO_SPACE")
    observe()
    submit(first, 9, "OK")
    expected_used = len(first) + 9
    observe()
    submit(second, 19, "OK")
    expected_used += len(second) + 19
    observe()
    deleted = record_call(storage.events, "DELETE", second, b"", lambda: probe.call("DELETE", {"Key": second}))
    require(deleted is not None and deleted.ok and deleted["Version"] == 2, "capacity tombstone mutation")
    expected_used -= 19
    observe()
    submit(ttl, 29, "OK", expiry=700)
    expected_used += len(ttl) + 29
    observe()
    time.sleep(1.05)
    expired = _recovery_get(probe, storage, ttl)
    require(expired is not None and expired.status == "NOT_FOUND", "expired key still visible")
    expected_used -= 29
    observe()
    require(submit(ttl, 1, "OK")["Version"] == 2, "expiry changed key version")
    expected_used += 1
    observe()
    submit(first, configured - expected_used + 9, "OK")
    expected_used = configured
    observe()
    submit(separate_key, 1, "NO_SPACE")
    read = _recovery_get(probe, storage, separate_key)
    require(read is not None and read.status == "NOT_FOUND", "capacity-refused cross-shard write became visible")
    return {"scenario": "capacity", "configured": configured, "accounted": expected_used,
            "shards": [shard["id"], sibling["id"]]}
