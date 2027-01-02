"""Portable, bounded D5 collector utilities."""
import hashlib
import http.client
import json
from pathlib import Path
import socket
import time
from urllib.request import Request, urlopen

from clock_evidence import CLOCK_OFFSETS, ServiceClock, clock_activity
from clock_replay import VoterProgress, restart_verdict
from model import Incomplete, Violation, require

CONTROL = Path("/storage-control")
CLOCK_CONTROLS = Path("/clock-controls")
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
            return self.relay(target, "/rule", {"source": source, "mode": mode,
                                         "duration_ms": duration, "delay_ms": delay})

        if edges:
            with ThreadPoolExecutor(max_workers=8) as pool:
                return list(pool.map(apply, edges))
        return []

    def clock(self, role, offset, *, before_shift=None):
        require(role in self.nodes and type(offset) is int and -200_000_000 <= offset <= 200_000_000,
                "bounded wall fixture")
        path = CLOCK_CONTROLS / role / "offset"
        if not path.is_file() or not self.relay_tokens:
            raise Incomplete("application clock control file unavailable")

        def replace():
            temporary = path.with_suffix(".next")
            temporary.write_text(str(offset))
            temporary.chmod(0o644)
            temporary.replace(path)
            observed = path.read_text()
            self.events.append({"clock_control": role, "offset_ns": offset, "readback": observed,
                                "at_ns": time.monotonic_ns()})
            prerequisite(observed == str(offset), "clock control readback")

        # Always clear our own offset even if the independent node report is lost.
        if offset == 0:
            replace()
        try:
            report = self.node(role, "/grader/clock")
            self.events.append({"role": role, "clock_report": report, "at_ns": time.monotonic_ns()})
            if report.get("offset_ms") or any(row.get("offset_ns") for row in report.get("services", {}).get("storage", [])):
                raise Incomplete("another node clock offset is already active")
            prerequisite(report.get("offset_ms") == 0 and report.get("services", {}).get("storage")
                         and all(row.get("offset_ns") == 0 for row in report["services"]["storage"]),
                         "node clock report does not cover storage")
        except (OSError, ValueError, TypeError, AttributeError, http.client.HTTPException) as error:
            raise Incomplete("node clock report unavailable") from error
        if offset:
            if before_shift:
                before_shift()
            replace()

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


def wait_until(predicate, seconds, description, *, strict=False):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except (OSError, ValueError, AssertionError) as error:
            if strict and isinstance(error, AssertionError):
                raise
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


def cut_during_io(probe, storage, shard, leader, snapshot, pending, value, mode, seed, shard_ids):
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
            if reply is not None and reply.ok:
                verify_durability(storage, shard, [row for row in storage.events
                                  if row.get("op") == "PUT" and row["start_ns"] >= start],
                                  batch=False, shard_ids=shard_ids)
            prerequisite(killed, "no in-flight shard fsync at the cut")
        cuts = [storage.disk(role, "crash", {"mode": mode, "seed": seed}) for role in voters]
        if not snapshot:
            require(sum(cut["dropped_bytes"] + cut["torn_kept_bytes"] for cut in cuts) > 0,
                    "virtual cut exposed no volatile log bytes")
        return reply


def log_owner(path, sid, shard_ids):
    """True for an attributable log, False for unrelated IO, None for ambiguous names."""
    if "log-" not in path or sid not in path:
        return False
    if shard_ids is None:
        # An isolated trace without a table cannot disambiguate a prefix.
        import re
        return True if re.search(rf"(?<![A-Za-z0-9]){re.escape(sid)}(?![A-Za-z0-9])", path) else None
    # The public format permits arbitrary prefixes and suffixes. Check all
    # live IDs without imposing a particular directory layout. An s1 that
    # occurs only inside s10 identifies neither a separate s1 log nor a
    # conflict when the requested, complete ID is s10.
    stripped = path.replace(sid, "/")
    for other in shard_ids:
        if other != sid and other in path and (other not in sid or other in stripped):
            return None
    return True


def sync_witnesses(role, sid, records, acks, shard_ids=None):
    """Pair a successful shard-log write with a subsequent sync of that open file."""
    dirty = {}
    traces = []
    for row in records:
        handle = row.get("h")
        if handle is None:
            continue
        path = row.get("path", "")
        op = row["op"]
        if op == "release":
            dirty.pop(handle, None)
        elif op == "write" and not row["errno"] and row["len"] > 0:
            owner = log_owner(path, sid, shard_ids)
            if owner is not False:
                dirty[handle] = row, owner
        elif op in ("fsync", "fdatasync"):
            write, owner = dirty.pop(handle, (None, None))
            if write is None or row["errno"] or write["t_ns"] > row["t_ns"]:
                continue
            # One group commit may cover several overlapping calls. No log
            # entry format, offset or byte count is prescribed by the API.
            candidates = [ack["id"] for ack in acks if ack["invoke_ns"] <= write["t_ns"]]
            if candidates:
                traces.append({"node": role, "call": op, "errno": 0, "return_ns": row["t_ns"],
                               "write_ids": candidates, "write": write, "sync": row,
                               "ambiguous_path": owner is None})
    return traces


def verify_durability(storage, shard, calls, *, batch, shard_ids=None):
    from evidence import durable_order
    acks = [{"id": i, "invoke_ns": row["start_ns"], "ack_ns": row["end_ns"], "key": row["key"]}
            for i, row in enumerate(calls) if row.get("op") in ("PUT", "DELETE") and row.get("status") == "OK"]
    prerequisite(acks, "no successful writes in durability interval")
    start = min(ack["invoke_ns"] for ack in acks)
    traces = []
    for role in shard["replicas"]:
        traces.extend(sync_witnesses(role, shard["id"], storage.syscalls(role, start), acks, shard_ids))
    certain = [event for event in traces if not event["ambiguous_path"]]
    record = {"shard_id": shard["id"], "voters": shard["replicas"], "batch": batch,
              "durable_events": certain, "acks": acks, "shard_ids": shard_ids,
              "ambiguous_events": [event for event in traces if event["ambiguous_path"]]}
    storage.events.append(record)
    require(traces, "no shard-log write and sync pair observed for the acknowledged writes")
    # Even crediting every ambiguous event must yield a quorum. When
    # ambiguity alone could change the verdict, do not claim a violation.
    durable_order(dict(record, durable_events=traces), acks, batch)
    if len(certain) != len(traces):
        try:
            durable_order(record, acks, batch)
        except (AssertionError, Incomplete) as error:
            raise Incomplete("shard log path ambiguity prevents quorum attribution") from error


def durability(probe, storage, scenario, trial):
    from probes import transfer_leader

    # Paths need only contain the shard ID. Use a maximal ID to avoid
    # confusing a log of e.g. s10 with a log of s1.
    shards = probe.table()["shards"]
    shard_ids = [row["id"] for row in shards]
    shard = max(reversed(shards), key=lambda row: len(row["id"]))
    key = scoped_key(probe, shard, f"durable-{scenario}-{trial}")
    pending = scoped_key(probe, shard, f"in-flight-{scenario}-{trial}")
    rejected = scoped_key(probe, shard, f"rejected-{scenario}-{trial}")
    value = f"{probe.seed}:{scenario}:{trial}".encode()
    failed = record_call(storage.events, "PUT", rejected, value, lambda: probe.put(rejected, value, expected=9))
    prerequisite(failed is not None and failed.status == "VERSION_MISMATCH", "definite no-write ledger setup")
    first = len(storage.events)
    put = prepared(probe, storage, key, value, "durability ledger setup was rejected")
    ack_ns = storage.events[-1]["end_ns"]
    shard = find_shard(probe, key)
    voters = shard["replicas"]
    leader = shard["leader"]
    mode = "torn" if scenario == "torn_tail" else "drop"
    if scenario == "powerloss_after_1000ms":
        require(probe.inv["config"]["sync"] == "batch", "batch scenario requires batch sync")
        time.sleep(1.05)
    batch = probe.inv["config"]["sync"] == "batch"
    # A batch SIGKILL may precede the one-second sync deadline. It tests
    # recovery from page cache. The timed power cut tests the sync bound.
    if not batch or scenario == "powerloss_after_1000ms":
        verify_durability(storage, shard, storage.events[first:], batch=batch, shard_ids=shard_ids)
    if scenario == "sigkill":
        stop_voters(storage, voters)
    elif scenario == "powerloss_after_1000ms":
        stop_voters(storage, voters)
        for role in voters:
            storage.disk(role, "crash", {"mode": mode, "seed": probe.seed + trial})
    else:
        snapshot = scenario == "snapshot_powerloss"
        if snapshot:
            first = len(storage.events)
            leader, post_transfer_version = snapshot_handoff(probe, storage, shard, pending)
            # Advance the shard again so the interrupted request cannot reuse
            # the completed publication without exercising another rename.
            tail = scoped_key(probe, shard, f"snapshot-tail-{trial}")
            tail_ack = prepared(probe, storage, tail, b"after-snapshot", "post-snapshot log tail")
            verify_durability(storage, shard, storage.events[first:], batch=False, shard_ids=shard_ids)
        pending_reply = cut_during_io(probe, storage, shard, leader, snapshot, pending, value,
                                      mode, probe.seed + trial, shard_ids)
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


def rebalance_window(writes, started, completed):
    """SLO-006 counts sends in the observed change interval, including their final replies."""
    eligible = [row for row in writes if started <= row["start_ns"] < completed]
    prerequisite(eligible, "no SDK session writes dispatched during the topology change")
    failures = [row["sdk_write"] for row in eligible if row["reply"].get("result") != "ok"
                or row["end_ns"] - row["start_ns"] > 5_000_000_000]
    return eligible, failures


def rebalance(probe, storage, scenario, trial):
    from collections import Counter
    from concurrent.futures import ThreadPoolExecutor
    import threading
    from probes import dec, enc, validate_table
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
    writes = []
    samples = []

    sdk_root = Path("/app/.idd-build")
    manifest = json.loads((sdk_root / "sdk/manifest.json").read_text())
    executable = next(sdk_root / item["executable"] for item in manifest["sdks"] if item["language"] == "python")
    adapter = Adapter(executable, {"services": probe.e}, Path("/tmp"))
    client_id = str((1 << 57) + 2 * probe.seed + int(scenario == "retire"))

    def ongoing():
        index = 0
        while not stop.is_set():
            shard = before["shards"][index % len(before["shards"])]
            key = scoped_key(probe, shard, f"balanced-{scenario}-{index}")
            args = {"key": enc(key), "value": enc(b"rebalance"), "client_id": client_id, "seq": str(index + 1)}
            begun = time.monotonic_ns()
            reply = adapter.request({"cmd": "op", "id": index + 1, "op": "put", "args": args})
            row = {"sdk_write": index, "key": args["key"], "shard": shard["id"],
                   "start_ns": begun, "end_ns": time.monotonic_ns(), "reply": reply}
            writes.append(row)
            storage.events.append(row)
            index += 1

    def observe_placement():
        while not stop.is_set():
            try:
                samples.append({"table": probe.table(), "at_ns": time.monotonic_ns()})
            except (OSError, AssertionError) as error:
                storage.events.append({"placement_poll_error": repr(error)})
            stop.wait(.05)

    try:
        connected = adapter.request({"cmd": "connect", "config": {"max_retries": 3, "timeout_ms": 5000}})
        require(connected.get("result") == "ok", "rebalance workload SDK did not connect")
        attempts = []
        with ThreadPoolExecutor(max_workers=2) as pool:
            future = pool.submit(ongoing)
            observer = pool.submit(observe_placement)
            try:
                admission = probe.admit(path, body, method=method, on_attempt=attempts.append)
                accepted = time.monotonic_ns()
                operation = probe.wait_op(admission, 45, accepted_ns=accepted)
                completed = time.monotonic_ns()
            finally:
                stop.set()
                future.result()
                observer.result()
    finally:
        adapter.close()
    eligible, failures = rebalance_window(writes, attempts[-1], completed)
    coverage = Counter(row["shard"] for row in eligible)
    storage.events.append({"request_start_ns": attempts[-1], "accepted_ns": accepted, "done_ns": completed,
                           "eligible": len(eligible), "shard_coverage": dict(coverage), "failures": failures})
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
    require(1000 * len(failures) <= len(eligible), "SDK write success ratio during topology change")
    for row in eligible:
        if row["reply"].get("result") == "ok":
            acknowledged(probe, storage, dec(row["key"]), b"rebalance", int(row["reply"]["value"]["version"]))
    return {"scenario": scenario, "active_nodes": final_active, "retired": retired, "placement": dict(assignments),
            "successful_writes": len(eligible) - len(failures), "eligible": len(eligible),
            "shard_coverage": dict(coverage), "placement_samples": len(samples)}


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
    missed = []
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
                require(all(part["id"] not in known for part in parts),
                        "split used an existing shard identity")
                require(epoch > previous_epoch, "split did not advance the table epoch")
                if len(parts) > 2 and epoch - previous_epoch >= len(parts) - 1:
                    # Operation status has no parent/child lineage. A gap of
                    # several epochs could conceal consecutive legal splits.
                    missed.append(parent["id"])
                else:
                    require(len(parts) == 2 and parts[0]["end_b64"] == parts[1]["start_b64"],
                            "did not observe exactly two children for " + parent["id"])
                    splits.append({"parent": parent["id"], "children": [part["id"] for part in parts],
                                   "epoch": table["epoch"], "observed_ns": sample["end_ns"]})
            current.extend(parts)
        known.update(by_id)
        frontier = current
        previous_epoch = epoch
    if missed:
        raise Incomplete(f"missing intermediate shard table for {missed}")
    require(splits, "no observed automatic split of the target")
    return splits, [row["id"] for row in frontier]


def hot_trigger(completions, start, end, rate, seconds):
    """Earliest full window with strictly more than rate OK completions in each second."""
    from bisect import bisect_right
    from heapq import merge
    second = 1_000_000_000
    times = sorted(stamp for batch in completions for stamp, status in batch if status == "OK")
    # A sliding bucket count can increase only when a completion enters its
    # right edge. Check those boundaries and the first complete window.
    def boundaries(index):
        for stamp in times:
            yield stamp + index * second

    first = start + seconds * second
    for at in merge([first], *(boundaries(i) for i in range(seconds))):
        if at < first:
            continue
        if at > end:
            break
        edges = [bisect_right(times, at - second * i) for i in range(seconds + 1)]
        counts = [a - b for a, b in zip(edges, edges[1:])]
        if min(counts) > rate:
            return at, counts[::-1]
    raise Incomplete("hot load did not establish consecutive above-threshold seconds")


def size_trigger(writes, threshold):
    sizes = {}
    total = 0
    for row in writes:
        key = row["key"]
        size = row["bytes"]
        total += size - sizes.get(key, 0)
        sizes[key] = size
        if total > threshold:
            return row["end_ns"]
    raise Incomplete("size workload did not cross the live byte threshold")


def split_deadline(samples, parent, trigger):
    limit = trigger + 35_000_000_000
    for row in samples:
        if "table" not in row:
            continue
        if not any(shard["id"] == parent for shard in row["table"]["shards"]):
            if row["end_ns"] > limit:
                raise Incomplete("first automatic split observation straddles or follows the deadline")
            return row["end_ns"]
        require(row["start_ns"] <= limit, "automatic split still pending after 35 seconds")
    raise Incomplete("no automatic split observation covering the deadline")


def availability_window(rows, start, end):
    """Bound gaps between known-good reads using both ends of each request."""
    previous = (start, start)
    uncertain = False
    covered = False
    for row in rows:
        if row["end_ns"] < start:
            continue
        if row["status"] != "OK":
            continue
        left, right = row["start_ns"], row["end_ns"]
        require(left - previous[1] <= 2_000_000_000, "availability gap during split exceeds 2 seconds")
        uncertain |= right - previous[0] > 2_000_000_000
        previous = max(start, left), right
        if left >= end:
            covered = True
            break
    require(end - previous[1] <= 2_000_000_000, "availability gap at split completion exceeds 2 seconds")
    if uncertain or not covered:
        raise Incomplete("split availability samples do not resolve the two-second bound")


def autosplit(probe, storage, scenario, trial):
    from concurrent.futures import ThreadPoolExecutor
    import threading
    from probes import enc

    before = probe.table()
    shard = before["shards"][len(before["shards"]) // 2]
    base = scoped_key(probe, shard, f"split-{scenario}-{trial}")
    keys = [base + index.to_bytes(2, "big") for index in range(16)]
    value = b"x" * ((1 << 20) if scenario == "size_trigger" else 3)
    present = {}
    writes = []
    stop = threading.Event()
    available = {enc(k): [] for k in (keys[0], keys[-1])}
    tables = []
    storage.events.append({"split_samples": tables, "availability": available, "split_writes": writes})
    stop_tables = threading.Event()
    config = probe.inv["config"]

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

    def sample(key):
        rows = available[enc(key)]
        while not stop.is_set():
            row = {"start_ns": time.monotonic_ns()}
            reply = _recovery_get(probe, storage, key)
            row.update(end_ns=time.monotonic_ns(), status=reply.status if reply is not None else "unknown")
            rows.append(row)
            if reply is not None:
                require(reply.ok and reply["Value"] == value and reply["Version"] == present[key],
                        "split probe read a missing or changed value")
            stop.wait(.025)

    def store(key):
        present[key] = prepared(probe, storage, key, value, "split fixture set")["Version"]
        writes.append({"key": enc(key), "bytes": len(key) + len(value), "end_ns": time.monotonic_ns()})

    # Establish endpoints of the populated key interval before either trigger.
    store(keys[0])
    store(keys[-1])
    sampling_start = time.monotonic_ns()
    with ThreadPoolExecutor(max_workers=3) as pool:
        readers = [pool.submit(sample, key) for key in (keys[0], keys[-1])]
        watcher = pool.submit(watch_tables)
        try:
            for key in keys[1:-1]:
                store(key)
            if scenario == "hot_trigger":
                def hammer(end):
                    completions = []

                    def received(reply):
                        completions.append((time.monotonic_ns(), reply.status))
                        if reply.ok:
                            require(reply["Value"] == value and reply["Version"] == present[keys[0]],
                                    "hot read returned incorrect data")

                    with probe.conn() as conn:
                        while time.monotonic_ns() < end:
                            conn.pipeline([("GET", {"Key": keys[0]}, ())] * 16, observe=received)
                    return completions

                seconds = config["split_hot_seconds"]
                start = time.monotonic_ns()
                end = start + (seconds + 2) * 1_000_000_000
                with ThreadPoolExecutor(max_workers=8) as clients:
                    counts = list(clients.map(hammer, [end] * 8))
                storage.events.append({"hot_completion_batches": counts, "start_ns": start, "end_ns": end})
                trigger, buckets = hot_trigger(counts, start, end, config["split_ops_per_second"], seconds)
                storage.events.append({"hot_successes_by_second": buckets})
            else:
                trigger = size_trigger(writes, config["split_bytes"])
            storage.events.append({"split_trigger_ns": trigger})
            deadline = trigger + 35_000_000_000
            stop_tables.set()
            watcher.result()
            while True:
                after = read_table()
                if after is not None and not any(row["id"] == shard["id"] for row in after["shards"]):
                    break
                if tables[-1]["start_ns"] > deadline:
                    break
                time.sleep(min(.05, max(0, deadline - time.monotonic_ns()) / 1e9))
            first_publication = split_deadline(tables, shard["id"], trigger)
            published = tables[-1]["end_ns"]
            storage.events.append({"first_split_ns": first_publication, "availability_until_ns": published})

            def both_available():
                for future in readers:
                    if future.done():
                        future.result()
                return all(any(r["start_ns"] >= published and r["status"] == "OK" for r in reversed(rows))
                           for rows in available.values())

            wait_until(both_available, 5, "no successful sample on both sides after split publication")
        finally:
            stop_tables.set()
            stop.set()
            watcher.result()
            for future in readers:
                future.result()
    storage.events.append({"before": before, "after": after})
    splits, leaves = split_history(before, shard, tables, probe.node_by_id)
    storage.events.append({"split_transitions": splits})
    for rows in available.values():
        availability_window(rows, sampling_start, published)
    for key, version in present.items():
        acknowledged(probe, storage, key, value, version)
    for key in present:
        result = record_call(storage.events, "DELETE", key, b"", lambda: probe.call("DELETE", {"Key": key}))
        require(result is not None and result.ok, "split fixture cleanup")
    return {"scenario": scenario, "children": splits[0]["children"], "final_children": leaves,
            "samples": sum(map(len, available.values())), "records": len(present)}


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


def clock_progress(probe, storage, shard, leader, phase, minimum=1):
    """Confirm the control view and each voter's own applied and commit positions."""
    from probes import http

    progress = VoterProgress(shard, leader, minimum)

    def sample():
        table = next(row for row in probe.table()["shards"] if row["id"] == shard["id"])
        record = {"clock_progress": phase, "table": table, "at_ns": time.monotonic_ns(), "views": {}}
        storage.events.append(record)
        if table["leader"] != leader or set(table["replicas"]) != set(shard["replicas"]):
            return None
        for role in shard["replicas"]:
            code, view = http(data_endpoint(probe, role, "admin"),
                              f"/admin/v1/cluster?shard_id={shard['id']}", timeout=2)
            record["views"][role] = {"http": code, "view": view, "at_ns": time.monotonic_ns()}
            if code != 200 or view["leader"] != leader:
                return None
        return progress.observe(record)

    try:
        return wait_until(sample, SETUP_S, "per-voter clock handoff progress", strict=True)
    except Violation:
        raise
    except AssertionError as error:
        raise Incomplete("could not establish clock handoff progress") from error


def clock_handoff(probe, storage, shard, target, observer, key, *, monitor=None, offset=0):
    """Check both TTL guarantees on the skewed replica after a real handoff."""
    from probes import transfer_leader
    from shard_state import ttl_verdict
    if target == shard["leader"]:
        transfer_leader(probe, shard, target=observer, record=storage.events.append, clock_fault=True)
    ttl = 10_000
    put = record_call(storage.events, "PUT", key, b"handoff", lambda: probe.call(
        "PUT", {"Key": key, "Value": b"handoff", "TtlMs": ttl}, ["TTL"]))
    prerequisite(put is not None and put.ok, "clock handoff TTL setup")
    written = storage.events[-1]
    written["ttl_ms"] = ttl
    if monitor:
        source = observer if target == shard["leader"] else shard["leader"]
        commit = clock_progress(probe, storage, shard, source, "before transfer")
    transfer_leader(probe, shard, target=target, record=storage.events.append, clock_fault=True)
    addr = data_endpoint(probe, target)
    if monitor:
        clock_progress(probe, storage, shard, target, "after transfer", commit)
        monitor.readback(written, direct=addr)
        monitor.observe("skewed leader", offset)
    phases = []
    with probe.conn(addr) as conn:
        for at in (written["start_ns"] + (ttl - 170) * 1_000_000,
                   written["start_ns"] + (ttl - 110) * 1_000_000,
                   written["end_ns"] + (ttl + 100) * 1_000_000):
            time.sleep(max(0, at - time.monotonic_ns()) / 1e9)
            result = record_call(storage.events, "GET", key, b"", lambda: conn.get(key))
            row = storage.events[-1]
            row["address"] = addr
            prerequisite(result is not None and result.status in ("OK", "NOT_FOUND"),
                         "missing direct handoff read")
            phases.append(ttl_verdict(written, row))
            row["clock_handoff"] = phases[-1]
    prerequisite("early" in phases[:-1] and phases[-1] == "late", "missed handoff TTL precision window")


def restart_clock_node(probe, storage, role):
    from probes import http
    receipt = {"clock_restart": role, "start_ns": time.monotonic_ns(), "probes": []}
    storage.events.append(receipt)
    wait_until(lambda: storage.restart(role), 10, f"restart on {role}")
    receipt["end_ns"] = time.monotonic_ns()
    address = data_endpoint(probe, role, "admin")

    def ready():
        sample = {"start_ns": time.monotonic_ns(), "http": None}
        receipt["probes"].append(sample)
        try:
            sample["http"] = http(address, "/readyz", timeout=.4)[0]
        finally:
            sample["end_ns"] = time.monotonic_ns()
        return sample["http"] == 200

    try:
        wait_until(ready, 15, f"replay/readiness on {role}")
    except AssertionError as error:
        raise Incomplete("missed 15 s readiness observation under clock skew") from error
    restart_verdict(receipt)


def replication(probe, storage, scenario, trial):
    from concurrent.futures import ThreadPoolExecutor
    from model import check_history
    from probes import enc, http

    clock_fault = scenario in CLOCK_OFFSETS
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
        deadline_key = key + b"-deadline"
        initial = prepared(probe, storage, deadline_key, b"initial", "deadline baseline")

        def get(k, direct):
            if direct is None:
                return _recovery_get(probe, storage, k)
            with probe.conn(direct) as conn:
                return record_call(storage.events, "GET", k, b"", lambda: conn.get(k))

        monitor = ServiceClock(storage, clock_role, data_endpoint(probe, clock_role, "admin"),
                               deadline_key, b"initial", initial["Version"], get, probe.seed)
        monitor.observe("baseline", 0)
        restored = False
        ttl = key + b"ttl"
        from shard_state import ttl_verdict

        def before_shift():
            # Keep the short TTL window free of process queries and the
            # independent admission series. The offset changes after PUT ACK.
            nonlocal written
            ttl_response = record_call(storage.events, "PUT", ttl, b"clock-scope", lambda: probe.call(
                "PUT", {"Key": ttl, "Value": b"clock-scope", "TtlMs": 900}, ["TTL"]))
            prerequisite(ttl_response is not None and ttl_response.ok, "skew TTL fixture not stored")
            written = storage.events[-1]
            written["ttl_ms"] = 900

        written = None
    try:
        if clock_fault:
            offset = CLOCK_OFFSETS[scenario]
            storage.clock(clock_role, offset, before_shift=before_shift)
            expires = written["end_ns"] + 1_000_000_000
            early = _recovery_get(probe, storage, ttl)
            prerequisite(early is not None and ttl_verdict(written, storage.events[-1]) == "early",
                         "missed the short-TTL live interval")
            monitor.observe("before burst", offset)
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
            time.sleep(max(0, expires - time.monotonic_ns()) / 1e9)
            late = _recovery_get(probe, storage, ttl)
            prerequisite(late is not None and ttl_verdict(written, storage.events[-1]) == "late",
                         "missed the short-TTL expiry interval")
            monitor.observe("after burst", offset)
            clock_handoff(probe, storage, shard, clock_role, observer, key + b"-handoff",
                          monitor=monitor, offset=offset)
            # Restart the skewed member as a follower. Confirm its new identity
            # and the previous write before any fresh admission can mask loss.
            from probes import transfer_leader
            source = observer if clock_role == leader else leader
            transfer_leader(probe, shard, target=source, record=storage.events.append, clock_fault=True)
            previous = clock_progress(probe, storage, shard, source, "before restart")
            stop_voters(storage, [clock_role])
            restart_clock_node(probe, storage, clock_role)
            clock_progress(probe, storage, shard, source, "after restart", previous)
            monitor.readback(storage.events[-1], direct=data_endpoint(probe, source))
            monitor.observe("skewed restart", offset, restarted=True)
            clock_handoff(probe, storage, dict(shard, leader=source), clock_role, source,
                          key + b"-restart", monitor=monitor, offset=offset)
            storage.clock(clock_role, 0)
            restored = True
            monitor.observe("restored", 0)
    finally:
        if clock_fault:
            monitor.close()
            if not restored:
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
    return {"scenario": scenario, "history": verdict, "faulted_role": clock_role if clock_fault else leader,
            "leader_views": len(peers)}


def catchup_sample(probe, storage, sid, target, expected, deadline):
    """Bracket the target's own applied index with a stable leader view."""
    from probes import http
    from urllib.parse import quote
    sample = {"catchup_target": target, "shard_id": sid, "deadline_ns": deadline, "views": []}
    storage.events.append(sample)

    def read(role):
        start = time.monotonic_ns()
        if start >= deadline:
            return None
        status, view = http(data_endpoint(probe, role, "admin"), "/admin/v1/cluster?shard_id=" + quote(sid),
                            timeout=min(2, (deadline - start) / 1e9))
        end = time.monotonic_ns()
        sample["views"].append({"role": role, "start_ns": start, "end_ns": end, "status": status, "view": view})
        if status == 200 and end <= deadline and view["shard_id"] == sid:
            roster = [entry["id"] for entry in view["members"]]
            if len(roster) == len(expected) and set(roster) == expected:
                return view

    def local_index(view, role):
        return next(int(entry["applied_index"]) for entry in view["members"] if entry["id"] == role)

    first = read(target)
    if not first or first["leader"] not in expected:
        return None
    leader = first["leader"]
    if leader == target:
        # A stale local leader cannot corroborate its own leadership.
        if not any((peer := read(other)) and peer["leader"] == target for other in sorted(expected - {target})):
            return None
    before = read(leader)
    local = read(target)
    after = read(leader)
    if not all(view and view["leader"] == leader for view in (before, local, after)):
        return None
    sample["leader_applied"] = local_index(after, leader)
    sample["target_applied"] = local_index(local, target)
    if sample["target_applied"] > 0 and abs(sample["leader_applied"] - sample["target_applied"]) <= 1000:
        return local
    return None


def verify_member_data(probe, storage, shard, target, records):
    """After catching up, exercise the receiving voter without a surviving router."""
    from probes import transfer_leader
    transfer_leader(probe, shard, target=target, record=storage.events.append)
    addr = data_endpoint(probe, target)
    for key, value, version in records:
        def direct():
            with probe.conn(addr) as conn:
                return conn.get(key)
        row = record_call(storage.events, "GET", key, b"", direct)
        storage.events[-1]["address"] = addr
        if row is not None and row.status == "NOT_LEADER":
            transfer_leader(probe, shard, target=target, record=storage.events.append)
            row = record_call(storage.events, "GET", key, b"", direct)
            storage.events[-1]["address"] = addr
        require(row is not None and row.ok and row["Value"] == value and row["Version"] == version,
                "incoming voter did not serve acknowledged data")


def membership(probe, storage, scenario, trial, *, isolated=False):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from urllib.parse import quote
    from probes import http

    selected = probe.table()["shards"][-1]
    key = scoped_key(probe, selected, f"membership-{scenario}")
    baseline = prepared(probe, storage, key, b"preserve", "membership ledger setup")
    shard = find_shard(probe, key)
    leader = shard["leader"]
    followers = [role for role in shard["replicas"] if role != leader]
    candidates = [node for node in probe.table()["nodes"]
                  if node["id"] not in shard["replicas"] and node["state"] != "retired"]
    # A stable replacement needs an active destination. An add alone can use the spare.
    prefer_spare = scenario == "add" and any(n["state"] == "spare" for n in candidates)
    spare = next(node["id"] for node in candidates if node["state"] == ("spare" if prefer_spare else "active"))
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
        timeout = 8 if method == "POST" else 10
        begin = time.monotonic_ns()
        code, result = http(addr, members + suffix + query, method, body, timeout=timeout)
        end = time.monotonic_ns()
        storage.events.append({"method": method, "role": name, "response": result, "status": code,
                               "start_ns": begin, "end_ns": end})
        require(code == 200 and end - begin <= timeout * 1_000_000_000,
                f"membership {method} {name} returned {code} or missed its deadline")
        return end

    during = []
    records = [(key, b"preserve", baseline["Version"])]
    expected = set(shard["replicas"])
    try:
        if scenario == "catchup":
            fallen = followers[0]
            stop_voters(storage, [fallen])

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
            since = time.monotonic_ns()
            healthy = fallen
            fallen = None
            version, index = max(writes)
            records = [(key, str(index).encode(), version)]
        elif scenario == "replace_failed":
            fallen, healthy = followers[0], spare
            stop_voters(storage, [fallen])
            expected.remove(fallen)
            expected.add(spare)
            stop, began, acknowledged_while_down = Event(), Event(), Event()

            def write_during_change():
                index = 0
                while not stop.is_set():
                    k = key + b"-during-" + str(index).encode()
                    value = str(index).encode()
                    begun = time.monotonic_ns()
                    began.set()
                    response = _try_write(probe, storage, k, value, addr=router)
                    if response is not None:
                        during.append((k, value, response["Version"]))
                        if begun >= removed:
                            acknowledged_while_down.set()
                    index += 1
                    stop.wait(.02)

            removed = float("inf")
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(write_during_change)
                try:
                    prerequisite(began.wait(1), "replacement traffic never started")
                    removed = change("DELETE", fallen)
                    # Leave both surviving voters available. An acknowledgment in
                    # this interval must survive admission of the new member.
                    between_changes = acknowledged_while_down.wait(1)
                    since = change("POST", spare)
                finally:
                    stop.set()
                    future.result()
            records.extend(during)
        else:
            since = change("POST", spare)
            healthy = spare
            expected.add(spare)
            if scenario == "remove_leader":
                change("DELETE", leader)
                expected.remove(leader)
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
        deadline = since + 30_000_000_000

        def catchup():
            return wait_until(lambda: catchup_sample(probe, storage, shard["id"], healthy, expected, deadline),
                              (deadline - time.monotonic_ns()) / 1e9, "new or lagged voter did not catch up")

        if scenario == "add":
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(catchup)
                rows = prompt_calls(probe, storage, probe.e["kv"][:1] * 50, key, ("GET", "GET"))
                final = future.result()
            require_served(rows)
        else:
            final = catchup()
        for record in records:
            acknowledged(probe, storage, *record, addr=router)
        if scenario in ("replace_failed", "catchup"):
            def published():
                published_shard = find_shard(probe, key)
                return published_shard if set(published_shard["replicas"]) == expected else None

            current = published()
            require(current is not None, "stable membership disagrees with the published shard table")
            verify_member_data(probe, storage, current, healthy, records)
        if scenario == "remove_leader":
            require(leader not in [node["id"] for node in final["members"]], "removed leader remains a member")
        if scenario == "replace_failed":
            prerequisite(between_changes, "no acknowledged write on the two surviving voters before replacement")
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
