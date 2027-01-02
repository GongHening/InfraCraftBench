"""Audit real SDK attempts across control split/move using relay wire bytes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
import threading
from pathlib import Path
import time

from model import Incomplete, require
from probes import SCHEMA, check_children, dec, enc, plan_split_fixture, split_fixture_epoch, validate_table
from sdk_isolation import Adapter
import wire


class MigrationAdapter(Adapter):
    """Give each adapter its own observable path to the actual control services."""

    def __init__(self, executable, endpoints, directory):
        self.resources = ExitStack()
        self.refreshes = []
        try:
            addresses = [self.forward(address) for address in endpoints["services"]["control"]]
            super().__init__(executable, {"services": dict(endpoints["services"], control=addresses)}, directory)
        except BaseException:
            self.resources.close()
            raise

    def forward(self, address):
        refreshes = self.refreshes

        class Monitor(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                if self.path != "/admin/v1/shards":
                    self.send_error(404)
                    return
                row = {"control": address, "start_ns": time.monotonic_ns()}
                refreshes.append(row)
                upstream = http.client.HTTPConnection(address, timeout=5)
                try:
                    upstream.request("GET", self.path)
                    response = upstream.getresponse()
                    payload = response.read((2 << 20) + 1)
                    if len(payload) > 2 << 20:
                        self.send_error(502)
                        return
                    row.update(status=response.status, end_ns=time.monotonic_ns())
                    if response.status == 200:
                        row["epoch"] = json.loads(payload)["epoch"]
                    self.send_response(response.status)
                    self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                finally:
                    upstream.close()

        server = ThreadingHTTPServer(("0.0.0.0", 0), Monitor)
        self.resources.callback(server.server_close)
        threading.Thread(target=server.serve_forever, args=(.05,), daemon=True).start()
        self.resources.callback(server.shutdown)
        return f"{socket.gethostbyname(socket.gethostname())}:{server.server_port}"

    def close(self):
        try:
            super().close()
        finally:
            self.resources.close()


def audit_refresh(outcomes, refreshes, returned):
    stale = [i for i, row in enumerate(outcomes[:-1]) if row["status"] == "WRONG_SHARD"]
    require(stale, "former voter did not report WRONG_SHARD to this client")
    first = outcomes[stale[0]]["response_ns"]
    require(first <= outcomes[-1]["response_ns"] <= returned <= first + 2_000_000_000,
            "route refresh exceeded two seconds")
    for i in stale:
        failure, retry = outcomes[i], outcomes[i + 1]
        observed = [int(row["epoch"]) for row in refreshes if row.get("status") == 200
                    and failure["response_ns"] <= row["start_ns"] <= row["end_ns"] <= retry["at_ns"]]
        require(observed and max(observed) >= failure["wrong_epoch"],
                "WRONG_SHARD did not refresh this client's route before retry")
        require((not retry["route"] and retry["epoch"] is None)
                or (retry["route"] and retry["epoch"] is not None and retry["epoch"] >= max(observed)),
                "SDK did not use the refreshed epoch")


def audit(rows, session, reported, refreshes, returned):
    requests, replies, routes = [], {}, {}
    for row in rows:
        if "frame" not in row:
            continue
        frame, consumed = wire.split_frame(SCHEMA, dec(row["frame"]))
        require(consumed == len(dec(row["frame"])), "wire capture truncated")
        if frame.opcode == (SCHEMA.opcode["HELLO"] | 128) and row["direction"] == "outbound":
            hello = SCHEMA.parse_response(frame)
            if hello.ok:
                routes[row["role"], row["stream"]] = bool(hello["Capabilities"] & SCHEMA.caps_mask(["ROUTE"]))
            continue
        if frame.opcode not in (SCHEMA.opcode["PUT"], SCHEMA.opcode["PUT"] | 128):
            continue
        identity = row["role"], row["stream"], frame.request_id
        if row["direction"] == "outbound":
            replies[identity] = row["at_ns"], SCHEMA.parse_response(frame)
            continue
        flags = SCHEMA.flag_names("PUT", frame.flags)
        fields, used = SCHEMA.decode_fields(SCHEMA.messages["PUT"]["request"]["fields"], frame.body, flag_names=flags)
        if str(fields.get("ClientId")) == session["client_id"]:
            require(used == len(frame.body), "wire request has extra data")
            require(fields["Key"] == dec(session["key"]) and fields["Value"] == dec(session["value"])
                    and fields["Seq"] == 1 and fields["ExpectedVersion"] == 0,
                    "SDK retry changed logical arguments")
            requests.append((row["at_ns"], identity, fields.get("RouteEpoch")))
    requests.sort()
    outcomes = []
    for stamp, identity, epoch in requests:
        if identity not in replies:
            continue
        response_ns, reply = replies[identity]
        if identity[:2] not in routes:
            raise Incomplete("missing HELLO response for SDK wire stream")
        outcomes.append({"at_ns": stamp, "response_ns": response_ns, "role": identity[0], "epoch": epoch,
                         "route": routes[identity[:2]],
                         "status": reply.status, "version": reply.fields.get("Version"),
                         "wrong_epoch": reply.fields.get("Epoch")})
    require(len(requests) == len(outcomes) == reported + 1 and 2 <= reported <= 4,
            "reported SDK attempts disagree with real wire capture")
    require(outcomes[0]["status"] == outcomes[-1]["status"] == "OK" and
            outcomes[0]["version"] == outcomes[-1]["version"] == 1, "session response changed after move")
    require(all(row["status"] in ("NOT_LEADER", "WRONG_SHARD", "OVERLOADED", "TIMEOUT", "UNAVAILABLE")
                for row in outcomes[1:-1]), "nonretryable or missing stale route response")
    require(outcomes[1]["role"] == outcomes[0]["role"] and outcomes[-1]["role"] != outcomes[0]["role"],
            "stale router was not exercised")
    audit_refresh(outcomes, refreshes, returned)
    return outcomes


def first_writes(probe, scenario, attempt, adapters):
    """One session write and one scan page per SDK against the leader of the first shard."""
    from external import data_endpoint

    parent = probe.table()["shards"][0]
    origin = parent["leader"]
    lower = dec(parent["start_b64"])
    upper = None if parent["end_b64"] is None else dec(parent["end_b64"])
    split, keys = plan_split_fixture(lower, upper, probe.prefix + b"sdk-migration-%d" % attempt)
    require(probe.put(keys[0], b"left").ok, "first-page sentinel rejected")
    fixture = {"parent": parent, "origin": origin, "split": split,
               "start": enc(keys[0]), "end": enc(keys[-1] + b"\x00"), "sessions": {}}
    sessions = fixture["sessions"]
    namespace = (0 if scenario == "move_partition" else 1 << 20) + (attempt << 21)
    endpoints = dict(probe.e, kv=[data_endpoint(probe, origin)])
    manifest = json.loads(Path("/app/.idd-build/sdk/manifest.json").read_text())["sdks"]
    for i, row in enumerate(manifest):
        language = row["language"]
        adapter = MigrationAdapter(Path("/app/.idd-build") / row["executable"], {"services": endpoints}, Path("/tmp"))
        adapters[language] = adapter
        require(adapter.request({"cmd": "hello"})["lang"] == language, "SDK language")
        reply = adapter.request({"cmd": "connect", "config": {"max_retries": 3, "timeout_ms": 4000}})
        require(reply["result"] == "ok", "SDK client did not connect")
        args = {"key": enc(keys[4 + i]), "value": enc(b"\x00\xff" + language.encode()), "expected_version": "0",
                "client_id": str((1 << 60) + namespace + 10 * probe.seed + i), "seq": "1"}
        sessions[language] = {"args": args}
        response = adapter.request({"cmd": "op", "id": 1, "op": "put", "args": args})
        sessions[language]["first"] = response
        require(response.get("value") == {"version": "1"} and response.get("attempts") == 1,
                "first SDK session write not recorded")
    for language, adapter in adapters.items():
        reply = adapter.request({"cmd": "op", "id": 2, "op": "scan",
                                 "args": {"start": fixture["start"], "end": fixture["end"], "limit": 1, "cursor": ""}})
        sessions[language]["scan_first"] = reply
        require(reply.get("value", {}).get("cursor"), "opaque cursor was not saved")
    return fixture


def close_all(adapters):
    for adapter in adapters.values():
        adapter.close()
    adapters.clear()


def prepare(probe, storage, scenario, adapters):
    """The first writes must reach the leader directly; repeat them if the shard changed its leader meanwhile."""
    for attempt in range(3):
        before = probe.table()["shards"][0]["leader"]
        try:
            return first_writes(probe, scenario, attempt, adapters)
        except (AssertionError, OSError) as error:
            time.sleep(1)       # an election reaches the shard table with a delay
            after = probe.table()["shards"][0]["leader"]
            storage.events.append({"sdk_preparation_error": repr(error), "leader_before": before, "leader_after": after})
            if before == after or attempt == 2:
                raise
            close_all(adapters)


def partition_witness(edges, grants, effects, accepted, done, checked):
    for edge in edges:
        until = accepted
        for grant in grants:
            if (grant["source"], grant["role"]) == edge and grant["mode"] == "drop":
                if grant["start_ns"] > until:
                    break
                until = max(until, grant["until_ns"])
        if until < checked:
            raise Incomplete(f"move partition on {edge} did not cover placement and data verification")
    if not any((row.get("source"), row.get("role")) in edges and row["kind"] in ("reject", "close", "drop")
               and accepted <= row["at_ns"] <= done for row in effects):
        raise Incomplete("partitioned move had no blocked peer traffic during the accepted operation")


@contextmanager
def move_partition(storage, edges):
    """Renew bounded rules until ownership and migrated data have both been observed."""
    if not edges:
        yield []
        return
    stop = threading.Event()
    grants = []

    def renew():
        while not stop.wait(4):
            grants.extend(storage.links(edges, "drop", 8000))

    try:
        grants.extend(storage.links(edges, "drop", 8000))
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(renew)
            try:
                yield grants
            finally:
                stop.set()
                future.result()
    finally:
        storage.links(edges, "healthy")


def collect_migration(probe, storage, scenario):
    if not storage.relay_tokens:
        raise Incomplete("SDK migration requires independently captured private relay")
    adapters = {}
    sessions = {}
    for role in storage.relay_tokens:
        storage.relay(role, "/trace", {"active": True})
    try:
        fixture = prepare(probe, storage, scenario, adapters)
        parent, origin, split, sessions = (fixture[name] for name in ("parent", "origin", "split", "sessions"))
        start, end = fixture["start"], fixture["end"]
        original = probe.table()
        epoch = split_fixture_epoch(original, parent)
        split_result = probe.mutate(f"/admin/v1/shards/{parent['id']}/split",
                                   {"split_key_b64": enc(split), "expected_epoch": epoch}, timeout=35)
        table = probe.table()
        validate_table(table, probe.node_by_id)
        child = next(row for row in table["shards"] if dec(row["start_b64"]) == split)
        left = next(row for row in table["shards"] if row["end_b64"] == enc(split))
        check_children(original, parent, left, child)
        require(origin in child["replicas"], "stale origin was not a child member")
        target = next(row["id"] for row in table["nodes"] if row["state"] == "active" and
                      row["id"] not in child["replicas"] and len({probe.node_by_id[x]["zone"] for x in child["replicas"]
                      if x != origin} | {probe.node_by_id[row["id"]]["zone"]}) >= 2)
        edges = []
        if scenario == "move_partition":
            followers = [role for role in child["replicas"] if role != child["leader"]]
            disconnected = next(role for role in followers if role != origin)
            edges = [(disconnected, child["leader"]), (child["leader"], disconnected)]
        with move_partition(storage, edges) as grants:
            operation = probe.admit(f"/admin/v1/shards/{child['id']}/move",
                                    {"from": origin, "to": target, "expected_epoch": table["epoch"]})
            accepted = time.monotonic_ns()
            storage.events.append({"split": split_result, "move_admission": operation, "before": table,
                                   "accepted_ns": accepted})
            move = probe.wait_op(operation, 40, accepted_ns=accepted)
            done = time.monotonic_ns()
            current = probe.table()
            validate_table(current, probe.node_by_id)
            moved = next(row for row in current["shards"] if row["id"] == child["id"])
            require(set(moved["replicas"]) == (set(child["replicas"]) - {origin}) | {target}
                    and int(current["epoch"]) > int(table["epoch"]), "placement did not move to distinct voter")
            if edges:
                for session in sessions.values():
                    args = session["args"]
                    read = probe.get(dec(args["key"]))
                    require(read.ok and read["Value"] == dec(args["value"]) and read["Version"] == 1,
                            "migrated data unavailable before partition healed")
                checked = time.monotonic_ns()
                faults = [row for role in {t for _, t in edges}
                          for row in storage.relay(role, f"/events?since_ns={accepted}", record=False)
                          if (row.get("source"), row.get("role")) in edges]
                storage.events.append({"move_grants": grants, "move_effects": faults, "done_ns": done,
                                       "checked_ns": checked, "current": current})
                partition_witness(edges, grants, faults, accepted, done, checked)
        expected = {session["args"]["key"]: session["args"]["value"] for session in sessions.values()}

        def replay(language):
            adapter = adapters[language]
            entry = sessions[language]
            args = entry["args"]
            entry["replay"] = adapter.request({"cmd": "op", "id": 3, "op": "put", "args": args})
            entry["returned_ns"] = time.monotonic_ns()
            entry["refreshes"] = adapter.refreshes
            require(entry["replay"].get("value") == {"version": "1"}, "SDK session result changed")
            cursor = entry["scan_first"]["value"]["cursor"]
            obtained = []
            for count in range(50):
                reply = adapter.request({"cmd": "op", "id": 4 + count, "op": "scan",
                    "args": {"start": start, "end": end, "limit": 8, "cursor": cursor}})
                require(reply["result"] == "ok", "SDK cursor no longer usable")
                obtained.extend(reply["value"]["entries"])
                cursor = reply["value"]["cursor"]
                if not cursor:
                    break
            entry["cursor_rows"] = obtained
            keys = [dec(row["key"]) for row in obtained]
            require(not cursor and keys == sorted(set(keys)), "SDK cursor repeats or drops ordering")
            actual = {row["key"]: row["value"] for row in obtained if row["key"] in expected}
            require(actual == expected, "SDK cursor omitted migrated records")
            return entry["replay"]["attempts"]
        with ThreadPoolExecutor(max_workers=3) as pool:
            reported = dict(zip(adapters, pool.map(replay, adapters), strict=True))
        frames = [row for role in storage.relay_tokens for row in storage.relay(role, "/trace")]
        for language, session in sessions.items():
            session["wire_attempts"] = audit(frames, session["args"], reported[language],
                                             session["refreshes"], session["returned_ns"])
        return {"scenario": scenario, "move": move, "completed_languages": sorted(sessions)}
    finally:
        storage.events.append({"sdk_sessions": sessions})
        close_all(adapters)
        for role in storage.relay_tokens:
            storage.relay(role, "/trace", {"active": False})
