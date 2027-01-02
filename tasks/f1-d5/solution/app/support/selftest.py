# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Black-box checks for a fresh deployment, using its published services only."""

import argparse
from base64 import b64decode, b64encode
import http.client
import json
from pathlib import Path
import re
import signal
import time
from urllib.parse import quote
import xml.etree.ElementTree as ET

import kvp


def require(ok, detail):
    if not ok:
        raise AssertionError(detail)


def expect(reply, status="OK", **fields):
    require(reply.status == status, f"expected {status}, received {reply.status}")
    require(reply.version == 1 and reply.flags == 0, "invalid response header")
    for name, value in fields.items():
        require(reply[name] == value, f"unexpected {name} in {reply.message} response")
    return reply


def request(address, path, body=None, timeout=5):
    conn = http.client.HTTPConnection(address, timeout=timeout)
    try:
        payload = None if body is None else json.dumps(body)
        conn.request("GET" if body is None else "POST", path, payload, {"Content-Type": "application/json"})
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def read(address, path):
    status, data = request(address, path)
    require(status == 200, f"GET {path} returned {status}")
    return json.loads(data)


def shard_for(table, key):
    for shard in table["shards"]:
        end = shard["end_b64"]
        if b64decode(shard["start_b64"]) <= key and (end is None or key < b64decode(end)):
            return shard
    raise AssertionError(f"no owner for {key!r}")


def metric(address, name, **labels):
    status, data = request(address, "/metrics")
    require(status == 200, "metrics unavailable")
    values = []
    for line in data.decode().splitlines():
        if line.startswith((name + " ", name + "{")) and dict(re.findall(r'(\w+)="([^"]*)"', line)) == labels:
            values.append(float(line.split()[-1]))
    require(len(values) == 1, f"expected one {name} sample with labels {labels}")
    return values[0]


class Checks:
    def __init__(self, endpoints, schema):
        self.ep = endpoints
        self.schema = schema

    def connect(self, index=0):
        return kvp.connect(self.schema, self.ep["kv"][index], timeout=5)

    def table(self):
        return read(self.ep["control"][0], "/admin/v1/shards")

    def admin(self, table, node):
        data = next(row["kv"] for row in table["nodes"] if row["id"] == node)
        return self.ep["admin"][self.ep["data"].index(data)]


class Wire(Checks):
    def hello_pipeline(self):
        for addr in self.ep["kv"]:
            with kvp.Conn(self.schema, addr, timeout=5) as client:
                client.send(self.schema.request("HELLO", 200, {
                    "MinVersion": 1, "MaxVersion": 1, "Capabilities": (1 << 63) | 31,
                    "ClientName": b"selftest",
                }))
                hello = expect(client.recv_response(), Version=1, Capabilities=31, MaxFrameBytes=2097152)
                require(hello.request_id == 200 and hello.opcode == 0x81, "wrong HELLO header")
                replies = client.pipeline([("PING", {}, ())] * 128)
                for reply in replies:
                    expect(reply)
                    require(reply.opcode == 0x82, "wrong PING response opcode")
                client.send(self.schema.frame(0x7f, 300))
                reply = expect(client.recv_response(), "UNSUPPORTED")
                require(reply.request_id == 300 and reply.opcode == 0xff, "wrong error header")
                expect(client.ping())

    def framing(self):
        addr = self.ep["kv"][0]
        with kvp.Conn(self.schema, addr) as client:
            expect(client.ping(), "BAD_REQUEST")
            require(client.wait_closed(2), "first frame was not HELLO but connection stayed open")
        with kvp.Conn(self.schema, addr) as client:
            expect(client.hello(min_version=2, max_version=2), "UNSUPPORTED")
            require(client.wait_closed(2), "unsupported version did not close the connection")
        for frame in (self.schema.frame(2, 1, magic=0), self.schema.frame(2, 1, length_value=13)):
            with kvp.Conn(self.schema, addr) as client:
                client.send(frame)
                require(client.wait_closed(2), "invalid framing did not close the connection")
        with self.connect() as client:
            client.send(self.schema.frame(2, 10, bytes(2097152 - 14)))
            expect(client.recv_response(), "BAD_REQUEST")
            client.send(self.schema.frame(2, 11, length_value=2097153))
            reply = expect(client.recv_response(2), "FRAME_TOO_LARGE")
            require(reply.request_id == 11 and client.wait_closed(2), "oversize handling")
            with self.connect(1) as other:
                expect(other.ping())

    def validation(self):
        with kvp.connect(self.schema, self.ep["kv"][0], caps=[]) as client:
            expect(client.scan(), "UNSUPPORTED")
            expect(client.put(b"x", b"y", ttl_ms=1000), "UNSUPPORTED")
            expect(client.ping())
        with self.connect() as client:
            expect(client.get(b""), "BAD_REQUEST")
            expect(client.put(b"x", b"y", ttl_ms=0), "BAD_REQUEST")
            expect(client.delete(b"x", session=(0, 1)), "BAD_REQUEST")
            expect(client.hello(), "BAD_REQUEST")
            expect(client.put(b"k" * 1025, b"v"), "KEY_TOO_LARGE")
            expect(client.put(b"x", bytes(1048577)), "VALUE_TOO_LARGE")
            expect(client.get(b"x"), "NOT_FOUND")


class State(Checks):
    def competing_creates(self):
        with self.connect() as client:
            key = b"\x80\x00\xffcas"
            values = [bytes([i]) for i in range(12)]
            replies = client.pipeline([
                ("PUT", {"Key": key, "Value": value, "ExpectedVersion": 0}, ("CONDITIONAL",))
                for value in values
            ])
            winners = [i for i, reply in enumerate(replies) if reply.ok]
            require(len(winners) == 1, "conditional create must have exactly one winner")
            for i, reply in enumerate(replies):
                if i in winners:
                    expect(reply, Version=1)
                else:
                    expect(reply, "VERSION_MISMATCH")
            expect(client.get(key), Version=1, Value=values[winners[0]])

    def retained_results(self):
        key = b"\x00\x80retained"
        cid = (1 << 64) - 1
        with self.connect() as client, self.connect(1) as other:
            expect(client.put(key, b"\xff", expected=0, session=(cid, 1)), Version=1)
            expect(other.put(key, b"wrong", expected=0, session=(cid, 2)), "VERSION_MISMATCH")
            expect(client.delete(key, expected=1, session=(cid, 3)), Version=2)
            expect(other.get(key), "NOT_FOUND")
            expect(other.delete(key), "NOT_FOUND")
            expect(client.put(key, b"wrong", expected=0, session=(cid, 2)), "VERSION_MISMATCH")
            expect(other.put(key, b"new", expected=0), Version=3)
            expect(other.put(key, b"\xff", expected=0, session=(cid, 1)), Version=1)
            expect(other.delete(key, expected=1, session=(cid, 3)), Version=2)
            expect(client.get(key), Version=3, Value=b"new")

    def expiry(self):
        key, cleared = b"expire", b"clear"
        with self.connect() as client:
            expect(client.put(cleared, b"x", ttl_ms=1000), Version=1)
            expect(client.put(cleared, b"y"), Version=2)
            sent = time.monotonic()
            expect(client.put(key, b"x", ttl_ms=1500), Version=1)
            ack = time.monotonic()
            expect(client.get(key), Version=1, Value=b"x")
            require(time.monotonic() <= sent + 1.45, "missed the early read window")
            time.sleep(max(0, ack + 1.6 - time.monotonic()))
            expect(client.get(key), "NOT_FOUND")
            expect(client.put(key, b"y", expected=0), Version=2)
            expect(client.get(cleared), Version=2, Value=b"y")


class Admin(Checks):
    def put_before(self):
        key = b"deadline"
        body = {"key_b64": b64encode(key).decode(), "value_b64": "dg=="}
        with self.connect() as client:
            expect(client.put(key, b"before"), Version=1)
            for index, deadline, expected, value in [(0, "0", "EXPIRED", b"before"),
                                                      (-1, str(2**64 - 1), "OK", b"v")]:
                status, raw = request(self.ep["admin"][index], "/admin/v1/put-before",
                                      dict(body, deadline_ns=deadline))
                require(status == 200, "deadline write refused")
                reply = json.loads(raw)
                require(reply["status"] == expected and reply["version"] == ("0" if index == 0 else "2"),
                        "deadline write result")
                require(int(reply["wall_ns"]) > 0 and int(reply["monotonic_ns"]) >= 0 and reply["pid"] > 0,
                        "missing admission clock")
                expect(client.get(key), Version=1 if index == 0 else 2, Value=value)

    def health_and_layout(self):
        for address in self.ep["admin"] + self.ep["control"]:
            for path in ("/healthz", "/readyz"):
                require(request(address, path)[0] == 200, f"{path} failed at {address}")
        previous = 0
        for addr in self.ep["control"]:
            table = read(addr, "/admin/v1/shards")
            require(int(table["epoch"]) >= previous, "catalog epoch went backwards")
            previous = int(table["epoch"])
            active = {row["id"]: row["zone"] for row in table["nodes"] if row["state"] == "active"}
            rows = sorted(table["shards"], key=lambda row: b64decode(row["start_b64"]))
            require(len(rows) >= 4 and rows[-1]["end_b64"] is None, "invalid range count or last range")
            boundary = b""
            for row in rows:
                require(b64decode(row["start_b64"]) == boundary, "gap or overlap")
                end = row["end_b64"]
                if end is not None:
                    require(b64decode(end) > boundary, "empty or inverted range")
                boundary = None if end is None else b64decode(end)
                voters = row["replicas"]
                require(len(voters) == len(set(voters)) == 3 and row["leader"] in voters, "invalid group")
                require(len({active[node] for node in voters}) >= 2, "group confined to one zone")

    def local_stats(self):
        data = self.ep["data"][0]
        admin = self.ep["admin"][0]
        with kvp.connect(self.schema, data) as client:
            expect(client.ping())
            time.sleep(2)
            stats = expect(client.stats())
            local = read(admin, "/admin/v1/stats")
            for field, key, name in (("LiveKeys", "live_keys", "kv_keys"),
                                     ("UsedBytes", "used_bytes", "kv_bytes"),
                                     ("Connections", "connections", "kv_connections")):
                require(stats[field] == int(local[key]) == metric(admin, name), f"{field} mismatch")
            require(stats["Connections"] > 0, "missing open connection")

    def leader_snapshot(self):
        key = b"\x87snapshot"
        with self.connect() as client:
            for i in range(1, 13):
                expect(client.put(key, bytes([i])), Version=i)
            for _ in range(5):
                table = self.table()
                shard = shard_for(table, key)
                admin = self.admin(table, shard["leader"])
                query = "?shard_id=" + quote(shard["id"])
                before = metric(admin, "kv_snapshots_total")
                start = time.monotonic()
                code, payload = request(admin, "/admin/v1/snapshot" + query, {}, timeout=8)
                if code == 409:
                    time.sleep(0.2)
                    continue
                require(code == 200 and time.monotonic() - start <= 8, f"snapshot HTTP {code} or late")
                index = int(json.loads(payload)["snapshot_index"])
                stored = int(read(admin, "/admin/v1/stats" + query)["snapshot_index"])
                require(stored >= index >= 12, "snapshot index behind acknowledged writes")
                require(metric(admin, "kv_snapshots_total") >= before + 1, "missing snapshot count")
                sid = shard["id"]
                require(metric(admin, "kv_cluster_is_leader", shard=sid) == 1, "missing shard leader")
                require(metric(admin, "kv_cluster_leader_changes_total", shard=sid) >= 1, "missing election")
                for voter in set(shard["replicas"]) - {shard["leader"]}:
                    require(metric(admin, "kv_replication_lag_entries", shard=sid, peer=voter) >= 0,
                            "invalid follower lag")
                expect(client.get(key), Version=12, Value=b"\x0c")
                return
            raise AssertionError("no completed snapshot")


class Shards(Checks):
    def split(self):
        self.change("split", b"\x00\xffsplit/", 35, 41)

    def move(self):
        self.change("move", b"\xff\x00move/", 40, 42)

    def change(self, kind, prefix, seconds, client_id):
        left, right = prefix + b"A", prefix + b"Z"
        pivot, removed, expiring = prefix + b"M", prefix + b"T", prefix + b"\xff"
        end = prefix + b"\xfe"
        with self.connect() as client:
            expect(client.put(left, b"a", session=(client_id, 1)), Version=1)
            expect(client.put(right, b"z", expected=0, session=(client_id, 2)), Version=1)
            expect(client.put(removed, b"gone"), Version=1)
            expect(client.delete(removed), Version=2)
            expect(client.put(expiring, b"ttl", ttl_ms=3000), Version=1)
            ack = time.monotonic()
            first = expect(client.scan(prefix, end, 1))
            require(first["Entries"] == [{"Key": left, "Version": 1, "Value": b"a"}], "first scan page")
            cursor = first["NextCursor"]
            require(cursor, "no continuation for the right-hand key")

        control = self.ep["control"][0]
        for _ in range(5):
            table = self.table()
            parent = shard_for(table, left)
            require(parent == shard_for(table, expiring), "fixture spans multiple ranges before change")
            args = {"expected_epoch": table["epoch"]}
            if kind == "split":
                args["split_key_b64"] = b64encode(pivot).decode()
            else:
                active = {row["id"]: row["zone"] for row in table["nodes"] if row["state"] == "active"}
                voters = set(parent["replicas"])
                source, dest = next((src, dst) for src in sorted(voters) for dst in sorted(active.keys() - voters)
                                    if len({active[n] for n in (voters - {src}) | {dst}}) >= 2)
                args.update({"from": source, "to": dest})
            path = "/admin/v1/shards/" + quote(parent["id"]) + "/" + kind
            status, data = request(control, path, args)
            if status != 409:
                break
            time.sleep(0.2)
        require(status == 202, f"{kind} admission returned {status}")
        deadline = time.monotonic() + seconds
        op_id = json.loads(data)["operation_id"]
        while True:
            op = read(control, "/admin/v1/operations/" + quote(op_id))
            require(op["id"] == op_id and time.monotonic() <= deadline, f"{kind} identity or deadline")
            if op["state"] == "done":
                break
            require(op["state"] == "running", f"{kind} failed")
            time.sleep(0.1)
        new = self.table()
        require(int(new["epoch"]) > int(table["epoch"]), "stale catalog after placement change")
        require(op_id in new["operations"], "operation ID missing from shard table")
        owner = shard_for(new, right)
        if kind == "split":
            low = shard_for(new, left)
            require(len({low["id"], owner["id"], parent["id"]}) == 3, "split reused IDs")
            require(low["end_b64"] == owner["start_b64"] == args["split_key_b64"], "split boundary")
            require(set(low["replicas"]) == set(owner["replicas"]) == set(parent["replicas"]), "split voters")
        else:
            require(set(owner["replicas"]) == (voters - {source}) | {dest}, "wrong move target")
            address = next(row["kv"] for row in new["nodes"] if row["id"] == source)
            require(address in self.ep["data"], "former voter has no published endpoint")
            with kvp.connect(self.schema, address) as old:
                reply = expect(old.put(right, b"misrouted"), "WRONG_SHARD")
                require(reply["Epoch"] >= int(new["epoch"]), "former voter returned a stale epoch")
                require(reply["OwnerHint"].decode() in self.ep["kv"] + self.ep["data"], "unknown owner")

        with self.connect(1) as client:
            next_page = expect(client.scan(prefix, end, 2, cursor))
            require(next_page["Entries"] == [{"Key": right, "Version": 1, "Value": b"z"}], "lost scan position")
            if next_page["NextCursor"]:
                expect(client.scan(prefix, end, 2, next_page["NextCursor"]), Entries=[], NextCursor=b"")
            expect(client.put(left, b"a", session=(client_id, 1)), Version=1)
            expect(client.put(right, b"z", expected=0, session=(client_id, 2)), Version=1)
            expect(client.get(left), Version=1, Value=b"a")
            expect(client.get(right), Version=1, Value=b"z")
            expect(client.get(removed), "NOT_FOUND")
            expect(client.put(removed, b"new", expected=0), Version=3)
            time.sleep(max(0, ack + 3.1 - time.monotonic()))
            expect(client.get(expiring), "NOT_FOUND")
            expect(client.put(expiring, b"new", expected=0), Version=2)


CASES = (
    (Wire, ("hello_pipeline", "framing", "validation")),
    (State, ("competing_creates", "retained_results", "expiry")),
    (Admin, ("health_and_layout", "local_stats", "leader_snapshot", "put_before")),
    (Shards, ("split", "move")),
)


class SuiteTimeout(BaseException):
    """Interrupt blocking socket calls without turning them into transport errors."""


def expire(signum, frame):
    raise SuiteTimeout("suite time limit reached")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoints", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--time-limit", type=int, default=1800)
    args = parser.parse_args()
    if args.time_limit <= 0:
        parser.error("--time-limit must be positive")
    suite = ET.Element("testsuite", name="F1-D5")
    signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, args.time_limit - 0.25)
    current = None
    try:
        services = json.loads(args.endpoints.read_text())["services"]
        schema = kvp.Schema.load(Path(__file__).resolve().parents[1] / "task/interfaces/kvp.json")
        for cls, names in CASES:
            checks = cls(services, schema)
            for name in names:
                current = ET.SubElement(suite, "testcase", classname=cls.__name__, name=name)
                started = time.monotonic()
                try:
                    getattr(checks, name)()
                except Exception as exc:
                    ET.SubElement(current, "failure", message=repr(exc))
                current.set("time", f"{time.monotonic() - started:.6f}")
                current = None
    except (SuiteTimeout, Exception) as exc:
        if current is None:
            current = ET.SubElement(suite, "testcase", classname="Suite", name="setup_or_timeout")
        ET.SubElement(current, "error", message=repr(exc))
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
    suite.set("tests", str(len(suite)))
    for problem in ("failure", "error"):
        suite.set(problem + "s", str(len(suite.findall("testcase/" + problem))))
    ET.ElementTree(suite).write(args.out / "junit.xml", encoding="utf-8", xml_declaration=True)
    return int(suite.get("failures") != "0" or suite.get("errors") != "0")


if __name__ == "__main__":
    raise SystemExit(main())
