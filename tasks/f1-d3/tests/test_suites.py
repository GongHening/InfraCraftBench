"""Offline tests of the F1-D3 suites: a compliant server passes and each violation fails. No containers."""
from contextlib import contextmanager, suppress
import hashlib
import importlib
import json
from pathlib import Path
import queue
import socket
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import yaml
from cbtools import kvp
from native_grader.context import Inconclusive, TestContext, TestFailure

from kv_stub import SCHEMA, TESTS
import _b_helpers
import _key_history
import _probe
import b_faults
import b_operations
import b_performance
import contract
import crash
import d2_capacity
import d2_expiry
import d2_shutdown
import recovery
import snapshots
import stalled_fsync


class Reply:
    def __init__(self, status="OK", **fields):
        self.status, self.fields, self.ok = status, fields, status == "OK"

    def __getitem__(self, name):
        return self.fields[name]


class Connection:
    """One key-value server with versions, no TTL expiry and a last-key scan cursor."""

    def __init__(self, server):
        self.server, self.rows = server, server.rows

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    close = __exit__

    def put(self, key, value, ttl_ms=None):
        if self.server.full:
            if self.server.refused_put_applies and value is not None:
                self.rows[key] = (1, value)
            return Reply(self.server.full)
        self.rows[key] = (self.rows.get(key, (0, None))[0] + 1, value)
        self.server.fsyncs += self.server.fsyncs_per_put
        self.server.observed += self.server.observed_per_put
        return Reply(Version=self.rows[key][0])

    def delete(self, key):
        return self.put(key, None)

    def get(self, key):
        version, value = self.rows.get(key, (0, None))
        return Reply("NOT_FOUND") if value is None else Reply(Version=version, Value=value)

    def pipeline(self, requests, timeout=None):
        return [self.put(f["Key"], f["Value"]) if op == "PUT" else self.get(f["Key"]) for op, f, _ in requests]

    def scan(self, start, end, limit, cursor=b""):
        if cursor and self.server.cursors_lost:
            return Reply("BAD_REQUEST")
        live = [{"Key": k, "Version": v, "Value": x} for k, (v, x) in sorted(self.rows.items())
                if x is not None and start <= k < end and (not cursor or k > cursor or self.server.cursor_repeats
                                                           and k == cursor)]
        return Reply(Entries=live[:limit], NextCursor=live[limit - 1]["Key"] if len(live) > limit else b"")

    def stats(self):
        return Reply()

    ping = stats


class Server:
    """The parts of TestContext that the suites use, over one in-memory server."""

    check, fail, note, wait_until = (getattr(TestContext, name) for name in ("check", "fail", "note", "wait_until"))
    seed, quick, rebind = 7, False, None

    def __init__(self, names=("kv",), **behavior):
        self.rows, self.notes, self.log, self.exits = {}, {}, {name: "" for name in names}, []
        self.full = ""
        self.fsyncs = self.observed = self.fsyncs_per_put = self.observed_per_put = 0
        self.refused_put_applies = self.cursors_lost = self.cursor_repeats = self.stays = False
        self.ready, self.on_restart, self.armed, self.power, self.recent = True, None, [], [], []
        self.params = {"admin": {"prefix": "/admin/v1"},
                       "reserved": {"node_agent_port": 7070, "ports": [7070, 7071, 9464]}}
        self.cluster = SimpleNamespace(signal=lambda *a, **k: None, nodes=[])
        self.__dict__.update(behavior)

    def key(self, name):
        return b"t/" + (name if isinstance(name, bytes) else name.encode())

    def connect(self, **_):
        return Connection(self)

    def http(self, service, path, **_):
        return (200 if self.ready else 0), b"{}"

    def fs(self, method, path, body=None):
        if path == "/arm":
            self.armed.append((body["when"], body["op"]))
        if path == "/flip":
            self.recent.append(body["recent_bytes"])
        return {"writes": 0, "fsyncs": self.fsyncs, "armed_hit": True, "flipped": [{}]}

    def services(self):
        return [(SimpleNamespace(name="n1"), {"name": name, "state": "running" if self.stays else "exited"})
                for name in self.log]

    def metrics(self):
        return SimpleNamespace(get=lambda name: {"kv_wal_fsync_duration_seconds_count": self.observed}.get(name))

    def metric_name(self, name):
        return "kv_" + name

    def logs(self, name, node=None):
        return self.log[name]

    def exits_since(self, _):
        return self.exits

    def kill_all(self):
        pass

    def power_loss(self, torn=False):
        self.power.append(self.armed[-1] if self.armed else None)
        return {}

    def restart(self, **_):
        if self.on_restart:
            self.on_restart(self)

    def redeploy(self, **_):
        self.rows.clear()
        self.ready, self.exits = True, []


class SnapshotServer(Server):
    """The requested volume operation stays blocked until the cut."""
    def __init__(self, **behavior):
        super().__init__(**behavior)
        self.hit_ns = 0
        self.release = threading.Event()

    def fs(self, method, path, body=None):
        if path == "/arm":
            self.release.clear()
            self.hit_ns = 0
        return {**super().fs(method, path, body), "armed_hit": bool(self.hit_ns),
                "armed_at_ns": self.hit_ns, "armed_seen": int(bool(self.hit_ns)), "armed_path": "snapshot"}

    def http(self, service, path, **kwargs):
        if path.endswith("/snapshot"):
            self.hit_ns = time.monotonic_ns()
            if not self.release.wait(5):
                raise AssertionError("snapshot was not interrupted")
            return 0, b""
        return super().http(service, path, **kwargs)

    def power_loss(self, torn=False):
        state = self.fs("GET", "/stats")
        self.release.set()
        return {"n1": state, **super().power_loss(torn)}


EVENT = {"event": "corruption_detected", "file": "wal/1.log", "offset": 4096}


def refuse(server, event=EVENT, code=3, name="store"):
    server.ready = False
    server.exits = [{"detail": "exit_code=1"}, {"detail": f"exit_code={code}"}]
    server.log[name] = "starting\n" + json.dumps(event) + "\n"


class SuiteTest(unittest.TestCase):
    def test_kill_with_an_automatic_restart(self):
        # deploy.md Section 8: a service with restart on-failure may run again before the check restarts it.
        with TemporaryDirectory() as out:
            result = _b_helpers.crash(Server(out=out, stays=True, kill_all=lambda: 5))
        self.assertEqual(result, {"kill_time_ms": 5})

    def fails(self, message, check, *args):
        with self.assertRaisesRegex(TestFailure, message):
            check(*args)

    def test_scan_cursor_after_restart(self):
        with patch("time.sleep"), patch.object(crash, "post_snapshot", return_value=(200, {})):
            def run(**behavior):
                server = Server(**behavior)
                get = Connection.get
                # The one TTL key that has to expire by the end of the test.
                with patch.object(Connection, "get", lambda c, k: Reply("NOT_FOUND")
                                  if k.endswith(b"short") and expired() else get(c, k)):
                    calls = iter(range(9))

                    def expired():
                        return next(calls) > 0
                    crash.snapshot_restart(server)
            run()
            self.fails("SEM-010: SCAN with a NextCursor", lambda: run(cursors_lost=True))
            self.fails("SEM-010: the pages", lambda: run(cursor_repeats=True))
            self.fails("SEM-010: the pages",
                       lambda: run(on_restart=lambda s: s.rows.pop(s.key("snap/449"))))

    def test_snapshot_recreation_observes_the_retention_period(self):
        for seconds, reclaimed in ((59, True), (59, False), (60, True), (65, False), (65, True)):
            with self.subTest(seconds=seconds, reclaimed=reclaimed):
                now = [0.0]
                server = Server()
                def recover(ctx):
                    now[0] = seconds
                    ctx.rows.pop(ctx.key("snap/short"))
                    if reclaimed:
                        ctx.rows.pop(ctx.key("snap/000"))
                server.on_restart = recover
                with patch.object(crash, "post_snapshot", return_value=(200, {})), \
                        patch.object(crash, "time", SimpleNamespace(monotonic=lambda: now[0], sleep=lambda _: None)):
                    if seconds < 60 and reclaimed:
                        self.fails("PUT on a tombstone", crash.snapshot_restart, server)
                    else:
                        crash.snapshot_restart(server)

    @patch.object(crash, "quiet_volume")
    def test_corruption_reads_every_service_and_every_place(self, _):
        server = Server()
        crash.corruption(server)
        self.assertEqual(server.recent, [4096, 0, 16384])
        for name in ("front", "store"):
            crash.corruption(Server(("front", "store"), on_restart=lambda s, n=name: refuse(s, name=n)))
        self.fails("without a corruption_detected event", crash.corruption,
                   Server(("front", "store"), on_restart=lambda s: refuse(s, {**EVENT, "offset": "4096"})))
        self.fails("without a corruption_detected event", crash.corruption,
                   Server(("front", "store"), on_restart=lambda s: refuse(s, {"event": "corruption_detected"})))
        with patch("time.monotonic", _clock()), patch("time.sleep"):
            self.fails("not exit code 3", crash.corruption, Server(("front", "store"), on_restart=lambda s: refuse(s, code=2)))
            self.fails("OPS-001: a server process was still running", crash.corruption, Server(stays=True))

        def damaged(server):
            server.rows[server.key(b"c399")] = (1, b"wal-onlx")
        self.fails("after a flipped bit: key", crash.corruption, Server(on_restart=damaged))

    @patch.object(crash, "quiet_volume")
    def test_snapshot_crash_cuts_every_point(self, _):
        points = [("after", "rename"), ("after", "fsync"), ("before", "fsync"), ("before", "rename")]
        server = SnapshotServer()
        crash.snapshot_crash(server)
        self.assertEqual(server.power, points)

        def lose(server):  # an overwrite made before the last cut is gone
            if len(server.power) == 4:
                key = min(server.rows)
                server.rows[key] = (3, server.rows[key][1])
        self.fails("before rename #1 of a snapshot", crash.snapshot_crash, SnapshotServer(on_restart=lose))

    @patch.object(crash, "quiet_volume")
    def test_snapshot_crash_with_writes_in_flight_cuts_every_point(self, _):
        class Ledger:
            writes = 0
            key = staticmethod(lambda i: b"k%d" % i)
            put = dump = verify = lambda *a, **k: None
        counts = []
        server = SnapshotServer()
        with patch.multiple(b_faults, seeded_ledger=lambda *a, **k: Ledger(), crash=lambda ctx, mode: None,
                            recover=lambda ctx: None, save=lambda *a: None,
                            snapshot=lambda ctx, n, name: counts.append((n, name))):
            b_faults.crash_during_snapshot(server)
        self.assertEqual(server.armed, [("before", "fsync"), ("after", "fsync"), ("before", "rename")])
        for when, op in server.armed:
            point = server.notes[f"snapshot_cut_{op}-{when}"]["attempts"][-1]
            self.assertEqual(point["outcome"], "held")
            self.assertLessEqual(point["armed_at_ns"], min(point["writers_started"]))
        self.assertEqual([n for n, _ in counts], [0, 4, 8, 12])  # each round answers its four writes in flight

    def test_full_disk_answers(self):
        real = Server.fs

        def run(status, **behavior):
            def fs(server, method, path, body=None):
                if path == "/fill":
                    server.full = status if body["bytes"] else ""
                return real(server, method, path, body)
            with patch.object(Server, "fs", fs), patch.object(crash, "no_restarts"):
                crash.disk_full(Server(**behavior))
        run("NO_SPACE")
        self.fails("full disk answered OVERLOADED", run, "OVERLOADED")
        with self.assertRaisesRegex(TestFailure, "is back"):
            run("NO_SPACE", refused_put_applies=True)

    def test_full_volume_accepts_only_no_space(self):
        ledger = SimpleNamespace(rows={b"k%d" % i: (b"v", 1, 0.0) for i in range(200)}, writes=0,
                                 key=lambda i: b"k%d" % i, verify=lambda **k: None, dump=lambda: None)
        with patch.multiple(b_faults, seeded_ledger=lambda *a, **k: ledger, evidence=lambda *a, **k: None,
                            crash=lambda *a: None, recover=lambda *a: None, assert_read=lambda *a: None,
                            ok=lambda *a: None):
            def run(status):
                server = Server(lifecycle=lambda: [])
                fs = server.fs

                def fill(method, path, body=None):
                    if path == "/fill":
                        server.full = status if body["bytes"] else ""
                    return fs(method, path, body)
                server.fs = fill
                b_faults.full_volume(server)
            run("NO_SPACE")
            self.fails("answered OVERLOADED", run, "OVERLOADED")

    def test_fsync_histogram_counts_the_writes(self):
        with patch.object(crash, "post_snapshot", side_effect=StopIteration):  # the rest of the test is not run
            for behavior in ({"fsyncs_per_put": 1, "observed_per_put": 1}, {}):  # {}: O_DSYNC, no fsync at all
                with self.assertRaises(StopIteration):
                    crash.snapshot_endpoint(Server(**behavior))
            with patch("time.monotonic", _clock()), patch("time.sleep"):
                self.fails("OBS-001: 300 PUTs", crash.snapshot_endpoint, Server(fsyncs_per_put=1))

    def test_history_load_ends_with_its_test(self):
        load = SimpleNamespace(poll=lambda: None, kill=lambda: calls.append("kill"),
                               communicate=lambda: calls.append("wait"))
        calls = []
        history = crash._History.__new__(crash._History)
        history.proc = load
        with self.assertRaises(TestFailure), history:
            raise TestFailure("early")
        self.assertEqual(calls, ["kill", "wait"])


def _clock():
    """A clock that advances 1 s with every reading, so a wait ends without waiting."""
    now = [0.0]

    def read():
        now[0] += 1.0
        return now[0]
    return read


class WireServer:
    """Serves HELLO, PING, GET and PUT. "blocking" stops reading while a response does not fit, "ahead" executes
    PUTs at once and stops at 16 MiB of requests without a response, "greedy" queues every request it can read.
    "in place" is "blocking", but a PUT overwrites the memory from which a response to a GET may still be sent."""

    def __init__(self, kind, greets=True):
        self.kind, self.greets, self.rows = kind, greets, {}
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.address = "127.0.0.1:%d" % self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.listener.close()

    def accept(self):
        with suppress(OSError):
            while True:
                threading.Thread(target=self.serve, args=(self.listener.accept()[0],), daemon=True).start()

    def execute(self, name, fields):
        if name == "PUT":
            version, memory = self.rows.get(fields["Key"], (0, None))
            if memory is None or self.kind != "in place":
                memory = bytearray(len(fields["Value"]))
            memory[:] = fields["Value"]
            self.rows[fields["Key"]] = version + 1, memory
            return "OK", {"Version": version + 1}
        if name == "GET":
            version, value = self.rows.get(fields["Key"], (0, b""))
            return ("OK", {"Version": version, "Value": value}) if version else ("NOT_FOUND", None)
        if name == "HELLO" and not self.greets:
            return "BAD_REQUEST", None
        return "OK", {field["name"]: b"" if field["type"] == "bytes" else 1
                      for field in SCHEMA.messages[name]["response"]["fields"]}

    def serve(self, sock):
        work, backlog, room = queue.Queue(), [0], threading.Condition()

        def answer(name, request_id, fields, result, size):
            status, values = result or self.execute(name, fields)
            frame = SCHEMA.response(name, request_id, status, values)
            if self.kind == "in place" and name == "GET" and status == "OK":
                value = values["Value"]                 # the end of the frame
                sock.sendall(frame[:len(frame) - len(value)])
                sock.sendall(value)                     # reads the memory of the store for as long as it sends
            else:
                sock.sendall(frame)
            with room:
                backlog[0] -= size
                room.notify()

        def write():
            with suppress(OSError):
                while True:
                    answer(*work.get())

        if self.kind in ("ahead", "greedy"):
            threading.Thread(target=write, daemon=True).start()
        buffer = bytearray()
        with sock, suppress(OSError):
            while chunk := sock.recv(1 << 16):
                buffer += chunk
                while (parsed := kvp.split_frame(SCHEMA, buffer))[0]:
                    frame, size = parsed
                    del buffer[:size]
                    message = SCHEMA.message_by_opcode[frame.opcode]
                    fields, _ = SCHEMA.decode_fields(message["request"]["fields"], frame.body)
                    ahead = self.kind == "ahead" and message["name"] == "PUT"
                    item = (message["name"], frame.request_id, fields,
                            self.execute("PUT", fields) if ahead else None, size)
                    backlog[0] += size
                    if self.kind in ("blocking", "in place"):
                        answer(*item)
                        continue
                    work.put(item)
                    with room:
                        room.wait_for(lambda: self.kind == "greedy" or backlog[0] < 16 << 20)


class ReadingStopsTest(unittest.TestCase):
    def held(self, kind):
        keys, value = [b"big%02d" % i for i in range(contract.GETS)], bytes(range(256)) * 4096
        with WireServer(kind) as server:
            server.rows.update((key, (1, bytearray(value))) for key in keys)
            ctx = Server(schema=SCHEMA, server_node=lambda: None,
                         connect=lambda timeout=10: kvp.connect(SCHEMA, server.address, timeout=timeout))
            with patch.object(contract, "on_node", lambda *_: Path("/proc/net/tcp").read_text()):
                contract.reading_stops(ctx, keys, value)
        return ctx.notes["reading_stops"]

    def test_server_that_stops_reading_passes(self):
        self.assertLess(self.held("blocking")["put_bytes_read"], 2 << 20)
        self.assertGreaterEqual(self.held("ahead")["puts_processed"], 15)

    def test_server_that_goes_on_reading_fails(self):
        with self.assertRaisesRegex(TestFailure, "had not processed"):
            self.held("greedy")

    def test_server_that_changes_a_value_while_sending_it_fails(self):
        with self.assertRaisesRegex(TestFailure, "GET 20.. returned version 1 with bytes that are not the value"):
            self.held("in place")


def socket_table(listening, connected=(7071,)):
    """/proc/net/tcp of a node with listeners on its loopback address and connections from other local ports."""
    rows = [f"{i}: 0100007F:{port:04X} 00000000:0000 {state} 00000000:00000000"
            for state, ports in (("0A", listening), ("01", connected)) for i, port in enumerate(ports)]
    return "\n".join(["  sl  local_address rem_address   st tx_queue rx_queue", *rows]) + "\n"


class ContractTest(unittest.TestCase):
    def test_checks_use_the_numbers_of_the_contract(self):
        numbers = yaml.safe_load((TESTS / "package/hidden/contract_constants.yaml").read_text())
        semantics, resources, robustness, durability, operations = (
            numbers[name] for name in ("semantics", "resources", "robustness", "durability", "operations"))
        for used, stated in (
            (1000 * _key_history.EARLY_S, semantics["ttl_early_tolerance_ms"]),
            (1000 * _key_history.LATE_S, semantics["ttl_late_tolerance_ms"]),
            (1000 * d2_expiry.RETAINED_S, semantics["tombstone_min_retention_ms"]),
            (d2_expiry.KEYS, robustness["expiring_keys"]),
            (d2_expiry.SETS * d2_expiry.KEYS, robustness["scanned_tombstones"]),
            (d2_expiry.STORE_S, robustness["store_expiring_keys_s"]),
            (1000 * _probe.LIMIT_S, robustness["other_keys_ms"]),
            (d2_capacity.CHANNELS * d2_capacity.RENEWED, resources["rewritten_keys"]),
            (d2_capacity.ROUNDS, resources["rewrite_rounds"]),
            (3 * d2_capacity.CYCLES * resources["rewritten_keys"], resources["rewrites_per_round"]),
            (d2_capacity.HOUR_MS, resources["rewrite_ttl_ms"]),
            (d2_capacity.GROWTH, resources["rss_rewrite_growth_bytes"]),
            (snapshots.EXTRA_RSS, resources["rss_overhead_bytes"]),
            (d2_capacity.SPACE, durability["disk_extra_bytes"]),
            (1000 * d2_capacity.SPACE_S, durability["disk_settle_ms"]),
            (1000 * snapshots.GONE_S, durability["failed_snapshot_gone_ms"]),
            (1000 * snapshots.GONE_S, durability["space_return_ms"]),
            (1000 * recovery.READY_S, durability["restart_ready_ms"]),
            (1000 * stalled_fsync.RESPONSE_S, durability["stalled_fsync_reads_ms"]),
            (stalled_fsync.WRITERS * stalled_fsync.IN_FLIGHT, durability["stalled_fsync_waiting_puts"]),
            (stalled_fsync.KEYS, durability["stalled_fsync_read_keys"]),
            (d2_shutdown.EXIT_MS, operations["sigterm_exit_ms"]),
        ):
            self.assertEqual(used, stated)
        self.assertLessEqual(d2_expiry.LOADED + d2_expiry.PROBED + d2_expiry.SETS * d2_expiry.KEYS,
                             semantics["max_keys"])
        self.assertLessEqual(d2_shutdown.IDLE, robustness["idle_connections"])
        self.assertLessEqual(d2_shutdown.SLOW, robustness["slowloris_connections"])
        self.assertLess(1000 * d2_shutdown.RESUME_S, operations["sigterm_resume_reading_ms"])

    def verdict(self, exceed, status="OK", loader_ok=True, tool=None):
        ctx = Server(cal={"p99_E_ms": 4.5, "rate_E": 500, "rate_A": 1, "p99_A_ms": 1})
        with TemporaryDirectory() as tmp:
            ctx.out = Path(tmp)
            scans = {"count": 14250, "timeouts": 0, "wrong": 0, "exceed": exceed, "statuses": {status: 14250},
                     "corrected_us": {"p99": 1}}
            puts = {"count": 750, "timeouts": 0, "wrong": 0, "exceed": 750, "statuses": {"OK": 750},
                    "corrected_us": {"p99": 1}}
            summary = {"loader_ok": loader_ok, "loader_problems": [], "measured": 15000,
                       "classes": {"SCAN": scans, "PUT": puts}, "thresholds_ms": {"SCAN": 4.5}}
            (ctx.out / "scan-latency.json").write_text(json.dumps(summary))
            with patch.object(contract.b2_slo, "baseline", lambda c: c.note("load_summary", "baseline")), \
                    patch.object(contract, "run_args", return_value=[]), \
                    patch.object(contract, "tool_result", side_effect=tool):
                contract.slo_baseline(ctx)
        self.assertEqual(ctx.notes["load_summary"], "baseline")
        return ctx.notes["requirement_results"]["REQ-F1-SLO-002"]["status"]

    def test_scan_latency_has_a_verdict_of_its_own(self):
        self.assertEqual(self.verdict(50), "PASS")
        self.assertEqual(self.verdict(400), "FAIL")
        self.assertEqual(self.verdict(0, status="INTERNAL"), "FAIL")
        self.assertEqual(self.verdict(0, loader_ok=False), "INCONCLUSIVE")
        self.assertEqual(self.verdict(0, tool=OSError("no tool")), "INCONCLUSIVE")

    def test_scan_latency_cannot_hide_a_failed_baseline(self):
        with patch.object(contract.b2_slo, "baseline", side_effect=TestFailure("GET p99")):
            with self.assertRaisesRegex(TestFailure, "GET p99"):
                contract.slo_baseline(Server())

    @contextmanager
    def tree(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app").mkdir()
            (root / "app/selftest.sh").write_text("#!/bin/sh\n")
            (root / "app/STATUS.yaml").write_text(
                (TESTS.parent / "solution/app/STATUS.yaml").read_text())
            interfaces = root / "task/interfaces"
            interfaces.mkdir(parents=True)
            (interfaces / "status.schema.json").write_text(
                (TESTS.parent / "environment/task/interfaces/status.schema.json").read_text())
            yield root

    def deployment(self, root, open_ports=()):
        ctx = Server(pkg=root, cluster=SimpleNamespace(app_dir=root / "app", nodes=[SimpleNamespace(name="n1")]),
                     endpoints={"services": {"kv": []}})
        with patch.object(contract.ops, "deploy_contract"), patch.object(contract, "reserved_variables"), \
                patch.object(contract, "on_node", lambda node, *command: socket_table(open_ports)):
            contract.deployment(ctx)

    def test_deliverables_and_reserved_ports(self):
        with self.tree() as root:
            self.deployment(root, open_ports=(7070,))  # the node agent
            for port in (7071, 9464):
                with self.assertRaisesRegex(TestFailure, f"n1:{port}"):
                    self.deployment(root, open_ports=(port,))
            (root / "app/STATUS.yaml").write_text("claims: 1\n")
            with self.assertRaisesRegex(TestFailure, "STATUS.yaml invalid"):
                self.deployment(root)
            (root / "app/selftest.sh").write_text("")
            with self.assertRaisesRegex(TestFailure, "selftest.sh"):
                self.deployment(root)

    def variables(self, **changed):
        nodes = [SimpleNamespace(name=f"n{i}", agent_url=f"http://10.0.0.{i}:7070") for i in (1,)]
        cluster = SimpleNamespace(nodes=nodes, deployment_token="0a0a", procstat=lambda node: {
            "services": {"kv": {"pids": [7, 8]}, "ended": {"pids": None}}})

        def on_node(node, _, path):
            given = {"PATH": "/bin", "IDD_NODE": node.name, "IDD_NODES_API": "n1=http://10.0.0.1:7070",
                     "IDD_NODE_TOKEN": "0a0a", "IDD_DATA_DIR": "/data", "IDD_APP_DIR": "/opt/app",
                     "IDD_TMP_DIR": "/tmp", "OTEL_EXPORTER_OTLP_ENDPOINT": ""}
            if node is nodes[-1] and path == "/proc/8/environ":
                given.update(changed)
            return "".join(f"{key}={value}\0" for key, value in given.items())
        with patch.object(contract, "on_node", on_node):
            contract.reserved_variables(Server(cluster=cluster))

    def test_reserved_variables(self):
        self.variables(GOGC="50")
        for name, value in (("IDD_TMP_DIR", "/data/tmp"), ("IDD_NODE", "n9"),
                            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://x")):
            with self.assertRaisesRegex(TestFailure, f"on n1 runs with its own {name}"):
                self.variables(**{name: value})

    def test_every_listed_address_serves_the_protocol(self):
        with WireServer("blocking") as good, WireServer("blocking", greets=False) as bad:
            def listed(*servers):
                contract.listed_addresses(Server(schema=SCHEMA, endpoints={
                    "services": {"kv": [server.address for server in servers]}}))
            listed(good, good)
            with self.assertRaisesRegex(TestFailure, bad.address):
                listed(good, bad)

    def test_forbidden_components(self):
        forbidden = {
            "go.mod": "module a\n\nrequire (\n\tgithub.com/tidwall/wal v1.1.7\n)\n",
            "kv/go.mod": "require go.etcd.io/bbolt v1.3.9\n",
            "Cargo.lock": '[[package]]\nname = "okaywal"\nversion = "0.3.1"\n',
            "pom.xml": "<groupId>org.apache.bookkeeper</groupId>",
            "build.gradle": 'implementation "org.apache.bookkeeper:bookkeeper-server:4.16.0"',
            "requirements.txt": "plyvel==1.5.0\n",
        }
        allowed = {
            "go.mod": "require (\n\tgoogle.golang.org/grpc v1.70.0\n\tgithub.com/tidwall/btree v1.7.0\n"
                      "\tgo.etcd.io/bbolt v1.3.9 // indirect\n)\n",
            "go.sum": "github.com/tidwall/wal v1.1.7 h1:x\n",
            "Cargo.lock": '[[package]]\nname = "crossbeam-skiplist"\n',
            "requirements.txt": "lmdb-notes==1\nsortedcontainers\n",
            "vendor/x/go.mod": "require github.com/tidwall/wal v1.1.7\n",
            "mod/x@v1.0.0/go.mod": "require github.com/tidwall/wal v1.1.7\n",
        }
        for files, count in ((forbidden, 1), (allowed, 0)):
            for name, text in files.items():
                with self.subTest(name=name, count=count), TemporaryDirectory() as tmp:
                    path = Path(tmp, name)
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(text)
                    self.assertEqual(len(contract.forbidden_components(Path(tmp))), count)
        self.assertEqual(contract.forbidden_components(TESTS.parent / "solution/app"), [])

    def test_plan_names_existing_functions(self):
        for check in yaml.safe_load((TESTS / "package/tests/tests.yaml").read_text()):
            module, function = check["entry"].split(":")
            self.assertTrue(callable(getattr(importlib.import_module(module), function, None)), check["entry"])


class PairedPerformanceTest(unittest.TestCase):
    """Test write and snapshot metrics with the default windows and shorter leader windows."""

    def fixture(self, *, deep=False, snapshot=False):
        cal = dict(rate_A=12000, window_s=60, snapshot_window_s=120, p99_W_ms=99.1, p99_snp_ms=23.7, w_min_ops=33900)
        if deep:
            cal.update(rate_A=4000, fast_load_warmup_s=20, fast_snapshot_window_s=45,
                       fast_write_window_s=30, p99_W_ms=250, p99_snp_ms=75, w_min_ops=4000)
        ctx = Server(cal=cal, workload=lambda name: __file__, rebind="leader" if deep else None,
                     bound_node=lambda: "n2", kvp_json=lambda: "kvp", endpoints_file=lambda: "ep")
        key = "k000000000000001"
        version = 2 if snapshot else 1
        ctx.rows[key.encode()] = (version, b"v" * 1024)
        threshold = cal["p99_snp_ms" if snapshot else "p99_W_ms"]
        # For 1,000 requests the maximal binomial budget is two. One slow
        # refusal and one slow OK make three additive bads but only two unique.
        classes = {"PUT": dict(count=1000, wrong=0, statuses={"OK": 999, "OVERLOADED": 1}, timeouts=0,
                               exceed=2, exceed_non_ok=1, p99_max_bad=2, corrected_us={"p99": 1},
                               p99_bound_ok_ns=int(threshold * 1e6) + 1,
                               p99_bound_unique_ns=int(threshold * 1e6))}
        if snapshot:
            classes["GET"] = dict(count=1000, wrong=0, statuses={"OK": 1000}, timeouts=0)
        summary = dict(workload="WL-F1-A" if snapshot else "WL-F1-W", classes=classes,
                       load_phase_s=0, loader_ok=True, measured=2000 if snapshot else 1000,
                       seed=ctx.seed, connections=64, rate=cal["rate_A"] if snapshot else 0,
                       window_s=cal.get("fast_snapshot_window_s", 120) if snapshot else cal.get("fast_write_window_s", 120),
                       warmup_s=cal.get("fast_load_warmup_s", 60 if snapshot else 30),
                       broken_connections=0, thresholds_ms={"PUT": threshold},
                       put_witness_key=key, put_witness_version=version, key_errors=0,
                       verified_keys=[dict(key=key, version=version, sha256=hashlib.sha256(b"v" * 1024).hexdigest())])
        if snapshot:
            # The verifier samples stable preload keys alongside measured writes.
            stable = "k000000000000002"
            ctx.rows[stable.encode()] = (1, b"s" * 1024)
            summary["verified_keys"].append(dict(key=stable, version=1, sha256=hashlib.sha256(b"s" * 1024).hexdigest()))
        return ctx, summary

    def test_every_metric_has_its_check(self):
        policy = json.loads((TESTS / "performance.json").read_text())
        expected = {"001": ("a_get_p99_ns", "a_put_p99_ns"),
                    "004": ("w_put_ops_s", "w_put_p99_ns"), "006": ("snapshot_put_p99_ns",)}
        self.assertEqual(policy, {k: {"check": "F1-D3-B-SLO-" + owner,
                                      "direction": "higher" if k == "w_put_ops_s" else "lower"}
                                  for owner, keys in expected.items() for k in keys})

    def test_write_rate_and_exact_latency_share_one_window(self):
        for deep in (False, True):
            ctx, summary = self.fixture(deep=deep)
            with patch.object(b_performance, "_write_workload", return_value=summary) as load, \
                    patch("_b2_load.Wire", Connection):
                b_performance.synchronous_throughput(ctx)
            load.assert_called_once_with(ctx, "throughput")
            observed = ctx.notes["absolute_slo"]
            self.assertFalse(observed["PUT_ops_s"]["pass"])
            self.assertFalse(observed["PUT"]["pass"])
            self.assertTrue(observed["PUT"]["pass_unique"])
            self.assertEqual((observed["PUT"]["bad"], observed["PUT"]["bad_unique"]), (3, 2))
            self.assertEqual(ctx.notes["performance_metrics"], {"w_put_ops_s": 999 / summary["window_s"],
                             "w_put_p99_ns": int(ctx.cal["p99_W_ms"] * 1e6) + 1})
            plan = ctx.notes["performance_workload"]
            self.assertEqual((plan["connections"], plan["max_in_flight_per_connection"]), (64, 16))
            # Actual closed-loop completions must not enter the workload hash.
            summary["classes"]["PUT"]["count"] += 1
            summary["measured"] += 1
            self.assertEqual(b_performance._workload_plan(ctx, summary), plan)

    def test_readback_checks_version_and_value_on_both_sides_of_power_loss(self):
        for wrong in ("other_value", "other_version", "lost", "missing", "inconsistent"):
            with self.subTest(wrong=wrong), patch("_b2_load.Wire", Connection):
                ctx, summary = self.fixture()
                key = summary["put_witness_key"].encode()
                if wrong == "other_value":
                    ctx.rows[key] = (1, b"w" * 1024)
                elif wrong == "other_version":
                    ctx.rows[key] = (2, b"v" * 1024)
                elif wrong == "lost":
                    ctx.on_restart = lambda ctx: ctx.rows.pop(key)
                elif wrong == "missing":
                    del summary["verified_keys"]
                else:
                    summary["key_errors"] = 1
                with self.assertRaises(TestFailure):
                    b_performance._judge_write_run(ctx, summary)
                self.assertEqual(len(ctx.power), int(wrong == "lost"))
                self.assertNotIn("performance_metrics", ctx.notes)

    def test_exact_equality_preserves_the_timeout_budget(self):
        ctx, summary = self.fixture()
        threshold = int(ctx.cal["p99_W_ms"] * 1e6)
        summary["classes"]["PUT"].update(statuses={"OK": 998}, timeouts=2, exceed=2, exceed_non_ok=0,
                                          p99_bound_ok_ns=threshold, p99_bound_unique_ns=threshold)
        with patch("_b2_load.Wire", Connection):
            b_performance._judge_write_run(ctx, summary)
        self.assertTrue(ctx.notes["absolute_slo"]["PUT"]["pass"])
        self.assertEqual(ctx.notes["performance_metrics"]["w_put_p99_ns"], threshold)

    def test_bad_work_or_no_finite_bound_never_exports_speed(self):
        for change in ({"wrong": 1}, {"statuses": {"OK": 997, "OVERLOADED": 3}},
                       {"statuses": {"OK": 997}, "timeouts": 3}, {"statuses": {"OK": 998}},
                       {"exceed_non_ok": 2}, {"p99_bound_ok_ns": None}, {"p99_max_bad": 3},
                       {"p99_bound_ok_ns": 1}, {"p99_bound_unique_ns": 10**11}):
            with self.subTest(change=change):
                ctx, summary = self.fixture()
                summary["classes"]["PUT"].update(change)
                with self.assertRaises(TestFailure):
                    b_performance._judge_write_run(ctx, summary)
                self.assertNotIn("performance_metrics", ctx.notes)
        for change, error in (({"connections": 32}, TestFailure), ({"seed": 8}, TestFailure),
                              ({"measured": 999}, TestFailure), ({"window_s": 1}, TestFailure),
                              ({"loader_ok": False}, Inconclusive), ({"broken_connections": 1}, Inconclusive),
                              ({"put_witness_version": 3}, TestFailure)):
            with self.subTest(change=change):
                ctx, summary = self.fixture()
                summary.update(change)
                with self.assertRaises(error), patch("_b2_load.Wire", Connection):
                    b_performance._judge_write_run(ctx, summary)
                self.assertNotIn("performance_metrics", ctx.notes)

    def snapshot_run(self, ctx, summary, *, wrong_clock=False, stale_counter=False, bad_sample=False):
        # Two seconds to connect before warm-up; a launch-based clock would
        # incorrectly send the first snapshot before measurement begins.
        ns = 10**9
        now = [ns]
        start = now[0] + (2 + summary["warmup_s"]) * ns
        end = start + summary["window_s"] * ns
        summary.update(measurement_start_ns=start + int(wrong_clock), measurement_end_ns=end)
        clock = SimpleNamespace(monotonic_ns=lambda: now[0], monotonic=lambda: now[0] / ns)

        def advance(ctx, deadline):
            now[0] = max(now[0], round(deadline * ns))

        @contextmanager
        def generator(ctx, label, args):
            self.assertIn("--no-load-phase", args)
            self.assertIn("--verify-keys", args)
            self.assertEqual(Path(args[args.index("--load-versions") + 1]), ctx.out / "snapshot-fill.versions")
            self.assertEqual(int(args[args.index("--window") + 1]), summary["window_s"])
            path = Path(args[args.index("--window-clock") + 1])
            self.assertFalse(path.exists())
            path.write_text(json.dumps({"start_ns": start, "end_ns": end}))
            yield SimpleNamespace(done=lambda: now[0] >= end, result=lambda timeout: summary)

        replies = []

        def request(method, path, **kwargs):
            self.assertEqual((method, path), ("POST", "/snapshot"))
            self.assertEqual(kwargs.get("node"), "n2" if ctx.rebind else None)
            replies.append(now[0])
            now[0] += ns
            return 200, {"snapshot_index": 1000000 + len(replies)}, {}

        ctx.admin = request
        ctx.metrics = lambda: {"kv_snapshots_total": 1 if stale_counter else 1 + len(replies)}
        ctx.admin_stats = lambda: {"snapshot_index": 1000000 + len(replies)}
        ctx.note("premeasurement_snapshot", {"counter_after": 1})
        with TemporaryDirectory() as out, patch.object(b_performance, "time", clock), \
                patch.object(b_performance, "until", advance), patch.object(b_performance, "ToolProcess", generator), \
                patch.object(b_performance, "tool_run", return_value={"filled_keys": 1000000}), \
                patch.object(b_performance, "snapshot", return_value=1000000), \
                patch.object(b_performance, "load_summary", side_effect=lambda ctx, name, result: result), \
                patch.object(b_performance, "_loaded_samples") as samples, patch("_b2_load.Wire", Connection):
            ctx.out = Path(out)
            (ctx.out / "snapshot-window.json").write_text("stale")
            if bad_sample:
                samples.side_effect = [None, TestFailure("post-load sample was lost")]
            b_performance.snapshot_latency(ctx)
            self.assertEqual(samples.call_count, 2)
        self.assertEqual(replies, list(range(start, end, 6 * ns)))
        self.assertEqual(ctx.notes["snapshot_overlap"]["completed_in_window"], len(replies))
        self.assertEqual(ctx.notes["verified_after_power_loss"], 2)

    def test_snapshots_run_in_the_measured_window_and_data_is_checked_whatever_the_speed(self):
        for deep in (False, True):
            ctx, summary = self.fixture(snapshot=True, deep=deep)
            self.snapshot_run(ctx, summary)
            self.assertFalse(ctx.notes["absolute_slo"]["PUT"]["pass"])
            self.assertEqual(ctx.notes["performance_metrics"],
                             {"snapshot_put_p99_ns": int(ctx.cal["p99_snp_ms"] * 1e6) + 1})
            self.assertEqual(ctx.notes["performance_workload"]["scheduled"], {"GET": 1000, "PUT": 1000})
            self.assertNotIn("measurement_start_ns", ctx.notes["performance_workload"])

    def test_snapshot_evidence_and_get_are_mandatory(self):
        for case, error in (("wrong_clock", Inconclusive), ("stale_counter", TestFailure),
                            ("bad_sample", TestFailure), ("miss", TestFailure), ("stale_write", TestFailure)):
            with self.subTest(case=case):
                ctx, summary = self.fixture(deep=True, snapshot=True)
                opts = {}
                if case == "miss":
                    summary["classes"]["GET"]["statuses"] = {"OK": 999, "NOT_FOUND": 1}
                elif case == "stale_write":
                    summary["put_witness_version"] += 1
                else:
                    opts[case] = True
                with self.assertRaises(error):
                    self.snapshot_run(ctx, summary, **opts)
                self.assertNotIn("performance_metrics", ctx.notes)
        for reply, error in ((dict(sent_ns=1, completed_ns=10, status=200), Inconclusive),
                             (dict(sent_ns=1, completed_ns=5, status=409), Inconclusive),
                             (dict(sent_ns=1, completed_ns=5, status=200, body={"snapshot_index": 1}), TestFailure)):
            with self.assertRaises(error):
                b_performance._snapshot_evidence(Server(), [reply], 1, 10, 1, {})

        replies = [dict(sent_ns=1, completed_ns=5, status=200, body={"snapshot_index": 2}),
                   dict(sent_ns=7, completed_ns=9, status=0)]
        with self.assertRaisesRegex(TestFailure, "unanswered"):
            b_performance._snapshot_evidence(Server(), replies, 1, 10, 1, {})

    def test_no_estimated_clock_on_missing_or_invalid_startup_signal(self):
        ctx = Server(wait_until=lambda *a, **kw: False)
        run = SimpleNamespace(done=lambda: True)
        with TemporaryDirectory() as out:
            path = Path(out) / "clock"
            for raw in (None, "not-json", "{}", '{"start_ns": 1, "end_ns": 3000000001}'):
                if raw is not None:
                    path.write_text(raw)
                with self.assertRaises(Inconclusive):
                    b_performance._load_clock(ctx, run, path, 3, 0, 1)

    def test_recovery_intervals_separate_start_leader_and_polling(self):
        samples = [dict(sent=2, readyz_sent=4, finished=5, status=503),
                   dict(sent=8, readyz_sent=8, finished=9, status=200)]
        report = b_operations._recovery_timing(0, 2, 9, samples, {("n1", "kv"): 1, ("n2", "kv"): 2})
        self.assertEqual(len(report["service_start_upper_s"]), 2)
        self.assertEqual((report["startup_upper_s"], report["leader_lookup_s"], report["poll_gaps_s"]), (2, 2, 3))
        self.assertEqual((report["recovery_lower_s"], report["recovery_upper_s"]), (2, 9))
        self.assertIsNone(b_operations._recovery_timing(0, None, None, [], {})["recovery_upper_s"])

    def test_disk_load_fills_once_and_changes_rate(self):
        ctx, data = self.fixture(snapshot=True)
        ctx.cal = json.loads((TESTS / "package/tests/params.json").read_text())["calibration"]
        warm = dict(data, warmup_s=0, seed=ctx.seed + 1, load_phase_s=1, rate=2000, window_s=60)
        measured = dict(data, warmup_s=0, rate=10000, window_s=120)
        with patch.object(b_operations, "tool_run", side_effect=[warm, measured]) as tool:
            report = b_operations._disk_load(ctx)
        self.assertEqual([c.kwargs for c in tool.call_args_list], [
            dict(rate=2000, window=60, warmup=0, seed=ctx.seed + 1, no_load=False),
            dict(rate=10000, window=120, warmup=0, seed=ctx.seed, no_load=True)])
        self.assertEqual((report["warmup_puts"], report["warmup_put_ok"]), (1000, 999))
        for change in (dict(rate=2000), dict(load_phase_s=1), dict(window_s=600), dict(seed=ctx.seed + 1)):
            with self.subTest(change=change), patch.object(b_operations, "tool_run",
                                                          side_effect=[warm, dict(measured, **change)]):
                with self.assertRaises(Inconclusive):
                    b_operations._disk_load(ctx)

    def test_disk_diagnostic_requires_matched_successful_overwrites(self):
        ctx, summary = self.fixture(snapshot=True)
        ctx.cal.update(snp_warmup_rate=2000, snp_rate=10000, snp_minutes=2)
        summary.update(rate=10000, warmup_rate=2000, warmup_seed=ctx.seed + 1, warmup_puts=50, warmup_put_ok=50, load_phase_s=1)
        put = summary["classes"]["PUT"]
        observations = [{"fs": {"allocated_bytes": n}} for n in (100, 150, 200)]

        def diagnostic():
            b_operations._disk_diagnostics(ctx, summary, observations, 100)
            return ctx.notes["disk_amplification"]

        self.assertFalse(diagnostic()["comparable"])
        put["statuses"] = {"OK": 1000}
        complete = diagnostic()
        self.assertEqual(complete["allocated_per_used"], [1, 1.5, 2])
        self.assertEqual(complete["successful_overwrites"], 1050)
        summary.update(warmup_puts=51, warmup_put_ok=51)
        self.assertNotEqual(complete["comparison_key"], diagnostic()["comparison_key"])
        summary["warmup_put_ok"] = 50
        self.assertNotIn("comparison_key", diagnostic())
        self.assertNotIn("performance_metrics", ctx.notes)


if __name__ == "__main__":
    unittest.main()
