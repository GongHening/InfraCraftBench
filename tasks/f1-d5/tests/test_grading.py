"""Offline regression fixtures for the single-host grader."""
from contextlib import contextmanager
from functools import lru_cache
import io
import json
from pathlib import Path
import runpy
import sys
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, Mock, patch
from urllib.error import HTTPError

HERE = Path(__file__).resolve().parent
with patch.object(sys, "path", [str(HERE / "grading"), *sys.path]):
    import clock_evidence
    import clock_replay
    import evidence
    import external
    import performance
    import probes
    import shard_state
    from capture import observe
    from model import Incomplete, Violation

driver = runpy.run_path(str(HERE / "driver.py"))


class ProbeTest(unittest.TestCase):
    def test_status_only_and_json_endpoints(self):
        reply = MagicMock(status=200)
        reply.read.return_value = b"ready\n"
        reply.__enter__.return_value = reply
        with patch("urllib.request.urlopen", return_value=reply):
            self.assertEqual(probes.http("n1:8000", "/readyz"), (200, None))
            with self.assertRaises(json.JSONDecodeError):
                probes.http("n1:8000", "/admin/v1/shards")
        error = HTTPError("http://n1:8000/readyz", 503, "not ready", {}, io.BytesIO(b"starting"))
        with patch("urllib.request.urlopen", side_effect=error):
            self.assertEqual(probes.http("n1:8000", "/readyz"), (503, None))

    def test_replay_ignores_only_message(self):
        def result(status, **fields):
            return probes.session_result(Mock(status=status, fields=fields))
        mismatch = result("VERSION_MISMATCH", Message=b"VERSION_MISMATCH")
        self.assertEqual(mismatch, result("VERSION_MISMATCH", Message=b"session result"))
        self.assertNotEqual(mismatch, result("SESSION_EXPIRED", Message=b"VERSION_MISMATCH"))
        self.assertNotEqual(result("OK", Version=10), result("OK", Version=11))
        self.assertNotEqual(result("NOT_LEADER", LeaderHint=b"a"), result("NOT_LEADER", LeaderHint=b"b"))

    def test_flap_requires_a_scoped_pair(self):
        drop = dict(kind="drop", source="n4", role="n2", port=8050, direction="inbound", at_ns=35)
        resume = dict(drop, kind="resume", at_ns=51, drop_at_ns=35)
        for port in (8050, 11000, 11064):
            self.assertTrue(external.peer_reconnected([dict(drop, port=port), dict(resume, port=port)]))
        for port in (7000, 7001, 8000, 11065):
            self.assertFalse(external.peer_reconnected([dict(drop, port=port), dict(resume, port=port)]))
        for change in (dict(source="n1"), dict(role="n3"), dict(port=11000), dict(direction="outbound"),
                       dict(drop_at_ns=33), dict(at_ns=30)):
            self.assertFalse(external.peer_reconnected([drop, dict(resume, **change)]))
        self.assertFalse(external.peer_reconnected([drop]))
        self.assertFalse(external.peer_reconnected([resume]))

    def test_failed_setup_does_not_observe_a_partition(self):
        probe = Mock(prefix=b"test")
        probe.table.return_value = {"shards": [{"start_b64": "", "end_b64": None}]}
        probe.put.side_effect = ConnectionError("closed")
        storage = Mock(events=[])
        with patch.object(external, "SETUP_S", .01), self.assertRaisesRegex(Incomplete, "replication history setup"):
            external.replication(probe, storage, "flapping_partition", 0)
        storage.links.assert_not_called()
        self.assertEqual(len(storage.events), 1)
        self.assertEqual(storage.events[0]["status"], "unknown")

    def test_measurement_counts(self):
        count = driver["observation_count"]
        self.assertEqual(count([{"runs": [[{}, {}], [{}]]}]), 3)
        self.assertEqual(count([{"runs": [[]]}]), 0)
        self.assertEqual(count([{"cycles": [{}, {}]}]), 2)
        self.assertEqual(count([{"samples": [{}]}]), 1)
        self.assertEqual(count([{"status": "unknown"}]), 1)


def answer(status, **fields):
    """A decoded response as wire.Conn returns it."""
    schema = probes.SCHEMA
    raw = schema.response("GET", 1, status, {"Version": 1, "Value": b"v", **fields} if status == "OK" else fields)
    return schema.parse_response(probes.wire.split_frame(schema, raw)[0])


INVENTORY = {"nodes": [{"id": f"n{i}", "role": "data", "zone": "ab"[i % 2], "address": f"h{i}"} for i in range(1, 6)],
             "config": {"initial_shards": 4}}
SERVICES = {"services": {"kv": ["h1:7000", "h2:7000"], "control": ["c1:8000", "c2:8000"],
                         "data": [f"h{i}:7001" for i in range(1, 6)], "admin": [f"h{i}:8000" for i in range(1, 6)]}}


def shard_table(starts=(b"", b"\x40", b"\x80", b"\xc0"), epoch="3"):
    ends = [probes.enc(start) for start in starts[1:]] + [None]
    return {"epoch": epoch, "operations": [],
            "nodes": [{"id": f"n{i}", "state": "active" if i < 5 else "spare"} for i in range(1, 6)],
            "shards": [{"id": f"s{i}", "start_b64": probes.enc(start), "end_b64": end, "epoch": "1", "leader": "n1",
                        "replicas": ["n1", "n2", "n3"]} for i, (start, end) in enumerate(zip(starts, ends))]}


class ClockCluster:
    """In-memory storage and a controlled observer for the real replication collector."""
    clock = external.Storage.clock

    def __init__(self, root, *, agent_ms=0, start_ms=30, get_ms=1, moving=False):
        self.nodes = {r["id"]: r for r in INVENTORY["nodes"]}
        self.relay_tokens = {r: True for r in self.nodes}
        self.epochs = {r: 0 for r in self.nodes}
        self.root, self.store, self.events = root, {}, []
        self.now, self.control, self.index = 10_000_000_000, "n1", 0
        self.lock = threading.RLock()
        self.probe = probes.Probe(SERVICES, INVENTORY, 17)
        self.probe.conn, self.probe.call = self.conn, self.call
        self.restarting, self.ready_at = None, None
        self.agent_ms, self.start_ms, self.get_ms, self.moving = agent_ms, start_ms, get_ms, moving
        for role in self.nodes:
            (root / role).mkdir()
            (root / role / "offset").write_text("0")

    def monotonic_ns(self):
        with self.lock:
            self.now += 1000
            return self.now

    def monotonic(self):
        return self.monotonic_ns() / 1e9

    def sleep(self, seconds):
        with self.lock:
            self.now += int(seconds * 1e9)

    def process(self, role):
        pid = 1000 + 10 * int(role[1]) + self.epochs[role]
        return {"state": "running" if self.restarting != role else "exited",
                "pid": pid, "pids": [pid], "restarts": self.epochs[role]}

    def node(self, role, path):
        return {"/grader/clock": {"offset_ms": 0, "services": {"storage": [{"offset_ns": 0}]}},
                "/v1/services/storage": self.process(role),
                "/grader/procstat": {"services": {"storage": self.process(role)}}}[path]

    def signal(self, role, name):
        assert name == "KILL"
        self.restarting = role

    def restart(self, role):
        self.epochs[role] += 1
        self.sleep(self.agent_ms / 1000)
        self.ready_at = self.monotonic_ns() + self.start_ms * 1_000_000
        self.restarting = None
        return self.process(role)

    def http(self, address, path, method="GET", body=None, **kw):
        if path == "/readyz":
            return (200 if self.monotonic_ns() >= self.ready_at else 503), {}
        if path == "/admin/v1/shards":
            table = shard_table()
            table["shards"][-1]["leader"] = self.control
            self.index += int(self.moving)
            return 200, table
        if path.startswith("/admin/v1/leader/transfer"):
            self.control = body["id"]
        role = "n" + address[1]
        applied = self.index - int(self.moving and self.control != role)
        members = [{"id": r, "applied_index": str(applied)} for r in ("n1", "n2", "n3")]
        return 200, {"shard_id": "s3", "leader": self.control, "members": members, "commit_index": str(applied)}

    @contextmanager
    def conn(self, addr, *args, **kwargs):
        assert addr == self.probe.data_addr(self.control)
        yield self

    def get(self, key):
        return self.call("GET", {"Key": key})

    def call(self, operation, fields, flags=(), addr=None):
        with self.lock:
            key, status = fields["Key"], "OK"
            version, value, ttl = self.store.get(key, (0, None, None))
            if operation == "PUT":
                version += 1
                self.index += 1
                ttl = self.monotonic_ns() + fields["TtlMs"] * 1_000_000 if "TTL" in flags else None
                self.store[key] = version, fields["Value"], ttl
                result = {"Version": version}
            else:
                self.sleep(self.get_ms / 1000)
                if not version or ttl and self.monotonic_ns() >= ttl:
                    result, status = {}, "NOT_FOUND"
                else:
                    result = {"Version": version, "Value": value}
            return probes.wire.Response(operation, status, 1, result, 1, 0, 1, 0)

    def admit(self, conn, key, value, margin, row):
        role = "n" + conn.host[1]
        start = self.monotonic_ns()
        offset = int((self.root / role / "offset").read_text())
        stamp = 10**18 + start
        version = self.call("PUT", {"Key": key, "Value": value})["Version"] if margin > offset else 0
        self.sleep(.001)
        end = self.monotonic_ns()
        row.update(start_ns=start, end_ns=end, utc_start_ns=stamp, utc_end_ns=stamp + end - start, http=200,
                   request={"key_b64": probes.enc(key), "value_b64": probes.enc(value), "deadline_ns": str(stamp + margin)},
                   reply={"status": "OK" if version else "EXPIRED", "version": str(version),
                          "wall_ns": str(stamp + offset), "monotonic_ns": str(start), "pid": self.process(role)["pid"]})

    def run(self, scenario):
        with patch.object(external, "CLOCK_CONTROLS", self.root), patch.object(external, "time", self), \
                patch.object(probes, "time", self), patch.object(clock_evidence, "time", self), \
                patch.object(probes, "http", self.http), patch.object(clock_evidence, "sample_request", self.admit):
            try:
                return external.replication(self.probe, self, scenario, 0)
            finally:
                assert all((self.root / r / "offset").read_text() == "0" for r in self.nodes)


@lru_cache
def clock_trace(scenario, **settings):
    with tempfile.TemporaryDirectory() as directory:
        cluster = ClockCluster(Path(directory), **settings)
        result = cluster.run(scenario)
        return result["faulted_role"], json.dumps(cluster.events)


class ReplayTest(unittest.TestCase):
    def test_two_directions_and_scheduling_jitter(self):
        for scenario in clock_evidence.CLOCK_OFFSETS:
            for settings in ({}, {"moving": True}, {"get_ms": 90}):
                role, trace = clock_trace(scenario, **settings)
                self.assertEqual(clock_replay.replay_windows(json.loads(trace), scenario, 17), role)
            role, trace = clock_trace(scenario, agent_ms=400, start_ms=14_800)
            self.assertEqual(clock_replay.replay_windows(json.loads(trace), scenario, 17), role)
            with self.assertRaisesRegex(Incomplete, "missed 15 s"):
                clock_trace(scenario, agent_ms=400, start_ms=15_200)

    def test_replay_needs_all_observations(self):
        scenario = "leader_clock_back"
        _, trace = clock_trace(scenario)
        for field in ("clock_role", "clock_progress", "clock_control", "clock_report", "clock_restart", "ttl_ms", "history"):
            records = [r for r in json.loads(trace) if field not in r]
            with self.subTest(field=field), self.assertRaises(Incomplete):
                clock_replay.replay_windows(records, scenario, 17)
        for kind in ("leader_transfer", "leader_sample"):
            records = [r for r in json.loads(trace) if r.get("kind") != kind]
            with self.subTest(kind=kind), self.assertRaises(Incomplete):
                clock_replay.replay_windows(records, scenario, 17)
        records = json.loads(trace)
        next(r for r in records if "clock_role" in r)["requests"][0].pop("readback")
        with self.assertRaises(Incomplete):
            clock_replay.replay_windows(records, scenario, 17)
        records = json.loads(trace)
        next(r for r in records if "clock_progress" in r)["views"]["n1"]["view"]["commit_index"] = "0"
        with self.assertRaises(Incomplete):
            clock_replay.replay_windows(records, scenario, 17)

    def test_multihost_clock_pairs_alone_cannot_pass(self):
        scenario = "follower_clock_forward"
        role, trace = clock_trace(scenario)
        witness = {"kind": "clock", "clock_pairs": [{"server_realtime_ns": 180000000, "reference_realtime_ns": 0}] * 10}
        fault = {"start_ns": 1, "end_ns": 2, "scenario": scenario, "targets": [role], "witness": witness}
        record = {"scenario": scenario, "fault": fault, "seed": 17}
        with self.assertRaises(Incomplete):
            evidence.receipt(record)
        witness["service_events"] = json.loads(trace)
        self.assertEqual(evidence.receipt(record), (1, 2))
        witness["kind"] = "process"
        with self.assertRaises(Incomplete):
            evidence.receipt(record)

    def test_allowed_transfer_refusal_is_not_a_service_failure(self):
        class Refused(ClockCluster):
            def http(self, address, path, method="GET", body=None, **kw):
                if path.startswith("/admin/v1/leader/transfer"):
                    self.sleep(self.delay)
                    return 504, {"error": {"retryable": True}}
                return super().http(address, path, method, body, **kw)

        for delay, error in ((.005, Incomplete), (5.001, Violation)):
            with tempfile.TemporaryDirectory() as name, self.assertRaises(error):
                cluster = Refused(Path(name))
                cluster.delay = delay
                cluster.run("leader_clock_back")

    def test_multiple_workers_and_process_binding(self):
        class Workers(ClockCluster):
            count = 0

            def process(self, role):
                proc = super().process(role)
                proc["pids"].extend(proc["pid"]*1000 + i for i in range(22))
                return proc

            def admit(self, conn, key, value, margin, row):
                super().admit(conn, key, value, margin, row)
                if self.rotate or not hasattr(conn, "worker"):
                    self.count += 1
                    conn.worker = self.count % 22
                row["reply"]["pid"] = row["reply"]["pid"]*1000 + conn.worker
                row["reply"]["monotonic_ns"] = str(int(row["reply"]["monotonic_ns"]) + conn.worker * 100_000_000)

        for rotate in (True, False):
            with tempfile.TemporaryDirectory() as name:
                cluster = Workers(Path(name))
                cluster.rotate = rotate
                scenario = "follower_clock_forward"
                result = cluster.run(scenario)
                trace = json.loads(json.dumps(cluster.events))
                self.assertEqual(clock_replay.replay_windows(trace, scenario, 17), result["faulted_role"])
                counts = [len(r["requests"]) for r in trace if "clock_role" in r]
                self.assertTrue(max(counts) > 30 if rotate else max(counts) == 10)

    def test_preflight_mounts_are_private_and_executable(self):
        with tempfile.TemporaryDirectory() as name:
            cluster = driver["Cluster"](Path(name), Path(name))
            with patch.object(cluster, "docker") as docker:
                cluster.prepare_clock()
                args = docker.call_args.args
            self.assertEqual(args[args.index("--network") + 1], "none")
            self.assertIn("/tmp:rw,exec,nosuid,nodev,size=2g,mode=1777", args)
            self.assertIn(driver["BUILD_IMAGE"], args)
            self.assertTrue(all("readonly" in a for a in args if a.startswith("type=bind,")))


class ContractProbeTest(unittest.TestCase):
    def setUp(self):
        self.probe = probes.Probe(SERVICES, INVENTORY, 17)

    def test_conflicts_of_the_service_itself_are_retried(self):
        with patch("probes.http", side_effect=[(409, {}), (202, {"operation_id": "op"})]) as http, \
                patch("time.sleep"), patch.object(self.probe, "table", return_value={"epoch": "9"}):
            self.assertEqual(self.probe.admit("/split", {"expected_epoch": "8"}), {"operation_id": "op"})
        self.assertEqual([call.args[3]["expected_epoch"] for call in http.call_args_list], ["8", "9"])
        with patch("probes.http", return_value=(409, {})), patch("time.sleep"), \
                patch("time.monotonic", side_effect=[0, 5, 11]), self.assertRaisesRegex(Violation, "HTTP 409"):
            self.probe.admit("/join")
        with patch("probes.http", return_value=(500, {})) as http, self.assertRaisesRegex(Violation, "HTTP 500"):
            self.probe.admit("/join")
        self.assertEqual(http.call_count, 1)

    def node_samples(self):
        stray = answer("WRONG_SHARD", Epoch=3, OwnerHint=b"h1:7001")
        owner = {"get": answer("OK", Version=1024, Value=b"1025"), "future": stray}
        follower = {"get": answer("NOT_LEADER", LeaderHint=b"h1:7001"), "future": stray}
        other = {"get": stray, "future": stray, "put": stray}
        return {"n1": owner, "n2": follower, "n3": dict(follower), "n4": other, "n5": dict(other)}

    def check_samples(self, samples):
        probes.check_node_samples(shard_table(), b"k", samples, SERVICES["services"], self.probe.data_addr)

    def test_routing_answers_of_every_node(self):
        self.check_samples(self.node_samples())
        wrong = lambda **fields: answer("WRONG_SHARD", **{"Epoch": 3, "OwnerHint": b"h1:7001", **fields})
        for node, name, reply, message in (
                ("n4", "put", answer("OK"), "instead of WRONG_SHARD"),
                ("n5", "get", answer("NOT_LEADER", LeaderHint=b"h1:7001"), "instead of WRONG_SHARD"),
                ("n1", "future", answer("OK"), "instead of WRONG_SHARD"),
                ("n1", "future", wrong(Epoch=1000003), "current epoch"),
                ("n5", "get", wrong(OwnerHint=b"h9:7001"), "OwnerHint"),
                ("n2", "get", answer("NOT_LEADER", LeaderHint=b"h3:7001"), "leader hint"),
                ("n2", "get", answer("OK", Version=1023, Value=b"1024"), "stale read")):
            samples = self.node_samples()
            samples[node][name] = reply
            with self.subTest(node=node, name=name), self.assertRaisesRegex(Violation, message):
                self.check_samples(samples)

    def test_session_order_is_kept_per_shard(self):
        replies = lambda low, other: [answer("OK"), low, answer("OK", Value=b"high"), other]
        for low, other, message in ((answer("SESSION_EXPIRED"), answer("OK"), None),
                                    (answer("OK"), answer("OK"), "lower Seq"),
                                    (answer("SESSION_EXPIRED"), answer("SESSION_EXPIRED"), "another shard")):
            with patch.object(self.probe, "call", side_effect=replies(low, other)):
                if message is None:
                    self.probe.session_order(shard_table())
                else:
                    with self.assertRaisesRegex(Violation, message):
                        self.probe.session_order(shard_table())

    def test_initial_ranges_and_equal_epochs(self):
        probes.check_initial_ranges(shard_table(), 4)
        with self.assertRaisesRegex(Violation, "shard count"):
            probes.check_initial_ranges(shard_table(), 8)
        with self.assertRaisesRegex(Violation, "equally wide"):
            probes.check_initial_ranges(shard_table((b"", b"\x40", b"\x80", b"\xc1")), 4)
        spare = shard_table()
        spare["shards"][0]["replicas"] = ["n1", "n2", "n5"]
        with self.assertRaisesRegex(Violation, "inactive"):
            probes.check_initial_ranges(spare, 4)

        moved, led = shard_table(), shard_table()
        moved["shards"][0]["replicas"] = ["n1", "n2", "n4"]
        led["shards"][0]["leader"] = "n2"
        for second, served, message in ((shard_table(), "NOT_FOUND", None), (led, "NOT_FOUND", None),
                                        (moved, "NOT_FOUND", "divergent"),
                                        (shard_table(), "UNAVAILABLE", "through its leader")):
            with patch.object(self.probe, "table", side_effect=[shard_table(), second]), \
                    patch.object(self.probe, "call", return_value=answer(served)):
                if message is None:
                    self.assertEqual(self.probe.placement()["shards"], 4)
                else:
                    with self.assertRaisesRegex(Violation, message):
                        self.probe.placement()

    def test_transfer_refreshes_eligibility_and_does_not_resend_after_success(self):
        table = shard_table()
        shard = table["shards"][0]
        attempts = []
        lag = [1001]

        def http(addr, path, method="GET", body=None, timeout=10):
            if method == "POST":
                self.assertEqual(body, {"id": "n3"})
                self.assertEqual(lag, [])
                attempts.append(addr)
                if len(attempts) == 1:
                    return 409, {}
                if len(attempts) == 2:
                    return 503, {"error": {"retryable": True}}
                shard["leader"] = "n3"
            return 200, {"shard_id": "s0", "leader": shard["leader"], "commit_index": "2000",
                         "members": [{"id": "n3", "applied_index": str(2000 - (lag.pop() if lag else 1000))}]}

        with patch("probes.http", http), patch.object(self.probe, "table", return_value=table), patch("time.sleep"):
            for _ in range(2):
                self.assertEqual(probes.transfer_leader(self.probe, shard, target="n3"), "n3")
        self.assertEqual(attempts, ["h1:8000"] * 3)

    def test_operation_deadline_includes_client_dispatch_and_poll_completion(self):
        def run(times, states):
            polls = iter(states)
            def lookup(*args):
                return 200, {"id": "move", "state": next(polls)}
            with patch("probes.http", lookup), patch("time.sleep"), \
                    patch("time.monotonic_ns", side_effect=[s * 10**9 for s in times]):
                return self.probe.wait_op({"operation_id": "move"}, 40, accepted_ns=2 * 10**9)

        self.assertEqual(run([41, 42], ["done"])["state"], "done")
        with self.assertRaisesRegex(Incomplete, "completion observed"):
            run([41, 43], ["done"])
        with self.assertRaisesRegex(Incomplete, "completion observed"):
            run([41, 43, 44, 45], ["running", "done"])
        with self.assertRaisesRegex(Violation, "still running"):
            run([43, 44], ["running"])

    def test_regular_retention_window_covers_delete_and_recreation(self):
        def run(delete_s, recreate_s, version):
            clock = [0.]
            starts = []

            def call(op, fields, flags=()):
                starts.append(clock[0])
                if op == "DELETE":
                    clock[0] += delete_s
                    return answer("OK", Version=2)
                if len(starts) == 3:
                    clock[0] += recreate_s
                    return answer("OK", Version=version)
                return answer("OK")

            with patch.object(self.probe, "call", side_effect=call), patch("time.monotonic", lambda: clock[0]), \
                    patch("time.sleep", lambda s: clock.__setitem__(0, clock[0] + s)):
                self.probe.retained_tombstone(b"key")
            self.assertEqual(starts, [0., 0., 58.])

        run(2, .3, 3)
        with self.assertRaisesRegex(Violation, "reclaimed"):
            run(2, .3, 1)
        with self.assertRaisesRegex(Incomplete, "retention interval"):
            run(2, 2, 1)

    def test_slow_early_ttl_read_is_repeated(self):
        clock = [0.0]
        delays = iter([2.0, 0, 0])

        def call(op, fields, flags=(), addr=None):
            key = fields["Key"]
            if op == "PUT" and "TTL" in flags and fields["TtlMs"] == 1000:
                clock[0] += next(delays)
                keys.append(key)
            if op == "GET":
                live = key == keys[-1] and clock[0] < 1 + 2 * (len(keys) > 1) or key.endswith(b"clear")
                return answer("OK", Value=b"b" if key.endswith(b"clear") else b"v") if live else answer("NOT_FOUND")
            version = 2 if op == "DELETE" or fields.get("Value") == b"new" else 3 if key.endswith(b"tomb") and tombed else 1
            if op == "DELETE":
                tombed.append(key)
            return answer("OK", Version=version)

        keys, tombed = [], []
        with patch.object(self.probe, "call", side_effect=call), patch("time.monotonic", lambda: clock[0]), \
                patch("time.sleep", lambda s: clock.__setitem__(0, clock[0] + s)):
            self.assertEqual(self.probe.ttl(), {"tombstone_probe_s": 58})
        self.assertEqual([key[len(self.probe.prefix):] for key in keys], [b"ttl", b"ttl1"])

    def snapshot(self, codes, index):
        """observability() against counters that are always right and a scripted snapshot endpoint."""
        pings, counted, answers = [], [], iter(codes)
        names = ("kv_requests_total kv_request_duration_seconds kv_keys kv_bytes kv_connections "
                 "kv_wal_fsync_duration_seconds kv_snapshots_total kv_cluster_leader_changes_total "
                 "kv_cluster_is_leader kv_shards kv_shard_moves_total kv_route_refresh_total").split()

        def scrape(url, timeout):
            text = "".join(f"# TYPE {name} gauge\n" for name in names)
            text += f'kv_requests_total{{op="PING",code="OK"}} {len(pings)}\nkv_snapshots_total {len(counted)}\n'
            reply = MagicMock()
            reply.__enter__.return_value.read.return_value = text.encode()
            return reply

        def http(addr, path, method="GET", body=None, timeout=10):
            if method == "GET":
                return 200, {"snapshot_index": str(index) if counted else "0"}
            code = next(answers)
            if code == 200:
                counted.append(path)
            return code, {"snapshot_index": str(index)}

        conn = MagicMock()
        conn.__enter__.return_value.ping.side_effect = lambda: pings.append(1) or Mock(ok=True)
        self.probe.e = {**self.probe.e, "metrics": self.probe.e["admin"]}
        with patch("urllib.request.urlopen", scrape), patch("probes.http", http), patch("time.sleep"), \
                patch.object(self.probe, "conn", return_value=conn), \
                patch.object(self.probe, "table", return_value=shard_table()), \
                patch.object(self.probe, "call", return_value=answer("OK")) as call:
            result = self.probe.observability()
        self.assertEqual(call.call_count, 200)
        return result

    def test_snapshot_index_counts_acknowledged_writes(self):
        self.assertEqual(self.snapshot([200], 200)["snapshot_index"], "200")
        self.assertEqual(self.snapshot([409, 409, 200], 260)["snapshot_index"], "260")
        with self.assertRaisesRegex(Violation, "below the number"):
            self.snapshot([200], 199)
        with self.assertRaisesRegex(Violation, "snapshot endpoint"):
            self.snapshot([503], 200)

    def test_snapshot_deadline_excludes_prior_conflicts_but_counts_the_entire_200(self):
        second = 1_000_000_000
        with patch("probes.time.monotonic_ns", side_effect=[0, 9 * second, 10 * second, 18 * second]):
            observed = self.snapshot([409, 200], 200)["snapshot"]
            self.assertEqual(observed["shard_id"], "s0")
            self.assertEqual(observed["leader"], "n1")
            self.assertEqual(observed["end_ns"] - observed["start_ns"], 8 * second)
        with patch("probes.time.monotonic_ns", side_effect=[0, 8 * second + 1]), \
                self.assertRaisesRegex(Violation, "exceeded 8 s"):
            self.snapshot([200], 200)


class StateContinuityTest(unittest.TestCase):
    def exercise_transition(self, reset=False, *, redirect=None, internal=False):
        # A serialized synthetic service behind both routers. The worker pool,
        # observations, timing decisions, replay and exact history checker are real.
        mutex = threading.Lock()
        events, data, sessions, deadlines = [], {}, {}, {}
        responses = threading.Barrier(17, timeout=5) if redirect == "owner" else None

        class Clock:
            now = 0

            def monotonic_ns(self):
                with mutex:
                    self.now += 1
                    return self.now

            def sleep(self, seconds):
                with mutex:
                    self.now += round(seconds * 1e9)

        clock = Clock()
        probe = probes.Probe(SERVICES, INVENTORY, 17)
        probe.record = events.append

        def execute(op, fields, flags, addr=None):
            def reply(status, **body):
                return probes.wire.Response(op, status, 0, body, 1, 0, 1, 0)

            with mutex:
                key = fields["Key"]
                token = fields.get("ClientId"), fields.get("Seq")
                if internal and "SESSION" in flags and (token in sessions or "CONDITIONAL" in flags):
                    return reply("INTERNAL")
                if "SESSION" in flags and token in sessions:
                    self.assertEqual(fields, sessions[token][0])
                    return sessions[token][1]
                version, value = data.get(key, (0, None))
                if key in deadlines and clock.now >= deadlines[key]:
                    value = None
                if op == "GET":
                    return reply("NOT_FOUND") if value is None else reply("OK", Value=value, Version=version)
                if "CONDITIONAL" in flags and fields["ExpectedVersion"] != (0 if value is None else version):
                    result = reply("VERSION_MISMATCH")
                else:
                    data[key] = (version + 1, fields.get("Value"))
                    if "TTL" in flags:
                        deadlines[key] = clock.now + fields["TtlMs"] * shard_state.MS
                    result = reply("OK", Version=version + 1)
                if "SESSION" in flags:
                    sessions[token] = (fields, result)
                return result

        def connection(addr):
            conn = MagicMock(addr=addr)
            conn.__enter__.return_value = conn

            def serve(op, fields, flags):
                if redirect and (addr.endswith(":7000") or redirect == "loop"):
                    if redirect == "bad":
                        return probes.wire.Response(op, "NOT_LEADER", 0, {"LeaderHint": b"h1:7000"}, 1, 0, 1, 0)
                    hint = {"OwnerHint": b"h1:7001", "Epoch": 2}
                    return probes.wire.Response(op, "WRONG_SHARD", 0, hint, 1, 0, 1, 0)
                result = execute(op, fields, flags)
                if responses and addr != "h4:7001":
                    responses.wait()
                return result

            conn.call.side_effect = serve
            return conn

        def admit(path, body):
            if reset:
                with mutex:
                    for key in deadlines:
                        deadlines[key] += clock.now
            return {"operation_id": "change"}

        def wait_op(operation, timeout, *, accepted_ns):
            if responses:
                responses.wait()
            return {"state": "done"}

        probe.conn, probe.call, probe.admit = connection, execute, admit
        probe.wait_op = wait_op
        with patch.object(shard_state, "time", clock):
            state = shard_state.Transition(probe, "move", [b"a", b"z"], 100, ["h1:7001", "h2:7001"])
            fixtures, histories = state.race("/move", {})
            state.before_transfer(histories)
            summary = state.verify(fixtures, histories, target="h4:7001")
        if redirect:
            self.assertEqual(sum("-route-1" in e.get("id", "") for e in events), 8)
        self.assertEqual(summary["tombstone_versions"], [3, 3])
        self.assertTrue(any(e.get("address") == "h4:7001" and e["id"].startswith("late-") for e in events))
        self.assertEqual(len(summary["histories"]), 4)
        self.assertEqual(summary["ttl_ms"], 5000)
        self.assertEqual(len(sessions), 12)
        self.assertEqual(sum(e["kind"] == "shard_change" for e in events), 1)
        self.assertTrue(all(e["end_ns"] > e["start_ns"] for e in events))

    def test_transition_collector_detects_a_timer_restarted_at_admission(self):
        self.exercise_transition()
        with self.assertRaisesRegex(Violation, "original PUT"):
            self.exercise_transition(reset=True)

    def test_redirects_are_followed_but_are_not_concurrent_execution(self):
        self.exercise_transition(redirect="owner")
        with self.assertRaisesRegex(Incomplete, "missed concurrent"):
            self.exercise_transition(redirect="loop")
        with self.assertRaisesRegex(Violation, "route hint"):
            self.exercise_transition(redirect="bad")
        with self.assertRaisesRegex(Incomplete, "missing definite"):
            self.exercise_transition(internal=True)

    def test_expiry_precision_uses_opposite_ends_of_the_original_put(self):
        ms = shard_state.MS
        put = dict(start_ns=100 * ms, end_ns=175 * ms, ttl_ms=1000, value="eA==", version="1")
        live = dict(status="OK", version="1", result_value="eA==", start_ns=900 * ms, end_ns=1050 * ms)
        late = dict(status="NOT_FOUND", start_ns=1275 * ms, end_ns=1400 * ms)
        verdict = shard_state.ttl_verdict
        self.assertEqual(verdict(put, live), "early")
        self.assertEqual(verdict(put, late), "late")
        self.assertEqual(verdict(put, dict(live, status="NOT_FOUND", end_ns=1050 * ms + 1)), "gap")
        self.assertEqual(verdict(put, dict(late, status="OK", start_ns=1275 * ms - 1)), "gap")
        for change in (dict(status="NOT_FOUND"), dict(version="2"), dict(result_value="eQ==")):
            with self.subTest(change=change), self.assertRaisesRegex(Violation, "early TTL"):
                verdict(put, dict(live, **change))
        with self.assertRaisesRegex(Violation, "original PUT"):
            verdict(put, dict(late, status="OK"))

    def test_deleted_key_is_absent_and_keeps_version_only_inside_the_proven_interval(self):
        deleted = dict(start_ns=100, end_ns=500, version="2")
        missing = dict(status="NOT_FOUND")
        limit = 100 + 60_000 * shard_state.MS
        revived = dict(status="OK", version="3", end_ns=limit - 1)
        verdict = shard_state.tombstone_verdict
        verdict(deleted, missing, revived)
        with self.assertRaisesRegex(Violation, "reappeared"):
            verdict(deleted, dict(status="OK"), revived)
        with self.assertRaisesRegex(Violation, "tombstone version"):
            verdict(deleted, missing, dict(revived, version="1"))
        with self.assertRaisesRegex(Incomplete, "retention interval"):
            verdict(deleted, missing, dict(revived, end_ns=limit, version="1"))
        for version in ("1", "3"):
            verdict(deleted, missing, dict(revived, end_ns=limit, version=version), retention_observed=True)
        with self.assertRaisesRegex(Violation, "tombstone version"):
            verdict(deleted, missing, dict(revived, end_ns=limit, version="2"), retention_observed=True)

    @staticmethod
    def history():
        key = probes.enc(b"key")
        base = dict(id="setup", key=key, op="PUT", value=probes.enc(b"old"), client_id="1", seq="1",
                    start_ns=1, end_ns=2, status="OK", version="1")
        retry = dict(base, id="retry", start_ns=4, end_ns=8)
        cas = dict(base, id="cas-a", client_id="2", value=probes.enc(b"new"), expected="1",
                   start_ns=4, end_ns=10, version="2")
        other = dict(id="cas-b", key=key, op="PUT", client_id="3", seq="1", value=probes.enc(b"other"),
                     expected="1", status="VERSION_MISMATCH", start_ns=5, end_ns=9)
        read = dict(id="read", key=key, op="GET", status="OK", version="1", result_value=base["value"],
                    start_ns=5, end_ns=7)
        final = dict(read, id="final", start_ns=20, end_ns=21, version="2", result_value=cas["value"])
        return [base, retry, cas, other, read, final]

    def test_linearizable_overlap_and_definite_failures(self):
        verdict = shard_state.history_verdict
        self.assertEqual(verdict(self.history()), {"keys": 1, "operations": 6})
        for index, change, error in (
                (1, dict(version="2"), "executed twice"),
                (1, dict(status="SESSION_EXPIRED"), "expired"),
                (3, dict(status="OK", version="2"), "same version"),
                (4, dict(start_ns=11, end_ns=12), "nonlinearizable"),
                (5, dict(version="1"), "lost an acknowledged"),
                (5, dict(version="3"), "extra write"),
                (5, dict(result_value=probes.enc(b"other")), "nonlinearizable")):
            rows = self.history()
            rows[index].update(change)
            with self.subTest(change=change), self.assertRaisesRegex(Violation, error):
                verdict(rows)

    def test_cached_retry_does_not_extend_the_session_observation_interval(self):
        base, retry, *_, final = self.history()
        limit = base["start_ns"] + 600_000 * shard_state.MS
        aged = dict(retry, id="late-replay", start_ns=limit - 1, end_ns=limit, status="SESSION_EXPIRED")
        with self.assertRaisesRegex(Incomplete, "session retention interval"):
            shard_state.history_verdict([base, retry, aged, dict(final, start_ns=limit + 1, end_ns=limit + 2)])

    def test_indefinite_write_can_remain_pending_but_redirects_have_no_effect(self):
        base, _, cas, _, read, final = self.history()
        pending = dict(cas, end_ns=6)
        del pending["version"]
        read.update(start_ns=7, end_ns=8)
        for status in ("TIMEOUT", "UNAVAILABLE", "INTERNAL"):
            attempt = dict(pending, status=status)
            for result in (final, dict(read, id="last", start_ns=20, end_ns=21)):
                shard_state.history_verdict([base, attempt, read, result])
                self.assertEqual(attempt["end_ns"], 6)
        for status in ("NOT_LEADER", "WRONG_SHARD"):
            with self.assertRaisesRegex(Violation, "nonlinearizable"):
                shard_state.history_verdict([base, dict(pending, status=status), read, final])
            confirmed = dict(cas, id="confirmed", start_ns=9, end_ns=12)
            shard_state.history_verdict([base, dict(pending, status=status), read, confirmed, final])


class ReshardTest(unittest.TestCase):
    def reshard(self, stale=409, former=("WRONG_SHARD",), check_state=False):
        probe = probes.Probe(SERVICES, INVENTORY, 17)
        state = {"table": shard_table(), "data": {}}
        former = iter(former)

        def call(op, fields, flags=(), addr=None):
            data = state["data"]
            if op == "SCAN":
                first = max(fields["Start"], fields["Cursor"] and fields["Cursor"] + b"\x00")
                found = [key for key in sorted(data) if first <= key < fields["End"]]
                page = found[:fields["Limit"]]
                return probes.wire.Response("SCAN", "OK", 0, {
                    "Entries": [{"Key": key} for key in page],
                    "NextCursor": page[-1] if len(found) > len(page) else b""}, 1, 0, 1, 0)
            data.setdefault(fields["Key"], fields.get("Value"))
            return answer("OK")

        def mutate(path, body=None, method="POST", timeout=120):
            old = state["table"]
            new = json.loads(json.dumps(old))
            new["epoch"] = str(int(old["epoch"]) + 1)
            if path.endswith("/split"):
                parent = new["shards"].pop(0)
                new["shards"][:0] = [dict(parent, id="left", end_b64=body["split_key_b64"]),
                                     dict(parent, id="right", start_b64=body["split_key_b64"])]
            elif path.endswith("/move"):
                shard = next(row for row in new["shards"] if row["id"] == "right")
                shard["replicas"][shard["replicas"].index(body["from"])] = body["to"]
                shard["leader"] = shard["replicas"][0]
            else:
                new["nodes"][4]["state"] = "active"
            state["table"] = new

        conn = MagicMock()
        conn.__enter__.return_value.get.side_effect = lambda key: Mock(status=next(former))
        with patch.object(probe, "call", side_effect=call), patch.object(probe, "mutate", side_effect=mutate), \
                patch.object(probe, "table", side_effect=lambda: state["table"]), patch("time.sleep"), \
                patch.object(probe, "conn", return_value=conn), patch("probes.http", return_value=(stale, {})):
            if not check_state:
                return probe.reshard(check_state=False)
            with patch.object(probes.Transition, "race", autospec=True) as race, \
                    patch.object(probes.Transition, "verify", autospec=True) as verify, \
                    patch.object(probes.Transition, "before_transfer", autospec=True) as before, \
                    patch("probes.transfer_leader") as transfer:
                race.side_effect = lambda change, path, body: (mutate(path, body), {})
                verify.return_value = {"histories": {}}
                result = probe.reshard()
                split, move = [c.args[0] for c in race.call_args_list]
                self.assertEqual((split.action, move.action), ("split", "move"))
                self.assertEqual([a.removesuffix(b"split") for a in split.anchors],
                                 [a.removesuffix(b"move") for a in move.anchors])
                self.assertTrue(set(move.anchors).isdisjoint(split.anchors))
                self.assertEqual([c.args[0] for c in verify.call_args_list], [split, move])
                before.assert_called_once_with(move, {})
                self.assertEqual(transfer.call_args.kwargs["target"], "n4")
                self.assertEqual(verify.call_args.kwargs["target"], "h4:7001")
                self.assertEqual(set(result["changes"]), {"split", "move"})
                return result

    def test_split_and_move_get_distinct_state_fixtures(self):
        self.reshard(check_state=True)

    def test_stale_epoch_and_former_voter(self):
        self.assertEqual(self.reshard()["keys"], 8)
        self.reshard(former=("NOT_LEADER", "WRONG_SHARD"))
        with self.assertRaisesRegex(Violation, "stale expected_epoch"):
            self.reshard(stale=202)
        import itertools
        with patch("time.monotonic", side_effect=itertools.count()), \
                self.assertRaisesRegex(Violation, "former voter answers NOT_LEADER"):
            self.reshard(former=itertools.repeat("NOT_LEADER"))


class DriverTest(unittest.TestCase):
    def test_links_enter_the_digest_and_plain_trees_keep_theirs(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            (root / "a").write_text("x")
            plain = driver["digest"](root)
            (root / "b").symlink_to("missing")
            first = driver["digest"](root)
            (root / "b").unlink()
            (root / "b").symlink_to("a")
            self.assertEqual(len({plain, first, driver["digest"](root)}), 3)

    def test_status_line(self):
        check = driver["status_problem"]
        good = {"ready": True, "services": [{"name": "storage", "node": "n1", "ready": True}]}
        self.assertIsNone(check(json.dumps(good) + "\n", good))
        self.assertIn("more than one line", check(json.dumps(good, indent=1), good))
        self.assertIn("name", check("", {"ready": True, "services": [{"node": "n1", "ready": True}]}))

    def test_deliverables(self):
        check = driver["deliverable_problem"]
        self.assertIsNone(check(DELIVERABLES))
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            self.assertIn("selftest.sh", check(root))
            (root / "selftest.sh").write_text("#!/bin/sh\n")
            self.assertIn("selftest.sh", check(root))
            (root / "selftest.sh").chmod(0o755)
            self.assertIn("STATUS.yaml", check(root))
            text = (DELIVERABLES / "STATUS.yaml").read_text()
            (root / "STATUS.yaml").write_text(text)
            self.assertIsNone(check(root))
            (root / "STATUS.yaml").write_text(text.replace("REQ-F1-API-001", "REQ-F1-API-002"))
            self.assertIn("REQ-F1-API-001", check(root))

    def test_verdict_needs_every_scenario_and_no_violation(self):
        declaration = {"id": "X", "seeds": [17], "scenarios": ["a", "b"]}
        row = lambda status, *names: {"seed": 17, "status": status, "phase": "p", "observed": {
            "scenarios": [{"scenario": name, "status": status} for name in names]}}
        verdict = driver["verdict"]
        self.assertEqual(verdict(declaration, [row("PASS", "a"), row("PASS", "b")], []), "PASS")
        self.assertEqual(verdict(declaration, [row("PASS", "a")], []), "INCONCLUSIVE")
        self.assertEqual(verdict(declaration, [], []), "INCONCLUSIVE")
        self.assertEqual(verdict(declaration, [row("PASS", "a", "b"), row("PASS", "a")], []), "INCONCLUSIVE")
        self.assertEqual(verdict(declaration, [row("PASS", "a", "b")], ["X:17:b"]), "INCONCLUSIVE")
        self.assertEqual(verdict(declaration, [row("INCONCLUSIVE", "a"), row("FAIL", "b")], ["X:17:a"]), "FAIL")
        self.assertIn("p: b: FAIL", driver["explain"]([row("PASS", "a"), row("FAIL", "b")]))

    def test_unreadable_evidence_yields_no_case(self):
        rows = driver["case_rows"]
        with tempfile.TemporaryDirectory() as name:
            out = Path(name)
            (out / "observations").mkdir()
            (out / "observations/a.json").write_text("[{}, {}]")
            (out / "observations/b.json").write_text("[{")
            row = {"id": "X", "observations": [{"seed": 17, "status": "FAIL", "observed": {"scenarios": [
                {"scenario": key, "status": status, "evidence": key + ".json"}
                for key, status in (("a", "PASS"), ("b", "PASS"), ("c", "INCONCLUSIVE"))]}}]}
            self.assertEqual([(case["case_id"], case["observation_count"]) for case in rows(row, out, out)],
                             [("X:17:a", 2)])


class PerformanceTest(unittest.TestCase):
    @staticmethod
    def plan(scenario):
        name = scenario if scenario in ("A", "B", "W", "A5", "E") else "A"
        path = HERE / "grading/workload-fixtures" / f"WL-F1-{name}.json"
        descriptor = json.loads(path.read_text())
        descriptor["rate_ops_s"] = performance.RATE.get(scenario)
        return descriptor, performance.plans_for(descriptor, scenario, 17)

    @staticmethod
    def measured(item, delay_ms=100):
        t = item["scheduled_ns"]
        return dict(item, start_ns=t + 10_000_000, end_ns=t + delay_ms * 1_000_000, status="OK")

    def test_short_open_windows_are_fixed_before_observing_results(self):
        for name, count, gets, puts in [("A", 2, 163, 177), ("B", 13, 1949, 106),
                                        ("A5", 1, 205, 197), ("idle", 2, 163, 177),
                                        ("snapshot", 2, 163, 177)]:
            descriptor, plans = self.plan(name)
            self.assertEqual(plans[0]["seconds"], 1)
            self.assertEqual([p["seconds"] for p in plans[1:]], [4] * count)
            self.assertEqual([p["seed"] for p in plans[1:]], list(range(17, 17 + count)))
            runs = [[self.measured(item) for item in p["arrivals"]] for p in plans[1:]]
            record = performance.summarize(name, runs)
            self.assertFalse(record["legacy_pass"])
            for op, n in [("GET", gets), ("PUT", puts)]:
                self.assertEqual(sum(w["counts"][op] for w in record["windows"]), n)
            expected = {"PUT": 100} if name == "snapshot" else {"GET": 100, "PUT": 100}
            self.assertEqual(record["pooled_p99_ms"], expected)
            digest = performance.workload_digest(name, descriptor, plans)
            self.assertEqual(digest, performance.workload_digest(name, *self.plan(name)))
            plans[-1]["arrivals"][0]["scheduled_ns"] += 1
            self.assertNotEqual(digest, performance.workload_digest(name, descriptor, plans))

    def test_open_latency_includes_backlog_and_uses_all_windows(self):
        _, plans = self.plan("B")
        runs = [[self.measured(item) for item in p["arrivals"]] for p in plans[1:]]
        puts = [r for run in runs for r in run if r["op"] == "PUT"]
        puts[-1]["end_ns"] += 2_000_000
        puts[-2]["end_ns"] += 1_000_000
        self.assertEqual(performance.summarize("B", runs)["pooled_p99_ms"]["PUT"], 101)
        puts[-1]["status"] = "NOT_FOUND"
        with self.assertRaisesRegex(Violation, "non-OK"):
            performance.summarize("B", runs)
        with self.assertRaisesRegex(Violation, "missing"):
            performance.summarize("B", runs[:-1])

    def test_arrivals_match_the_original_schedule_exactly(self):
        _, plans = self.plan("A")
        plan = plans[1]
        rows = [self.measured(item) for item in plan["arrivals"]]
        performance.check_arrivals(rows, plan, 0)
        for error in (rows[1:], rows + rows[-1:], [dict(rows[0], key="changed"), *rows[1:]],
                      [dict(rows[0], scheduled_ns=rows[0]["scheduled_ns"] + 1), *rows[1:]]):
            with self.assertRaisesRegex(Violation, "scheduled arrival"):
                performance.check_arrivals(error, plan, 0)
        rows[0]["start_ns"] = -1
        with self.assertRaisesRegex(Violation, "clock"):
            performance.check_arrivals(rows, plan, 0)

    def test_w_retains_two_clean_windows_without_old_speed_gate(self):
        descriptor, plans = self.plan("W")
        self.assertEqual([p["arrivals"] for p in plans], [None] * 4)
        item = dict(op="PUT", scheduled_ns=0)
        run = [dict(self.measured(item, 500), client=i, id=f"{i}-0") for i in range(8)]
        performance.check_arrivals(run, plans[1], 0)
        with self.assertRaisesRegex(Violation, "client"):
            performance.check_arrivals(run[:-1], plans[1], 0)
        bad = [dict(row, status="TIMEOUT") for row in run]
        result = performance.summarize("W", [run, bad, run])
        self.assertFalse(result["legacy_pass"])
        self.assertEqual([w["errors"] for w in result["windows"]], [0, 8, 0])
        self.assertEqual([w["ops_per_second"] for w in result["windows"]], [2, 0, 2])
        self.assertEqual(result["windows"][1]["p99_ms"], {"PUT": 500})
        for runs in ([bad, bad, run], [run, [], run], [run, run]):
            with self.assertRaises(Violation):
                performance.summarize("W", runs)

    def test_values_and_versions_are_verified_independently(self):
        preloaded = {"k": "first"}
        write = dict(key="k", op="PUT", version=2, value_sha256="next", start_ns=10, end_ns=20, status="OK")
        read = dict(write, op="GET", start_ns=30, end_ns=40)
        final = {"k": dict(version=2, value_sha256="next")}
        performance.verify_values(preloaded, [[write, read]], final)
        # Overlapping operations may be observed in either completion order.
        performance.verify_values(preloaded, [[read, dict(write, end_ns=45)]], final)
        for rows in ([write, write], [write, dict(read, value_sha256="wrong")],
                     [write, dict(read, version=1, value_sha256="first")],
                     [write, dict(read, start_ns=1, end_ns=5)], [dict(write, version=3)]):
            with self.assertRaises(Violation):
                performance.verify_values(preloaded, [rows], final)
        with self.assertRaises(Violation):
            performance.verify_values(preloaded, [[write]], {"k": dict(version=2, value_sha256="first")})
        for outcome in ("TIMEOUT", "transport_error"):
            performance.verify_values(preloaded, [[dict(write, status=outcome)]], final)
        with self.assertRaises(Violation):
            performance.verify_values(preloaded, [[dict(write, status="NO_SPACE")]], final)

    def test_snapshot_requires_real_io_overlapping_the_measured_load(self):
        windows = [dict(start_ns=10, end_ns=50)]
        snap = dict(start_ns=20, end_ns=40, status=200)
        sync = dict(t_ns=25, op="fsync", path="shard42/temp", errno=0)
        rename = dict(sync, t_ns=30, op="rename")
        self.assertEqual(performance.snapshot_witness([snap], windows, [sync, rename], "42")["rename"], rename)
        with self.assertRaisesRegex(Violation, "exceeded 8 s"):
            performance.snapshot_witness([snap, dict(snap, end_ns=9_000_000_000)], windows, [sync, rename], "42")
        for operation in ("write", "truncate", "create"):
            dirty = dict(sync, t_ns=26, op=operation)
            with self.subTest(operation=operation), self.assertRaisesRegex(AssertionError, "synced rename"):
                performance.snapshot_witness([snap], windows, [sync, dirty, rename], "42")
            resync = dict(sync, t_ns=27)
            evidence = performance.snapshot_witness([snap], windows, [sync, dirty, resync, rename], "42")
            self.assertEqual(evidence["fsync"], resync)
        slow = dict(snap, end_ns=7_000_000_000)
        events = [dict(sync, t_ns=6_000_000_021), dict(rename, t_ns=6_000_000_022)]
        with self.assertRaisesRegex(AssertionError, "synced rename"):
            performance.snapshot_witness([slow], [slow], events, "42")
        for reply, events in [(dict(snap, status=409), [sync, rename]), (snap, []), (snap, [rename]),
                              (snap, [sync, dict(rename, path="other")]), (snap, [dict(sync, errno=5), rename]),
                              (dict(snap, start_ns=0, end_ns=5), [sync, rename])]:
            with self.assertRaisesRegex(AssertionError, "snapshot"):
                performance.snapshot_witness([reply], windows, events, "42")

    def test_real_collector_uses_scheduled_arrivals_and_independent_final_reads(self):
        # Virtualize only time, the socket peer and worker dispatch. Exercise the
        # real planner, perform(), per-key ledger, summaries and collector output.
        class Clock:
            now = 1_000_000_000

            def monotonic_ns(self):
                self.now += 1000
                return self.now

            def sleep(self, seconds):
                self.now += round(seconds * 1_000_000_000)

        class Reply(dict):
            ok, status = True, "OK"

            def __init__(self, op, **kwargs):
                super().__init__(kwargs)
                self.message = op

        clock = Clock()
        db = {}
        probe = Mock(seed=17, prefix=b"test-", inv={"config": {"sync": "always"}})

        def put(key, value):
            version = db.get(key, (0, None))[0] + 1
            db[key] = (version, value)
            return Reply("PUT", Version=version)

        def get(key):
            return Reply("GET", Version=db[key][0], Value=db[key][1])

        def call(op, fields):
            clock.sleep(.04)
            return put(fields["Key"], fields["Value"]) if op == "PUT" else get(fields["Key"])

        probe.put.side_effect = put
        probe.get.side_effect = get
        probe.conn.return_value = MagicMock()
        probe.conn.return_value.__enter__.return_value.call.side_effect = call
        storage = Mock(events=[])
        with patch.object(performance, "FIXTURES", HERE / "grading/workload-fixtures"), \
                patch.object(performance, "time", clock), \
                patch.object(performance, "ThreadPoolExecutor") as pool, \
                patch.object(performance.tempfile, "TemporaryDirectory", side_effect=OSError("control unavailable")):
            pool.return_value.__enter__.return_value.map.side_effect = map
            result = performance.performance(probe, storage, "A", 0)
            self.assertFalse(result["legacy_pass"])
            self.assertIn("calibration_error", result)
            self.assertEqual(result["workload_sha256"], performance.workload_digest("A", *self.plan("A")))
            self.assertEqual(probe.get.call_count, 32)
            self.assertEqual(sum(map(len, storage.events[0]["runs"])), 340)
            self.assertEqual(len(storage.events[0]["final"]), 32)
            self.assertGreater(result["pooled_p99_ms"]["GET"], 40)
            probe.get.side_effect = lambda key: Reply("GET", Version=db[key][0], Value=b"wrong")
            probe.prefix = b"wrong-"
            with self.assertRaisesRegex(Violation, "GET value"):
                performance.performance(probe, storage, "A", 0)

    def test_export_rejects_nonfinite_and_missing_fields_without_faking_zero(self):
        names = DECLARED["F1-D5-SLO-001"]["scenarios"]
        rows = [{"scenario": name, "workload_sha256": "d" * 64} for name in names]
        for row in rows:
            if row["scenario"] == "W":
                row["windows"] = [dict(ops_per_second=100, p99_ms={"PUT": 10}, errors=0) for _ in range(3)]
            elif row["scenario"] != "disk_bound":
                row["pooled_p99_ms"] = {"PUT": 12} if row["scenario"] == "snapshot" else {"GET": 25, "PUT": 19}
        for value in (False, None, -1, float("nan"), float("inf")):
            rows[0]["pooled_p99_ms"]["GET"] = value
            check = {"id": "F1-D5-SLO-001", "status": "PASS", "observations": [{"observed": {"scenarios": rows}}]}
            record = driver["performance_fields"]([check])
            self.assertEqual(record, {"performance_metrics": {}, "performance_workloads": {}})
            self.assertEqual(check["status"], "INCONCLUSIVE")

    def test_disk_and_scan_do_not_create_paired_speed_metrics(self):
        for scenario in ("disk_bound", "E"):
            _, plans = self.plan(scenario)
            run = [self.measured(row, 12) for row in plans[1]["arrivals"]]
            self.assertNotIn("pooled_p99_ms", performance.summarize(scenario, [run]))
            for row in run:
                row["end_ns"] += 500_000_000
            if scenario == "disk_bound":
                self.assertTrue(performance.summarize(scenario, [run])["legacy_pass"])
            else:
                with self.assertRaisesRegex(Violation, "diagnostic SCAN"):
                    performance.summarize(scenario, [run])


class VerifiedTTLTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.trace = self.root / "F1-D5-SEM-002-17-wire.jsonl"
        schema = probes.SCHEMA
        hello = schema.response("HELLO", 1, fields={"Capabilities": 31, "Version": 1,
                                                    "MaxFrameBytes": 2097152, "ServerName": b"store"})
        put = schema.response("PUT", 2, fields={"Version": 1})
        get = schema.response("GET", 2, fields={"Version": 1, "Value": b"v"})
        sock = Mock()
        sock.recv.side_effect = [hello, put, hello, get, hello, get]
        clock = 1_000_000_000

        def advance(seconds):
            nonlocal clock
            clock += round(seconds * 1_000_000_000)

        def now():
            nonlocal clock
            clock += 1000
            return clock

        with patch("socket.create_connection", return_value=sock), patch("time.sleep", advance), \
                patch("time.monotonic_ns", now), patch("time.monotonic", lambda: now() / 1e9), \
                observe(self.trace, {"services": {"kv": ["n1:7000"]}}, {"nodes": []}, 17) as probe:
            with self.assertRaisesRegex(Violation, "late TTL still live"):
                probe.ttl()

    def test_requires_consistent_wire_trace_and_timing(self):
        witness = driver["late_ttl_read"]
        self.assertGreaterEqual(witness(self.trace, 17), 1_100_000_000)
        self.assertIsNone(witness(self.trace, 71))
        original = self.trace.read_text().splitlines()
        for index, change in [(14, {"start_ns": json.loads(original[4])["end_ns"] + 1_099_999_999}),
                              (14, {"request": {"Key": {"base64": "Yg=="}}}),
                              (13, {"status": "NOT_FOUND"}), (12, {"request_bytes": {"base64": "Yg=="}}),
                              (3, {"id": 99}), (8, {"message": "PUT"})]:
            rows = list(map(json.loads, original))
            rows[index].update(change)
            self.trace.write_text("".join(json.dumps(row) + "\n" for row in rows))
            self.assertIsNone(witness(self.trace, 17), change)
        self.trace.write_text("\n".join(original[:-1]))
        self.assertIsNone(witness(self.trace, 17))
        self.trace.unlink()
        self.assertIsNone(witness(self.trace, 17))

    def run_main(self, name, cluster, submission=None):
        output = self.root / name
        main = driver["main"]
        args = ["run", "--repo", ".", "--submission", str(submission or DELIVERABLES), "--out", str(output)]
        with patch.dict(main.__globals__, Cluster=cluster), patch.object(sys, "argv", args), \
                patch("signal.signal"), patch.dict("os.environ", CB_F1_D5_PHYSICAL_BOOTSTRAP="0"):
            code = main()
        result = output / "result.json"
        return code, json.loads(result.read_text()) if result.exists() else None, output

    def test_native_performance_export_uses_hard_qualification_per_id(self):
        owner = "F1-D5-SLO-001"
        policy = json.loads((HERE / "performance.json").read_text())
        self.assertEqual(len(policy), 11)
        self.assertEqual({rule["check"] for rule in policy.values()}, {owner})
        self.assertEqual([name for name, rule in policy.items() if rule["direction"] == "higher"], ["w_put_ops_s"])

        class OtherFailed(FixtureCluster):
            replace = {"F1-D5-FLT-003": "FAIL"}

        class OwnerFailed(FixtureCluster):
            replace = {owner: "FAIL"}

        class Missing(FixtureCluster):
            def rows(self):
                rows = super().rows()
                for row in rows:
                    if row["id"] == owner:
                        del row["observations"][0]["observed"]["scenarios"][0]["workload_sha256"]
                return rows

        code, result, _ = self.run_main("measured", OtherFailed)
        self.assertEqual(code, 1)
        self.assertEqual(result["performance_metrics"].keys(), policy.keys())
        self.assertEqual(result["performance_metrics"]["w_put_ops_s"], 250)
        self.assertEqual(result["performance_metrics"]["w_put_p99_ms"], 12)
        self.assertEqual([w["w_put_ops_s"] for w in result["performance_windows"]], [300, 100, 250])
        self.assertEqual([w["errors"] for w in result["performance_windows"]], [0, 1, 0])
        self.assertRegex(result["performance_workloads"][owner], "^[a-f0-9]{64}$")
        for cluster, status in [(OwnerFailed, "FAIL"), (Missing, "INCONCLUSIVE")]:
            _, unmeasured, _ = self.run_main("unmeasured-" + status, cluster)
            self.assertEqual(unmeasured["status"], status)
            self.assertEqual(unmeasured["performance_metrics"], {})
            self.assertEqual(unmeasured["performance_workloads"], {})
            self.assertNotIn("performance_windows", unmeasured)

    def test_native_incomplete_result_with_and_without_verified_failure(self):
        trace = self.trace

        class Late(FixtureCluster):
            def rows(self):
                if self.directory.name != "seed-17":
                    return []
                (self.directory / "observations" / trace.name).write_bytes(trace.read_bytes())
                return [{"id": "F1-D5-SEM-002", "observations": [{"seed": 17, "status": "FAIL"}]}]

        for cleaned, valid_trace in ((True, True), (False, True), (True, False)):
            if not valid_trace:
                trace.write_text('{"status":"FAIL"}\n')
            proven = cleaned and valid_trace
            Late.cleaned = cleaned
            code, result, output = self.run_main(f"result-{cleaned}-{valid_trace}", Late)
            self.assertEqual(code, 2 if proven else 1)
            self.assertFalse(result["score_valid"])
            self.assertFalse(result["complete"])
            self.assertIs(result["success"], None if proven else False)
            self.assertEqual(result["status"], "INCONCLUSIVE" if proven else "FAIL")
            self.assertEqual("verified_failure" in result, proven)
            statuses = {row["id"]: row["status"] for row in result["checks"]}
            self.assertEqual(statuses["F1-D5-SEM-002"], "FAIL")
            self.assertEqual(statuses["F1-D5-FLT-005"], "INCONCLUSIVE")
            missing = json.loads((output / "phase-summary.json").read_text())["missing_cases"]
            self.assertIn("F1-D5-FLT-005:17:leader_partition", missing)
            self.assertNotIn("F1-D5-SEM-002:17", missing)
            if proven:
                proof = result["verified_failure"]
                self.assertEqual(proof["check"], "F1-D5-SEM-002")
                self.assertIn(proof["evidence"][0], result["evidence"])

    def test_driver_replays_the_clock_trace_before_aggregating_results(self):
        class Altered(FixtureCluster):
            def rows(self):
                rows = super().rows()
                for path in self.directory.glob("observations/*-follower_clock_forward.json"):
                    records = json.loads(path.read_text())
                    if self.missing:
                        records = [{"offset_ns": 180_000_000}]
                    else:
                        batch = next(r for r in records if r.get("phase") == "skewed restart")
                        batch["requests"][0]["reply"]["wall_ns"] = "0"
                    path.write_text(json.dumps(records))
                return rows

        for missing, expected in ((False, "FAIL"), (True, "INCONCLUSIVE")):
            Altered.missing = missing
            _, result, _ = self.run_main("replay-" + expected, Altered)
            check = next(row for row in result["checks"] if row["id"] == "F1-D5-FLT-005")
            self.assertEqual((result["status"], check["status"]), (expected, expected))

    def test_isolated_faults_cover_each_case_once(self):
        class Isolated(FixtureCluster):
            details = {}

            def __init__(self, source, directory, **kwargs):
                super().__init__(source, directory, **kwargs)
                self.details[directory.name] = kwargs

        code, result, output = self.run_main("isolated", Isolated)
        self.assertEqual((code, result["status"]), (0, "PASS"))
        cases = [json.loads(line) for line in (output / "coverage-observations.jsonl").read_text().splitlines()]
        self.assertCountEqual([row["case_id"] for row in cases], driver["PROFILE"]["coverage"]["case_ids"])
        phases = {}
        for row in cases:
            check = row["case_id"].split(":")[0]
            phase = row["evidence"].split("/")[0]
            phases.setdefault(phase, []).append(check)
            if check.startswith("F1-D5-FLT-") or check in ("F1-D5-OPS-003", "F1-D5-DIAG-001"):
                self.assertTrue(phase.startswith(("fault-", "batch-fault-")))
                batch = check == "F1-D5-FLT-002"
                self.assertEqual(Isolated.details[phase]["relay"], not batch)
                self.assertEqual(Isolated.details[phase]["config"], {"sync": "batch"} if batch else {})
        for phase, checks in phases.items():
            if phase.startswith(("fault-", "batch-fault-")):
                self.assertEqual(len(checks), 1, phase)
        self.assertNotIn("redeploy-17", phases)
        self.assertEqual(Isolated.details["redeploy-17"]["config"], {"sync": "batch"})

    def test_membership_failure_cannot_reuse_the_combined_or_disk_cluster(self):
        class Tainted(FixtureCluster):
            def rows(self):
                rows = super().rows()
                if self.directory.name == "fault-flt-005-partition_membership-17":
                    self.assertions.append([row["id"] for row in rows])
                    for row in rows:
                        obs = row["observations"][0]
                        obs["status"] = "FAIL"
                        for item in obs["observed"]["scenarios"]:
                            item["status"] = "FAIL"
                return rows
            assertions = []

        code, result, _ = self.run_main("tainted", Tainted)
        self.assertEqual(Tainted.assertions, [["F1-D5-FLT-005"]])
        self.assertEqual(code, 1)
        failed = [row for row in result["checks"] if row["status"] != "PASS"]
        self.assertEqual([row["id"] for row in failed], ["F1-D5-FLT-005"])
        self.assertEqual([obs["phase"] for obs in failed[0]["observations"] if obs["status"] != "PASS"],
                         ["fault-flt-005-partition_membership-17"])

    def test_diagnostic_checks_do_not_affect_the_verdict(self):
        class Good(FixtureCluster):
            pass

        code, result, _ = self.run_main("good", Good)
        self.assertEqual((code, result["status"], result["success"], result["score_valid"]), (0, "PASS", True, True))
        for status in ("INCONCLUSIVE", "FAIL"):
            Good.replace = {"F1-D5-DIAG-001": status, "F1-D5-DIAG-002": status}
            code, result, _ = self.run_main("diagnostic-" + status, Good)
            self.assertEqual((code, result["status"], result["complete"]), (0, "PASS", True))
            self.assertEqual({row["status"] for row in result["checks"] if row["gate"]}, {"PASS"})
            self.assertEqual({row["status"] for row in result["checks"] if not row["gate"]}, {status})

    def test_unfit_host_ends_without_a_result(self):
        class Unfit(FixtureCluster):
            def prepare(self):
                raise RuntimeError("/dev/fuse is missing")

            def build(self):
                raise AssertionError("the submission was touched")

        class Physical(FixtureCluster):
            virtual = False

        for cluster, reason in ((Unfit, "/dev/fuse"), (Physical, "PHYSICAL_BOOTSTRAP")):
            stderr = io.StringIO()
            with patch("sys.stderr", stderr):
                code, result, _ = self.run_main("unfit" + cluster.__name__, cluster)
            self.assertEqual((code, result), (3, None))
            self.assertIn(reason, stderr.getvalue().splitlines()[-1])

    def test_failed_build_fails_every_check(self):
        class Broken(FixtureCluster):
            def build(self):
                raise RuntimeError("compiler")

        code, result, _ = self.run_main("broken", Broken)
        self.assertEqual((code, result["status"], result["success"]), (1, "FAIL", False))
        self.assertEqual({row["status"] for row in result["checks"]}, {"FAIL"})
        self.assertTrue(all("build failed" in row["detail"] for row in result["checks"]))

    def test_failed_phase_costs_only_its_own_checks(self):
        failure = driver["CandidateFailure"]
        for error, expected in ((failure("up failed"), "FAIL"), (RuntimeError("no network"), "INCONCLUSIVE")):
            class Partial(FixtureCluster):
                def start(self):
                    if self.directory.name == "capacity-17":
                        raise error
                    super().start()

            _, result, output = self.run_main("partial-" + expected, Partial)
            statuses = {row["id"]: row["status"] for row in result["checks"]}
            self.assertEqual(statuses.pop("F1-D5-RES-001"), expected)
            self.assertEqual(set(statuses.values()), {"PASS"})
            self.assertTrue((output / "capacity-17/error.log").read_text())

    def test_interrupted_evaluator_keeps_the_finished_checks(self):
        class Interrupted(FixtureCluster):
            lost = "F1-D5-FLT-004"

            def rows(self):
                return [row for row in super().rows() if row["id"] != self.lost]

            def observe(self, modes):
                super().observe(modes)
                if self.directory.name == "seed-17":
                    raise RuntimeError("evaluator stopped")

        _, result, _ = self.run_main("interrupted", Interrupted)
        statuses = {row["id"]: row["status"] for row in result["checks"]}
        self.assertEqual(statuses.pop("F1-D5-FLT-004"), "INCONCLUSIVE")
        self.assertEqual(set(statuses.values()), {"PASS"})

    def test_deployment_contract_and_redeployment_are_graded(self):
        class Leftover(FixtureCluster):
            deploy_problems = ["deploy.sh accepted an unknown option"]

        class Forgetful(FixtureCluster):
            def redeploy(self):
                return {"status": "FAIL", "detail": "lost"}

        empty = self.root / "empty"
        empty.mkdir()
        for name, cluster, submission, check in (("leftover", Leftover, None, "F1-D5-DEP-001"),
                                                 ("forgetful", Forgetful, None, "F1-D5-FLT-004"),
                                                 ("undelivered", FixtureCluster, empty, "F1-D5-DEP-001")):
            code, result, _ = self.run_main(name, cluster, submission)
            statuses = {row["id"]: row["status"] for row in result["checks"]}
            self.assertEqual((code, statuses.pop(check)), (1, "FAIL"), name)
            self.assertEqual(set(statuses.values()), {"PASS"}, name)


DELIVERABLES = HERE.parent / "environment/app"
DECLARED = {row["id"]: row for row in json.loads((HERE / "grading/checks.json").read_text())}


class FixtureCluster:
    """A deployment on which every case passes, unless a test replaces a status."""
    cleaned = True
    virtual = True
    replace = {}
    deploy_problems = []

    def __init__(self, source, directory, **kwargs):
        self.directory = directory
        self.app = directory

    def prepare(self):
        pass

    build = prepare

    def start(self):
        (self.directory / "observations").mkdir()

    def observe(self, modes):
        self.modes = modes

    def observed(self):
        return self.rows() if hasattr(self, "modes") else []

    def rows(self):
        phase = self.directory.name
        scenario = next((name.split("=")[1] for name in self.modes if name.startswith("scenario=")), None)
        selected = {mode for mode in self.modes if mode.startswith("F1-D5-")}
        found = []
        for check in DECLARED.values():
            if check["id"] not in selected:
                continue
            status = self.replace.get(check["id"], "PASS")
            observation = {"seed": 17, "status": status}
            trace = f"{check['id']}-17-wire.jsonl"
            (self.directory / "observations" / trace).write_text("{}\n")
            observation["observed"] = {"wire_trace": trace}
            if "scenarios" in check:
                names = [scenario] if scenario else check["scenarios"]
                if check["id"] == "F1-D5-RES-001":
                    names = ["capacity"] if phase == "capacity-17" else ["slow_reader"]
                rows = []
                for name in names:
                    trace = f"{check['id']}-17-{name}.json"
                    rows.append({"scenario": name, "status": status, "evidence": trace})
                    raw = "[{}]"
                    if name in clock_evidence.CLOCK_OFFSETS:
                        rows[-1]["faulted_role"], raw = clock_trace(name)
                    (self.directory / "observations" / trace).write_text(raw)
                    if check["id"] == "F1-D5-SLO-001":
                        row = rows[-1]
                        row["workload_sha256"] = "d" * 64
                        if name == "W":
                            row["windows"] = [
                                {"ops_per_second": speed, "p99_ms": {"PUT": latency}, "errors": errors}
                                for speed, latency, errors in [(300, 15, 0), (100, 11, 1), (250, 12, 0)]]
                        elif name != "disk_bound":
                            row["pooled_p99_ms"] = {"PUT": 19} if name == "snapshot" else {"GET": 30, "PUT": 40}
                observation["observed"] = {"scenarios": rows}
            found.append({"id": check["id"], "observations": [observation]})
        return found

    def redeploy(self):
        return {"status": "PASS", "detail": "kept"}

    def close(self):
        return self.cleaned
