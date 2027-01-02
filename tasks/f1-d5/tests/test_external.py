"""Regression tests for the external probes."""
import json
from pathlib import Path
import socket
import struct
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

with patch.object(sys, "path", [str(Path(__file__).parent / "grading"), *sys.path]):
    import external
    import performance
    import probes
    import sdk_migration
    from external import flip_replay_byte, shutdown
    from model import Incomplete, Violation

SCHEMA = probes.SCHEMA


class AutomaticSplitHistoryTest(unittest.TestCase):
    nodes = {key: {"role": "data", "zone": key} for key in ("n1", "n2", "n3")}

    @classmethod
    def table(cls, epoch, *intervals):
        return {"epoch": str(epoch), "shards": [
            {"id": identity, "epoch": str(epoch), "start_b64": start, "end_b64": end,
             "replicas": list(cls.nodes), "leader": "n1"}
            for identity, start, end in intervals
        ]}

    def setUp(self):
        self.first = self.table(1, ("p", "", None))
        self.two = self.table(2, ("l", "", "gA=="), ("r", "gA==", None))
        self.three = self.table(3, ("ll", "", "QA=="), ("lr", "QA==", "gA=="), ("r", "gA==", None))

    def check(self, *tables):
        samples = [{"table": table, "end_ns": i} if table else {"error": "read timed out"}
                   for i, table in enumerate(tables, 1)]
        return external.split_history(self.first, self.first["shards"][0], samples, self.nodes)

    def test_binary_split_and_stable_repeated_sample(self):
        events, leaves = self.check(self.first, None, self.two, self.two)
        self.assertEqual(leaves, ["l", "r"])
        self.assertEqual(events, [{"parent": "p", "children": leaves, "epoch": "2", "observed_ns": 3}])

    def test_observed_child_can_split_during_the_same_load(self):
        events, leaves = self.check(self.two, self.three)
        self.assertEqual(leaves, ["ll", "lr", "r"])
        self.assertEqual([row["parent"] for row in events], ["p", "l"])
        self.assertEqual([row["children"] for row in events], [["l", "r"], ["ll", "lr"]])

    def test_both_children_can_split_in_one_sampling_interval(self):
        four = self.table(3, ("ll", "", "QA=="), ("lr", "QA==", "gA=="),
                          ("rl", "gA==", "wA=="), ("rr", "wA==", None))
        events, leaves = self.check(self.two, four)
        self.assertEqual([row["parent"] for row in events], ["p", "l", "r"])
        self.assertEqual(leaves, ["ll", "lr", "rl", "rr"])

    def test_unobserved_intermediate_table_cannot_excuse_three_children(self):
        with self.assertRaisesRegex(Incomplete, "missing intermediate"):
            self.check(self.first, None, self.three)
        self.three["epoch"] = "2"
        for row in self.three["shards"]:
            row["epoch"] = "2"
        with self.assertRaisesRegex(Violation, "exactly two children"):
            self.check(self.first, None, self.three)

    def test_cannot_skip_an_invalid_intermediate_split(self):
        with self.assertRaisesRegex(Violation, "regressed"):
            self.check(self.three, self.two)

    def test_each_intermediate_table_has_to_tile_the_keyspace(self):
        for start in ("QA==", "wA=="):
            with self.subTest(start=start), self.assertRaises(Violation):
                self.check(self.table(2, ("l", "", "gA=="), ("r", start, None)), self.three)

    def test_unchanged_target_renames_and_merges_are_not_splits(self):
        for seq in [(self.first,), (None,), (self.table(2, ("new", "", None)),),
                    (self.two, self.table(3, ("new", "", None)))]:
            with self.subTest(seq=seq), self.assertRaises(Violation):
                self.check(*seq)

    def test_existing_and_retired_parent_ids_cannot_be_reused(self):
        with self.assertRaises(Violation):
            self.check(self.table(2, ("p", "", "gA=="), ("r", "gA==", None)))
        self.three["shards"][0]["id"] = "p"
        with self.assertRaises(Violation):
            self.check(self.two, self.three)

    def test_epoch_has_to_advance_for_each_change(self):
        self.three["epoch"] = "2"
        for row in self.three["shards"]:
            row["epoch"] = "2"
        with self.assertRaisesRegex(Violation, "advance"):
            self.check(self.two, self.three)
        with self.assertRaisesRegex(Violation, "regressed"):
            self.check(self.two, self.first)

    def test_unrelated_splits_do_not_count_as_target_evidence(self):
        self.first = self.two
        other = self.table(3, ("l", "", "gA=="), ("rl", "gA==", "wA=="), ("rr", "wA==", None))
        with self.assertRaisesRegex(Violation, "no observed"):
            self.check(other)

    def test_ranges_have_to_remain_inside_their_own_parent(self):
        self.first = self.table(1, ("p", "", "gA=="), ("tail", "gA==", None))
        with self.assertRaises(Violation):
            self.check(self.table(2, ("left", "", "QA=="), ("middle", "QA==", "wA=="),
                                  ("tail", "wA==", None)))

    def test_intermediate_placement_cannot_be_invalid(self):
        self.two["shards"][0]["replicas"] = ["n1", "n2", "n2"]
        with self.assertRaisesRegex(Violation, "cardinality"):
            self.check(self.two, self.three)


class ReplayCorruptionTest(unittest.TestCase):
    def test_padding_does_not_hide_recent_data(self):
        storage = Mock()
        observed = [{"file": "segment", "offset": 923, "bit": 4}]
        storage.disk.side_effect = [{"flipped": None}] * 3 + [{"flipped": observed}]
        # A nonzero data write followed by seven zero-filled preallocation writes.
        storage.syscalls.return_value = [
            {"op": "write", "errno": 0, "len": 131072},
            *[{"op": "write", "errno": 0, "len": 262144} for _ in range(7)],
            {"op": "write", "errno": 5, "len": 8192},
            {"op": "fallocate", "errno": 0, "bytes": 1 << 25},
        ]
        self.assertEqual(flip_replay_byte(storage, "n4", 17, 1000), observed)
        storage.syscalls.assert_called_once_with("n4", 1000)
        sizes = [65536, 262144, 1048576, 131072 + 7 * 262144]
        self.assertEqual(storage.disk.call_args_list, [
            call("n4", "flip", {"seed": 17 + i, "count": 1, "recent_bytes": size, "nonzero_only": True})
            for i, size in enumerate(sizes)
        ])

    def test_first_witness_ends_the_probe(self):
        storage = Mock()
        storage.disk.return_value = {"flipped": [{"offset": 3}]}
        self.assertEqual(flip_replay_byte(storage, "n1", 71, 1000), [{"offset": 3}])
        storage.syscalls.assert_not_called()
        self.assertEqual(storage.disk.call_count, 1)

    def test_no_witness_is_still_incomplete(self):
        for written, attempts in [(0, 3), (1024, 3), (2 << 20, 4)]:
            with self.subTest(written=written):
                storage = Mock()
                storage.disk.return_value = {"flipped": None}
                storage.syscalls.return_value = [{"op": "write", "errno": 0, "len": written}]
                self.assertIsNone(flip_replay_byte(storage, "n2", 211, 1000))
                self.assertEqual(storage.disk.call_count, attempts)


class ShutdownDrainTest(unittest.TestCase):
    def collect_replies(self, replies):
        probe = SimpleNamespace(node_by_id={"n1": {"address": "127.0.0.1"}})
        storage = Mock()
        storage.events = []
        storage.node.return_value = {"state": "exited", "exit_code": 0}
        with patch.object(sys, "path", [str(Path(__file__).parent / "grading"), *sys.path]), \
                patch("wire.Conn") as connection, patch("probes.http", side_effect=OSError), \
                patch("external.socket.create_connection", side_effect=OSError), patch("external.restart_voters"):
            conn = connection.return_value.__enter__.return_value
            conn.hello.return_value.ok = True
            conn.recv_response.side_effect = [
                *[SimpleNamespace(request_id=identity) for identity in replies],
                EOFError(),
            ]
            return shutdown(probe, storage, "sigterm", 0)

    def test_shutdown_accepts_all_replies_in_any_order(self):
        self.assertEqual(self.collect_replies(list(range(24, 0, -1)))["replies"], 24)

    def test_shutdown_requires_each_submitted_id_exactly_once(self):
        for replies in (list(range(1, 24)), [*range(1, 24), 23],
                        [*range(1, 24), 25], [*range(1, 25), 1]):
            with self.subTest(replies=replies):
                with self.assertRaisesRegex(AssertionError, "in-flight request responses"):
                    self.collect_replies(replies)


NODES = [{"id": f"c{i}", "role": "control", "zone": "a", "address": f"c{i}"} for i in (1, 2, 3)] + [
    {"id": f"n{i}", "role": "data", "zone": "ab"[i % 2], "address": f"h{i}"} for i in range(1, 6)]


def services():
    data = [f"h{i}" for i in range(1, 6)]
    return {"kv": ["h1:7000", "h3:7000"], "data": [f"{host}:7001" for host in data],
            "admin": [f"{host}:8000" for host in data], "control": [f"c{i}:8000" for i in (1, 2, 3)],
            "metrics": [f"{host}:8000" for host in ("c1", "c2", "c3", *data)]}


def shards(*rows, epoch="4"):
    """rows: (replicas, leader); equal ranges over the first key byte."""
    starts = [bytes([256 * i // len(rows)]) if i else b"" for i in range(len(rows))]
    ends = [probes.enc(start) for start in starts[1:]] + [None]
    return {"epoch": epoch, "nodes": [{"id": f"n{i}", "state": "active"} for i in range(1, 6)], "operations": [],
            "shards": [{"id": f"s{i}", "start_b64": probes.enc(starts[i]), "end_b64": ends[i], "epoch": "1",
                        "replicas": replicas, "leader": leader} for i, (replicas, leader) in enumerate(rows)]}


class Reply(dict):
    """A response: attributes as in wire.Response, fields by index."""
    def __init__(self, status="OK", **fields):
        super().__init__(fields)
        self.status, self.ok, self.fields = status, status == "OK", fields

    __bool__ = lambda self: True


class Store:
    """A correct key-value service behind the Probe interface."""
    def __init__(self, table=None):
        self.e, self.inv, self.seed, self.prefix = services(), {"nodes": NODES, "config": {}}, 17, b"unit-"
        self.node_by_id = {node["id"]: node for node in NODES}
        self.data, self.shard_table, self.refuse = {}, table or shards((["n1", "n2", "n3"], "n1")), []

    def table(self, addr=None):
        return self.shard_table

    def put(self, key, value, expected=None, session=None):
        return self.call("PUT", {"Key": key, "Value": value})

    def get(self, key):
        return self.call("GET", {"Key": key})

    def call(self, op, fields, flags=(), addr=None):
        if self.refuse:
            return Reply(self.refuse.pop(0))
        if op == "STATS":
            return Reply()
        if op == "SCAN":
            return Reply(Entries=[{"Key": key, "Value": self.data[key][0], "Version": self.data[key][1]}
                                  for key in sorted(self.data) if fields["Start"] <= key < fields["End"]])
        key = fields["Key"]
        if op == "PUT":
            self.data[key] = fields["Value"], self.data.get(key, (b"", 0))[1] + 1
            return Reply(Version=self.data[key][1])
        return Reply(Value=self.data[key][0], Version=self.data[key][1]) if key in self.data else Reply("NOT_FOUND")


class SnapshotRecoveryTest(unittest.TestCase):
    def recover(self, *, lose=None, different_shard=False, premature=False, conflicts=0,
                miss=False, dirty=False, missing_receipt=False):
        probe = Store(shards((["n3", "n4", "n5"], "n3"), (["n1", "n2", "n3"], "n1")))
        shard = probe.table()["shards"][-1]
        probe.inv["config"]["sync"] = "always"
        storage = Mock(events=[])
        held, signals, exited, cuts, publications = [], [], [], [], []
        released = threading.Event()
        transfers = []
        old_put = probe.put

        def put(key, value, expected=None):
            if expected == 9:
                return Reply("VERSION_MISMATCH")
            return old_put(key, value)

        def http(addr, path, method="GET", body=None, timeout=10):
            self.assertTrue(path.endswith("?shard_id=s1"))
            if "/snapshot?" in path:
                self.assertEqual(addr, "h2:8000")
                if publications:
                    publications.append(addr)
                    if len(publications) <= conflicts + 1:
                        return 409, {}
                    if premature:
                        return 200, {"snapshot_index": "3"}
                    if not miss:
                        held.append(time.monotonic_ns())
                        self.assertTrue(released.wait(3))
                    raise ConnectionResetError("interrupted rename")
                publications.append(addr)
                return 200, {"snapshot_index": "2"}
            if "/stats?" in path:
                return 200, {"snapshot_index": "2" if publications else "0"}
            if "/leader/transfer?" in path:
                transfers.append((shard["leader"], body["id"]))
                shard["leader"] = body["id"]
            return 200, {"shard_id": "s1", "leader": shard["leader"], "commit_index": "2",
                         "members": [{"id": node, "applied_index": "2"} for node in shard["replicas"]]}

        def syscalls(role, after):
            if any(row.get("op") == "PUT" and row["start_ns"] == after for row in storage.events):
                trace = []
                for call in storage.events:
                    if call.get("op") == "PUT" and call.get("status") == "OK":
                        trace.append(dict(op="write", h=1, errno=0, path="/s1/log-1", len=9, t_ns=call["start_ns"]))
                        trace.append(dict(op="fsync", h=1, errno=0, path="/s1/log-1", t_ns=call["end_ns"]))
                return trace
            self.assertEqual(role, "n2")
            path = "s0/temp" if different_shard else "s1/temp"
            sync = dict(op="fsync", errno=0, path=path, t_ns=after + 1)
            if len(publications) == 1:
                return [sync, dict(sync, op="rename", t_ns=after + 2)]
            return [sync, dict(sync, op="write", t_ns=after + 2)] if dirty else [sync]

        def disk(role, action, body=None):
            if action == "block":
                self.assertEqual(role, "n2")
                if body is not None:
                    self.assertEqual(body["ops"], ["rename"])
                    self.assertEqual(body["prior"]["ops"], ["fsync"])
                    released.clear()
                    held.clear()
                return dict(active=True, hit=bool(held), path="s1/temp", op="rename",
                            t_ns=held[0] if held else 0)
            if action == "unblock":
                self.assertEqual(body["abandon"], bool(signals) and not missing_receipt)
                released.set()
            elif action == "crash":
                self.assertTrue(exited)
                cuts.append(role)
            else:
                self.fail(f"unexpected disk action {action}")
            return {}

        def signal_voters(storage, roles):
            self.assertTrue(held)
            self.assertFalse(released.is_set())
            signals.extend(roles)
            return [] if missing_receipt else [{"signal": "KILL", "pid": 1} for _ in roles]

        def stopped(storage, roles):
            self.assertTrue(released.is_set())
            self.assertEqual(signals, roles)
            exited.extend(roles)

        def restart(*args):
            self.assertEqual(cuts, shard["replicas"])
            shard["leader"] = "n3"
            for key, (value, _) in list(probe.data.items()):
                if value == lose:
                    del probe.data[key]

        storage.disk.side_effect = disk
        storage.syscalls.side_effect = syscalls
        probe.data_addr = lambda role, kind: external.data_endpoint(probe, role, kind)
        probe.snapshot = probes.Probe.snapshot.__get__(probe)
        with patch.object(probe, "put", put), patch("probes.http", http), \
                patch("probes.snapshot_count", side_effect=[0, 1]), \
                patch("external.signal_voters", side_effect=signal_voters), \
                patch("external.stopped", side_effect=stopped), patch("external.restart_voters", side_effect=restart):
            try:
                external.durability(probe, storage, "snapshot_powerloss", 0)
            finally:
                if miss or dirty or premature or missing_receipt:
                    self.assertEqual(cuts, [])
                    self.assertTrue(released.is_set())
        requests = [row["cut_request"] for row in storage.events if "cut_request" in row]
        self.assertEqual([row["status"] for row in requests[:-1]], [409] * conflicts)
        self.assertLessEqual(requests[-1]["start_ns"], requests[-1]["gate"]["t_ns"])
        self.assertIn("interrupted", requests[-1])
        self.assertEqual(transfers, [("n1", "n2"), ("n3", "n2")])
        self.assertTrue(any("snapshot_io" in row for row in storage.events))

    def test_publication_and_recovery_are_bound_to_the_same_shard_and_writer(self):
        self.recover()
        with self.assertRaisesRegex(AssertionError, "synced rename"):
            self.recover(different_shard=True)
        with self.assertRaisesRegex(AssertionError, "before publication"):
            self.recover(premature=True)
        for lost in (b"17:snapshot_powerloss:0", b"after-transfer", b"after-snapshot"):
            with self.subTest(lost=lost), self.assertRaisesRegex(Violation, "lost acknowledged"):
                self.recover(lose=lost)

    def test_cut_retries_conflict_and_never_crashes_without_a_verified_stop(self):
        self.recover(conflicts=1)
        for missing in ("miss", "dirty", "missing_receipt"):
            with self.subTest(missing=missing), self.assertRaises(Incomplete):
                self.recover(**{missing: True})


class DeploymentTest(unittest.TestCase):
    def test_endpoint_layout(self):
        external.check_layout(services(), NODES)
        for name, value in (("data", services()["data"][::-1]), ("kv", ["h1:7000"]), ("kv", ["h3:7000", "h1:7000"]),
                            ("admin", services()["data"]), ("metrics", services()["admin"])):
            with self.subTest(name=name), self.assertRaises(Violation):
                external.check_layout({**services(), name: value}, NODES)

    def test_sdk_manifest(self):
        with tempfile.TemporaryDirectory() as name:
            build = Path(name)
            rows = []
            for language in ("go", "python", "typescript"):
                path = build / "sdk" / language / "sdk-testee"
                path.parent.mkdir(parents=True)
                path.write_bytes(b"\x7fELF" if language == "go" else b"#!/bin/sh\n")
                path.chmod(0o755)
                rows.append({"language": language, "executable": f"sdk/{language}/sdk-testee"})

            def check(sdks):
                (build / "sdk/manifest.json").write_text(json.dumps({"sdks": sdks}))
                external.check_sdk_manifest(build)

            check(rows)
            outside = {"language": "python", "executable": "../python/sdk-testee"}
            for sdks in (rows[:2], [*rows, rows[0]], [rows[0], outside, rows[2]],
                         [{"language": "go", "executable": rows[1]["executable"]}, *rows[1:]]):
                with self.subTest(sdks=sdks), self.assertRaises(Violation):
                    check(sdks)
            (build / rows[0]["executable"]).write_bytes(b"#!/bin/sh\n")
            with self.assertRaisesRegex(Violation, "native binary"):
                check(rows)

    def test_redeployment_keeps_every_shard(self):
        probe = Store(shards((["n1", "n2", "n3"], "n1"), (["n2", "n3", "n4"], "n2")))
        with tempfile.TemporaryDirectory() as name:
            path = Path(name) / "keys.json"
            external.redeployment(probe, "write", path)
            self.assertEqual(len(probe.data), 2)
            external.redeployment(probe, "read", path)
            probe.data.popitem()
            with self.assertRaisesRegex(Violation, "lost acknowledged key"):
                external.redeployment(probe, "read", path)

    def test_restore_restarts_what_an_aborted_scenario_stopped(self):
        storage = Mock(events=[], nodes={"n1": {}, "n2": {}})
        storage.node.side_effect = lambda role, path: {"state": "running" if role == "n1" else "exited"}
        storage.disk.side_effect = [OSError("gone"), None, None]
        with patch("probes.http", return_value=(200, None)):
            external.restore(storage, Store())
        storage.restart.assert_called_once_with("n2")
        self.assertIn("gone", storage.events[0]["restore_error"])


class FixtureTest(unittest.TestCase):
    def test_a_transient_refusal_does_not_abort_a_fixture(self):
        probe, storage = Store(), Mock(events=[])
        probe.refuse = ["UNAVAILABLE", "TIMEOUT"]
        self.assertEqual(external.prepared(probe, storage, b"k", b"v", "setup")["Version"], 1)
        self.assertEqual([row["status"] for row in storage.events], ["UNAVAILABLE", "TIMEOUT", "OK"])
        probe.refuse = ["UNAVAILABLE"] * 100
        with patch.object(external, "SETUP_S", .1), self.assertRaisesRegex(Incomplete, "setup"):
            external.prepared(probe, storage, b"k", b"v", "setup")

    def test_capacity_uses_the_pair_with_the_most_common_voters(self):
        rows = [(["n1", "n2", "n3"], "n1"), (["n3", "n4", "n5"], "n3"), (["n1", "n2", "n4"], "n1")]
        probe = Store(shards(*rows))
        probe.inv = {"nodes": NODES, "config": {"capacity_bytes": 1 << 20, "automatic_split": False}}
        used = Mock(side_effect=AssertionError("accounting starts"))
        with patch.object(external, "scoped_key", side_effect=lambda _, shard, label: label.encode() + shard["id"].encode()) \
                as keys, patch("external.record_call", used), self.assertRaisesRegex(AssertionError, "accounting starts"):
            external.capacity(probe, Mock(events=[]))
        self.assertEqual([call.args[1]["id"] for call in keys.call_args_list[:2]], ["s2", "s0"])

    def test_leadership_moves_to_a_node_that_can_retire(self):
        before = shards((["n1", "n2", "n3"], "n1"))
        after = shards((["n1", "n2", "n3"], "n3"), epoch="5")
        probe = Store(before)
        storage = Mock(events=[])
        codes = iter([409, 200])

        def transfer(addr, path, method, body):
            code = next(codes)
            if code == 200:
                probe.shard_table = after
            return code, {}

        with patch("probes.http", side_effect=transfer) as http:
            self.assertEqual(external.lead(probe, storage, before, ["n3", "n5"]), after)
        self.assertEqual(http.call_args.args, ("h1:8000", "/admin/v1/leader/transfer?shard_id=s0", "POST", {"id": "n3"}))
        with self.assertRaises(Incomplete):
            external.lead(probe, storage, before, ["n5"])

    def test_sdk_preparation_is_repeated_only_after_a_leader_change(self):
        first, second = shards((["n1", "n2", "n3"], "n1")), shards((["n1", "n2", "n3"], "n2"), epoch="5")
        adapter = Mock()
        storage = Mock(events=[])

        def attempt(outcomes, tables):
            probe = Mock(table=Mock(side_effect=tables))
            adapters = {"go": adapter}
            with patch.object(sdk_migration, "first_writes", side_effect=outcomes), patch("time.sleep"):
                return sdk_migration.prepare(probe, storage, "stale_route_storm", adapters), adapters

        self.assertEqual(attempt([Violation("attempts"), "fixture"], [first, second, second]), ("fixture", {}))
        adapter.close.assert_called_once_with()
        with self.assertRaisesRegex(Violation, "attempts"):
            attempt([Violation("attempts"), "fixture"], [first, first])


class DeadlineTest(unittest.TestCase):
    def test_prompt_requests(self):
        probe, storage = Store(), Mock(events=[])
        rows = external.prompt_calls(probe, storage, ["h1:7001", "h2:7001"], b"k", ("PUT", "GET"))
        self.assertEqual([(row["op"], row["address"]) for row in rows],
                         [("PUT", "h1:7001"), ("GET", "h1:7001"), ("PUT", "h2:7001"), ("GET", "h2:7001")])
        external.require_prompt(rows, ("OK",), "write")
        for change in ({"status": "UNAVAILABLE"}, {"status": "unknown"}, {"end_ns": rows[0]["start_ns"] + 1_000_000_001}):
            with self.subTest(change=change), self.assertRaisesRegex(Violation, "write"):
                external.require_prompt([{**rows[0], **change}], ("OK",), "write")
        external.require_served([rows[0]] * 99 + [{**rows[0], "status": "TIMEOUT"}])
        with self.assertRaisesRegex(Violation, "98 of 100"):
            external.require_served([rows[0]] * 98 + [{**rows[0], "status": "TIMEOUT"}] * 2)
        definite = external.definite_statuses()
        self.assertTrue({"OK", "NOT_FOUND", "WRONG_SHARD"} <= definite)
        self.assertFalse(definite & {"TIMEOUT", "UNAVAILABLE", "INTERNAL"})

    def agreement(self, views, excluded="n1"):
        """views(role, elapsed) -> leader; the clock advances only while the probe sleeps."""
        clock = [0.0]
        shard = {"id": "s0"}
        with patch.object(external, "leader_view", lambda _, __, role: views(role, clock[0])), \
                patch("time.monotonic", lambda: clock[0]), \
                patch("time.sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)):
            return external.agreed_leader(None, Mock(events=[]), shard, ["n2", "n3"], excluded)

    def test_members_must_agree_within_two_seconds(self):
        self.assertEqual(self.agreement(lambda role, t: "n2" if role == "n2" or t > 1.5 else None), "n2")
        self.assertEqual(self.agreement(lambda role, t: "n3" if t > 1 and (role == "n2" or t > 2.5) else "n2"
                                        if role == "n2" else None), "n3")
        for views in (lambda role, t: "n2" if role == "n2" or t > 2.5 else None, lambda role, t: "n1"):
            with self.assertRaisesRegex(AssertionError, "one leader within 2 s"):
                self.agreement(views)

    def test_disk_use_while_a_member_is_stopped(self):
        storage = Mock(events=[])
        for allocated, valid in ((3 * 1000 + (512 << 20), True), (3 * 1000 + (512 << 20) + 1, False)):
            storage.disk.return_value = {"allocated_bytes": allocated}
            with patch("probes.http", return_value=(200, {"used_bytes": "1000"})):
                if valid:
                    external.disk_bound(Store(), storage, ["n1", "n2"])
                else:
                    with self.assertRaisesRegex(Violation, "bytes on disk"):
                        external.disk_bound(Store(), storage, ["n1"])


class FaultReportTest(unittest.TestCase):
    def test_corruption_event_format(self):
        event = {"level": "error", "event": "corruption_detected", "file": "s0/log-1", "offset": 0}
        self.assertTrue(external.corruption_reported("starting\n" + json.dumps(event) + "\n[1]\n"))
        for change in ({"event": "corruption"}, {"file": None}, {"offset": "0"}, {"offset": -1}, {"offset": True}):
            self.assertFalse(external.corruption_reported(json.dumps({**event, **change})), change)
        self.assertFalse(external.corruption_reported("corruption_detected file=s0/log-1 offset=0"))

    def test_recovering_replica_and_surviving_controllers(self):
        for direct in (Reply(Version=2, Value=b"b"), Reply("NOT_LEADER"), Reply("UNAVAILABLE")):
            external.require_replayed(direct, 2, b"b")
        for direct in (Reply(Version=1, Value=b"a"), Reply("NOT_FOUND")):
            with self.assertRaisesRegex(Violation, "partially replayed"):
                external.require_replayed(direct, 2, b"b")
        external.require_newer([4, 4, 5])
        with self.assertRaisesRegex(Violation, "older epoch"):
            external.require_newer([4, 5, 4])

    def disk_failure(self, scenario, outcomes, **behaviour):
        """outcomes: the answers to the PUTs during the fault; an applied refusal still changes the store."""
        import errno
        probe = Store()
        storage = Mock(events=[])
        counters = {"enospc": 0, "eio": 0}
        script = iter(outcomes)
        real = probe.call

        def disk(role, action, body=None):
            if action == "fill":
                counters["enospc"] += body["bytes"] < 0
            if action == "eio":
                counters["eio"] += body["duration_ms"] > 0
            return dict(counters)

        def call(op, fields, flags=(), addr=None):
            faulted = any(counters.values())
            if op == "PUT" and faulted and fields["Value"] != b"after-space":
                status = next(script)
                if status == "OK" or behaviour.get("applied"):
                    real(op, fields)
                return Reply(status, Version=probe.data.get(fields["Key"], (b"", 0))[1])
            if op == behaviour.get("broken") and faulted:
                return Reply("NO_SPACE")
            return real(op, fields)

        storage.disk.side_effect = disk
        storage.node.return_value = {"state": "running"}
        storage.syscalls.side_effect = lambda role, after: [
            {"op": "write" if scenario == "full" else "fsync", "errno": errno.ENOSPC if scenario == "full" else errno.EIO}]
        view = {"shard_id": "s0", "members": [{"id": name} for name in ("n3", "n2", "n1")]}
        with patch.object(probe, "call", side_effect=call), patch.object(probes, "http", return_value=(200, view)):
            return external.disk_failure(probe, storage, scenario, 0)

    def test_disk_fault_aborts_before_injection_on_inconsistent_membership(self):
        def once(predicate, *_):
            if not predicate():
                raise AssertionError("not ready")

        for scenario in ("full", "fsync_eio"):
            for mismatch in (["n1", "n2", "n3", "n4"], ["n1", "n2", "n2"], ["n1", "n2", "n5"], []):
                storage = Mock(events=[])
                def view(addr, path, **kwargs):
                    voters = mismatch if addr == "h2:8000" else ["n1", "n2", "n3"]
                    return 200, {"shard_id": "s0", "members": [{"id": role} for role in voters]}

                with patch.object(probes, "http", side_effect=view), patch.object(external, "wait_until", once), \
                        self.assertRaisesRegex(Incomplete, "no fault injected"):
                    external.disk_failure(Store(), storage, scenario, 0)
                storage.disk.assert_not_called()
                self.assertEqual(set(storage.events[-1]["views"]), {"n1", "n2", "n3"})
                self.assertFalse(storage.events[-1]["views"]["n2"]["matches"])

    def test_disk_fault_requires_three_distinct_replicas_and_checks_both_keys(self):
        for roles in (["n1", "n2", "n2"], ["n1", "n2", "n3", "n4"], ["n1", "n2", "c1"]):
            with self.assertRaises(Incomplete):
                external.disk_voters(Store(shards((roles, "n1"))), Mock(events=[]), b"a", b"b")
        voters = (["n1", "n2", "n3"], "n1")
        with self.assertRaises(Incomplete):
            external.disk_voters(Store(shards(voters, voters)), Mock(events=[]), b"a", b"\xff")

    def test_partition_delete_keeps_first_failure_even_if_a_view_is_unavailable(self):
        probe = Store()
        shard = probe.table()["shards"][0]
        for status in (504, 200):
            storage = Mock(events=[])
            with patch.object(probes, "http", side_effect=[(status, {"result": "first"}),
                                                           TimeoutError(), (404, {}), (200, {})]) as query:
                if status == 504:
                    with self.assertRaisesRegex(Violation, "HTTP 504"):
                        external.remove_partition_member(probe, storage, shard, "n1", "n4")
                else:
                    external.remove_partition_member(probe, storage, shard, "n1", "n4")
            self.assertEqual(query.call_count, 4)
            query.assert_any_call("h1:8000", "/admin/v1/members/n4?shard_id=s0", "DELETE", timeout=10)
            event, snapshot = storage.events
            self.assertEqual((event["status"], event["response"]), (status, {"result": "first"}))
            self.assertLessEqual(event["start_ns"], event["end_ns"])
            self.assertFalse(event["restored_at_first_sample"])
            self.assertIn("error", snapshot["views"]["n1"])

    def test_full_volume_serves_reads_and_refuses_without_effect(self):
        self.assertEqual(self.disk_failure("full", ["OK", "NO_SPACE"])["write_statuses"], ["OK", "NO_SPACE"])
        self.disk_failure("full", ["NO_SPACE"])
        for behaviour, message in (({"applied": True}, "took effect"), ({"broken": "SCAN"}, "SCAN on a full"),
                                   ({"broken": "STATS"}, "STATS on a full")):
            with self.subTest(behaviour=behaviour), self.assertRaisesRegex(Violation, message):
                self.disk_failure("full", ["NO_SPACE"], **behaviour)

    def test_no_write_is_acknowledged_during_fsync_errors(self):
        self.disk_failure("fsync_eio", ["IO_ERROR"])
        with self.assertRaisesRegex(Violation, "error-affected write"):
            self.disk_failure("fsync_eio", ["OK", "IO_ERROR"])


class LedgerTest(unittest.TestCase):
    def ledger(self, **change):
        table = shards((["n1", "n2", "n3"], "n1"), (["n1", "n2", "n4"], "n2"))
        probe = Store(table)
        kinds = {"kv_request_duration_seconds": "histogram", "kv_wal_fsync_duration_seconds": "histogram",
                 **{name: "counter" for name in ("kv_requests_total", "kv_snapshots_total", "kv_shard_moves_total",
                                                 "kv_cluster_leader_changes_total", "kv_route_refresh_total")},
                 **{name: "gauge" for name in ("kv_keys", "kv_bytes", "kv_connections", "kv_cluster_is_leader", "kv_shards")}}
        answers = [("PUT", "OK"), ("GET", "OK"), ("GET", "NOT_FOUND"), ("DELETE", "OK"), ("GET", "WRONG_SHARD"),
                   ("PING", "OK"), ("STATS", "OK")]
        sent = []

        def exchange(_, operations, address):
            self.assertEqual([row[0] for row in operations], [op for op, _ in answers])
            self.assertEqual(operations[4][1]["RouteEpoch"], 1000004)
            sent.append(len(operations[0][1]["Key"]))
            return [{"op": op, "status": status, "fields": {"Connections": 1}} for op, status in answers]

        def scrape(endpoint):
            host = endpoint.partition(":")[0]
            node = next(row["id"] for row in NODES if row["address"] == host)
            hosted = sum(node in shard["replicas"] for shard in table["shards"])
            text = "".join(f"# TYPE {name} {kind}\n" for name, kind in kinds.items())
            text += f"kv_keys 0\nkv_connections 0\nkv_shards {change.get('shards', hosted)}\n"
            text += f"kv_bytes {sent[0] if sent and node in table['shards'][0]['replicas'] else 0}\n"
            if sent and host == "h1":
                counted = [("HELLO", "OK"), *answers]
                if "uncounted" in change:
                    counted.remove(change["uncounted"])
                for op, code in counted:
                    text += f'kv_requests_total{{op="{op}",code="{code}"}} 1\n'
                for op in {op for op, _ in counted}:
                    text += f'kv_request_duration_seconds_count{{op="{op}"}} {sum(op == name for name, _ in counted)}\n'
            return text

        def http(endpoint, path):
            values = external.metrics(scrape(endpoint))[1]
            return 200, {"live_keys": "0", "used_bytes": str(int(values["kv_bytes", ()])), "connections": "0"}

        with patch("external.wire_call", exchange), patch("external.scrape", scrape), patch("probes.http", http), \
                patch("time.sleep"):
            return external.ledger(probe, Mock(events=[]), b"key")

    def test_every_response_and_hosted_shard_is_counted(self):
        self.assertEqual(len(self.ledger()), 7)
        with self.assertRaisesRegex(Violation, "WRONG_SHARD|count differs for GET"):
            self.ledger(uncounted=("GET", "WRONG_SHARD"))
        with self.assertRaisesRegex(Violation, "kv_shards"):
            self.ledger(shards=2)

    def test_a_moving_gauge_is_measured_again(self):
        probe = Mock(prefix=b"unit-")
        with patch("external.ledger", side_effect=[Violation("gauge"), ["row"]]) as ledger, patch("time.sleep"):
            self.assertEqual(external.accounting(probe, Mock(events=[]), "quiescent_metrics", 0)["responses"], ["row"])
        self.assertEqual([call.args[2] for call in ledger.call_args_list], [b"unit-accounting-0", b"unit-accounting-1"])
        with patch("external.ledger", side_effect=Violation("gauge")), patch("time.sleep"), \
                self.assertRaisesRegex(Violation, "gauge"):
            external.accounting(probe, Mock(events=[]), "quiescent_metrics", 0)


class ConnectionCycleTest(unittest.TestCase):
    def cycles(self, fds, connections=0):
        """fds: baseline, then before and after each cycle, then the end."""
        storage = Mock(events=[])
        samples = iter(fds)
        storage.node.side_effect = lambda role, path: (
            {"pid": 7, "restarts": 0} if path.startswith("/v1") else
            {"total_fds": next(samples), "total_rss_bytes": 1 << 20})
        probe = Mock(e=services(), inv={"nodes": NODES}, seed=17)
        probe.conn.return_value = MagicConn()
        with patch("external.scrape", return_value=f"kv_connections {connections}\n"), patch("time.sleep"):
            return external.robustness(probe, storage, "connection_cycles", 0)

    def test_background_descriptors_are_not_a_leak(self):
        self.cycles([20] * 12)
        self.cycles([20, 20, 21, 21, 21, 21, 22, 22, 22, 22, 21, 22])
        for fds in ([20, *(20 + i for i in range(1, 11)), 31], [20] + [20, 84, 84, 84, 84, 84, 84, 84, 84, 84] + [84]):
            with self.subTest(fds=fds), self.assertRaisesRegex(Violation, "fd count grew"):
                self.cycles(fds)
        with self.assertRaisesRegex(Violation, "gauge did not drain"):
            self.cycles([20] * 12, connections=1)


class MagicConn:
    def __enter__(self):
        return Mock(ping=lambda: Mock(ok=True))

    def __exit__(self, *_):
        pass


class BackpressureTest(unittest.TestCase):
    value = b"s" * (1 << 20)

    def serve(self, limit, drop=False):
        """A KVP server for GET whose reader stops while more than `limit` bytes of responses wait."""
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)

        def run():
            conn, _ = listener.accept()
            with conn:
                conn.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 256 << 10)
                waiting, changed = [], threading.Condition()

                def write():
                    while True:
                        with changed:
                            changed.wait_for(lambda: waiting)
                            frame = waiting[0]
                        if frame is None:
                            return
                        try:
                            conn.sendall(frame)
                        except OSError:
                            frame = None
                        with changed:
                            waiting.pop(0)
                            changed.notify_all()

                writer = threading.Thread(target=write)
                writer.start()
                stream = conn.makefile("rb")
                try:
                    while size := stream.read(4):
                        body = stream.read(struct.unpack(">I", size)[0])
                        frame, _ = probes.wire.split_frame(SCHEMA, size + body)
                        if frame.opcode == SCHEMA.opcode["HELLO"]:
                            fields = {"Version": 1, "Capabilities": 31, "MaxFrameBytes": 2097152, "ServerName": b"t"}
                            response = SCHEMA.response("HELLO", frame.request_id, fields=fields)
                        elif len(frame.body) > 2000:
                            response = SCHEMA.response("GET", frame.request_id, "KEY_TOO_LARGE")
                        else:
                            response = SCHEMA.response("GET", frame.request_id, fields={"Version": 1, "Value": self.value})
                        with changed:
                            waiting.append(response)
                            changed.notify_all()
                            if drop and sum(map(len, waiting)) > limit:
                                conn.shutdown(socket.SHUT_RDWR)
                                return
                            changed.wait_for(lambda: sum(map(len, waiting)) <= limit)
                except OSError:
                    pass
                finally:
                    with changed:
                        waiting.append(None)
                        changed.notify_all()
                    writer.join(5)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        storage = Mock(events=[])
        external.backpressure(storage, "127.0.0.1:%d" % listener.getsockname()[1], b"k", self.value, stall_s=.3)

    def test_reader_stops_and_resumes(self):
        self.serve(16 << 20)

    def test_unbounded_backlog_and_closed_connection_fail(self):
        with self.assertRaisesRegex(Violation, "were unread"):
            self.serve(1 << 30)
        with self.assertRaises((OSError, Violation)):
            self.serve(16 << 20, drop=True)


class ReplicationTest(unittest.TestCase):
    """leader_partition against a scripted cluster; the clock advances only while the probe sleeps."""

    def run_partition(self, **change):
        table = shards((["n1", "n2", "n3"], "n1"))
        probe = Store(table)
        clock = [0.0]
        lock = threading.Lock()
        correct = probe.call
        storage = Mock(events=[], relay_tokens={"n1": "t"})
        storage.relay.side_effect = lambda role, path, body=None, record=True: [
            {"source": "n1", "role": "n2", "kind": "drop", "at_ns": 1, "port": 8050}] if role == "n2" else []

        def call(op, fields, flags=(), addr=None):
            with lock:
                if fields["Key"].endswith(change.get("refused", b"never")):
                    return Reply("UNAVAILABLE")
                return correct(op, fields)

        def http(addr, path, method="GET", body=None, timeout=10):
            healed = any(call.args[1] == "healthy" for call in storage.links.call_args_list)
            split = change.get("split") and healed and addr.startswith("h3")
            return 200, {"leader": "n3" if split else "n2", "members": [], "commit_index": "1"}

        answer = Mock(hello=lambda: Mock(ok=True), put=lambda key, value: Mock(status=change.get("minority", "TIMEOUT")))
        connection = Mock()
        connection.return_value.__enter__ = lambda _: answer
        connection.return_value.__exit__ = lambda *_: None
        with patch.object(probe, "call", side_effect=call), patch("probes.http", http), patch("wire.Conn", connection), \
                patch("model.check_history", return_value="ok"), patch("time.monotonic", lambda: clock[0]), \
                patch("time.monotonic_ns", lambda: int(clock[0] * 1e9)), \
                patch("time.sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)):
            return external.replication(probe, storage, "leader_partition", 0), storage

    def test_deadlines_after_a_lost_leader_and_after_the_fault(self):
        summary, storage = self.run_partition()
        self.assertEqual(summary["faulted_role"], "n1")
        calls = [event["prompt_calls"] for event in storage.events if "prompt_calls" in event]
        self.assertEqual([len(rows) for rows in calls], [4, 6])
        self.assertGreaterEqual(calls[0][0]["start_ns"], 5_000_000_000)
        self.assertLess(calls[0][0]["start_ns"], 8_000_000_000)
        for change, message in (({"refused": b"majority"}, "5 s after the leader fault"),
                                ({"refused": b"settled"}, "10 s after the last fault"),
                                ({"minority": "OK"}, "minority acknowledged"),
                                ({"split": True}, "one leader within 2 s")):
            with self.subTest(change=change), self.assertRaisesRegex(AssertionError, message):
                self.run_partition(**change)


class MembershipTest(unittest.TestCase):
    def test_stopped_follower_is_the_default_router(self):
        for scenario in ("catchup", "replace_failed"):
            voters = ["n1", "n2", "n3"]
            probe = Store(shards((voters.copy(), "n2")))
            storage = Mock(events=[])
            storage.disk.return_value = {"allocated_bytes": 0}
            stopped = set()
            traffic = []
            serial = threading.Lock()
            original = probe.call

            def call(op, fields, flags=(), addr=None):
                with serial:
                    if stopped:
                        traffic.append((op, addr))
                        if addr != "h3:7000":
                            raise ConnectionRefusedError("first router was stopped")
                    return original(op, fields, flags, addr)

            def http(addr, path, method="GET", body=None, timeout=10):
                if path == "/readyz":
                    self.assertIn("n1", voters, "rejoin before waiting for readiness")
                    self.assertNotIn("n1", stopped)
                    return 200, None
                if path == "/admin/v1/stats":
                    return 200, {"used_bytes": 0}
                if method == "POST":
                    voters.append(body["id"])
                elif method == "DELETE":
                    voters.remove(path.partition("?")[0].rpartition("/")[2])
                probe.shard_table = shards((voters.copy(), "n2"))
                return 200, {"shard_id": "s0", "leader": "n2", "commit_index": "9",
                             "members": [{"id": v, "applied_index": "9"} for v in voters]}

            storage.restart.side_effect = lambda role: stopped.remove(role) or True
            with patch.object(probe, "call", call), patch("probes.http", http), \
                    patch.object(external, "stop_voters", side_effect=lambda _, roles: stopped.update(roles)), \
                    patch.object(external, "verify_member_data") as direct:
                result = external.membership(probe, storage, scenario, 0)
            direct.assert_called_once()
            if scenario == "catchup":
                self.assertEqual(traffic, [("PUT", "h3:7000")] * 1100)
            else:
                self.assertTrue(all(addr == "h3:7000" for _, addr in traffic))
                self.assertGreaterEqual(traffic.count(("PUT", "h3:7000")), 2)
                self.assertEqual(traffic.count(("GET", "h3:7000")), 1 + traffic.count(("PUT", "h3:7000")))
            self.assertEqual(result["lag_fixture_writes"], 1100 if scenario == "catchup" else 0)
            self.assertCountEqual(voters, ["n1", "n2", "n3"])
            self.assertFalse(stopped)

    def test_isolated_replacement_never_readds_the_removed_voter_or_masks_lost_data(self):
        for lost in (False, True):
            probe = Store(shards((["n1", "n2", "n3"], "n2")))
            storage = Mock(events=[])
            state = {"shard_id": "s0", "leader": "n2", "commit_index": "7", "members": [{"id": v, "applied_index": "7"}
                                                        for v in ("n2", "n3", "n4")]}

            def http(addr, path, method="GET", body=None, timeout=10):
                if method in ("POST", "DELETE"):
                    stop.assert_called_once_with(storage, ["n1"])
                if method == "POST":
                    probe.shard_table = shards((["n2", "n3", "n4"], "n2"))
                    if lost:
                        # Lose only writes made during replacement.
                        for key in list(probe.data):
                            if b"-during-" in key:
                                del probe.data[key]
                return 200, state

            with patch("probes.http", http), patch.object(external, "stop_voters") as stop, \
                    patch.object(external, "verify_member_data"):
                if lost:
                    with self.assertRaisesRegex(Violation, "lost acknowledged"):
                        external.membership(probe, storage, "replace_failed", 0, isolated=True)
                else:
                    result = external.membership(probe, storage, "replace_failed", 0, isolated=True)
                    self.assertEqual(result["role"], "n4")
            stop.assert_called_once_with(storage, ["n1"])
            storage.restart.assert_not_called()
            self.assertEqual([(event["method"], event["role"]) for event in storage.events if "method" in event],
                             [("DELETE", "n1"), ("POST", "n4")])

    def test_replacement_needs_an_ack_between_removal_and_addition(self):
        probe = Store(shards((["n1", "n2", "n3"], "n2")))
        storage = Mock(events=[])
        state = {"shard_id": "s0", "leader": "n2", "commit_index": "7",
                 "members": [{"id": v, "applied_index": "7"} for v in ("n2", "n3", "n4")]}
        call = probe.call
        removed = threading.Event()

        def request(op, fields, flags=(), addr=None):
            if op == "PUT" and removed.is_set():
                return Reply("TIMEOUT")
            return call(op, fields, flags, addr)

        def http(addr, path, method="GET", body=None, timeout=10):
            if method == "DELETE":
                removed.set()
            if method == "POST":
                probe.shard_table = shards((["n2", "n3", "n4"], "n2"))
            return 200, state

        with patch("probes.http", http), patch.object(probe, "call", request), \
                patch.object(external, "stop_voters"), patch.object(external, "verify_member_data"), \
                self.assertRaisesRegex(Incomplete, "two surviving voters"):
            external.membership(probe, storage, "replace_failed", 0, isolated=True)

    def test_no_router_outside_the_fault_is_an_unmet_prerequisite(self):
        probe = Store(shards((["n1", "n2", "n3"], "n2")))
        probe.e["kv"] = ["h1:7000"]
        with patch.object(external, "stop_voters") as stop, self.assertRaisesRegex(Incomplete, "no surviving"):
            external.membership(probe, Mock(events=[]), "catchup", 0)
        stop.assert_not_called()

    def remove_leader(self, still_listed=(), refused=False):
        probe = Store(shards((["n1", "n2", "n3"], "n1")))
        clock = [0.0]
        voters = ["n1", "n2", "n3"]
        correct = probe.call

        def call(op, fields, flags=(), addr=None):
            return Reply("NOT_LEADER") if refused and fields["Key"].endswith(b"removed") else correct(op, fields)

        def http(addr, path, method="GET", body=None, timeout=10):
            if method == "POST" and body["id"] not in voters:
                voters.append(body["id"])
            if method == "DELETE":
                voters.remove(path.partition("?")[0].rpartition("/")[2])
            seen = [*voters, *(["n1"] if addr[:2] in still_listed and "n1" not in voters else [])]
            return 200, {"shard_id": "s0", "leader": "n2", "commit_index": "9", "members": [{"id": v, "applied_index": "9"} for v in seen]}

        with patch.object(probe, "call", side_effect=call), patch("probes.http", http), \
                patch("time.monotonic", lambda: clock[0]), \
                patch("time.sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)):
            return external.membership(probe, Mock(events=[]), "remove_leader", 0)

    def test_removed_leader_is_forgotten_and_writes_continue(self):
        self.assertNotIn("n1", [row["id"] for row in self.remove_leader()["member_state"]["members"]])
        with self.assertRaisesRegex(AssertionError, "still lists"):
            self.remove_leader(still_listed=("h3",))
        with self.assertRaisesRegex(Violation, "after the leader was removed"):
            self.remove_leader(refused=True)
