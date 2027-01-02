"""Focused positive and negative fixtures for live D5 evidence reducers."""
from collections import Counter
from contextlib import ExitStack
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import islice
import json
from pathlib import Path
import sys
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch
from urllib.request import urlopen

HERE = Path(__file__).parent
with patch.object(sys, "path", [str(HERE / "grading"), *sys.path]):
    import external
    import performance
    import probes
    import sdk_migration
    import shard_state
    from model import Incomplete, Violation, check_history


NS = 1_000_000_000


class MembershipTest(unittest.TestCase):
    def sample(self, applied, *, leader="a", now=10):
        def state(node, index):
            return 200, {"shard_id": "s", "leader": node, "commit_index": str(index),
                         "members": [{"id": member, "applied_index": str(index)}
                                     for member in ("a", "b", "c")]}

        storage = Mock(events=[])
        views = [state("a", applied), state("a", 1101), state("a", applied), state(leader, 1101)]
        with patch("external.data_endpoint", side_effect=lambda _, node, kind: node), \
                patch("probes.http", side_effect=views) as http, patch("time.monotonic_ns", return_value=now):
            sample = external.catchup_sample(None, storage, "s", "b", set("abc"), 30)
            if now < 30:
                self.assertEqual([call.args[0] for call in http.call_args_list], ["b", "a", "b", "a"])
        return sample

    def test_remote_leader_local_applied_and_deadline(self):
        self.assertIsNone(self.sample(1))  # Target commit = target applied, lag still 1100.
        self.assertIsNotNone(self.sample(101))
        self.assertIsNone(self.sample(100))
        self.assertIsNone(self.sample(101, leader="c"))
        self.assertIsNone(self.sample(1101, now=31))

    def test_target_itself_serves_data(self):
        probe = MagicMock()
        reply = probes.wire.Response("GET", "OK", 1, {"Value": b"v", "Version": 2}, 1, 0, 1, 0)
        probe.conn.return_value.__enter__.return_value.get.return_value = reply
        storage = Mock(events=[])
        with patch("probes.transfer_leader"), patch("external.data_endpoint", return_value="new"):
            external.verify_member_data(probe, storage, {}, "b", [(b"k", b"v", 2)])
            with self.assertRaises(Violation):
                external.verify_member_data(probe, storage, {}, "b", [(b"k", b"v", 3)])
        self.assertEqual(storage.events[0]["address"], "new")
        probe.call.assert_not_called()

    def test_target_cannot_confirm_its_own_stale_leadership(self):
        def view(node, *args, **kwargs):
            leader = "b" if node == "b" else "a"
            return 200, {"shard_id": "s", "leader": leader,
                         "members": [dict(id=voter, applied_index=1 if node == "b" else 1101) for voter in "abc"]}

        with patch("external.data_endpoint", side_effect=lambda _, node, kind: node), \
                patch("probes.http", side_effect=view), patch("time.monotonic_ns", return_value=10):
            self.assertIsNone(external.catchup_sample(None, Mock(events=[]), "s", "b", set("abc"), 30))


class DurabilityTest(unittest.TestCase):
    shard = {"id": "x", "replicas": ["a", "b", "c"]}

    @staticmethod
    def trace(sync=20, handle=1, errno=0, path="x/log-1"):
        return [{"op": "write", "path": path, "t_ns": 12, "h": 1, "len": 2, "errno": 0},
                {"op": "fsync", "path": path, "t_ns": sync, "h": handle, "errno": errno}]

    def verify(self, second, *, batch=False):
        storage = Mock(events=[])
        storage.syscalls.side_effect = [self.trace(), second, []]
        calls = [dict(op=op, status="OK", key=op, start_ns=stamp, end_ns=20)
                 for stamp, op in enumerate(("PUT", "DELETE"), 10)]
        external.verify_durability(storage, self.shard, calls, batch=batch)
        return storage.events[-1]["durable_events"]

    def test_group_commit_and_distinct_voters(self):
        traces = self.verify(self.trace())
        self.assertEqual([row["write_ids"] for row in traces], [[0, 1], [0, 1]])
        for invalid in [[], self.trace(21), self.trace(handle=2), self.trace(errno=5), self.trace(path="z/log-1"),
                        self.trace(path="x/snapshot"), self.trace(11)]:
            with self.subTest(invalid=invalid), self.assertRaisesRegex(Violation, "quorum"):
                self.verify(invalid)

    def test_batch_bound_is_anchored_at_each_ack(self):
        self.verify(self.trace(NS + 20), batch=True)
        with self.assertRaisesRegex(Violation, "quorum"):
            self.verify(self.trace(NS + 21), batch=True)

    def test_ambiguous_shard_paths_are_never_quorum_evidence(self):
        ids = ["s1", "s10", "s2"]
        self.assertIsNone(external.log_owner("s10/log-1", "s1", ids))
        self.assertTrue(external.log_owner("s10/log-1", "s10", ids))
        self.assertTrue(external.log_owner("groups1Wal/log-1", "s1", ids))
        self.assertIsNone(external.log_owner("s1/log-s2", "s1", ids))
        self.assertFalse(external.log_owner("s2/log-1", "s1", ids))
        shard = dict(self.shard, id="s1")
        valid, ambiguous = self.trace(path="s1/log-1"), self.trace(path="s10/log-1")
        calls = [dict(op="PUT", status="OK", key="k", start_ns=10, end_ns=20)]
        storage = Mock(events=[])
        storage.syscalls.side_effect = [valid, ambiguous, [], valid, ambiguous, valid]
        with self.assertRaises(Incomplete):
            external.verify_durability(storage, shard, calls, batch=False, shard_ids=ids)
        external.verify_durability(storage, shard, calls, batch=False, shard_ids=ids)
        self.assertEqual([e["node"] for e in storage.events[-1]["durable_events"]], ["a", "c"])


class PlacementTest(unittest.TestCase):
    def test_distribution_and_inheritance(self):
        active = [f"n{i}" for i in range(4)]
        table = {"nodes": [dict(id=node, state="active") for node in active],
                 "shards": [{"id": f"s{i}", "start_b64": probes.enc(bytes([32 * i])) if i else "",
                             "replicas": [active[(i + k) % 4] for k in range(3)]} for i in range(8)]}
        probes.check_initial_ranges(table, 8)
        left, right = [dict(table["shards"][0], id=name) for name in ("left", "right")]
        right["replicas"] = left["replicas"][::-1]
        probes.check_children(table, table["shards"][0], left, right)
        for broken in [dict(right, id="s1"), dict(right, replicas=table["shards"][1]["replicas"])]:
            with self.assertRaises(Violation):
                probes.check_children(table, table["shards"][0], left, broken)
        table["shards"][1]["replicas"] = table["shards"][0]["replicas"]
        with self.assertRaisesRegex(Violation, "equally"):
            probes.check_initial_ranges(table, 8)

    def test_moved_replica_rechecks_itself_after_redirect(self):
        probe = MagicMock(e={"kv": ["router"], "data": ["old", "incoming"]})
        direct = probe.conn.return_value.__enter__.return_value
        state = shard_state.Transition(probe, "move", [b"a", b"z"], 1, [])
        state.target = "incoming"
        state.confirm_target = Mock()
        redirect = probes.wire.Response("PUT", "NOT_LEADER", 1, {"LeaderHint": b"old"}, 1, 0, 1, 0)
        ok = probes.wire.Response("PUT", "OK", 1, {"Version": 3}, 1, 0, 1, 0)
        direct.call.side_effect = [redirect, ok]
        self.assertEqual(state.stable("revive", b"z", value=b"v", expected=0)["version"], "3")
        state.confirm_target.assert_called_once()
        self.assertEqual([row.args[0] for row in probe.conn.call_args_list], ["incoming", "incoming"])
        direct.call.side_effect = [redirect] * 4
        with self.assertRaises(Incomplete):
            state.stable("revive", b"z", value=b"v", expected=0)
        probe.call.assert_not_called()


class SplitTriggerTest(unittest.TestCase):
    def test_hot_completions_need_consecutive_seconds(self):
        good = [[(i * NS + 42, "OK") for i in range(3) for _ in range(601)]]
        self.assertEqual(external.hot_trigger(good, 0, 5 * NS, 600, 3), (3 * NS, [601] * 3))
        for bad in [[[(1, "OK")] * 3500], [good[0][:-1] + [(2 * NS + 42, "TIMEOUT")]]]:
            with self.assertRaises(Incomplete):
                external.hot_trigger(bad, 0, 5 * NS, 600, 3)

    def test_size_trigger_uses_live_bytes_and_first_confirmation(self):
        writes = [dict(key=str(i), bytes=(1 << 20) + 16, end_ns=i) for i in range(1, 17)]
        self.assertEqual(external.size_trigger(writes, 12 << 20), 12)
        self.assertEqual(external.size_trigger([writes[0], *writes], 12 << 20), 12)
        self.assertEqual(external.size_trigger([dict(row, bytes=1 << 20) for row in writes], 12 << 20), 13)

    def test_deadline_uses_trigger_not_workload_end(self):
        changed = dict(start_ns=35 * NS, end_ns=36 * NS, table={"shards": [{"id": "new"}]})
        self.assertEqual(external.split_deadline([changed], "p", NS), 36 * NS)
        with self.assertRaises(Incomplete):
            external.split_deadline([changed], "p", NS - 1)
        with self.assertRaisesRegex(Violation, "pending"):
            external.split_deadline([dict(changed, start_ns=36 * NS, table={"shards": [{"id": "p"}]})],
                                    "p", NS - 1)

    def test_availability_uses_both_bounds_including_edges(self):
        def success(at, finish=None):
            return dict(start_ns=at, end_ns=finish or at, status="OK")

        external.availability_window([success(NS), success(3 * NS)], 0, 3 * NS)
        with self.assertRaises(Incomplete):
            external.availability_window([success(NS, NS + 9), success(3 * NS, 3 * NS + 1)], 0, 3 * NS)
        for rows in ([success(3 * NS)], [success(1)], [success(1), success(3 * NS)]):
            with self.assertRaises(Violation):
                external.availability_window(rows, 0, 3 * NS)

    def test_rebalance_sends_only_inside_observed_interval(self):
        def call(i, duration, ok):
            return dict(sdk_write=i, start_ns=i, end_ns=i + duration, reply={"result": "ok" if ok else "error"})
        rows = [call(0, 1, False), call(1, 5 * NS, True), call(2, 5 * NS + 1, True), call(3, 2, False)]
        measured, failed = external.rebalance_window(rows, 1, 3)
        self.assertEqual([row["sdk_write"] for row in measured], [1, 2])
        self.assertEqual(failed, [2])
        with self.assertRaises(Incomplete):
            external.rebalance_window(rows, 4, 6)


class MigrationTest(unittest.TestCase):
    def test_negotiated_route_on_retry_connection(self):
        schema = probes.SCHEMA
        session = dict(key=probes.enc(b"k"), value=probes.enc(b"v"), client_id="9")
        refresh = dict(start_ns=7, end_ns=8, status=200, epoch="4")
        for route in (False, True):
            rows = []

            def add(role, direction, stamp, frame):
                rows.append(dict(role=role, stream="client", direction=direction,
                                 at_ns=stamp, frame=probes.enc(frame)))

            for role, capabilities in [("a", 31), ("b", 31 if route else 15)]:
                add(role, "outbound", 0, schema.response("HELLO", 1, fields=dict(
                    Version=1, Capabilities=capabilities, MaxFrameBytes=2097152, ServerName=b"server")))
            for role, rid, stamp, status in (("a", 2, 1, "OK"), ("a", 3, 5, "WRONG_SHARD"), ("b", 2, 9, "OK")):
                args = dict(Key=b"k", Value=b"v", ExpectedVersion=0, ClientId=9, Seq=1)
                flags = ["CONDITIONAL", "SESSION"]
                if role == "a" or route:
                    flags.append("ROUTE")
                    args["RouteEpoch"] = 2 if role == "a" else 4
                add(role, "inbound", stamp, schema.request("PUT", rid, args, flags))
                fields = dict(Version=1) if status == "OK" else dict(Epoch=4, OwnerHint=b"b")
                add(role, "outbound", stamp + 1, schema.response("PUT", rid, status, fields))
            result = sdk_migration.audit(rows, session, 2, [refresh], 11)
            self.assertEqual(result[-1]["route"], route)
            with self.assertRaises(Incomplete):
                sdk_migration.audit(rows[1:], session, 2, [refresh], 11)

    def test_partition_covers_receipt_completion_and_readback(self):
        edges = [("a", "b"), ("b", "a")]
        grants = [dict(source=a, role=b, mode="drop", start_ns=start, until_ns=start + 8)
                  for start in (1, 8) for a, b in edges]
        effects = [dict(source="a", role="b", at_ns=7, kind="reject")]
        sdk_migration.partition_witness(edges, grants, effects, 2, 12, 15)
        for missing, blocked in [(grants[:3], effects), (grants, [dict(effects[0], at_ns=1)]),
                                 (grants, [dict(effects[0], at_ns=13)])]:
            with self.assertRaises(Incomplete):
                sdk_migration.partition_witness(edges, missing, blocked, 2, 12, 15)

    def test_refresh_tracks_one_client_and_response_to_result_budget(self):
        outcomes = [dict(status="WRONG_SHARD", at_ns=0, response_ns=10, wrong_epoch=4),
                    dict(status="OK", at_ns=20, response_ns=25, epoch=5, route=True)]
        row = dict(status=200, start_ns=11, end_ns=18, epoch="5")
        sdk_migration.audit_refresh(outcomes, [row], 10 + 2 * NS)
        sdk_migration.audit_refresh([outcomes[0], dict(outcomes[1], route=False, epoch=None)], [row], 25)
        for incomplete in [None, 4]:
            with self.assertRaisesRegex(Violation, "refreshed epoch"):
                sdk_migration.audit_refresh([outcomes[0], dict(outcomes[1], epoch=incomplete)], [row], 25)
        for refreshes in ([], [dict(row, start_ns=9)], [dict(row, end_ns=21)], [dict(row, epoch="3")]):
            with self.assertRaisesRegex(Violation, "refresh"):
                sdk_migration.audit_refresh(outcomes, refreshes, 25)
        with self.assertRaisesRegex(Violation, "two seconds"):
            sdk_migration.audit_refresh(outcomes, [row], 11 + 2 * NS)

    def test_control_observations_are_separate_from_grader_and_other_clients(self):
        class Controller(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"epoch":"9"}')

        with ThreadingHTTPServer(("127.0.0.1", 0), Controller) as server, ExitStack() as resources:
            Thread(target=server.serve_forever, args=(.01,), daemon=True).start()
            resources.callback(server.shutdown)
            target = f"127.0.0.1:{server.server_port}"
            clients = [SimpleNamespace(refreshes=[], resources=resources) for _ in range(2)]
            with patch("socket.gethostname", return_value="localhost"):
                addresses = [sdk_migration.MigrationAdapter.forward(client, target) for client in clients]
            for address in [target, addresses[0]]:
                with urlopen(f"http://{address}/admin/v1/shards", timeout=2) as response:
                    self.assertEqual(json.load(response), {"epoch": "9"})
            self.assertEqual([row["epoch"] for row in clients[0].refreshes], ["9"])
            self.assertEqual(clients[1].refreshes, [])


class ClockTest(unittest.TestCase):
    def test_observation_needs_same_service_using_its_actual_clock(self):
        process = dict(pid=15, pids=[15, 16], restarts=0)
        self.assertEqual(external.clock_activity(process, process, [16]), [16])
        for after, observed in [(process, []), (process, [22]), (dict(process, pids=[15]), [16]),
                                (dict(process, restarts=1), [15]), (dict(process, pid=17), [15])]:
            with self.assertRaises(Incomplete):
                external.clock_activity(process, after, observed)

    def test_active_agent_offset_cannot_be_applied_twice(self):
        storage = MagicMock(nodes={"n": {}}, relay_tokens={"n": "relay"}, events=[])
        with patch.object(Path, "is_file", return_value=True), patch.object(Path, "write_text") as write:
            for report in [dict(offset_ms=-180), dict(services={"storage": [dict(offset_ns=180_000_000)]})]:
                storage.node.return_value = report
                with self.assertRaisesRegex(Incomplete, "already active"):
                    external.Storage.clock(storage, "n", 180_000_000)
            write.assert_not_called()

    def test_handoff_checks_the_original_put_interval_from_both_directions(self):
        live = probes.wire.Response("GET", "OK", 1, dict(Version=1, Value=b"handoff"), 1, 0, 1, 0)
        gone = probes.wire.Response("GET", "NOT_FOUND", 1, {}, 1, 0, 1, 0)

        def run(target, early, late):
            storage = Mock(events=[])
            probe = MagicMock()
            probe.call.return_value = probes.wire.Response("PUT", "OK", 1, dict(Version=1), 1, 0, 1, 0)
            probe.conn.return_value.__enter__.return_value.get.side_effect = [early, early, late]
            now = [0]
            with patch("probes.transfer_leader") as transfer, patch("external.data_endpoint", return_value=target), \
                    patch("time.monotonic_ns", side_effect=lambda: now[0]), \
                    patch("time.sleep", side_effect=lambda delay: now.__setitem__(0, now[0] + round(delay * NS))):
                external.clock_handoff(probe, storage, dict(leader="a"), target, "b", b"k")
            self.assertEqual(transfer.call_args.kwargs["target"], target)
            self.assertEqual([row["start_ns"] for row in storage.events], [0, 9_830_000_000, 9_890_000_000, 10_100_000_000])
            probe.conn.assert_called_once_with(target)

        for target in ("a", "b"):
            run(target, live, gone)
            with self.assertRaisesRegex(Violation, "lost the live"):
                run(target, gone, gone)
            with self.assertRaisesRegex(Violation, "extended"):
                run(target, live, live)


class WorkloadTest(unittest.TestCase):
    def test_zipf_stream_repeats_and_favors_popular_keys(self):
        descriptor = {"key_count": 32, "zipf_theta": .99}
        def sample(client):
            return list(islice(performance.closed_keys(descriptor, 74, client), 20000))
        first = sample(0)
        self.assertEqual(first, sample(0))
        self.assertNotEqual(first, sample(1))
        counts = Counter(probes.dec(key)[-1] for key in first)
        self.assertEqual(len(counts), 32)
        self.assertTrue(4000 < counts[0] < 6000)
        self.assertGreater(counts[0], 15 * counts[31])

    def test_closed_loop_reuses_connection_and_windows_touch(self):
        probe = MagicMock()
        plans = [dict(seconds=seconds, seed=17, arrivals=None) for seconds in (1, 4, 4, 4)]
        clock = [0]
        timing = []

        def complete(conn, item, descriptor, prefix, window):
            begin = clock[0]
            clock[0] += NS // 2
            return dict(item, start_ns=begin, end_ns=clock[0], status="OK")

        with patch.object(performance, "CLIENTS", 1), patch.object(performance, "perform", side_effect=complete), \
                patch("time.monotonic_ns", side_effect=lambda: clock[0]):
            runs = performance.run_closed_windows(probe, dict(key_count=32, zipf_theta=.99, value_bytes=8),
                                                  plans, b"", "router", timing)
        probe.conn.assert_called_once()
        self.assertEqual([len(run) for run in runs], [2, 8, 8, 8])
        self.assertEqual([start["start_ns"] for start in timing], [0, NS, 5 * NS, 9 * NS])
        self.assertEqual(timing[-1]["end_ns"], 13 * NS)


class PendingWriteTest(unittest.TestCase):
    def test_pending_effect_may_follow_disconnect_but_not_precede_invocation(self):
        first = dict(id="put", key="YQ==", op="PUT", value="Yg==", status="UNAVAILABLE", start_ns=1, end_ns=2)
        read = dict(id="read", key="YQ==", op="GET", status="NOT_FOUND", start_ns=3, end_ns=4)
        later = dict(read, id="later", status="OK", version="1", result_value="Yg==", start_ns=5, end_ns=6)
        for status in ("UNAVAILABLE", "TIMEOUT", "INTERNAL"):
            calls = [dict(first, status=status), read, later]
            before = deepcopy(calls)
            check_history(calls)
            self.assertEqual(calls, before)
            with self.assertRaises(Violation):
                check_history([dict(first, status=status, start_ns=7, end_ns=8), read, later])
        for status in ("OK", "NO_SPACE", "NOT_LEADER"):
            with self.assertRaises(Violation):
                check_history([dict(first, status=status, version="1"), read, later])
