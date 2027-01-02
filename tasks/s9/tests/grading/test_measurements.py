# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Boundary fixtures for the local and 24-node evidence collectors."""
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import durability
import local_checks
import metric_checks
import oracle
import proxies
import scenarios
import topology_checks
from common import Clock, Missing, Violation
from evidence import NODES
from test_rollout_evidence import trials
from cache import PowerCache


class ProxyTests(unittest.TestCase):
    def test_stalled_close_while_upstream_is_still_sending(self):
        closed, finished = threading.Event(), threading.Event()
        clock, faults = Clock(), proxies.Faults()
        faults.stall_ordinals = {1}
        faults.stall_seconds = 3

        class Source(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", "131072")
                self.end_headers()
                self.wfile.write(b"a" * 65536)
                closed.wait(3)
                self.wfile.write(b"b" * 65536)

            def log_message(self, *args):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Source)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        self.addCleanup(upstream.server_close)
        self.addCleanup(upstream.shutdown)
        proxy = proxies.Proxy("egress", clock, {"origin": upstream.server_address}, faults)
        self.addCleanup(proxy.close)
        port = proxy.listen("n01")
        check_close, add = proxies.client_closed, proxy.recorder.add

        def detect(*args):
            if check_close(*args):
                closed.set()
                return True
            return False

        def record(row):
            add(row)
            finished.set()

        with patch.object(proxies, "client_closed", side_effect=detect), patch.object(proxy.recorder, "add", record):
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            client.request("GET", "/v1/chunks/" + "a" * 64)
            response = client.getresponse()
            self.assertEqual(len(response.read(65536)), 65536)
            response.close()
            client.close()
            self.assertTrue(closed.wait(2))
            self.assertTrue(finished.wait(2))
        row, = proxy.recorder.snapshot()[0]
        self.assertEqual((row["body_bytes"], row["upstream_body_bytes"]), (65536, 131072))
        self.assertLessEqual(row["client_abort_not_before"], row["client_abort_t"])
        self.assertLessEqual(row["client_abort_t"], row["t1"])

    def test_retry_interval_only_for_stalled_disconnects(self):
        row = dict(src="n01", dst="origin", digest="d", t0=1, t1=7, status=200, complete=False,
                   injected="stall", client_abort_not_before=4.999, client_abort_t=5.040)
        retry = dict(row, t0=5.13, complete=True, injected=None)
        obs = dict(rollouts=[dict(label="r2", status=201, t_ack=1, terminal_t=10)], egress=[row, retry], fabric=[])
        ctx = SimpleNamespace(local={(1, "hostile"): obs})
        self.assertEqual(local_checks.retry_backoff(ctx, 1)["retries"], {1: 1})
        retry["t0"] = 5.08
        with self.assertRaises(Violation):
            local_checks.retry_backoff(ctx, 1)
        row.update(injected="503", client_abort_t=None, status=503, t1=5.04)
        retry["t0"] = 5.13
        with self.assertRaises(Violation):
            local_checks.retry_backoff(ctx, 1)

    def test_full_local_window_and_partial_late_transfer(self):
        clock = SimpleNamespace(now=lambda: 72)
        recorder = proxies.Recorder(clock)
        recorder.add_bytes("n01", "origin", .499, 1000)
        recorder.add_bytes("n01", "origin", .5, 100)
        recorder.add_bytes("n01", "origin", 69.999, 50)
        recorder.add_bytes("n01", "origin", 70.001, 1000)
        obs = dict(rollouts=[dict(label="r2", status=201, t_send=.8, t_ack=1, terminal_t=10)],
                   releases={"r2": {"total_bytes": 100}}, origin_window=recorder.byte_window(.5, 70),
                   egress_bins={}, egress_cap=500)
        ctx = SimpleNamespace(local={(1, name): obs for name in ("basic", "hostile", "crash", "skew")})
        self.assertEqual(local_checks.origin_egress_local(ctx, 1)["crash"]["origin_bytes"], 150)
        recorder.add_bytes("n04", "origin", 70, 1)
        obs["origin_window"] = recorder.byte_window(.5, 70)
        with self.assertRaises(Violation):
            local_checks.origin_egress_local(ctx, 1)
        obs["origin_window"]["through"] = 69.99
        with self.assertRaises(Missing):
            local_checks.origin_egress_local(ctx, 1)

    def test_peer_share_boundaries_include_all_body_writes(self):
        recorder = proxies.Recorder(SimpleNamespace(now=lambda: 70))
        for i, n in enumerate(NODES[:12]):
            recorder.add_bytes("n24", n, 1, (200, 10, *([79] * 10))[i])
        run = {"rollout": {"t_ack": 1, "terminal_t": 10}, "peer_window": recorder.byte_window(.5, 70)}
        self.assertEqual(topology_checks.herding({}, run), {"max_share": .2, "nodes_over_1pct": 12})
        for node in ("n01", "n03"):
            with self.subTest(node=node), self.assertRaises(Violation):
                run["peer_window"] = recorder.byte_window(.5, 70)
                run["peer_window"]["by_server"][node] += 1
                topology_checks.herding({}, run)


class StorageTests(unittest.TestCase):
    def test_private_files_follow_renames_without_counting_shared_journals(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            data = b"known data" * 50
            release = oracle.Release("m", "v", [("a", data)])
            run = SimpleNamespace(cluster=SimpleNamespace(cache={"n": work}), releases={"r2": release})
            (root / "journal").write_bytes(b"metadata")
            cleanup = scenarios.Cleanup(run, ["n"])
            stage = root / release.root
            stage.mkdir()
            (stage / "marker").write_bytes(b"x")
            (root / "anonymous").write_bytes(data)
            (root / "journal").write_bytes(b"changed metadata")
            cleanup.capture()
            self.assertEqual(len(cleanup.at_abort["n"]), 2)
            (stage / "marker").rename(root / "trash")
            (root / "anonymous").unlink()
            self.assertEqual([f["path"] for f in cleanup.tracked("n")], ["trash"])
            (root / "trash").unlink()
            self.assertEqual(cleanup.tracked("n"), [])

    def test_idfs_link_and_rename_use_the_written_file_identity(self):
        release = oracle.Release("m", "v", [("a", b"abc")])
        rows = [dict(op="create", path="/temp", flags=0, h=1),
                dict(op="write", path="/temp", h=1, off=0, len=3, sha256=hashlib.sha256(bytes(3)).hexdigest()),
                dict(op="write", path="/temp", h=1, off=0, len=3, sha256=hashlib.sha256(b"abc").hexdigest()),
                dict(op="link", path="/temp", to="/stage/a"),
                dict(op="unlink", path="/temp"),
                dict(op="fsync", path="/temp", h=1),
                dict(op="rename", path="/stage", to="/releases/" + release.root)]
        with tempfile.TemporaryDirectory() as work:
            volume = PowerCache.__new__(PowerCache)
            volume.trace = Path(work) / "ops"
            volume.trace.write_text("".join(json.dumps(dict(r, seq=i, errno=0, t_ns=(i+1)*10**9)) + "\n"
                                            for i, r in enumerate(rows)))
            ops = volume.file_operations(.5)
        durability.identify_writes(ops, release)
        self.assertFalse(ops[1]["payload"])
        self.assertTrue(ops[2]["payload"])
        self.assertEqual(ops[2]["t"], 2.5)


class MetricTests(unittest.TestCase):
    def setUp(self):
        self.obs = {"nodes": ["n01"], "rollouts": [
            dict(id="r1", status=201, terminal_t=1, terminal="completed", final={"nodes": [{"state": "active"}]}),
            dict(id="r2", status=201, terminal_t=2, terminal="rolled_back", final={"nodes": [{"state": "rolled_back"}]})],
            "releases": {"r1": {"root": "a" * 64}}}

    def test_controller_counts_labels_and_monotonicity(self):
        header = "# TYPE bramble_rollout_nodes gauge\n# TYPE bramble_rollouts_total counter\n"
        text = header + (
            'bramble_rollouts_total{result="completed"} 1\n'
            'bramble_rollouts_total{result="rolled_back"} 1\n'
            'bramble_rollout_nodes{state="active", rollout="r1"} 1\n'
            'bramble_rollout_nodes{rollout="r2",state="rolled_back"} 1\n')
        def evaluate(raw, previous=None):
            values = metric_checks.series(self.obs, "controller", dict(status=200, text=raw), previous)
            metric_checks.controller_counts(self.obs, values, 3)
            return values
        values = evaluate(text)
        for raw in (header, text + text, text.replace("active", "failed"),
                    text.replace('rollout="r2"', 'rollout="r2",extra="x"'),
                    text.replace('result="completed"', 'result="completed",result="completed"'),
                    text.replace(" 1", " NaN"), text.replace(" 1", " inf"), text.replace(" 1", " -1"),
                    text.replace(" 1", " 2"), text.replace('result="rolled_back"', 'result="unknown"')):
            with self.subTest(raw=raw), self.assertRaises(Violation):
                evaluate(raw)
        key = ("bramble_rollouts_total", (("result", "completed"),))
        with self.assertRaisesRegex(Violation, "decreased"):
            evaluate(text, {**values, key: 2})

    def test_node_gauges_and_origin_status_counts(self):
        name = "a" * 64
        _, gauges = metric_checks.parse_metrics(
            'bramble_daemon_cache_bytes{kind="published",node="n01"} 100\n'
            'bramble_daemon_cache_bytes{kind="staging",node="n01"} 20\n'
            'bramble_daemon_leases{node="n01"} 1\n'
            f'bramble_daemon_release_chunks{{node="n01",root="{name}",state="total"}} 4\n'
            f'bramble_daemon_release_chunks{{node="n01",root="{name}",state="verified"}} 4\n')
        snapshot = dict(chunks={name: 4}, disk=[dict(published=100, staging=20)], leases=1)
        metric_checks.node_gauges("n01", gauges, snapshot)
        for key in gauges:
            with self.subTest(series=key), self.assertRaises(Violation):
                metric_checks.node_gauges("n01", {**gauges, key: 0}, snapshot)
        header = "".join(f"# TYPE {name} {kind}\n" for name, (kind, _) in metric_checks.SCHEMA["origin"].items())
        sample = 'bramble_origin_requests_total{route="chunk",code="404"} 1\n'
        probe = dict(before=dict(status=200, text=header), after=dict(status=200, text=header+sample),
                     responses=[dict(route="chunk", status=404)])
        metric_checks.requests(self.obs, probe)
        probe["after"]["text"] = header + sample.replace("404", "200")
        with self.assertRaises(Violation):
            metric_checks.requests(self.obs, probe)


if __name__ == "__main__":
    unittest.main()
