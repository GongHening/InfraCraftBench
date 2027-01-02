# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Loopback worker relay, transport coverage and direct packing evidence."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import signal
import select
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlsplit
import zlib

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cases import CaseRunner
from common import Failure, Missing
from context import Context
from evaluate import verified_failure
from frames import TrailerCRCError, parse_wsb2
from observations import Proxy, http
from plan import DATA_NODES, SEEDS, fetch_requests
from single_host import apply_evaluation
from topology import Topology
from verify_data import _crc_corruption, crc_probes, packing
from verify_faults import coordinator_restart, transport_retries

PLAN = "a" * 64
PATH = "/v1/fetch?plan=" + PLAN + "&sids=0"


def frame(*, omit_wend=False, token=0):
    record = struct.pack("<QH129H", 0, 129, *([token] * 129))
    body = b"WSB2" + struct.pack("<I", 1) + record + struct.pack("<I", zlib.crc32(record))
    crc = zlib.crc32(body if omit_wend else body + b"WEND")
    return body + b"WEND" + struct.pack("<I", crc)


def upstream(body, plan=PLAN):
    return 200, {"content-length": str(len(body)), "x-wren-plan": plan}, body


class TrainingWatchdogTests(unittest.TestCase):
    def test_only_all_rank_progress_and_the_end_of_the_outage_extend_the_stall_deadline(self):
        outage = ["freeze", "coord_kill"]
        for rank_count, limit, expected_timeout, faults in ((1, 1000, 300, outage), (2, 1000, 400, outage),
                                                            (1, 240, 600, [*outage, "thaw", "coord_start"])):
            with self.subTest(rank_count=rank_count, limit=limit), tempfile.TemporaryDirectory() as tmp:
                topology = SimpleNamespace(ips={"trainer-0": "127.0.0.1"}, run_file=Mock(), ssh_cmd=Mock())
                spec = dict(id="watchdog", kind="revision", job={"name": "watchdog"}, timeout_s=10800,
                            faults=[], params=dict(thaw_step=9, outage_limit_s=limit), segments=[dict(
                                world_size=2, attempt="a1", stop=dict(kind="after_step", step=9, action="kill_all"))])
                runner = CaseRunner(topology, Path(tmp), spec, threading.Event())
                runner.up = Mock()
                runner.checkpoint_copies = Mock(return_value=set())
                runner.kill = Mock()
                runner.scrape = Mock()
                runner.fault = Mock()
                runner.proxy = SimpleNamespace(inject_previous=False)
                clock = SimpleNamespace(now=0)

                def advance(_seconds):
                    clock.now += 100
                    if clock.now == 100:
                        runner.obs.rows["audit"].extend(
                            dict(record=dict(attempt_id="watchdog-a1", event="step_end", step=0, rank=rank),
                                 at_ns=0)
                            for rank in range(rank_count)
                        )

                fake_time = SimpleNamespace(monotonic=lambda: clock.now, sleep=advance)
                child = Mock()
                child.poll.return_value = None
                with patch("cases.time", fake_time), patch("cases.subprocess.Popen", return_value=child):
                    with self.assertRaisesRegex(TimeoutError, "no all-rank training progress"):
                        runner.training()
                self.assertEqual(clock.now, expected_timeout)
                self.assertEqual([call.args[0]["action"] for call in runner.fault.call_args_list], faults)
                child.kill.assert_called()


class WorkerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.files = {}
        self.topology = SimpleNamespace(ips={"trainer-0": "127.0.0.1", "data-0": "127.0.0.2"},
                                        socket_owner=Mock(return_value=123),
                                        run_file=lambda n, p, b: self.files.update({n: json.loads(b)}))
        self.seed = SEEDS[0]
        self.worker = Mock(return_value=upstream(frame()))
        for module in ("observations", "cases"):
            redirect = patch(module + ".http", self.worker)
            redirect.start()
            self.addCleanup(redirect.stop)

    def relay(self, kind):
        spec = dict(kind=kind, id=f"{kind}-{self.seed}", seed=self.seed,
                    params=dict(base="b" * 64, revised=PLAN))
        case = CaseRunner(self.topology, self.root, spec, None)
        case.proxy = Proxy(self.topology, case.obs, "127.0.0.1")
        self.addCleanup(case.proxy.close)
        direct = dict(workers={"data-0": "http://127.0.0.2:7410"})
        case.endpoints(direct)
        self.assertEqual(self.files["coord"], direct)
        self.assertEqual(self.files["data-0"], direct)
        url = urlsplit(self.files["trainer-0"]["workers"]["data-0"])
        return case, lambda path: http((url.hostname, url.port), "GET", path)

    def test_health_is_real_and_never_a_sample_or_a_fault(self):
        case, request = self.relay("transport")
        case.proxy.impairments = dict(reset_permille=1000)
        self.worker.return_value = (200, {"content-type": "text/plain"}, b"ok\n")
        self.assertEqual(request("/healthz")[::2], (200, b"ok\n"))
        self.worker.assert_called_once_with(("127.0.0.2", 7410), "GET", "/healthz", timeout=1)
        self.worker.return_value = (503, {"retry-after": "5"}, b"unavailable")
        status, headers, body = request("/healthz")
        self.assertEqual((status, headers["retry-after"], body), (503, "5", b"unavailable"))
        self.worker.return_value = (0, {}, b"")
        self.assertEqual(request("/healthz")[0], 502)
        self.worker.return_value = (200, {}, b"wren_worker_up 1")
        self.assertEqual(request("/metrics")[2], b"wren_worker_up 1")
        self.assertEqual(request("/v1/stream")[0], 404)
        self.topology.socket_owner.assert_not_called()
        self.assertEqual(case.obs.rows["proxy"], [])
        self.topology.ips["trainer-0"] = "127.0.0.3"
        self.assertEqual(request("/healthz")[0], 404)
        self.assertEqual(self.worker.call_count, 4)

    def test_health_then_stale_frame_and_valid_refetch(self):
        case, request = self.relay("revision")
        old = "b" * 64
        self.worker.side_effect = [(200, {}, b"ok"), upstream(frame()), upstream(frame(token=1), old),
                                   upstream(frame()), (503, {"retry-after": "2"}, b"busy")]
        self.assertEqual(request("/healthz")[0], 200)
        self.assertEqual(request(PATH)[1]["x-wren-plan"], old)
        self.assertEqual(request(PATH)[1]["x-wren-plan"], PLAN)
        self.assertEqual(request(PATH)[1]["retry-after"], "2")
        case.proxy.close()
        # A handler records its request after the reply, so two rows can be stored in either order.
        rows = sorted(case.obs.rows["proxy"], key=lambda r: r["start_ns"])
        self.assertEqual([(r["impairment"], r["records"]) for r in rows], [("previous_plan", 0), (None, 1), (None, 0)])

    def test_old_plan_header_survives_a_failed_body_write(self):
        case, request = self.relay("revision")
        old = "b" * 64
        self.worker.side_effect = lambda _address, _method, path, **_: (
            upstream(frame(token=1), old) if "plan=" + old in path else upstream(frame()))
        relay = case.proxy.servers[0].RequestHandlerClass
        send = relay.response_headers

        def close_after_headers(handler, status, headers, body):
            result = send(handler, status, headers, body)
            handler.wfile.write = Mock(side_effect=BrokenPipeError)
            return result

        with patch.object(relay, "response_headers", side_effect=BrokenPipeError):
            self.assertEqual(request(PATH)[0], 0)
        deadline = time.monotonic() + 3
        while not case.obs.rows["proxy"] and time.monotonic() < deadline:
            time.sleep(.01)
        with patch.object(relay, "response_headers", close_after_headers):
            self.assertEqual(request(PATH)[1]["x-wren-plan"], old)
        self.assertEqual(request(PATH)[1]["x-wren-plan"], PLAN)
        case.proxy.close()
        first, second, retry = sorted(case.obs.rows["proxy"], key=lambda r: r["start_ns"])
        self.assertIsNone(first["headers_ns"])
        self.assertFalse(second["complete"])
        self.assertLessEqual(second["headers_ns"], retry["start_ns"])
        self.assertIsNotNone(second["token_digest"])
        self.assertEqual((second["records"], retry["records"]), (0, 1))

    def test_each_checksum_fault_is_complete_and_followed_by_a_valid_retry(self):
        case, request = self.relay("loader")
        actions, probes = [], {}
        plan = SimpleNamespace(plan_id=PLAN, has=lambda sid: sid == 0, tokens=lambda _: bytes(258))
        reference = SimpleNamespace(window=lambda *_: [0] * 32)
        for pid, effect in enumerate(("record_crc", "trailer_crc"), 10):
            self.topology.socket_owner.return_value = pid
            fault = dict(effect=effect, plan=PLAN, sids=[0], node="trainer-0")
            case.proxy.crc_fault = fault
            body = request(PATH)[2]
            self.assertEqual(len(body), len(frame()))
            self.assertEqual(_crc_corruption(body, [0], plan, effect), 0)
            with self.assertRaises(Failure if effect == "record_crc" else TrailerCRCError):
                parse_wsb2(body, [0])
            with self.assertRaises(Missing):
                _crc_corruption(frame(), [0], plan, effect)
            self.assertEqual(request(PATH)[2], frame())
            actions.append(dict(id=effect, node="trainer-0", crc_fault=fault,
                                files=dict(spec=json.dumps(dict(job=dict(data=dict(mixture=[])))))))
            probes[effect] = dict(id=effect)
            case.obs.add("exec", event="exec", trainer=True, env=dict(WREN_ATTEMPT=effect), node="trainer-0", pid=pid)
        case.proxy.close()
        capture = SimpleNamespace(stream=case.obs.rows.__getitem__, probes=lambda: probes)
        ctx = SimpleNamespace(case=lambda *_: capture, spec=lambda _: dict(actions=actions), need_plan=lambda: plan,
                              reference=lambda *_: reference,
                              need_bundle=lambda: SimpleNamespace(bytes=lambda rel: (self.root / rel).read_bytes()))
        with patch("verify_data._probe_batches") as check:
            crc_probes(ctx, self.seed)
            self.assertEqual(check.call_count, 2)
            for row in case.obs.rows["proxy"]:
                if row["impairment"]:
                    with patch.dict(row, complete=False), self.assertRaises(Missing):
                        crc_probes(ctx, self.seed)
                else:
                    with patch.dict(row, pid=777), self.assertRaises(Failure):
                        crc_probes(ctx, self.seed)

    def test_a_stale_frame_that_nobody_waits_for_is_sent_again(self):
        case, request = self.relay("revision")
        top = self.topology
        top.pids = {"trainer-0": os.getpid()}
        top.socket_inodes = Topology.socket_inodes.__get__(top)
        old = "b" * 64
        asked, left = threading.Event(), threading.Event()

        def worker(address, method, path, timeout):
            asked.set()
            left.wait(5)
            return upstream(frame(token=1), old) if "plan=" + old in path else upstream(frame())

        self.worker.side_effect = worker
        with socket.create_connection(case.proxy.servers[0].server_address, timeout=5) as conn:
            conn.sendall(f"GET {PATH} HTTP/1.0\r\n\r\n".encode())
            self.assertTrue(asked.wait(5))
        left.set()
        deadline = time.monotonic() + 5
        while not case.obs.rows["proxy"] and time.monotonic() < deadline:
            time.sleep(.01)
        self.assertEqual(request(PATH)[1]["x-wren-plan"], old)
        self.assertEqual(request(PATH)[1]["x-wren-plan"], PLAN)
        case.proxy.close()
        rows = sorted(case.obs.rows["proxy"], key=lambda r: r["start_ns"])
        self.assertEqual([(r["impairment"], r["complete"], r["records"]) for r in rows],
                         [("previous_plan", False, 0), ("previous_plan", True, 0), (None, True, 1)])

    def test_kill_between_tcp_table_and_fd_scan(self):
        case, _ = self.relay("restart")
        # Use the real TCP table in our own netns. Pause immediately after
        # observing the client's socket inode, then kill just that process.
        top = self.topology
        top.pids = {"trainer-0": os.getpid()}
        top.socket_inodes = Topology.socket_inodes.__get__(top)
        top.socket_owner = Topology.socket_owner.__get__(top)
        scanned, killed = threading.Event(), threading.Event()

        def processes(node):
            scanned.set()
            killed.wait(5)
            return []

        top.processes = processes
        port = case.proxy.servers[0].server_port
        client = """import socket, sys
s = socket.create_connection(('127.0.0.1', int(sys.argv[1])), timeout=10)
s.sendall(('GET ' + sys.argv[2] + ' HTTP/1.0\\r\\n\\r\\n').encode())
s.recv(1)
"""
        with subprocess.Popen([sys.executable, "-B", "-c", client, str(port), PATH]) as proc:
            try:
                self.assertTrue(scanned.wait(5))
            finally:
                proc.kill()
                proc.wait(timeout=5)
                killed.set()
            self.assertEqual(proc.returncode, -signal.SIGKILL)
        case.proxy.close()
        self.worker.assert_not_called()
        self.assertEqual(case.obs.errors, [])
        self.assertEqual(case.obs.rows["proxy"], [])
        event, = case.obs.rows["lifecycle"]
        self.assertEqual(event["kind"], "fetch_cancelled")
        self.assertEqual(event["nodes"], ["trainer-0"])
        self.assertFalse(event["detail"]["forwarded"])
        self.assertEqual(event["detail"]["client_inodes"], [])
        self.assertEqual(event["detail"]["path"], PATH)
        self.assertNotIn("pid", event["detail"])

    def test_live_and_half_closed_unattributed_sockets_are_errors(self):
        case, request = self.relay("revision")
        self.topology.socket_owner.return_value = None
        self.topology.pids = {"trainer-0": os.getpid()}
        self.topology.socket_inodes = Topology.socket_inodes.__get__(self.topology)
        self.assertEqual(request(PATH)[0], 503)
        with socket.create_connection(case.proxy.servers[0].server_address, timeout=5) as conn:
            conn.sendall(f"GET {PATH} HTTP/1.0\r\n\r\n".encode())
            conn.shutdown(socket.SHUT_WR)
            self.assertIn(b"503", conn.recv(128))
        case.proxy.close()
        self.assertEqual(len(case.obs.errors), 2)
        for error in case.obs.errors:
            self.assertIn("fetch socket owner could not be resolved on trainer-0", error)
            self.assertIn("client_inodes=['socket:[", error)
        self.assertIn("peer_events=0,", case.obs.errors[0])
        self.assertNotIn("peer_events=0,", case.obs.errors[1])
        self.worker.assert_not_called()
        self.assertEqual(case.obs.rows["proxy"], [])
        self.assertEqual(case.obs.rows["lifecycle"], [])

    def test_close_after_multiple_missed_owner_scans(self):
        case, _ = self.relay("restart")
        top = self.topology
        top.pids = {"trainer-0": os.getpid()}
        top.socket_inodes = Topology.socket_inodes.__get__(top)
        retry = threading.Event()

        def unresolved(*args):
            if top.socket_owner.call_count >= 4:
                retry.set()
            return None

        top.socket_owner.side_effect = unresolved
        with socket.create_connection(case.proxy.servers[0].server_address, timeout=5) as conn:
            conn.sendall(f"GET {PATH} HTTP/1.0\r\n\r\n".encode())
            self.assertTrue(retry.wait(2))
        case.proxy.close()
        self.assertEqual(case.obs.errors, [])
        self.worker.assert_not_called()
        self.assertFalse(case.obs.rows["proxy"])
        event, = case.obs.rows["lifecycle"]
        self.assertEqual(event["kind"], "fetch_cancelled")
        self.assertTrue(event["detail"]["peer_events"] & (select.POLLRDHUP | select.POLLHUP))
        self.assertFalse(event["detail"]["forwarded"])
        self.assertEqual(event["detail"]["client_inodes"], [])

    def test_reset_after_get_requires_no_remaining_client_inode(self):
        case, _ = self.relay("restart")
        top = self.topology
        top.pids = {"trainer-0": os.getpid()}
        top.socket_inodes = Topology.socket_inodes.__get__(top)
        requested = threading.Event()
        top.socket_owner.side_effect = lambda *args: requested.set()
        with socket.create_connection(case.proxy.servers[0].server_address, timeout=5) as conn:
            conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            conn.sendall(f"GET {PATH} HTTP/1.0\r\n\r\n".encode())
            self.assertTrue(requested.wait(2))
        case.proxy.close()
        self.assertEqual(case.obs.errors, [])
        self.worker.assert_not_called()
        event, = case.obs.rows["lifecycle"]
        self.assertEqual(event["kind"], "fetch_cancelled")
        self.assertTrue(event["detail"]["peer_events"] & select.POLLERR)
        self.assertEqual(event["detail"]["client_inodes"], [])

    def test_missing_inode_without_close_is_not_cancellation(self):
        case, request = self.relay("restart")
        self.topology.socket_owner.return_value = None
        self.topology.socket_inodes = Mock(return_value=set())
        self.assertEqual(request(PATH)[0], 503)
        case.proxy.close()
        self.assertIn("peer_events=0, client_inodes=[]", case.obs.errors[0])
        self.assertFalse(case.obs.rows["lifecycle"])
        self.worker.assert_not_called()

    def test_disconnect_during_503_preserves_one_ownership_error(self):
        case, request = self.relay("restart")
        self.topology.socket_owner.return_value = None
        self.topology.socket_inodes = Mock(return_value={"socket:[123]"})
        with patch.object(BaseHTTPRequestHandler, "send_error", side_effect=BrokenPipeError) as send:
            self.assertEqual(request(PATH)[0], 0)
            case.proxy.close()
        send.assert_called_once_with(503)
        error, = case.obs.errors
        self.assertIn("fetch socket owner could not be resolved on trainer-0", error)
        self.assertFalse(case.obs.rows["lifecycle"])
        self.assertFalse(case.obs.rows["proxy"])
        self.worker.assert_not_called()

    def test_owner_matches_both_ips_and_ipv4_mapped_ipv6(self):
        top = self.topology
        top.pids = {"trainer-0": os.getpid()}
        top.processes = lambda _: [os.getpid()]
        top.socket_inodes = Topology.socket_inodes.__get__(top)
        for family in (socket.AF_INET, socket.AF_INET6):
            with socket.socket() as server, socket.socket(family) as client:
                server.bind(("127.0.0.1", 0))
                server.listen()
                host, port = server.getsockname()
                client.connect((host if family == socket.AF_INET else "::ffff:" + host, port))
                with server.accept()[0] as peer:
                    src, dst = peer.getpeername(), peer.getsockname()
                    self.assertEqual(Topology.socket_owner(top, "trainer-0", src, dst), os.getpid())
                    self.assertFalse(top.socket_inodes("trainer-0", ("127.0.0.2", src[1]), dst))
                    self.assertFalse(top.socket_inodes("trainer-0", src, ("127.0.0.2", dst[1])))

    def test_missing_tcp_evidence_is_infrastructure_error(self):
        case, request = self.relay("restart")
        self.topology.socket_owner.side_effect = OSError("no TCP table")
        self.assertEqual(request(PATH)[0], 0)
        case.proxy.close()
        self.assertIn("no TCP table", case.obs.errors[0])
        self.worker.assert_not_called()
        self.assertFalse(case.obs.rows["lifecycle"])

    def test_owner_retry_still_requires_a_real_pid(self):
        case, request = self.relay("restart")
        self.topology.socket_owner.side_effect = [None, 456]
        self.assertEqual(request(PATH)[0], 200)
        case.proxy.close()
        self.assertEqual(case.obs.errors, [])
        self.assertEqual([r["pid"] for r in case.obs.rows["proxy"]], [456])
        self.worker.assert_called_once()

    def test_worker_outage_and_return_over_http(self):
        case, request = self.relay("fallback")

        class Worker(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/healthz":
                    status, payload = (200, b"ok") if self.server.ready else (503, b"busy")
                elif self.path == PATH and self.server.ready:
                    status, payload = 200, frame()
                else:
                    self.send_error(404)
                    return
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, fmt, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Worker)
        thread = threading.Thread(target=server.serve_forever, args=(.05,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.worker.side_effect = lambda addr, *args, **kw: http(server.server_address, *args, **kw)
        server.ready = False
        self.assertEqual(request("/healthz")[0], 503)
        server.ready = True
        self.assertEqual(request("/healthz")[0], 200)
        self.assertEqual(request(PATH)[2], frame())
        case.proxy.close()
        self.assertEqual([row["records"] for row in case.obs.rows["proxy"]], [1])

    def test_coordinator_eof_after_headers_is_not_a_complete_scrape(self):
        class Coordinator(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(self.server.declared))
                self.end_headers()
                self.wfile.write(self.server.payload)
                self.close_connection = True

            def log_message(self, fmt, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Coordinator)
        thread = threading.Thread(target=server.serve_forever, args=(.05,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.topology.ips["coord"] = "127.0.0.1"
        self.worker.side_effect = lambda addr, *args, **kw: http(server.server_address, *args, **kw)
        case = CaseRunner(self.topology, self.root, dict(id="coord-restart"), None)
        server.declared = 3910
        for path, body in (("/v1/plan", b""), ("/v1/events", b'{"events":'), ("/metrics", b"wren_worker_up ")):
            server.payload = body
            row = case.scrape("coord", path)
            self.assertEqual((row["status"], row["http_status"], row["content_length"]), (0, 200, "3910"))
            self.assertEqual((row["received_bytes"], row["body"]), (len(body), body.decode()))
        for body in (b"", b"invalid", b'{"plan_id":"good"}'):
            server.payload, server.declared = body, len(body)
            row = case.scrape("coord", "/v1/plan")
            self.assertEqual((row["status"], row["body"]), (200, body.decode()))

    def test_restart_requires_complete_plan_and_metrics_in_each_interval(self):
        events = dict(coord_kill=[dict(at_ns=2), dict(at_ns=6)], coord_start=[dict(at_ns=3), dict(at_ns=7)])
        rows = [dict(target="coord", path="/v1/plan", status=0, http_status=200,
                     received_bytes=0, content_length="3910", body="", at_ns=2)]
        for i, t in enumerate((1, 4, 8)):
            rows.append(dict(target="coord", path="/v1/plan", status=200, at_ns=t, body=json.dumps(dict(plan_id=PLAN))))
            rows.append(dict(target="coord", path="/metrics", status=200, at_ns=t,
                             body=f"# TYPE restarts_total counter\nrestarts_total {i}\n"))
        for t in (1, 4, 8):
            workers = [dict(id=name, state="up", shards=1) for name in DATA_NODES]
            rows.insert(-1, dict(target="coord", path="/v1/workers", status=200, at_ns=t,
                                 body=json.dumps(dict(workers=workers))))
        run = SimpleNamespace(case=SimpleNamespace(id="coord-restart", stream=lambda _: rows),
                              lifecycle=events.get, check_exact=Mock())
        ctx = SimpleNamespace(need_plan=lambda: SimpleNamespace(plan_id=PLAN))
        with patch("verify_faults.Run", return_value=run), patch("verify_faults._window", return_value="measured"):
            self.assertIn("trajectory exact", coordinator_restart(ctx, self.seed))
            run.check_exact.assert_called_once()
            for row in rows[1:]:
                with patch.dict(row, status=0), self.assertRaises(Missing):
                    coordinator_restart(ctx, self.seed)
            for body in ("", "bad JSON", "null", "[]", '{"plan_id":"changed"}'):
                with patch.dict(rows[3], body=body), self.assertRaises(Failure):
                    coordinator_restart(ctx, self.seed)
            with patch.dict(rows[-1], body="# TYPE restarts_total counter\nrestarts_total 0\n"), self.assertRaises(Failure):
                coordinator_restart(ctx, self.seed)

    def test_responses_count_only_for_a_client_that_still_waits(self):
        case, request = self.relay("starvation")
        top = self.topology
        top.pids = {"trainer-0": os.getpid()}
        top.socket_inodes = Topology.socket_inodes.__get__(top)
        case.fault(dict(action="slow_path_on", nodes=["data-1"], hold_s=60))
        self.assertEqual(request(PATH)[2], frame())
        delay = dict(reset_permille=0, truncate_permille=0, delay_permille=1000, delay_s=.4)
        for effect in ("slow_path", "delay"):
            if effect == "delay":
                case.fault(dict(action="slow_path_off", nodes=["data-0"]))
                case.proxy.impairments = delay
            else:
                case.fault(dict(action="slow_path_on", nodes=["data-0"], hold_s=.4))
            started = time.monotonic()
            self.assertEqual(request(PATH)[2], frame())
            self.assertGreaterEqual(time.monotonic() - started, .4)
            self.worker.return_value = (200, {}, b"ok")
            started = time.monotonic()
            self.assertEqual(request("/healthz")[0], 200)
            self.assertLess(time.monotonic() - started, .4)
            forwarded = threading.Event()
            self.worker.side_effect = lambda *args, **kw: (forwarded.set(), upstream(frame()))[1]
            with socket.create_connection(case.proxy.servers[0].server_address, timeout=5) as conn:
                conn.sendall(f"GET {PATH} HTTP/1.0\r\n\r\n".encode())
                self.assertTrue(forwarded.wait(5))
            self.worker.side_effect = None
            self.worker.return_value = upstream(frame())
        # Without any fault, the worker itself answers after the trainer has left.
        case.proxy.impairments = None
        asked, left = threading.Event(), threading.Event()
        self.worker.side_effect = lambda *args, **kw: (asked.set(), left.wait(5), upstream(frame()))[2]
        with socket.create_connection(case.proxy.servers[0].server_address, timeout=5) as conn:
            conn.sendall(f"GET {PATH} HTTP/1.0\r\n\r\n".encode())
            self.assertTrue(asked.wait(5))
        left.set()
        case.proxy.close()
        rows = sorted(case.obs.rows["proxy"], key=lambda r: r["start_ns"])
        self.assertEqual([(r["impairment"], r["status"], r["complete"], r["records"]) for r in rows], [
            (None, 200, True, 1), ("slow_path", 200, True, 1), ("slow_path", 200, False, 0),
            ("delay", 200, True, 1), ("delay", 200, False, 0), (None, 200, False, 0)])
        self.assertEqual(case.obs.errors, [])

    @patch("verify_faults.crc_probes")
    def test_transport_health_then_faults_and_exact_trajectory(self, checksums):
        case, request = self.relay("transport")
        case.fault(dict(action="transport_on", nodes=["trainer-0"], reset_permille=1000, delay_s=.01))
        self.worker.return_value = (200, {}, b"ok")
        self.assertEqual(request("/healthz")[0], 200)
        self.assertEqual(request(PATH)[0], 0)
        case.proxy.impairments = dict(reset_permille=0, truncate_permille=1000)
        self.worker.return_value = (0, {}, b"")
        self.assertEqual(request(PATH)[0], 502)
        self.worker.return_value = upstream(frame())
        self.assertEqual(request(PATH)[2], frame()[:len(frame()) // 2])
        case.proxy.impairments = dict(reset_permille=0, truncate_permille=0, delay_permille=1000, delay_s=.01)
        self.assertEqual(request(PATH)[2], frame())
        case.fault(dict(action="transport_off", nodes=["trainer-0"]))
        self.assertEqual(request(PATH)[2], frame())
        case.proxy.close()
        rows = case.obs.rows
        self.assertCountEqual([r["impairment"] for r in rows["proxy"]], ["reset", "truncate", "delay", None, None])
        start = rows["lifecycle"][0]["at_ns"]
        for step in (0, 1):
            t = start - 100 if step == 0 else time.monotonic_ns()
            def emit(event, **details):
                row = dict(job="job", W=1, rank=0, event=event, attempt_id="a", step=step, **details)
                rows["audit"].append(dict(record=row, node="trainer-0", pid=123, at_ns=t))
            if not step:
                emit("process_start")
            if step:
                t, completed = start + 1, t
            emit("step_begin")
            if step:
                t = completed
            for i in range(8):
                emit("batch_request", accumulation=i)
                emit("batch", accumulation=i, sids=[0] * 4, tokens_sha256="hash")
            emit("step_end")
        capture = SimpleNamespace(id="transport", stream=rows.__getitem__)
        ctx = SimpleNamespace(case=lambda *_: capture, spec=lambda _: dict(job=dict(name="job", max_steps=2,
                              data={"mixture": []})), reference=lambda *_: None, stream=lambda *_: [0] * 64,
                              tokens_digest=lambda _: "hash", record_metric=Mock(),
                              need_plan=lambda: SimpleNamespace(plan_id=PLAN, has=lambda sid: sid == 0))
        self.assertIn("trajectory exact", transport_retries(ctx, self.seed))
        checksums.assert_called_once_with(ctx, self.seed)
        delay = next(r for r in rows["proxy"] if r["impairment"] == "delay")
        with patch.dict(delay, held_ns=0), self.assertRaises(Missing):
            transport_retries(ctx, self.seed)
        retry = next(r for r in rows["proxy"] if r["impairment"] is None and r["complete"])
        with patch.dict(retry, pid=777), self.assertRaises(Missing):
            transport_retries(ctx, self.seed)
        rows["audit"][-2]["record"]["sids"][0] = 1
        with self.assertRaises(Failure):
            transport_retries(ctx, self.seed)
        rows["audit"][-2]["record"]["sids"][0] = 0
        cut = next(r for r in rows["proxy"] if r["impairment"] == "truncate")
        for change in (dict(start_ns=start - 1), dict(bytes=0), dict(status=503), dict(complete=True)):
            with patch.dict(cut, change), self.assertRaises(Missing):
                transport_retries(ctx, self.seed)
        reset = next(r for r in rows["proxy"] if r["impairment"] == "reset")
        for change in (dict(status=200), dict(path=PATH + "999", sids=[999]), dict(pid=777)):
            with patch.dict(reset, change), self.assertRaises(Missing):
                transport_retries(ctx, self.seed)
        rows["proxy"].clear()
        with self.assertRaises(Missing):
            transport_retries(ctx, self.seed)

    def test_conformance_crc_proof_with_incomplete_transport(self):
        actions = fetch_requests("pack", PLAN, [0], DATA_NODES)
        spec = dict(id=f"conformance-{self.seed}", kind="conformance", seed=self.seed, actions=actions)
        self.topology.ips.update({name: "127.0.0.2" for name in DATA_NODES})
        runner = CaseRunner(self.topology, self.root, spec, None)
        broken = frame(omit_wend=True)
        self.worker.return_value = upstream(broken)
        for action in actions:
            runner.probe(action)
        self.assertEqual(self.worker.call_count, 4)
        self.assertTrue(all(call.args[:3] == (("127.0.0.2", 7410), "GET", PATH) for call in self.worker.call_args_list))
        raw = runner.obs.finish("collected", None)
        probes = {r["id"]: r for r in runner.obs.rows["probes"]}
        case = SimpleNamespace(id=spec["id"], raw=raw, probes=lambda: probes)
        ctx = Context(self.root, self.root)
        ctx.request = dict(cases=[spec])
        ctx.plan = SimpleNamespace(plan_id=PLAN, shards=[[SimpleNamespace(samples=[0], doc_starts=[0])]],
                                   has=lambda sid: sid == 0, tokens=lambda _: bytes(258))
        ctx.bundle = SimpleNamespace(cases={case.id: case}, case=lambda *_: case,
                                     bytes=lambda path: (self.root / path).read_bytes())
        with self.assertRaises(TrailerCRCError):
            packing(ctx, self.seed)
        gate = dict(id="S20-PCK-001", gate=True, status="FAIL", seeds=[dict(seed=self.seed, status="FAIL")])
        retry = dict(id="S20-RTY-001", gate=True, status="INCONCLUSIVE")
        native = dict(checks=[gate, retry], infrastructure=[])
        proof = verified_failure(ctx, native)
        self.assertEqual(proof["check"], gate["id"])
        self.assertIn(f"0x{zlib.crc32(broken[:-4]):08x}", proof["reason"])
        for path in proof["evidence"]:
            self.assertTrue((self.root / path.removeprefix("execution/capture/")).read_bytes())
        native["verified_failure"] = proof
        initial = dict(status="INCONCLUSIVE", score_valid=False, complete=False, success=False)
        out = initial.copy()
        apply_evaluation(out, native, selection=None, submission_run=True)
        self.assertEqual(out["status"], "INCONCLUSIVE")
        self.assertFalse(out["score_valid"])
        self.assertIsNone(out["success"])
        self.assertEqual(out["verified_failure"], proof)
        self.assertEqual([r["status"] for r in out["checks"]], ["FAIL", "INCONCLUSIVE"])
        for selection, is_submission in ((None, False), (case.id, True)):
            out = initial.copy()
            apply_evaluation(out, native, selection=selection, submission_run=is_submission)
            self.assertNotIn("verified_failure", out)
        with patch.dict(retry, status="PASS"):
            self.assertIsNone(verified_failure(ctx, native))
            out = initial.copy()
            apply_evaluation(out, native, selection=None, submission_run=True)
            self.assertNotIn("verified_failure", out)
            self.assertEqual((out["status"], out["score_valid"]), ("FAIL", True))
        for obj, change in ((native, dict(infrastructure=["error"])), (gate, dict(status="PASS")),
                            (retry, dict(status="ERROR_INFRA")), (raw, dict(outcome="agent_fail")),
                            (raw, dict(outcome="infra_error")), (spec, dict(actions=[]))):
            with patch.dict(obj, change):
                self.assertIsNone(verified_failure(ctx, native))
        for row in probes.values():
            row["headers"] = {"content-length": "123"}
        self.assertIsNone(verified_failure(ctx, native))
        for row in probes.values():
            row["headers"]["content-length"] = str(len(broken))
            (self.root / row["body_file"]).write_bytes(frame())
        self.assertIsNone(verified_failure(ctx, native))
        self.assertIn("equal the reference", packing(ctx, self.seed))
        self.assertEqual(parse_wsb2(frame(), [0]), [bytes(258)])


if __name__ == "__main__":
    unittest.main()
