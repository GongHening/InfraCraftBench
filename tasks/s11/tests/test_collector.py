# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The collector against a scripted service: a failing stage costs only the checks that read its channel."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import http.server
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "grading"), str(HERE / "evaluator/driver")]

import baseline  # noqa: E402
import cluster  # noqa: E402
import evidence  # noqa: E402
import faults  # noqa: E402
import grader  # noqa: E402
import observe  # noqa: E402
import seal_evidence  # noqa: E402

SEED, = evidence.SEEDS
CHECKS = json.loads((HERE / "grading/checks.json").read_text())
ANSWER = b'{"choices":[{"index":0,"message":{"role":"assistant","content":"x"},"finish_reason":"stop"}],"usage":{}}'


class FastClock(baseline.Clock):
    """The fixed waits of a plan take minutes. Here one minute passes in 0.2 s."""
    SCALE = 300

    def __init__(self):
        super().__init__()
        self.error_ms = 0.0

    def now(self):
        return (time.monotonic_ns() - self.origin) / 1e6 * self.SCALE

    def wait(self, due_ms):
        while (remaining := due_ms - self.now()) > 0:
            time.sleep(remaining / 1000 / self.SCALE)


class Service(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.put_status, self.config = 200, {"version": 1, "mode": "colocated", "prefill": None, "decode": None}
        threading.Thread(target=self.serve_forever, daemon=True).start()
        self.address = "127.0.0.1:%d" % self.server_address[1]

    def document(self):
        roles = ["colocated"] * 4 if self.config["mode"] == "colocated" else ["prefill"] + ["decode"] * 3
        return dict(self.config, state="applied",
                    devices=[{"node": n, "role": r} for n, r in zip(evidence.ENGINE_NODES, roles)])


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, body):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply(200, json.dumps(self.server.document()).encode())

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.reply(200, ANSWER)

    def do_PUT(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.server.put_status == 200:
            self.server.config = {"version": 2, "mode": "disaggregated", "prefill": None, "decode": None, **body}
        self.reply(self.server.put_status, json.dumps(self.server.document()).encode())


class FakeDevice:
    def __init__(self, node):
        self.node, self.broken = node, set()

    def rpc(self, method, body=None, timeout=30):
        if method in self.broken:
            raise observe.InfraError(f"{self.node}/{method} failed")
        return {"ListExports": {"exports_open": 0, "export": []}}[method]

    def stats(self):
        return dict(self.rpc("ListExports"), state="DEVICE_STATE_READY", link_up=True, epoch=1, kv_blocks_total=672,
                    kv_blocks_allocated=0, seqs_open=0, imports_in_flight=0)


class FakeCluster:
    starts = 0
    failures = 0
    ready_document = None

    def __init__(self, app, config, archive, clock, *, salt=None):
        self.archive, self.clock, self.config = archive, clock, config
        self.inventory = {"config": {"admin_token": "admin", "tenants": [{"id": "acme", "api_key": "a"}]}}
        self.devices = {node: FakeDevice(node) for node in evidence.ENGINE_NODES}

    def __enter__(self):
        type(self).starts += 1
        if type(self).starts <= type(self).failures:
            raise RuntimeError("no network")
        return self

    def __exit__(self, *_):
        pass

    def ready(self):
        address = type(self).service.address
        row = {"build_exit": 0, "up_exit": 0, "started_ms": 0.0, "ready_ms": self.clock(), "selftest": None, "down": None,
               "problem": None, "endpoints": {"services": {name: [address] for name in cluster.SERVICES}}}
        return dict(row, **(type(self).ready_document or {}))

    def topology(self):
        nodes = [{"name": "gw", "address": "x", "cpus": 4, "mem_mb": 8192, "device": None}]
        nodes += [{"name": n, "address": "x", "cpus": 2, "mem_mb": 6144, "device": {
            "uid": n + "-dev", "interface": "0.3", "hbm_bytes": evidence.HBM_BYTES, "block_tokens": 32,
            "kv_block_bytes": 1, "link_bandwidth_bytes_per_s": 1, "link_latency_ns": 1, **evidence.TASK_LIMITS}}
            for n in evidence.ENGINE_NODES]
        return {"nodes": nodes}

    def services(self):
        return {"n1": [{"name": "fennel-engine", "restarts": 0}]}


def device_record(clock, device, uid, archive, samples, ends):
    return {"node": device.node, "uid": uid, "tags": {}, "releases": {}, "sequences": [], "steps": [], "entries": [],
            "tokens": [], "xfers": [], "stats": samples, "loaded": [],
            "counters": dict.fromkeys(("dropped", "sequences", "entries", "tokens", "xfers"), 0)}


class CollectorIsolation(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(subprocess.run, ["rm", "-rf", str(self.root)], check=True)
        (self.root / "config.json").write_text("{}")
        self.service = Service()
        self.addCleanup(self.service.server_close)
        self.addCleanup(self.service.shutdown)
        self.Cluster = type("Cluster", (FakeCluster,), {"service": self.service})
        body = {"model": "sim-7b-v1", "messages": [], "stream": False}
        self.calls = [{"id": f"call-{i}", "phase": "disagg", "offset_ms": 1000 * i, "kind": "trace", "class": "long", "case": None,
                       "tenant": "acme", "body": body, "expect": "valid", "cancel": None} for i in range(3)]

    def measure(self, **patches):
        replaced = {"Clock": FastClock, "Cluster": self.Cluster, "collect": device_record,
                    "attach_oracle": lambda *_: None, **patches}
        args = SimpleNamespace(app=self.root, config=self.root / "config.json", out=self.root, plan="mixed", seed=SEED)
        with contextlib.ExitStack() as stack:
            for name, value in replaced.items():
                stack.enter_context(patch.object(observe, name, value))
            stack.enter_context(patch.object(evidence.WORKLOAD, "plan_calls", lambda *_: self.calls))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
            observe.measure(args)
            run = json.loads((self.root / f"runs/mixed-{SEED}.json").read_text())
            problems = evidence.examine_run(run)
        return run, problems

    def test_complete_plan_has_no_problem(self):
        run, problems = self.measure()
        self.assertEqual(problems, {})
        self.assertEqual([call["status"] for call in run["calls"]], [200, 200, 200])
        self.assertEqual([point["label"] for point in run["quiesce"]], ["quiesce:disagg:start", "quiesce:disagg:end"])

    def test_topology_may_start_twice(self):
        self.Cluster.failures = 1
        self.assertEqual(self.measure()[1], {})
        self.assertEqual(self.Cluster.starts, 2)

    def test_failed_device_logs_cost_only_the_device_channel(self):
        attempts = []

        def broken(*args):
            attempts.append(args[1].node)
            raise RuntimeError("log size disagrees")

        run, problems = self.measure(collect=broken)
        self.assertEqual(attempts, ["n1", "n1"])
        self.assertEqual(list(problems), ["devices"])
        self.assertEqual(len(run["calls"]), 3)

    def test_failed_quiescent_reading_costs_only_that_channel(self):
        original = FakeDevice.rpc

        def broken(device, method, *args, **kwargs):
            if threading.current_thread() is threading.main_thread():
                raise observe.InfraError("busy")
            return original(device, method, *args, **kwargs)

        with patch.object(FakeDevice, "rpc", broken):
            _, problems = self.measure()
        self.assertEqual(list(problems), ["quiesce"])

    def test_refused_serving_config_ends_the_traffic_but_keeps_the_deployment(self):
        self.service.put_status = 500
        run, problems = self.measure()
        self.assertIn("answered 500", problems["calls"])
        self.assertEqual(set(problems), {"calls"})
        self.assertIsNotNone(run["deployment"]["ready_ms"])

    def test_deployment_that_is_not_ready_is_recorded(self):
        self.Cluster.ready_document = {"ready_ms": None, "up_exit": 3, "endpoints": {}, "problem": "deploy.sh up exited 3"}
        run, problems = self.measure()
        self.assertEqual(set(problems), set(evidence.EMPTY))
        self.assertEqual(run["deployment"]["up_exit"], 3)

    def grade(self, extra=()):
        """Reduce the captures in self.root as evaluate.py does. Returns {check: status}."""
        key = self.root / "key"
        key.write_bytes(b"k" * 32)
        meta = self.root / "meta"
        meta.write_text(json.dumps({"run_id": "unit", "collector_version": "unit", "source_sha256": "0" * 64, "created_utc": "now"}))
        argv = ["seal", "--dir", str(self.root), "--key-file", str(key), "--meta", str(meta)]
        with patch.object(sys, "argv", argv), contextlib.redirect_stdout(io.StringIO()):
            seal_evidence.main()
        recorder = grader.Recorder(CHECKS, self.root)
        args = SimpleNamespace(topology_evidence=self.root, evidence_key_file=key, problems=dict(extra))
        infra = []
        with patch.object(evidence.WORKLOAD, "plan_calls", lambda *_: self.calls):
            grader.topology_phase(recorder, CHECKS, args, "0" * 64, infra)
        details = {}
        for row in recorder.ordered():
            for seed in row.get("seeds", []):
                details[row["id"]] = seed["detail"].get("mixed")
        return details, infra

    def test_reducer_judges_the_deployment_without_the_other_channels(self):
        self.Cluster.ready_document = {"ready_ms": None, "up_exit": 3, "endpoints": {}, "problem": "deploy.sh up exited 3"}
        self.measure()
        details, infra = self.grade()
        self.assertEqual(infra, [])
        self.assertEqual(details["S11-OPS-001"], "deploy.sh up exited 3")
        self.assertIn("not observed, topology: the deployment was not ready", details["S11-EQ-001"])

    def test_reducer_blocks_exactly_the_readers_of_a_channel(self):
        self.measure(collect=lambda *_: 1 / 0)
        details, _ = self.grade({("mixed", SEED): {"pacing": "wrong CPU"}}.items())
        blocked = {check for check, detail in details.items() if str(detail).startswith("not observed")}
        for check in CHECKS:
            if "mixed" not in check["plans"]:
                continue
            channels = grader.CHANNELS_READ[check["entrypoint"].split(":")[1]]
            self.assertEqual(check["id"] in blocked, bool({"devices", "pacing"} & set(channels)), check["id"])
        self.assertNotIn("S11-LEAK-001", blocked)
        self.assertLessEqual({"S11-PERF-001", "S11-KV-003", "S11-PAIR-001"}, blocked)


class Examine(unittest.TestCase):
    def test_every_topology_check_declares_its_channels(self):
        names = {check["entrypoint"].split(":")[1] for check in CHECKS if check["id"] not in grader.LOCAL}
        self.assertEqual(names, set(grader.CHANNELS_READ))
        for channels in grader.CHANNELS_READ.values():
            self.assertLessEqual(set(channels), {*evidence.EMPTY, "pacing"})


class Chat(unittest.TestCase):
    CALL = {"id": "x", "phase": "p", "kind": "trace", "class": "short", "case": None, "tenant": "acme",
            "body": {"model": "sim-7b-v1"}, "cancel": None}

    def serve(self, *parts, hold=0.0):
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)

        def answer():
            connection, _ = listener.accept()
            with connection:
                connection.recv(65536)
                for part in parts:
                    connection.sendall(part)
                    time.sleep(0.05)
                time.sleep(hold)

        threading.Thread(target=answer, daemon=True).start()
        return "127.0.0.1:%d" % listener.getsockname()[1]

    def chat(self, address, **options):
        clock = baseline.Clock()
        return baseline.chat(clock, address, dict(self.CALL, **options.pop("call", {})), "t", clock.now() + 40, **options)

    def test_refused_connection_is_a_call_without_status(self):
        with socket.create_server(("127.0.0.1", 0)) as listener:
            address = "127.0.0.1:%d" % listener.getsockname()[1]
        row = self.chat(address)
        self.assertEqual((row["status"], row["chunks"]), (0, []))
        self.assertTrue(row["scheduled_ms"] <= row["sent_ms"] <= row["ended_ms"])

    def test_response_is_bounded_as_a_whole(self):
        head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
        started = time.monotonic()
        row = self.chat(self.serve(head, *[b": beat\n\n"] * 60), limit_s=0.5)
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual(row["status"], 200)
        self.assertTrue(row["chunks"])

    def test_garbage_is_recorded_and_not_raised(self):
        self.assertEqual(self.chat(self.serve(b"not http\r\n\r\n"))["status"], 0)
        events = b'data: {"choices":[null]}\n\ndata: {"choices":[{"delta":null}]}\n\ndata: 3\n\n'
        head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
        cancel = {"cancel": {"mode": "decode", "after_events": 2}}
        self.assertEqual(self.chat(self.serve(head, events), call=cancel)["status"], 200)


class Endpoints(unittest.TestCase):
    def read(self, text):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "endpoints.json"
            path.write_text(text)
            return cluster.read_endpoints(path)

    def test_only_the_four_services_are_kept(self):
        services = {name: ["10.0.0.1:80"] for name in cluster.SERVICES}
        self.assertEqual(self.read(json.dumps({"services": dict(services, other=["a:1"])})), {"services": services})
        for broken in ("", "[]", "{}", '{"services":[]}', '{"services":{"llm":["a:1"]}}',
                       json.dumps({"services": services, "x": 1}), json.dumps({"services": dict(services, llm=[])}),
                       json.dumps({"services": dict(services, llm=["a:99999"])}),
                       json.dumps({"services": dict(services, llm=["http://a:1"])}), '{"services":NaN}', "[" * 100000):
            with self.assertRaises(ValueError, msg=broken[:60]):
                self.read(broken)


class FaultTargets(unittest.TestCase):
    def setUp(self):
        root = tempfile.mkdtemp()
        self.addCleanup(subprocess.run, ["rm", "-rf", root], check=True)
        self.opened = {"n2": 0, "n3": 0, "n4": 0}
        roles = [{"node": n, "role": "prefill" if n == "n1" else "decode"} for n in evidence.ENGINE_NODES]
        op = {"status": 200, "method": "GET", "ended_ms": 1, "body_b64": baseline.b64(json.dumps({"devices": roles}).encode())}
        devices = {name: SimpleNamespace(node=name, stats=lambda name=name: {"seqs_open": self.opened.get(name, 0), "epoch": 1})
                   for name in evidence.ENGINE_NODES}
        self.faults = faults.Faults(baseline.Clock(), SimpleNamespace(devices=devices, archive=Path(root)),
                                    SimpleNamespace(ops=[op]), SEED)

    def test_busiest_decoder_whatever_the_distribution(self):
        self.opened.update(n2=1, n3=9, n4=2)
        self.assertEqual(self.faults.choose("busiest-decode-device"), "n3")
        self.opened.update(n2=5, n3=9, n4=4)
        self.assertEqual(self.faults.choose("busiest-decode-device"), "n2")

    def test_same_decoder_again_if_the_service_uses_no_other(self):
        self.opened.update(n3=12)
        self.assertEqual([self.faults.choose("busiest-decode-device") for _ in range(2)], ["n3", "n3"])

    def test_failed_injection_leaves_a_row_without_effect_and_the_next_fault_runs(self):
        for kind in ("DEVICE_ERROR", "ENGINE_KILL"):
            self.faults.inject(0, {"kind": kind, "target": "prefill-device", "start_ms": 0, "link_down_ms": 1})
        self.assertEqual([(row["kind"], row["target"], row["effects"]) for row in self.faults.observe()],
                         [("DEVICE_ERROR", "n1", 0), ("ENGINE_KILL", "n1", 0)])


if __name__ == "__main__":
    unittest.main()
