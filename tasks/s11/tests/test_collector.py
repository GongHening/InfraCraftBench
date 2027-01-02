# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The collector against a scripted service: a failing stage costs only the checks that read its channel."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import http.server
import io
import json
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

import client  # noqa: E402
import cluster  # noqa: E402
import devices  # noqa: E402
import evidence  # noqa: E402
import faults  # noqa: E402
import grader  # noqa: E402
import observe  # noqa: E402
import seal_evidence  # noqa: E402

SEED, = evidence.SEEDS
CHECKS = json.loads((HERE / "grading/checks.json").read_text())
ANSWER = b'{"choices":[{"index":0,"message":{"role":"assistant","content":"x"},"finish_reason":"stop"}],"usage":{}}'


class FastClock(client.Clock):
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
        body = {"model": "sim-7b-v1", "messages": [], "stream": False, "temperature": 0}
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

    def sampled(self):
        """The second call samples and leaves the seed to the service."""
        self.calls[1]["body"] = dict(self.calls[1]["body"], temperature=0.9)

    def test_drawn_seed_comes_from_the_device_records(self):
        def one_sequence(clock, device, *args):
            record = device_record(clock, device, *args)
            if device.node == "n3":
                record["tags"]["4"] = "call-1"
                record["counters"]["sequences"] = 1
                record["sequences"].append({
                    "seq": 1, "epoch": 1, "tag_id": 4, "opened_ms": 5.0, "closed_ms": 6.0, "end": "close",
                    "seed": str(2 ** 64 - 3), "temperature_bits": 1, "top_p_bits": 1, "model_release_id": "1",
                    "lora_release_id": "0"})
            return record

        self.sampled()
        seeds = {}
        _, problems = self.measure(collect=one_sequence,
                                   attach_oracle=lambda _, call, seed: seeds.update({call["id"]: seed}))
        self.assertEqual((problems, seeds), ({}, {"call-0": 0, "call-1": -3, "call-2": 0}))

    def test_unknown_drawn_seed_leaves_the_calls_unobserved(self):
        self.sampled()
        _, problems = self.measure(collect=lambda *_: 1 / 0)
        self.assertEqual(set(problems), {"devices", "calls"})
        self.assertIn("call-1", problems["calls"])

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
    def test_ratio_audits_billing_and_transfer_counters(self):
        by_name = {check["id"]: check for check in CHECKS}
        for name in ("S11-BIL-001", "S11-OBS-001", "S11-OBS-002"):
            self.assertIn("ratio", by_name[name]["plans"])

    def test_billing_window_starts_after_selftest(self):
        clock = SimpleNamespace(epoch_ms=1122, now=lambda: 45000)
        capture = SimpleNamespace(clock=clock, ep={"billing": ["billing"], "admin": ["admin"]},
                                  tokens={"tenant": "token"}, admin="control")
        with patch.object(observe, "query", return_value=dict(status=200, ended_ms=45000, body_b64="")):
            usage = observe.Capture.usage(capture, {"end_ms": 5500})
        self.assertEqual(usage["records"][0]["from_ms"], 7000)
        self.assertEqual(usage["reports"][0]["from"], 7)

    def test_every_topology_check_declares_its_channels(self):
        names = {check["entrypoint"].split(":")[1] for check in CHECKS if check["id"] not in grader.LOCAL}
        self.assertEqual(names, set(grader.CHANNELS_READ))
        for channels in grader.CHANNELS_READ.values():
            self.assertLessEqual(set(channels), {*evidence.EMPTY, "pacing"})


class Chat(unittest.TestCase):
    CALL = {"id": "x", "phase": "p", "kind": "trace", "class": "short", "case": None, "tenant": "acme",
            "body": {"model": "sim-7b-v1"}, "cancel": None}

    def serve(self, *parts, hold=0.0, expect_early_close=False):
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)
        listener.settimeout(5)
        stop = threading.Event()

        def answer():
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(5)
                connection.recv(65536)
                for part in parts:
                    try:
                        connection.sendall(part)
                    except (BrokenPipeError, ConnectionResetError):
                        if expect_early_close:
                            return
                        raise
                    if stop.wait(0.05):
                        return
                stop.wait(hold)

        # Cleanups run in reverse order. Wake the script, propagate any failure, then join the worker.
        pool = ThreadPoolExecutor(max_workers=1)
        self.addCleanup(pool.shutdown)
        self.addCleanup(pool.submit(answer).result)
        self.addCleanup(stop.set)
        return "127.0.0.1:%d" % listener.getsockname()[1]

    def chat(self, address, **options):
        clock = client.Clock()
        return client.chat(clock, address, dict(self.CALL, **options.pop("call", {})), "t", clock.now() + 40, **options)

    def test_refused_connection_is_a_call_without_status(self):
        with socket.create_server(("127.0.0.1", 0)) as listener:
            address = "127.0.0.1:%d" % listener.getsockname()[1]
        row = self.chat(address)
        self.assertEqual((row["status"], row["chunks"]), (0, []))
        self.assertTrue(row["scheduled_ms"] <= row["sent_ms"] <= row["ended_ms"])

    def test_short_lived_duplicate_probe_uses_open_sequence(self):
        open_sequence = threading.Event()
        saw_duplicate = threading.Event()

        def request(handler):
            handler.rfile.read(int(handler.headers["Content-Length"]))
            if open_sequence.is_set():
                saw_duplicate.set()
                handler.reply(409, b"{}")
            else:
                open_sequence.set()
                saw_duplicate.wait(0.3)
                open_sequence.clear()
                handler.reply(200, ANSWER)

        service = Service()
        self.addCleanup(service.server_close)
        self.addCleanup(service.shutdown)
        device = SimpleNamespace(tag_stats=lambda tag: {"seqs_open": int(open_sequence.is_set())})
        capture = SimpleNamespace(clock=client.Clock(), ep={"llm": [service.address]}, tokens={"acme": "t"},
                                  cluster=SimpleNamespace(devices={"n1": device}), contacts=None, calls=[], phases=[])
        call = dict(self.CALL, kind="existing", case="duplicate-id")
        with patch.object(Handler, "do_POST", request):
            observe.Capture.run_phase(capture, "p", [call], 0)
        primary, duplicate = capture.calls
        self.assertEqual((primary["status"], duplicate["status"]), (200, 409))
        self.assertEqual(primary["request_id"], duplicate["request_id"])
        self.assertLess(duplicate["sent_ms"], primary["ended_ms"])

    def test_response_is_bounded_as_a_whole(self):
        head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
        started = time.monotonic()
        row = self.chat(self.serve(head, *[b": beat\n\n"] * 60, expect_early_close=True), limit_s=0.5)
        self.assertLess(time.monotonic() - started, 2)
        self.assertGreaterEqual(row["ended_ms"] - row["scheduled_ms"], 500)
        self.assertEqual(row["status"], 200)
        self.assertTrue(row["chunks"])

    def test_garbage_is_recorded_and_not_raised(self):
        self.assertEqual(self.chat(self.serve(b"not http\r\n\r\n"))["status"], 0)
        events = b'data: {"choices":[null]}\n\ndata: {"choices":[{"delta":null}]}\n\ndata: 3\n\n'
        head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
        cancel = {"cancel": {"mode": "decode", "after_events": 2}}
        self.assertEqual(self.chat(self.serve(head, events), call=cancel)["status"], 200)

    def test_client_leaves_when_the_fault_controller_says_so(self):
        head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
        cancel = {"cancel": {"mode": "migration", "delay_ms": 40}}
        closes = observe.ClientCloses()
        closes.fire("x")  # The stream has not been sent yet.
        row = self.chat(self.serve(head, b'data: {"choices":[]}\n\n', hold=3), call=cancel, closes=closes,
                        on_sent=lambda _: threading.Timer(0.3, closes.fire, ("x",)).start())
        self.assertEqual((row["status"], len(row["chunks"])), (200, 1))
        self.assertTrue(row["sent_ms"] < row["client_close_ms"] <= row["ended_ms"] < row["sent_ms"] + 2500)
        self.assertEqual(closes.pending, {})

    def test_oracle_uses_the_drawn_seed_only_without_one_in_the_request(self):
        seen = []

        def expected(body, release):
            seen.append(body["seed"])
            return {"prompt_tokens": 1, "tokens": [], "finish_reason": "length"}, []

        oracle = SimpleNamespace(expected=expected, get=lambda release: SimpleNamespace(eos=0))
        for body in ({}, {"seed": None}, {"seed": 0}):
            call = {"body": body}
            client.attach_oracle(SimpleNamespace(oracle=oracle), call, 7)
            self.assertIs(call["body"], body)
        self.assertEqual(seen, [7, 7, 0])


class DrawnSeeds(unittest.TestCase):
    def test_first_sequence_of_each_tag(self):
        records = [{"tags": {"1": "x", "2": "y"}, "sequences": [{"tag_id": 1, "opened_ms": 9.0, "seed": "5"},
                                                                 {"tag_id": 2, "opened_ms": 1.0, "seed": str(2 ** 63)}]},
                   {"tags": {"1": "x"}, "sequences": [{"tag_id": 1, "opened_ms": 4.0, "seed": "7"}]}]
        self.assertEqual(devices.drawn_seeds(records), {"x": 7, "y": -2 ** 63})


class BoundaryProbes(unittest.TestCase):
    def test_first_token_without_room_in_a_stop_string_uses_the_next_seed(self):
        def attach(_, call):
            self.assertTrue(all(len(stop.encode()) <= 32 for stop in call["body"].get("stop", ())))
            first = "-" * 64 if call["body"]["seed"] == 5 else "ab"
            call["oracle"] = {"token_ids": [300, 301], "token_events": [first, "c"],
                              "token_bytes_hex": [first.encode().hex(), b"c".hex()]}

        probe = {"kind": "probe", "body": {"seed": 5, "max_tokens": 2}}
        with patch.object(observe, "attach_oracle", attach):
            observe.prepare_boundary_probes(None, [probe])
        self.assertEqual((probe["body"]["seed"], probe["body"]["stop"]), (6, ["ab☃"]))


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


class ScriptedDevice:
    """A device whose state the test sets. streams holds the completed decode tokens of each open stream, and
    failing is how many of the next readings fail."""

    def __init__(self, node, clock):
        self.node, self.clock = node, clock
        self.streams, self.imports, self.failing = {}, 0, 0
        self.on_fault = lambda: None

    def stats(self):
        return self.rpc("GetAdminStats")["device"]

    def tag_stats(self, tag):
        return self.rpc("GetTagStats", {"tag": [tag]})["tag"][0]

    def rpc(self, method, body=None):
        if method in ("Inject", "LinkFault"):
            applied = self.clock.origin + int(self.clock.now() * 1e6)
            self.on_fault()
            return {"fault": {"id": 1, "applied_ns": str(applied)}}
        if self.failing:
            self.failing -= 1
            raise observe.InfraError(f"{self.node}/{method} failed")
        if method == "GetTagStats":
            return {"tag": [{"tag": tag, "decode_tokens": str(self.streams.get(tag, 0)),
                             "seqs_open": int(tag in self.streams)} for tag in body["tag"]]}
        assert method == "GetAdminStats"
        return {"device": {"seqs_open": len(self.streams), "imports_in_flight": self.imports, "epoch": 1}}


class ScriptedFaults(unittest.TestCase):
    """The fault controller of a 1:3 deployment with n1 as the prefill device."""

    def setUp(self):
        root = tempfile.mkdtemp()
        self.addCleanup(subprocess.run, ["rm", "-rf", root], check=True)
        self.clock = FastClock()
        self.clock.SCALE = 30  # The time limits of the controller must hold on a slow host as well.
        self.devices = {name: ScriptedDevice(name, self.clock) for name in evidence.ENGINE_NODES}
        roles = [{"node": n, "role": "prefill" if n == "n1" else "decode"} for n in evidence.ENGINE_NODES]
        op = {"status": 200, "method": "GET", "ended_ms": 1, "body_b64": client.b64(json.dumps({"devices": roles}).encode())}
        self.faults = faults.Faults(self.clock, SimpleNamespace(devices=self.devices, archive=Path(root)),
                                    SimpleNamespace(ops=[op]), SEED)

    def injected(self):
        return [(row["kind"], row["target"]) for row in self.faults.rows]


class FaultTargets(ScriptedFaults):
    def hold(self, **streams):
        for name, count in streams.items():
            self.devices[name].streams = dict.fromkeys(range(count), 1)

    def test_busiest_decoder_whatever_the_distribution(self):
        self.hold(n2=1, n3=9, n4=2)
        self.assertEqual(self.faults.choose("busiest-decode-device"), "n3")
        self.hold(n2=5, n3=9, n4=4)
        self.assertEqual(self.faults.choose("busiest-decode-device"), "n2")

    def test_same_decoder_again_if_the_service_uses_no_other(self):
        self.hold(n3=12)
        self.assertEqual([self.faults.choose("busiest-decode-device") for _ in range(2)], ["n3", "n3"])

    def test_failed_injection_leaves_a_row_without_effect_and_the_next_fault_runs(self):
        self.devices["n1"].rpc = None
        for kind in ("DEVICE_ERROR", "ENGINE_KILL"):
            self.faults.inject(0, {"kind": kind, "target": "prefill-device", "start_ms": 0, "link_down_ms": 1})
        self.assertEqual([(row["kind"], row["target"], row["effects"]) for row in self.faults.observe()],
                         [("DEVICE_ERROR", "n1", 0), ("ENGINE_KILL", "n1", 0)])


class SecondFailure(ScriptedFaults):
    """A device failure is followed by one of the device that took over most of its streams."""

    unread = 0

    def fail(self, **moves):
        """Fail n3, on which four streams decode. moves names the device on which each one resumes."""
        lost = self.devices["n3"].streams
        lost.update(a=50, b=50, c=50, d=50, queued=0)

        def resume():
            lost.clear()
            self.devices["n4"].failing = self.unread
            for tag, node in moves.items():
                self.devices[node].streams[tag] = 3

        self.devices["n3"].on_fault = resume
        self.faults.inject(0, {"kind": "DEVICE_ERROR", "target": "busiest-decode-device", "start_ms": 0,
                               "then": {"kind": "DEVICE_ERROR", "target": "relief-device"}},
                           tags=["a", "b", "c", "d", "queued", "elsewhere"])
        return self.faults.rows

    def test_most_streams_choose_the_device(self):
        first, second = self.fail(a="n1", b="n4", c="n1", d="n1")
        self.assertEqual(self.injected(), [("DEVICE_ERROR", "n3"), ("DEVICE_ERROR", "n1")])
        self.assertEqual((first["follows"], second["follows"]), (None, first["id"]))
        self.assertEqual(self.faults.disturbed, {"n3", "n1"})

    def test_waits_a_while_for_streams_that_have_not_resumed(self):
        first, second = self.fail(a="n4")
        self.assertEqual(second["target"], "n4")
        self.assertGreaterEqual(second["start_ms"] - first["start_ms"], 3000)

    def test_no_second_failure_if_nothing_resumes(self):
        self.assertEqual(len(self.fail()), 1)

    def test_failed_readings_are_repeated(self):
        self.unread = 3
        self.assertEqual([row["target"] for row in self.fail(a="n1", b="n4", c="n1", d="n1")], ["n3", "n1"])


class MigrationFaults(ScriptedFaults):
    """The stream x decodes on n3. Its slowdown makes the service copy it to n4."""

    SLOW, CUT, AGAIN = evidence.WORKLOAD.PLANS["decode-migrate"]["faults"]

    def setUp(self):
        super().setUp()
        self.devices["n3"].streams["x"] = evidence.WORKLOAD.migration_trigger(SEED)
        self.devices["n3"].on_fault = lambda: setattr(self.devices["n4"], "imports", 1)

    def abandon(self):
        closes, left = observe.ClientCloses(), []
        closes.arm("x", None, lambda: left.append(self.clock.now()))
        call = {"id": "x", "cancel": {"mode": "migration", "delay_ms": 40}}
        self.faults.abandon(self.clock.now(), self.AGAIN, call, closes)
        return left

    def test_link_of_the_first_receiver_is_cut(self):
        self.faults.migrate(self.clock.now(), (self.SLOW, self.CUT), "x", 45000)
        self.assertEqual(self.injected(), [("SLOW", "n3"), ("LINK_DOWN", "n4")])
        slow, cut = self.faults.rows
        self.assertGreaterEqual(cut["start_ms"] - slow["start_ms"], self.CUT["delay_ms"])

    def test_client_of_the_second_stream_leaves_during_the_copy(self):
        left, = self.abandon()
        self.assertEqual(self.injected(), [("SLOW", "n3")])
        self.assertGreaterEqual(left - self.faults.rows[0]["start_ms"], 40)

    def test_client_stays_if_nothing_is_copied(self):
        self.devices["n3"].on_fault = lambda: None
        self.assertEqual(self.abandon(), [])
        self.assertEqual(self.injected(), [("SLOW", "n3")])

    def test_failed_readings_are_repeated(self):
        for device in self.devices.values():
            device.failing = 2
        self.assertEqual(len(self.abandon()), 1)
        self.assertEqual(self.injected(), [("SLOW", "n3")])


if __name__ == "__main__":
    unittest.main()
