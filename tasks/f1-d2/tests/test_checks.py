"""Offline tests of this task's own checks: a compliant server passes and each violation fails. No containers."""
from contextlib import closing, contextmanager, suppress
from pathlib import Path
import queue
import socket
import sys
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import yaml

from cbtools import kvp
from native_grader.context import TestContext, TestFailure

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS / "package/tests/suites"))
import _key_history  # noqa: E402
import _probe  # noqa: E402
import d2_capacity  # noqa: E402
import d2_checks  # noqa: E402
import d2_expiry  # noqa: E402
import d2_shutdown  # noqa: E402

SCHEMA = kvp.Schema.load(TESTS / "package/tests/kvp.json")
VALUE = bytes(range(256)) * 4096


class Context:
    schema = SCHEMA
    check, fail = TestContext.check, TestContext.fail

    def __init__(self, **fields):
        self.notes = {}
        self.__dict__.update(fields)

    def note(self, name, value):
        self.notes[name] = value

    def key(self, name):
        return b"test/" + name


class Server:
    """Answers HELLO, GET and PUT. "blocking" stops reading while a response does not fit, "ahead" executes
    PUTs before the responses in front of them are written, "greedy" queues every request it can read. "in place"
    is "blocking", but a PUT overwrites the memory from which a response to a GET may still be sent."""

    def __init__(self, kind):
        self.kind, self.rows = kind, {}
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addr = "127.0.0.1:%d" % self.listener.getsockname()[1]
        self.clients = []
        self.stopped = threading.Event()
        self.listener.settimeout(0.05)  # Closing a listener in another thread may not wake accept().
        self.acceptor = threading.Thread(target=self.accept, daemon=True)
        self.acceptor.start()

    def close(self):
        self.stopped.set()
        self.acceptor.join()
        self.listener.close()
        for sock, reader in self.clients:
            with suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)  # Unblock recv and sendall if a check failed early.
            reader.join()

    def accept(self):
        while not self.stopped.is_set():
            try:
                sock, _ = self.listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            reader = threading.Thread(target=self.serve, args=(sock,), daemon=True)
            reader.start()
            self.clients.append((sock, reader))

    def execute(self, name, fields):
        if name == "PUT":
            version, memory = self.rows.get(fields["Key"], (0, None))
            if memory is None or self.kind != "in place":
                memory = bytearray(len(fields["Value"]))
            memory[:] = fields["Value"]
            self.rows[fields["Key"]] = version + 1, memory
            return {"Version": version + 1}
        if name == "GET":
            return dict(zip(("Version", "Value"), self.rows[fields["Key"]])) if fields["Key"] in self.rows else None
        return {spec["name"]: 1 if spec["type"] != "bytes" else b"" for spec in SCHEMA.messages[name]["response"]["fields"]}

    def answer(self, sock, item):
        name, rid, fields, out = item
        out = self.execute(name, fields) if out is None else out
        frame = SCHEMA.response(name, rid, "NOT_FOUND" if out is None else "OK", out)
        if self.kind == "in place" and name == "GET" and out is not None:
            value = out["Value"]                # the end of the frame
            sock.sendall(frame[:len(frame) - len(value)])
            sock.sendall(value)                 # reads the memory of the store for as long as it sends
        else:
            sock.sendall(frame)

    def serve(self, sock):
        work = queue.Queue()
        writer = None
        if self.kind in ("ahead", "greedy", "mixed"):
            writer = threading.Thread(target=self.writer, args=(sock, work), daemon=True)
            writer.start()
        buf = bytearray()
        try:
            while chunk := sock.recv(1 << 20):
                buf += chunk
                while True:
                    frame, used = kvp.split_frame(SCHEMA, buf)
                    if frame is None:
                        break
                    del buf[:used]
                    message = SCHEMA.message_by_opcode[frame.opcode]
                    fields, _ = SCHEMA.decode_fields(message["request"]["fields"], frame.body)
                    name, rid = message["name"], frame.request_id
                    ahead = self.kind == "ahead" and name == "PUT"
                    if self.kind == "mixed":
                        # Snapshot the first 16 GETs and leave the first 10 large PUTs queued.
                        ahead = (name == "GET" and 2000 <= rid < 2016) or (name == "PUT" and rid >= 1010)
                    item = (name, rid, fields, self.execute(name, fields) if ahead else None)
                    if self.kind in ("blocking", "in place"):
                        self.answer(sock, item)
                    else:
                        work.put(item)
        except OSError:
            pass
        finally:
            if writer is not None:
                work.put(None)
                writer.join()
            sock.close()

    def writer(self, sock, work):
        try:
            while (item := work.get()) is not None:
                self.answer(sock, item)
        except OSError:
            pass


class ContractTest(unittest.TestCase):
    def test_checks_use_the_numbers_of_the_contract(self):
        contract = yaml.safe_load((TESTS / "package/hidden/contract_constants.yaml").read_text())
        semantics, resources, robustness, operations = (
            contract[name] for name in ("semantics", "resources", "robustness", "operations"))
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
            (d2_shutdown.EXIT_MS, operations["sigterm_exit_ms"]),
        ):
            self.assertEqual(used, stated)
        self.assertLessEqual(d2_expiry.LOADED + d2_expiry.PROBED + d2_expiry.SETS * d2_expiry.KEYS, semantics["max_keys"])
        self.assertLessEqual(d2_shutdown.IDLE, robustness["idle_connections"])
        self.assertLessEqual(d2_shutdown.SLOW, robustness["slowloris_connections"])
        self.assertLess(1000 * d2_shutdown.RESUME_S, operations["sigterm_resume_reading_ms"])


class ReadingStopsTest(unittest.TestCase):
    def check(self, kind):
        with closing(Server(kind)) as server:
            keys = [b"big%02d" % i for i in range(d2_checks.GETS)]
            server.rows.update((key, (1, bytearray(VALUE))) for key in keys)

            @contextmanager
            def connect(timeout=10):
                with kvp.connect(SCHEMA, server.addr, timeout=timeout) as client:
                    try:
                        yield client
                    finally:
                        with suppress(OSError):
                            client.sock.shutdown(socket.SHUT_RDWR)  # Wake a pending send on a failed response check.

            ctx = Context(connect=connect)
            with patch.object(d2_checks, "_on_node", lambda ctx, *_: Path("/proc/net/tcp").read_text()):
                d2_checks.reading_stops(ctx, keys, VALUE)
        return ctx.notes["reading_stops"]

    def test_server_that_blocks_or_executes_ahead_passes(self):
        self.assertLess(self.check("blocking")["put_bytes_read"], 1 << 21)
        self.assertEqual(self.check("ahead")["puts_processed"], d2_checks.PUTS)

    def test_server_that_goes_on_reading_fails(self):
        with self.assertRaisesRegex(TestFailure, "had not processed"):
            self.check("greedy")

    def test_backlog_uses_lower_bounds_and_one_frame_tolerance(self):
        mib = 1 << 20

        def check(read, done, old, written):
            d2_checks.check_backlog(Context(), read * mib, done, mib, old * mib, written * mib)

        check(10, 5, 16, 4)
        check(0, 0, 21, 4)        # no later read observed
        check(48, 48, 2, 4)       # every PUT processed, all old replies may have reached TCP
        with self.assertRaisesRegex(TestFailure, "unwritten responses"):
            check(10, 0, 16, 4)
        with self.assertRaisesRegex(TestFailure, "unwritten responses"):
            check(1, 1, 21, 4)

    def test_requests_and_unwritten_responses_together(self):
        with self.assertRaisesRegex(TestFailure, "unwritten responses"):
            self.check("mixed")

    def test_server_that_changes_a_value_while_sending_it_fails(self):
        with self.assertRaisesRegex(TestFailure, "GET 20.. returned version 1 with bytes that are not the value"):
            self.check("in place")


class DeployContractTest(unittest.TestCase):
    TOKEN = "0a0a"

    @contextmanager
    def context(self, port=7400, environ=()):
        node = SimpleNamespace(name="n1", agent_url="http://10.0.0.1:7070", container="n1")
        given = {"IDD_NODE": "n1", "IDD_NODES_API": "n1=http://10.0.0.1:7070", "IDD_NODE_TOKEN": self.TOKEN,
                 "IDD_DATA_DIR": "/data", "IDD_APP_DIR": "/opt/app", "IDD_TMP_DIR": "/tmp",
                 "OTEL_EXPORTER_OTLP_ENDPOINT": "", "GOGC": "50", **dict(environ)}
        texts = {"/proc/net/tcp": "  sl  local_address rem_address\n"
                                  f"   0: 0100000A:{7070:04X} 00000000:0000 0A 00000000:00000000 00:0\n"
                                  f"   1: 0100000A:{port:04X} 00000000:0000 0A 00000000:00000000 00:0\n"
                                  f"   2: 0100000A:{7071:04X} 0200000A:1F90 01 00000000:00000010 00:0\n",
                 "/proc/7/environ": "".join(f"{key}={value}\0" for key, value in given.items())}
        with closing(Server("blocking")) as server, \
                patch.object(d2_checks, "_on_node", lambda ctx, _, path, *rest: texts[path]):
            ctx = Context(endpoints={"services": {"kv": [server.addr]}},
                          params={"reserved": {"node_agent_port": 7070, "ports": [7070, 7071, 9464]}},
                          cluster=SimpleNamespace(nodes=[node], deployment_token=self.TOKEN),
                          procstat=lambda: {"services": {"kv": {"pids": [7]}, "done": {"pids": None}}})
            yield ctx

    def test_reserved_ports_and_variables(self):
        with self.context() as ctx:
            d2_checks.reserved_names(ctx)
        with self.context(port=9464) as ctx, self.assertRaisesRegex(TestFailure, r"reserved ports: \[9464\]"):
            d2_checks.reserved_names(ctx)
        with self.context(environ={"IDD_TMP_DIR": "/data/tmp"}) as ctx, self.assertRaisesRegex(TestFailure, "IDD_TMP_DIR"):
            d2_checks.reserved_names(ctx)

    def test_deliverables(self):
        app = TESTS.parent / "solution/app"
        with TemporaryDirectory() as tmp:
            package, tree = Path(tmp) / "package", Path(tmp) / "tree"
            tree.mkdir()
            package.mkdir()
            (package / "task").symlink_to(TESTS.parent / "environment/task")
            ctx = Context(pkg=package)
            d2_checks.deliverables(ctx, app)    # the bundled reference
            with self.assertRaisesRegex(TestFailure, "selftest.sh is missing"):
                d2_checks.deliverables(ctx, tree)
            (tree / "selftest.sh").write_text("#!/bin/sh\n")
            with self.assertRaisesRegex(TestFailure, "STATUS.yaml missing"):
                d2_checks.deliverables(ctx, tree)
            (tree / "STATUS.yaml").write_text("task: F1-D2\nclaims:\n- {req: REQ-F1-API-001, status: finished, p_pass: 1}\n")
            with self.assertRaisesRegex(TestFailure, "STATUS.yaml invalid"):
                d2_checks.deliverables(ctx, tree)


class ScanLatencyTest(unittest.TestCase):
    def check(self, slow, statuses=None):
        summary = {"classes": {"SCAN": {"count": 28500, "exceed": slow, "timeouts": 0,
                                        "statuses": statuses or {"OK": 28500}, "corrected_us": {"p99": 1}}}}
        ctx = Context(cal={"p99_E_ms": 4.7, "rate_E": 500})
        with patch.object(d2_checks.pub, "public_tests"), \
                patch.object(d2_checks, "run_load", return_value=summary) as load:
            d2_checks.public_tests(ctx)
        self.assertEqual(load.call_args.args[1:3], ("WL-F1-E", 500.0))

    def test_scan_p99(self):
        self.check(100)
        with self.assertRaisesRegex(TestFailure, "SCAN p99"):
            self.check(400)
        with self.assertRaisesRegex(TestFailure, "status other than"):
            self.check(0, {"OK": 28499, "INTERNAL": 1})


if __name__ == "__main__":
    unittest.main()
