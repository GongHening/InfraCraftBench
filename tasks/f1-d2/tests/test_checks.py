"""Offline tests of this task's own checks: a compliant server passes and each violation fails. No containers."""
from contextlib import contextmanager
from pathlib import Path
import queue
import socket
import sys
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cbtools
from cbtools import kvp
from cbtools.grader.context import TestContext, TestFailure

TESTS = Path(__file__).resolve().parent
SHARED = Path(cbtools.__file__).resolve().parents[1] / "f1-suites/common"
sys.path[:0] = map(str, (SHARED, TESTS / "package/tests/suites"))
import d2_checks  # noqa: E402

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
    PUTs before the responses in front of them are written, "greedy" queues every request it can read."""

    def __init__(self, kind):
        self.kind, self.rows = kind, {}
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addr = "127.0.0.1:%d" % self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                sock, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(sock,), daemon=True).start()

    def execute(self, name, fields):
        if name == "PUT":
            self.rows[fields["Key"]] = fields["Value"]
            return {"Version": 1}
        if name == "GET":
            return {"Version": 1, "Value": self.rows[fields["Key"]]} if fields["Key"] in self.rows else None
        return {spec["name"]: 1 if spec["type"] != "bytes" else b"" for spec in SCHEMA.messages[name]["response"]["fields"]}

    def answer(self, sock, item):
        name, rid, fields, out = item
        out = self.execute(name, fields) if out is None else out
        sock.sendall(SCHEMA.response(name, rid, "NOT_FOUND" if out is None else "OK", out))

    def serve(self, sock):
        work = queue.Queue()
        if self.kind != "blocking":
            threading.Thread(target=self.writer, args=(sock, work), daemon=True).start()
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
                    item = (message["name"], frame.request_id, fields,
                            self.execute("PUT", fields) if self.kind == "ahead" and message["name"] == "PUT" else None)
                    if self.kind == "blocking":
                        self.answer(sock, item)
                    else:
                        work.put(item)
        except OSError:
            pass

    def writer(self, sock, work):
        try:
            while True:
                self.answer(sock, work.get())
        except OSError:
            pass


class ReadingStopsTest(unittest.TestCase):
    def check(self, kind):
        server = Server(kind)
        keys = [b"big%02d" % i for i in range(d2_checks.GETS)]
        server.rows.update(dict.fromkeys(keys, VALUE))
        ctx = Context(connect=lambda timeout=10: kvp.connect(SCHEMA, server.addr, timeout=timeout))
        try:
            with patch.object(d2_checks, "_on_node", lambda ctx, *_: Path("/proc/net/tcp").read_text()):
                d2_checks.reading_stops(ctx, keys, VALUE)
        finally:
            server.listener.close()
        return ctx.notes["reading_stops"]

    def test_server_that_blocks_or_executes_ahead_passes(self):
        self.assertLess(self.check("blocking")["put_bytes_read"], 1 << 21)
        self.assertEqual(self.check("ahead")["puts_processed"], d2_checks.PUTS)

    def test_server_that_goes_on_reading_fails(self):
        with self.assertRaisesRegex(TestFailure, "had not processed"):
            self.check("greedy")


class DeployContractTest(unittest.TestCase):
    TOKEN = "0a0a"

    @contextmanager
    def context(self, port=7400, environ=()):
        server = Server("blocking")
        node = SimpleNamespace(name="n1", agent_url="http://10.0.0.1:7070", container="n1")
        given = {"IDD_NODE": "n1", "IDD_NODES_API": "n1=http://10.0.0.1:7070", "IDD_NODE_TOKEN": self.TOKEN,
                 "IDD_DATA_DIR": "/data", "IDD_APP_DIR": "/opt/app", "IDD_TMP_DIR": "/tmp",
                 "OTEL_EXPORTER_OTLP_ENDPOINT": "", "GOGC": "50", **dict(environ)}
        texts = {"/proc/net/tcp": "  sl  local_address rem_address\n"
                                  f"   0: 0100000A:{7070:04X} 00000000:0000 0A 00000000:00000000 00:0\n"
                                  f"   1: 0100000A:{port:04X} 00000000:0000 0A 00000000:00000000 00:0\n"
                                  f"   2: 0100000A:{7071:04X} 0200000A:1F90 01 00000000:00000010 00:0\n",
                 "/proc/7/environ": "".join(f"{key}={value}\0" for key, value in given.items())}
        ctx = Context(endpoints={"services": {"kv": [server.addr]}},
                      params={"reserved": {"node_agent_port": 7070, "ports": [7070, 7071, 9464]}},
                      cluster=SimpleNamespace(nodes=[node], deployment_token=self.TOKEN),
                      procstat=lambda: {"services": {"kv": {"pids": [7]}, "done": {"pids": None}}})
        with patch.object(d2_checks, "_on_node", lambda ctx, _, path, *rest: texts[path]):
            yield ctx
        server.listener.close()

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
