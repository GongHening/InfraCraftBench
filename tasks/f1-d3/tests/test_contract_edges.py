"""Offline checks of invocation, timing and progress at the public contract boundaries."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cbtools import kvp
from native_grader.context import TestFailure
from native_grader.run import Grader

from kv_stub import Judge, SCHEMA, TESTS
import b_operations
import crash
import stalled_fsync


class DeployTest(unittest.TestCase):
    def test_build_and_deploy_honor_the_executable(self):
        # Capture only the entry command. The builder and the deployer never
        # need a container or an actual service for this test.
        spec = importlib.util.spec_from_file_location("evaluate", TESTS / "evaluate.py")
        evaluator = importlib.util.module_from_spec(spec)
        cluster = SimpleNamespace(StorageCluster=None, ROOT=TESTS, LABEL="test")
        with patch.dict(sys.modules, cluster=cluster), patch.dict(os.environ, CB_F1_KIT="."):
            spec.loader.exec_module(evaluator)
        entries = [('''#!/usr/bin/env python3
import sys
print(sys.argv[1])
''', 0o755), ('#!/usr/bin/env bash\necho "$1"\n', 0o755), ('echo "$1"\n', 0o644)]
        for body, mode in entries:
            with self.subTest(body=body), TemporaryDirectory() as tmp:
                app = Path(tmp)
                script = app / "deploy.sh"
                script.write_text(body)
                script.chmod(mode)
                grader = SimpleNamespace(app=app, out=app, backend="namespace")
                with patch.object(evaluator, "container") as command:
                    evaluator.SingleHostGrader._start_builder(grader, "stub")
                args = command.call_args.args
                build = args[args.index(evaluator.BUILD) + 1:]
                result = subprocess.run(build, cwd=tmp, env={**os.environ, "HOME": tmp}, capture_output=True)
                self.assertEqual((result.returncode, result.stdout), (0, b"build\n"), result.stderr)
                for subcommand in ["up", "status", "down"]:
                    result = Grader.deployer(grader, [subcommand, "--inventory", "a file"], timeout=5)
                    self.assertEqual((result.returncode, result.stdout), (0, (subcommand + "\n").encode()), result.stderr)


class TimedReadsTest(unittest.TestCase):
    class Client(kvp.Conn):
        def __init__(self, intervals):
            self.schema, self.next_id = SCHEMA, 1
            self.intervals, self.now = iter(intervals), 0.0

        def send(self, _):
            pass

        def recv_response(self, timeout=None):
            rid, seconds = next(self.intervals)
            self.now += seconds
            if seconds > (5 if timeout is None else timeout):
                raise TimeoutError("late response")
            return SimpleNamespace(request_id=rid, status="NOT_FOUND", fields={})

        def scan(self, *args):
            return kvp.Response("SCAN", "OK", 0, {"Entries": [], "NextCursor": b""}, 3, 0, 1, 0x93)

    def read(self, delay):
        client = self.Client([(2, 3), (1, delay)])
        with patch.object(stalled_fsync, "time", SimpleNamespace(monotonic=lambda: client.now)):
            stalled_fsync.read_all(Judge(), client, {b"r1": None, b"r2": None})

    def test_out_of_order_within_one_deadline(self):
        self.read(2)

    def test_an_earlier_frame_does_not_reset_the_deadline(self):
        with self.assertRaises(TimeoutError):
            self.read(3)


class ProgressTest(unittest.TestCase):
    def test_use_only_offered_operations(self):
        counts = dict(ok=4000, info=43000, fail=1000, final_reads=200)
        ctx = Judge()
        crash.check_progress(ctx, counts)
        self.assertEqual(ctx.notes["history_progress"]["offered"], 48000)
        with self.assertRaises(TestFailure):
            crash.check_progress(ctx, dict(counts, ok=3999, info=43001))
        crash.check_progress(ctx, dict(ok=100, info=1100, final_reads=200))
        with self.assertRaises(TestFailure):
            crash.check_progress(ctx, dict(ok=0, final_reads=200))


class RecoveryClockTest(unittest.TestCase):
    def recover(self, elapsed_ms, *, automatic=False, probe_ms=100):
        now = [0]
        clock = SimpleNamespace(monotonic=lambda: now[0] / 1e9, monotonic_ns=lambda: now[0],
                                time_ns=lambda: 10**18 + now[0])
        ctx = Judge()
        ctx.rebind = None
        ctx.key = lambda key: key.encode()
        ctx.connect = lambda **_: self.Data()
        node = SimpleNamespace(name="n1")
        service = dict(pid=1, started_at_ms=10**12 - 1000, restarts=0, state="running", name="kv")
        ctx.services = lambda: [(node, service.copy())]

        def launch():
            now[0] += 10**9
            service.update(pid=2, started_at_ms=10**12 + 1000, restarts=1)

        def kill(ctx, mode):
            if automatic:
                launch()

        def restart(wait_ready):
            if not automatic:
                launch()
            now[0] += (elapsed_ms - probe_ms) * 10**6

        durations = iter((probe_ms, 100))

        def ready(service, path, timeout):
            self.assertEqual((path, timeout), ("/readyz", 0.2))
            now[0] += next(durations) * 10**6
            return 200, b""

        ctx.restart, ctx.http = restart, ready
        with patch.multiple(b_operations, time=clock, crash=kill, until=lambda *_: None, save=lambda *_: None,
                            _fill_gib=lambda *_: None, recovery_value=lambda *_: b"x",
                            _recovery_probe=lambda *_: {"samples": []}):
            b_operations.recover_one_gib(ctx)
        self.assertEqual(ctx.notes["recovered"]["keys"], 1024)

    class Data:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def stats(self):
            return kvp.Response("STATS", "OK", 0, {"LiveKeys": 1024, "UsedBytes": 1 << 30}, 1, 0, 1, 0xA0)

        def get(self, key):
            return kvp.Response("GET", "OK", 0, {"Version": 2, "Value": b"x"}, 2, 0, 1, 0x90)

    def test_probe_deadline_is_inclusive(self):
        self.recover(30_000, probe_ms=200)
        # A late 200 is not evidence of readiness. The next timely
        # answer arrives too late for the separate 30 s bound.
        with self.assertRaisesRegex(TestFailure, "REQ-F1-REC-002"):
            self.recover(30_000, probe_ms=201)

    def test_process_start_and_inclusive_deadline(self):
        for automatic in (True, False):
            with self.subTest(automatic=automatic):
                self.recover(29_500, automatic=automatic)
                self.recover(30_000, automatic=automatic)
                with self.assertRaisesRegex(TestFailure, "REQ-F1-REC-002"):
                    self.recover(30_001, automatic=automatic)
