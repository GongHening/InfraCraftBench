# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise process death against a separately running replay socket and a stub of the public Step ABI."""
from concurrent.futures import ThreadPoolExecutor
import ctypes
import json
import os
import signal
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "codebase" / "platform"))
try:
    from completions import CAPACITY, PENDING, TOKEN, Replay, rpc
    from inference import Inference, simaccel
    from journal import Journal
    from lease import APIError
    from ledger import Ledger
    from main import Platform
finally:
    sys.path.pop(0)


class Interrupted(BaseException):
    pass


class DeviceHandler(socketserver.StreamRequestHandler):
    def handle(self):
        request = json.loads(self.rfile.readline())
        reply = self.server.reply(request)
        try:
            self.wfile.write(json.dumps(reply).encode() + b"\n")
        except (BrokenPipeError, ConnectionResetError):
            pass   # killed client


class InferenceRecoveryTests(unittest.TestCase):
    def setUp(self):
        # A build runner's TMPDIR may exceed the Unix socket path limit.
        directory = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(directory.cleanup)
        self.setup_client(directory.name)
        self.receipts = {}
        self.commands = []
        self.seal_error = None
        self.mutate = lambda reply: reply
        self.arrived = threading.Event()
        self.resume = threading.Event()
        self.resume.set()
        server = socketserver.UnixStreamServer(self.socket + ".replay", DeviceHandler)
        server.reply = self.reply
        thread = threading.Thread(target=server.serve_forever, args=(.01,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.addCleanup(self.resume.set)

    def setup_client(self, directory):
        self.path = directory
        self.socket = str(Path(directory) / "dev")
        self.device = Mock()
        self.device.device_info.return_value = SimpleNamespace(
            epoch=1, state=simaccel.SA_STATE_READY, eos_token=99, block_tokens=16, max_step_tokens=16)
        self.device.alloc_blocks.return_value = ([7], None, 1)
        self.device.open_seqs.return_value = ([1], 1)
        self.sampled = []
        client = simaccel.Client.__new__(simaccel.Client)
        client.handle = object()
        client.lib = SimpleNamespace(sa_step=self.step, sa_close=lambda _: None)
        self.device.step = Mock(wraps=client.step)

    def step(self, handle, request, output, error):
        state = ctypes.cast(request, ctypes.POINTER(simaccel.sa_step_in)).contents
        target = ctypes.cast(output, ctypes.POINTER(simaccel.sa_step_out)).contents
        token = 0 if state.flags[0] & simaccel.SA_STEP_NO_SAMPLE else 42
        target.token[0] = token
        self.sampled.append(token)
        return simaccel.SA_OK

    def reply(self, request):
        op, key = request["op"], request["key"]
        self.commands.append(op)
        if op == "open":
            (seq,), epoch = self.device.open_seqs([request["tag"]])
            identity = dict(tag=request["tag"], model=request["model"], lora=request["lora"],
                            seq=seq, epoch=epoch, release="release", adapter="adapter" if request["lora"] else "")
            self.receipts[key] = dict(**identity, samples=[])
            return dict(status="ok", **identity)
        if op == "release":
            self.receipts.pop(key, None)
            return {"status": "ok"}
        if key not in self.receipts:
            return {"status": "missing"}
        receipt = self.receipts[key]
        if op == "seal":
            if self.seal_error:
                return {"status": self.seal_error}
            return self.mutate(dict(status="ok", **receipt))
        self.assertEqual(op, "step")
        tokens, blocks = request["in_tokens"], request["append_blocks"]
        token = self.device.step([request["seq"]], [request["flags"]], [request["pos"]], [len(tokens)],
                                 [request["keep"]], [len(blocks)], tokens, blocks)[0][0]
        if token:
            receipt["samples"].append({"pos_last": request["pos"] + len(tokens) - 1, "token": token})
            if len(receipt["samples"]) == 2:
                self.arrived.set()
                self.resume.wait(10)
        return dict(status="ok", token=token, step_id=len(self.sampled), epoch=1, t_step_ns=1)

    def serve(self, region="east", *, directory=None, stopped=False):
        app = Platform.__new__(Platform)
        app.region, app.forwarding_key, app.telemetry = region, "forward", Mock()
        app.journal = Journal(directory or self.path)
        self.addCleanup(app.journal.db.close)
        config = {"region": app.region, "quotas": {t: {"inference_tokens": 100} for t in ("t", "other")},
                  "initial_balances": {"t": 100, "other": 100},
                  "prices": {"prompt_token_nanos": 3, "completion_token_nanos": 5}}
        peer = "west" if region == "east" else "east"
        app.ledger = Ledger(app.journal, config, SimpleNamespace(peer=peer, url="", credential=""))
        worker = app.inference = Inference.__new__(Inference)
        worker.device_lock, worker.device, worker.pending_cleanup = threading.Lock(), self.device, []
        worker.socket = self.socket
        worker.deferred_blocks = worker.blocked = None
        worker.healthy = lambda: worker.blocked is None
        worker.version = lambda *_: {"ref": "m@1", "native_release": "release", "adapter": None}
        worker.load = lambda *_: (SimpleNamespace(model=1, max_context=16), 0)
        worker.tokenizer = MagicMock()
        worker.tokenizer.encode_chat.return_value = [5]
        stream = worker.tokenizer.stream.return_value.__enter__.return_value
        stream.stopped, stream.push.return_value, stream.finish.return_value = stopped, "test", ""
        worker.restore(app.ledger)
        return app

    def request(self, app, *, key="k", maximum=1, tenant="t", rid=None):
        body = json.dumps(dict(model="m", messages=[], max_tokens=maximum)).encode()
        return app.infer(tenant, {"x-idd-request-id": rid or "q" + key, "idempotency-key": key}, body, None)

    def test_exit_before_final_step_reply(self):
        # The server has the final sample while the application has only a prefix.
        self.resume.clear()
        with subprocess.Popen([sys.executable, "-B", __file__, "--exit-after-sample", self.path]) as child:
            try:
                self.assertTrue(self.arrived.wait(5))
                raw = (Path(self.path) / PENDING).read_bytes()
                self.assertEqual([TOKEN.unpack_from(raw, offset)[0] for offset in (0, TOKEN.size)], [42, 0])
                header = json.loads(raw[CAPACITY:])
                self.assertEqual(len(self.receipts[header["key"]]["samples"]), 2)
                self.assertIsNone(child.poll())
                child.kill()
                self.assertEqual(child.wait(timeout=5), -signal.SIGKILL)
            finally:
                if child.poll() is None:
                    child.kill()
                self.resume.set()
        self.assertEqual(self.commands, ["open", "step", "step"])
        app = self.serve()
        self.assertEqual(self.commands, ["open", "step", "step", "seal", "release"])
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "1")
        app.inference.version = Mock(side_effect=AssertionError("re-resolved an alias"))
        with ThreadPoolExecutor(4) as pool:
            answers = list(pool.map(lambda _: self.request(app, maximum=2), range(4)))
        self.assertTrue(all(answer == answers[0] for answer in answers))
        answer = answers[0][1]
        self.assertEqual({name: answer[name] for name in header["response"]}, header["response"])
        self.assertEqual(answer["choices"][0]["message"]["content"], "testtest")
        self.assertEqual(self.request(app, maximum=2, rid="changed"), answers[0])
        with self.assertRaisesRegex(APIError, "CONFLICT"):
            self.request(app, maximum=3)
        self.assertEqual(self.sampled, [42, 42])
        self.device.open_seqs.assert_called_once()
        self.assertFalse(self.receipts)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["cost_nanos"], "13")
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "0")

    def test_exit_after_final_sample_before_decoding(self):
        script = str(Path(__file__).resolve())
        child = subprocess.run([sys.executable, "-B", script, "--exit-after-sample", self.path], timeout=30)
        self.assertEqual(child.returncode, 77)
        path = Path(self.path) / PENDING
        header = json.loads(path.read_bytes()[CAPACITY:])
        app = self.serve()
        self.assertFalse(path.exists())
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "1")
        app.inference.healthy = lambda: False
        reply = self.request(app, maximum=2)
        self.assertEqual(reply[1]["choices"][0]["message"]["content"], "testtest")
        for field, expected in header["response"].items():
            self.assertEqual(reply[1][field], expected)
        self.assertEqual(reply, self.request(app, maximum=2))
        with self.assertRaises(APIError):
            self.request(app, maximum=1)
        self.device.open_seqs.assert_called_once()
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["cost_nanos"], "13")

    def test_exit_at_commit_and_repeated_startup(self):
        app = self.serve()
        app.ledger.complete = Mock(side_effect=Interrupted)
        with self.assertRaises(Interrupted):
            self.request(app)
        original = app.ledger.complete.call_args.args[-1]
        path = Path(self.path) / PENDING
        prior = path.read_bytes()
        app.journal.db.close()
        app = self.serve()
        self.assertEqual(self.request(app)[1], original)
        # A second interruption after SQLite committed but before the unlink.
        path.write_bytes(prior)
        app.journal.db.close()
        app = self.serve()
        self.assertEqual(self.request(app)[1], original)
        self.assertEqual(self.device.open_seqs.call_count, 1)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "1")
        self.assertFalse(path.exists())

    def test_distinct_concurrent_units_and_replay(self):
        app = self.serve()
        keys = [f"unit-{n}" for n in range(8)]
        with ThreadPoolExecutor(4) as workers:
            replies = list(workers.map(lambda key: self.request(app, key=key), keys))
        self.assertEqual([answer[1]["id"] for answer in replies], ["q" + key for key in keys])
        self.assertEqual(replies, [self.request(app, key=key) for key in keys])
        self.assertEqual(self.device.open_seqs.call_count, len(keys))
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], str(len(keys)))
        self.assertEqual(list(Path(self.path).glob(PENDING + "*")), [])

    def test_prefix_without_stop_is_discarded(self):
        app = self.serve()
        app.inference.tokenizer.stream.return_value.__enter__.return_value.push.side_effect = Interrupted
        with self.assertRaises(Interrupted):
            self.request(app, maximum=2)
        app.journal.db.close()
        app = self.serve()
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
        self.assertEqual(self.request(app, maximum=2)[1]["usage"]["completion_tokens"], 2)
        self.assertEqual(self.device.open_seqs.call_count, 2)

    def test_eos_completes_before_maximum(self):
        self.device.device_info.return_value.eos_token = 42
        app = self.serve()
        app.inference.tokenizer.stream.return_value.__enter__.return_value.finish.side_effect = Interrupted
        with self.assertRaises(Interrupted):
            self.request(app, maximum=3)
        app.journal.db.close()
        app = self.serve()
        answer = self.request(app, maximum=3)[1]
        self.assertEqual(answer["choices"][0]["finish_reason"], "stop")
        self.assertEqual(answer["usage"]["completion_tokens"], 1)
        self.assertEqual(self.device.open_seqs.call_count, 1)

    def test_restart_during_device_cleanup(self):
        app = self.serve()
        self.device.close_seqs.side_effect = Interrupted
        with self.assertRaises(Interrupted):
            self.request(app)
        app.journal.db.close()
        self.device.close_seqs.side_effect = None
        app = self.serve()
        reply = self.request(app)
        self.assertEqual(reply, self.request(app))
        self.assertEqual(reply[1]["choices"][0]["message"]["content"], "test")
        self.assertEqual(self.device.open_seqs.call_count, 1)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["cost_nanos"], "8")
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "0")

    def test_unknown_outcome_keeps_the_unit_reserved_without_reset(self):
        app = self.serve()
        self.seal_error = "busy"
        with self.assertRaisesRegex(APIError, "UNAVAILABLE"):
            self.request(app)
        app.journal.close()
        app = self.serve()
        app.inference.healthy = Inference.healthy.__get__(app.inference)
        for error in ("unknown", "busy", "missing", "conflict", "invalid"):
            with self.subTest(error=error):
                self.seal_error = error
                with self.assertRaisesRegex(APIError, "UNAVAILABLE"):
                    self.request(app)
                with self.assertRaisesRegex(APIError, "CONFLICT"):
                    self.request(app, maximum=3)
                self.assertFalse(app.inference.healthy())
                self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
                self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "2")
                self.assertTrue((Path(self.path) / PENDING).exists())
                self.assertNotIn("release", self.commands)
        self.seal_error = None
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(self.sampled, [42])
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "0")

    def test_wrong_sequence_release_or_sample_never_settles(self):
        app = self.serve()
        self.seal_error = "busy"
        with self.assertRaises(APIError):
            self.request(app)
        self.seal_error = None
        cases = [{"release": "wrong"}, {"adapter": "wrong"}, {"seq": 2}, {"epoch": 2},
                 {"tag": "other/qk"}, {"model": 2}, {"lora": 1},
                 {"samples": [{"pos_last": 1, "token": 42}]},
                 {"samples": [{"pos_last": 0, "token": 43}]}, {"samples": []}]
        for fields in cases:
            with self.subTest(fields=fields):
                self.mutate = lambda reply: reply | fields
                with self.assertRaisesRegex(APIError, "UNAVAILABLE"):
                    self.request(app)
                self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
                self.assertNotIn("release", self.commands)
        self.mutate = lambda reply: reply
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(self.sampled, [42])

    def test_recovery_rejects_another_region_or_body_fingerprint(self):
        app = self.serve()
        self.seal_error = "busy"
        with self.assertRaises(APIError):
            self.request(app)
        app.journal.close()
        self.seal_error = None
        with self.assertRaisesRegex(APIError, "UNAVAILABLE"):
            self.serve("west")
        pending = Path(self.path) / PENDING
        raw = pending.read_bytes()
        header = json.loads(raw[CAPACITY:])
        header["unit"][2] = "0" * 64
        pending.write_bytes(raw[:CAPACITY] + json.dumps(header).encode())
        with self.assertRaisesRegex(APIError, "UNAVAILABLE"):
            self.serve()
        self.assertNotIn("release", self.commands)

    def test_completed_request_id_fallback_is_bound_to_body_bytes(self):
        app = self.serve()
        headers = {"x-idd-request-id": "original"}
        body = json.dumps(dict(model="m", messages=[], max_tokens=1)).encode()
        first = app.infer("t", headers, body, None)
        app.inference.request = Mock(side_effect=AssertionError("decoded an already settled request"))
        self.assertEqual(app.infer("t", headers, body, None), first)
        for changed in (body + b" ", b"{}"):
            with self.assertRaisesRegex(APIError, "CONFLICT"):
                app.infer("t", headers, changed, None)
        self.assertEqual(self.sampled, [42])

    def test_local_completion_during_routing_cannot_be_forwarded(self):
        app = self.serve()
        version = app.inference.version
        completed = []

        def race(*args):
            app.inference.version = version
            completed.append(self.request(app))
            raise APIError("VERSION_NOT_IN_REGION")

        app.inference.version = race
        self.assertEqual(self.request(app), completed[0])
        self.device.open_seqs.assert_called_once()

    def test_inflight_key_does_not_start_a_second_sequence(self):
        self.resume.clear()
        app = self.serve()
        with ThreadPoolExecutor(1) as pool:
            first = pool.submit(self.request, app, maximum=2)
            try:
                self.assertTrue(self.arrived.wait(5))
                with self.assertRaisesRegex(APIError, "CONFLICT") as error:
                    self.request(app, maximum=2)
                self.assertGreater(error.exception.detail["retry_after_ms"], 0)
                self.device.open_seqs.assert_called_once()
            finally:
                self.resume.set()
            self.assertEqual(first.result(), self.request(app, maximum=2))

    def test_cross_region_charge_and_local_replay_are_separate(self):
        east = self.serve()
        first = self.request(east)
        west = self.serve("west", directory=Path(self.path) / "west")
        with west.journal.transaction():
            west.ledger.merge(east.ledger.rows("east", 0)[0], "east")
        west.inference.version = lambda *_: {"ref": "m@2", "native_release": "release",
                                              "adapter": {"release": "adapter"}}
        west.inference.load = lambda *_: (SimpleNamespace(model=2, max_context=16), 1)
        second = self.request(west, rid="new")
        with east.journal.transaction():
            east.ledger.merge(west.ledger.rows("west", 0)[0], "west")
        self.assertEqual(second[1]["system_fingerprint"], "release+adapter")
        self.assertEqual(second[2]["X-IDD-Served-Model-Version"], "m@2")
        self.assertEqual(first, self.request(east))
        self.assertEqual(second, self.request(west))
        for app in (east, west):
            self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "1")
        self.assertEqual(self.request(east, tenant="other")[0], 200)
        self.assertEqual(east.ledger.get("other", "/api/v1/usage")["requests"], "1")
        self.assertEqual(self.sampled, [42, 42, 42])

    def test_missing_before_open_is_safe_to_discard(self):
        app = self.serve()
        with patch.object(Replay, "open", side_effect=Interrupted), self.assertRaises(Interrupted):
            self.request(app)
        app.journal.close()
        app = self.serve()
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "0")
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(self.sampled, [42])

    def test_lost_open_reply_releases_unstarted_sequence(self):
        app = self.serve()

        def lose_reply(path, operation):
            reply = rpc(path, operation)
            self.assertEqual(reply["status"], "ok")
            if operation["op"] in ("open", "release"):
                raise APIError("UNAVAILABLE")
            return reply

        with patch("completions.rpc", side_effect=lose_reply):
            with self.assertRaisesRegex(APIError, "UNAVAILABLE"):
                self.request(app)
            self.assertNotIn("seq", app.inference.blocked.header)
            app.inference.restore(app.ledger)
            self.assertIsNotNone(app.inference.blocked)
        app.inference.restore(app.ledger)
        self.assertEqual(self.commands, ["open", "seal", "release", "release"])
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "0")
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(self.device.close_seqs.call_count, 2)
        self.assertEqual(self.sampled, [42])

    def test_exit_while_discarding_an_incomplete_prefix(self):
        app = self.serve()
        app.inference.tokenizer.stream.return_value.__enter__.return_value.push.side_effect = Interrupted
        with self.assertRaises(Interrupted):
            self.request(app, maximum=2)
        app.journal.close()

        def lose_release(path, operation):
            reply = rpc(path, operation)
            if operation["op"] == "release":
                raise Interrupted
            return reply

        with patch("completions.rpc", side_effect=lose_release), self.assertRaises(Interrupted):
            self.serve()
        app = self.serve()
        self.assertEqual(self.commands, ["open", "step", "seal", "release", "release"])
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "0")
        self.assertEqual(self.request(app, maximum=2)[0], 200)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "1")
        self.assertEqual(self.sampled, [42, 42, 42])

    def test_a_late_abort_cannot_cancel_the_next_attempt(self):
        app = self.serve()
        first, second = object(), object()
        app.ledger.reserve("t", "k", "body", 3, first)
        app.ledger.abort("t", "k", first)
        app.ledger.reserve("t", "k", "body", 3, second)
        app.ledger.abort("t", "k", first)
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "3")
        app.ledger.abort("t", "k", second)
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "0")

    def test_rollback_keeps_the_receipt_until_recovered(self):
        app = self.serve()
        original = app.ledger.add

        def interrupt(*args):
            original(*args)
            raise Interrupted

        with patch.object(app.ledger, "add", side_effect=interrupt), self.assertRaises(Interrupted):
            self.request(app)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
        self.assertEqual(app.ledger.get("t", "/api/v1/quota")["reserved_tokens"], "2")
        self.assertNotIn("release", self.commands)
        app.journal.close()
        app = self.serve()
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "1")
        self.assertEqual(self.sampled, [42])

    def test_lost_release_reply_cleans_up_after_restart(self):
        app = self.serve()

        def interrupted(path, operation):
            reply = rpc(path, operation)
            if operation["op"] == "release":
                raise Interrupted
            return reply

        with patch("completions.rpc", side_effect=interrupted), self.assertRaises(Interrupted):
            self.request(app)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "1")
        self.assertFalse(self.receipts)
        app.journal.close()
        app = self.serve()
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(self.commands[-2:], ["release", "release"])
        self.assertEqual(self.sampled, [42])
        self.assertEqual(list(Path(self.path).glob(PENDING + "*")), [])

    def test_no_sample_prefill_and_early_stop(self):
        app = self.serve(stopped=True)
        app.inference.tokenizer.encode_chat.return_value = [4, 5, 6]
        self.device.device_info.return_value.max_step_tokens = 2
        with patch.object(app.ledger, "complete", side_effect=Interrupted), self.assertRaises(Interrupted):
            self.request(app, maximum=3)
        app.journal.close()
        app = self.serve(stopped=True)
        answer = self.request(app, maximum=3)[1]
        self.assertEqual(answer["choices"][0]["finish_reason"], "stop")
        self.assertEqual(answer["usage"], {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4})
        self.assertEqual(self.sampled, [0, 42])

    def test_incomplete_step_contributes_no_charge(self):
        app = self.serve()
        with patch.object(Replay, "step", side_effect=Interrupted), self.assertRaises(Interrupted):
            self.request(app)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(self.device.open_seqs.call_count, 2)


if __name__ == "__main__" and sys.argv[1:2] == ["--exit-after-sample"]:
    trial = InferenceRecoveryTests()
    trial.setup_client(sys.argv[2])
    worker = trial.serve()
    worker.inference.tokenizer.stream.return_value.__enter__.return_value.finish.side_effect = lambda: os._exit(77)
    trial.request(worker, maximum=2)
