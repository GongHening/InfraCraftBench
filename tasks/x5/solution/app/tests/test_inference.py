# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise the durable response boundary with the public Step ABI and a device stub."""
from concurrent.futures import ThreadPoolExecutor
import ctypes
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "codebase" / "platform"))
try:
    from completions import CAPACITY, PENDING, recover
    from inference import Inference, simaccel
    from journal import Journal
    from lease import APIError
    from ledger import Ledger
    from main import Platform
finally:
    sys.path.pop(0)


class Interrupted(BaseException):
    pass


class InferenceRecoveryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = directory.name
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

    def serve(self):
        app = Platform.__new__(Platform)
        app.region, app.forwarding_key, app.telemetry = "east", "forward", Mock()
        app.journal = Journal(self.path)
        self.addCleanup(app.journal.db.close)
        config = {"region": app.region, "quotas": {"t": {"inference_tokens": 100}}, "initial_balances": {"t": 100},
                  "prices": {"prompt_token_nanos": 3, "completion_token_nanos": 5}}
        app.ledger = Ledger(app.journal, config, SimpleNamespace(peer="west", url="", credential=""))
        worker = app.inference = Inference.__new__(Inference)
        worker.device_lock, worker.device, worker.pending_cleanup = threading.Lock(), self.device, []
        worker.healthy = lambda: True
        worker.version = lambda *_: {"ref": "m@1", "native_release": "release", "adapter": None}
        worker.load = lambda *_: (SimpleNamespace(model=1, max_context=16), 0)
        worker.tokenizer = MagicMock()
        worker.tokenizer.encode_chat.return_value = [5]
        stream = worker.tokenizer.stream.return_value.__enter__.return_value
        stream.stopped, stream.push.return_value, stream.finish.return_value = False, "test", ""
        recover(app.ledger, worker.tokenizer)
        return app

    def request(self, app, *, key="k", maximum=1):
        body = json.dumps(dict(model="m", messages=[], max_tokens=maximum)).encode()
        return app.infer("t", {"x-idd-request-id": "q" + key, "idempotency-key": key}, body, None)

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
        self.device.open_seqs.assert_not_called()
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

    def test_incomplete_step_contributes_no_charge(self):
        app = self.serve()
        self.device.step.side_effect = Interrupted
        with self.assertRaises(Interrupted):
            self.request(app)
        self.assertEqual(app.ledger.get("t", "/api/v1/usage")["requests"], "0")
        self.device.step.side_effect = None
        self.assertEqual(self.request(app)[0], 200)
        self.assertEqual(self.device.open_seqs.call_count, 2)


if __name__ == "__main__" and sys.argv[1:2] == ["--exit-after-sample"]:
    trial = InferenceRecoveryTests()
    trial.setUp()
    trial.doCleanups()
    trial.path = sys.argv[2]
    worker = trial.serve()
    worker.inference.tokenizer.stream.return_value.__enter__.return_value.finish.side_effect = lambda: os._exit(77)
    trial.request(worker, maximum=2)
