"""Exercise the result service on Unix sockets without the native library or a device."""
from __future__ import annotations

import json
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

import simaccel
import simaccel_replay as replay


KEY = "1b" * 32
OTHER = "2a" * 32
OPEN = dict(op="open", key=KEY, tag="account/rid", model=7, lora=0, temperature=0, top_p=1, seed=2**64 - 1)
STEP = dict(op="step", key=KEY, seq=2**63 + 15, epoch=2**63 + 10, flags=1, pos=0, keep=0,
            in_tokens=[21, 22, 23], append_blocks=[3])


class Device:
    def __init__(self):
        self.epoch = STEP["epoch"]
        self.opens = []
        self.calls = []
        self.start = threading.Event()
        self.resume = threading.Event()
        self.resume.set()
        self.failure = None

    def device_info(self):
        info = simaccel.sa_device_info()
        info.epoch = self.epoch
        info.n_loaded = info.n_loaded_loras = 1
        info.loaded[0].model, info.loaded[0].model_id, info.loaded[0].version = 7, b"sim-1b", b"v1"
        info.loaded_loras[0].lora, info.loaded_loras[0].lora_id, info.loaded_loras[0].version = 8, b"doc", b"v2"
        return info

    def open_seqs(self, specs):
        self.opens.extend(specs)
        return [STEP["seq"] + len(self.opens) - 1], self.epoch

    def step(self, *args):
        self.calls.append(args)
        self.start.set()
        if not self.resume.wait(5):
            raise TimeoutError
        if self.failure:
            raise self.failure
        n = len(self.calls)
        token = 0 if args[1][0] & simaccel.SA_STEP_NO_SAMPLE else 100 + n
        return [token], n, 137, self.epoch


class ReplayTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "sim.sock.replay")
        self.device = Device()
        self.callback = None
        self.relay = replay.Replay(self.device, lambda sample: self.callback and self.callback(sample))
        server = replay.ReplayServer(self.path, self.relay)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, args=(.01,))
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.addCleanup(self.device.resume.set)

    def send(self, msg, *, disconnect=False):
        data = msg if isinstance(msg, bytes) else json.dumps(msg).encode() + b"\n"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(3)
            conn.connect(self.path)
            conn.sendall(data)
            if disconnect:
                return
            with conn.makefile("rb") as response:
                line = response.readline(replay.MAX_LINE + 1)
                self.assertLessEqual(len(line), replay.MAX_LINE)
                self.assertTrue(line.endswith(b"\n"))
                return json.loads(line)

    def call(self, op, key=KEY):
        return self.send(dict(op=op, key=key))

    def test_disconnect_during_step_then_seal_across_reset(self):
        opened = self.send(OPEN)
        self.device.resume.clear()
        self.send(STEP, disconnect=True)
        self.assertTrue(self.device.start.wait(1))
        self.assertEqual(self.call("seal"), {"status": "busy"})
        self.assertEqual(self.call("release"), {"status": "busy"})
        self.assertEqual(self.send(STEP), {"status": "busy"})
        self.device.resume.set()
        expected = dict(opened, samples=[{"pos_last": 2, "token": 101}])
        self.assertEqual(self.call("seal"), expected)
        self.device.epoch += 1
        self.assertEqual(self.call("seal"), expected)
        self.assertEqual(self.send(dict(STEP, pos=3)), {"status": "conflict"})
        self.assertEqual(len(self.device.calls), 1)
        self.assertEqual(self.call("release"), {"status": "ok"})
        self.assertEqual(self.call("release"), {"status": "ok"})
        self.assertEqual(self.call("seal"), {"status": "missing"})

    def test_seal_cannot_miss_an_accepted_open_whose_reply_is_lost(self):
        native_open = self.device.open_seqs
        entered, released = threading.Event(), threading.Event()
        self.addCleanup(released.set)

        def delay(specs):
            entered.set()
            released.wait(5)
            return native_open(specs)

        self.device.open_seqs = delay
        self.send(OPEN, disconnect=True)
        self.assertTrue(entered.wait(1))
        self.assertEqual(self.call("seal"), {"status": "busy"})
        released.set()
        result = self.call("seal")
        self.assertEqual((result["seq"], result["samples"]), (STEP["seq"], []))
        self.assertEqual(self.send(STEP), {"status": "conflict"})
        self.assertEqual(self.call("release"), {"status": "ok"})
        self.assertFalse(self.device.calls)

    def test_reset_between_model_lookup_and_open_never_binds_stale_release(self):
        native_open = self.device.open_seqs
        closed, observed = [], []
        self.relay.observe = observed.append

        def reset(specs):
            self.device.epoch += 1
            return native_open(specs)

        self.device.open_seqs = reset
        self.device.close_seqs = closed.extend
        self.assertEqual(self.send(OPEN), {"status": "device_error"})
        self.assertEqual(closed, [STEP["seq"]])
        self.assertEqual(observed, [dict(op="open", tag=OPEN["tag"], seq=STEP["seq"], epoch=STEP["epoch"] + 1)])
        self.assertEqual(self.call("seal"), {"status": "missing"})
        self.assertEqual(self.send(STEP), {"status": "missing"})
        self.assertFalse(self.device.calls)

    def test_reply_can_be_held_after_sampling_without_holding_registry_lock(self):
        entered, released = threading.Event(), threading.Event()
        self.addCleanup(released.set)
        observed = []

        def hold(sample):
            observed.append(sample)
            entered.set()
            released.wait(5)

        self.callback = hold
        opened = self.send(OPEN)
        self.send(STEP, disconnect=True)
        self.assertTrue(entered.wait(1))
        self.assertEqual(observed, [dict(tag=OPEN["tag"], seq=STEP["seq"], epoch=STEP["epoch"],
                                         step_id=1, pos_last=2, token=101)])
        self.assertEqual(self.call("seal"), {"status": "busy"})
        self.assertEqual(self.send(dict(OPEN, key=OTHER))["status"], "ok")
        self.assertEqual(self.call("seal", OTHER)["samples"], [])
        released.set()
        self.assertEqual(self.call("seal"), dict(opened, samples=[{"pos_last": 2, "token": 101}]))

    def test_chunked_prefill_decode_and_adapter_identity(self):
        opened = self.send(dict(OPEN, lora=8))
        self.assertEqual(opened, dict(status="ok", seq=STEP["seq"], epoch=STEP["epoch"], tag="account/rid",
                                      model=7, lora=8, release="sim-1b-v1", adapter="doc-v2"))
        self.assertEqual(self.device.opens, [("account/rid", 7, 8, 0, 1, 2**64 - 1)])
        self.assertEqual(self.send(dict(STEP, flags=3))["token"], 0)
        self.assertEqual(self.device.calls[0], ([STEP["seq"]], [3], [0], [3], [0], [1], [21, 22, 23], [3]))
        part = dict(STEP, pos=3, keep=1, append_blocks=[], in_tokens=[24, 25])
        self.assertEqual(self.send(part), dict(status="ok", token=102, step_id=2, t_step_ns=137, epoch=STEP["epoch"]))
        self.assertEqual(self.send(part), {"status": "conflict"})
        self.assertEqual(self.send(dict(part, pos=5, flags=0, in_tokens=[102]))["token"], 103)
        self.assertEqual(self.call("seal"), dict(opened, samples=[dict(pos_last=4, token=102), dict(pos_last=5, token=103)]))

    def test_observer_sees_native_successes_without_the_capability_or_inputs(self):
        events = []
        self.relay.observe = events.append
        self.callback = lambda sample: events.append(dict(op="reply", **sample))
        self.send(OPEN)
        self.send(dict(STEP, flags=3))
        self.send(dict(STEP, pos=3))
        self.assertEqual(self.send(dict(STEP, pos=3)), {"status": "conflict"})
        identity = dict(tag=OPEN["tag"], seq=STEP["seq"], epoch=STEP["epoch"])
        self.assertEqual(events, [
            dict(op="open", **identity),
            dict(op="step", **identity, step_id=1, pos_last=2, token=0),
            dict(op="step", **identity, step_id=2, pos_last=5, token=102),
            dict(op="reply", **identity, step_id=2, pos_last=5, token=102),
        ])

    def test_wrong_capability_handle_or_epoch_cannot_access_a_result(self):
        opened = self.send(OPEN)
        self.assertEqual(self.send(dict(OPEN, tag="other/rid")), {"status": "conflict"})
        self.assertEqual(self.send(dict(STEP, seq=99)), {"status": "conflict"})
        self.assertEqual(self.send(dict(STEP, epoch=99)), {"status": "conflict"})
        self.assertEqual(self.send(dict(STEP, key=OTHER)), {"status": "missing"})
        self.assertEqual(self.send(STEP)["token"], 101)
        self.assertEqual(self.call("seal", OTHER), {"status": "missing"})
        self.assertEqual(self.call("release", OTHER), {"status": "ok"})
        self.assertEqual(self.call("release"), {"status": "conflict"})
        self.assertEqual(self.call("seal"), dict(opened, samples=[dict(pos_last=2, token=101)]))
        self.assertEqual(len(self.device.calls), 1)
        self.assertEqual(len(self.device.opens), 1)

    def test_definite_error_preserves_only_the_completed_prefix(self):
        self.send(OPEN)
        self.send(STEP)
        self.device.failure = simaccel.SimAccelError("step", simaccel.SA_ERR_ABORTED, 0, -1, 0, "")
        self.device.failure.definite = True
        self.assertEqual(self.send(dict(STEP, pos=3)), {"status": "device_error"})
        self.assertEqual(self.call("seal")["samples"], [dict(pos_last=2, token=101)])
        self.assertEqual(self.call("release"), {"status": "ok"})

    def test_unknown_native_result_blocks_step_seal_and_release(self):
        self.send(OPEN)
        self.device.failure = simaccel.SimAccelError("step", simaccel.SA_ERR_UNAVAILABLE, 0, -1, 0, "")
        self.device.failure.definite = False
        self.assertEqual(self.send(STEP), {"status": "unknown"})
        self.assertEqual(self.send(STEP), {"status": "unknown"})
        self.assertEqual(self.call("seal"), {"status": "unknown"})
        self.assertEqual(self.call("release"), {"status": "unknown"})
        self.assertEqual(len(self.device.calls), 1)

    def test_capacity_rejects_before_device_work_and_never_evicts(self):
        with patch.object(replay, "MAX_ATTEMPTS", 1), patch.object(replay, "MAX_SAMPLES", 1):
            self.assertEqual(self.send(dict(OPEN, model=10)), {"status": "device_error"})
            self.assertEqual(self.send(OPEN)["status"], "ok")
            self.assertEqual(self.send(STEP)["status"], "ok")
            self.assertEqual(self.send(dict(STEP, pos=3)), {"status": "full"})
            self.assertEqual(self.send(dict(OPEN, key=OTHER)), {"status": "full"})
            self.assertEqual(self.call("seal")["samples"], [dict(pos_last=2, token=101)])
            self.assertEqual(self.call("release"), {"status": "ok"})
            self.assertEqual(self.send(dict(OPEN, key=OTHER))["status"], "ok")
            self.assertEqual(len(self.device.calls), 1)
            self.assertEqual(len(self.device.opens), 2)

    def test_invalid_requests_do_not_reach_the_device(self):
        for bad in (b"[]\n", b"\xff\n", b"x" * replay.MAX_LINE, dict(OPEN, key="abc"),
                    dict(OPEN, seed=2**64), dict(OPEN, tag="a\0b"), dict(OPEN, model=True),
                    dict(OPEN, temperature=float("nan")), dict(STEP, in_tokens=[-1]),
                    dict(STEP, pos=2**32), dict(STEP, seq=1.0), dict(op="seal", key=KEY, tag="a"),
                    dict(op="list", key=KEY)):
            self.assertEqual(self.send(bad), {"status": "invalid"})
        self.assertEqual(self.device.calls, [])
        self.assertEqual(self.device.opens, [])
