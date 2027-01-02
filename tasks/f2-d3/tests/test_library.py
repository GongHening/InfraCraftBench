"""Device, transport and timing checks in the native grader."""
import io
import random
import socket
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from staging import HERE, MODEL, SECOND, Judged, fake

from native_grader import run
from native_grader.context import InfraError, TestFailure
from native_grader.f2 import wire, workloads
from native_grader.f2.context import InferenceContext
from native_grader.simaccel import Device


class Connections(unittest.TestCase):
    def setUp(self):
        self.server = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(self.server.close)
        self.address = "127.0.0.1:%d" % self.server.getsockname()[1]

    def serve(self, answer, *, clients=1, until_the_client_leaves=False):
        def loop():
            for _ in range(clients):
                client, _ = self.server.accept()
                while not client.recv(65536).endswith(b"}"):     # the body is sent after the header block
                    pass
                client.sendall(answer)
                if until_the_client_leaves:
                    client.recv(1)
                client.close()
        thread = threading.Thread(target=loop)
        thread.start()
        self.addCleanup(thread.join)
        return thread

    def test_idle_connection_closed_by_the_server(self):
        self.serve(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", clients=2)
        pool = wire.ConnectionPool()
        self.addCleanup(pool.close)
        for _ in range(2):
            response = wire.request(self.address, "/", {}, pool=pool, timeout=5)
            self.assertEqual((response.status, response.error), (200, None))
            time.sleep(.1)

    def test_client_leaves_when_the_check_decides(self):
        stream = b'HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: {"number": 1}\n\n'
        closes = []

        def ask(on_event=None):
            return wire.request(self.address, "/", {"stream": True}, timeout=5, on_event=on_event,
                                on_sent=lambda response, close: closes.append(close))
        self.serve(stream, until_the_client_leaves=True)
        left = []
        response = ask(on_event=lambda response: left.append(closes[0]()))
        self.assertEqual((response.cancelled, response.error, response.events), (True, None, [{"number": 1}]))
        self.assertEqual([response.ended_ns], left)
        self.serve(stream + b"data: [DONE]\n\n")
        response = ask()
        self.assertEqual((response.cancelled, response.events), (False, [{"number": 1}, "[DONE]"]))
        self.assertEqual(closes[1](), 0)     # the response had ended before


class Verification(Judged):
    def verify(self, productions, **changes):
        """Verify a stream of two tokens. A production is the position, the token and the time in s."""
        expected = {"completion_tokens": 2, "prompt_tokens": 5, "tokens": [7, 8]}
        ctx = InferenceContext.__new__(InferenceContext)
        ctx.depth, ctx.documents, ctx.faults = 3, {}, [at * SECOND for at in changes.pop("faults", ())]
        ctx._get_cluster = lambda: SimpleNamespace(oracle=SimpleNamespace(
            expected=lambda *args, **options: (expected, ["x", "y"]), release_ids=lambda release: (1, 0)))
        response = wire.Response(**{"status": 200, "body": {"model": MODEL, "stream": True}, "sent_ns": 40 * SECOND,
                                    "body_sent_ns": 40 * SECOND, "event_ns": [(41 + i) * SECOND for i in range(5)],
                                    "ended_ns": 46 * SECOND, **changes})
        with mock.patch.object(wire, "completion"):
            ctx.verify(response, token_events=[{"position": position, "token": token, "produced_ns": at * SECOND, "model_release": 1,
                                                "lora_release": 0} for position, token, at in productions])

    def test_a_token_may_be_produced_again_only_after_a_device_error(self):
        first, again, second = (4, 7, 41), (4, 7, 43), (5, 8, 43)
        self.verify([first, second])
        self.rejects(self.verify, [first, again, second])
        self.verify([first, again, second], faults=[42])
        self.verify([first, again, second], faults=[11])                     # sent less than 30 s after the fault
        self.rejects(self.verify, [first, again, second], faults=[9])        # the fault was over long before
        for productions in ([first, again, second, (6, 9, 44)],              # beyond the end of the generation
                            [first, (4, 9, 40), second], [first]):           # another token first; a token without a production
            self.rejects(self.verify, productions, faults=[42])

    def test_every_response_has_a_bound(self):
        tokens = [(4, 7, 41), (5, 8, 42)]
        self.verify(tokens, ended_ns=160 * SECOND)
        self.rejects(self.verify, tokens, ended_ns=160 * SECOND + 1)
        self.verify(tokens, ended_ns=640 * SECOND, wait_ms=600_000)
        self.verify(tokens, ended_ns=640 * SECOND, scheduled_ns=1)           # the bound of a scheduled run is judged with the run

    def test_the_bound_comes_from_the_workload_card(self):
        for card, bound in (({"response_wait_ms": 600_000}, 600_000), ({}, 120_000)):
            ctx = fake(chat=lambda body, **options: wire.Response(status=200, wait_ms=options["wait_ms"]),
                       verify_many=lambda responses: None)
            with mock.patch.object(workloads, "Workloads") as load:
                load.return_value.cards = {"PREEMPT": card}
                load.return_value.sample.return_value = ({}, "bench", [])
                responses = workloads.closed(ctx, "PREEMPT", 2, 0)
            self.assertEqual([response.wait_ms for response in responses], [bound] * 2)


class Records(unittest.TestCase):
    def test_code_windows_are_seeded_consecutive_and_repeatable(self):
        # A byte tokenizer lets this exercise the complete generator without the native library.
        encoder = SimpleNamespace(encode_chat=lambda messages: range(4 + len(messages[0]["content"].encode())))
        rows = [dict(TIMESTAMP=str(i * i), ContextTokens=200 + i, GeneratedTokens=i + 1) for i in range(60)]

        def schedule(seed, poisson):
            ctx = fake(seed=seed, pkg=HERE.parent / "environment", cluster=SimpleNamespace(topology={"devices": [{}]}),
                       oracle=SimpleNamespace(get=lambda model: encoder), body=lambda **fields: fields)
            ctx.prompt = lambda tokens, **options: InferenceContext.prompt(ctx, tokens, **options)
            load = workloads.Workloads(ctx)
            load.trace = lambda name: rows
            return load.schedule("CODE", .5, 0, 40, poisson=poisson)

        for poisson in (False, True):
            starts = set()
            for seed in (1, 2, 3):
                plan = schedule(seed, poisson)
                self.assertEqual(plan, schedule(seed, poisson))
                self.assertEqual(len(plan), 20)
                self.assertEqual(plan[0][0] > 0, poisson)
                self.assertTrue(all(a[0] < b[0] for a, b in zip(plan, plan[1:])))
                start = plan[0][1]["max_tokens"] - 1
                starts.add(start)
                for (_, body, _, _), row in zip(plan, rows[start:]):
                    messages = body["messages"]
                    self.assertEqual(len(encoder.encode_chat(messages)), row["ContextTokens"])
                    self.assertEqual(body["max_tokens"], row["GeneratedTokens"])
                    self.assertEqual([m["role"] for m in messages], ["user"])
                    self.assertRegex(messages[0]["content"], r"(#|//|--) [A-Za-z]+ ")
            self.assertGreater(len(starts), 1)
        del rows[10:]
        with self.assertRaises(InfraError):
            schedule(1, True)

    def test_accounting_and_logs_of_the_device(self):
        rows = [{"tag": tag, "device_ns": charged} for tag, charged in (("a", "5"), ("b", "6"), ("c", "7"))]
        pages = {0: {"tag": rows[:2], "next_tag_id": "2", "tags_total": "3"},
                 2: {"tag": rows[2:], "next_tag_id": "3", "tags_total": "3"}}
        device = Device.__new__(Device)
        device.rpc = lambda method, body: pages[body["first_tag_id"]]
        self.assertEqual([row["tag"] for row in device.tags()], ["a", "b", "c"])
        self.assertEqual(device.total_charged(), 18)
        device._lock, device._events, device.sync = threading.RLock(), {"a": [1, 2]}, mock.Mock()
        self.assertEqual(device.token_events_for(["a", "b"]), {"a": [1, 2], "b": []})
        device.steps = {(1, 7): (7, 1, 10), (1, 8): (8, 2, 20)}
        device.sequences = {(1, 1, 3): {"tag": "a"}, (1, 2, 3): {"tag": "b"}}                # one number in two epochs
        device.entries = [(1, (7, 3, 0, 5)), (1, (8, 3, 0, 5)), (1, (9, 3, 5, 1))]           # the last Step was aborted
        self.assertEqual(device.completed_entries(["a"]), [("a", 1, (7, 1, 10), (7, 3, 0, 5))])
        self.assertEqual(device.sync.call_count, 2)

    def test_overload_has_two_phases_at_their_rates(self):
        load = SimpleNamespace(rng=random.Random(1), sample=lambda name, index, row: (index, row),
                               trace=lambda name: [{"TIMESTAMP": f"2024-05-10 00:00:{i % 60:02d}.{i:07d}"} for i in range(60)])
        schedule = workloads.Workloads.overload_schedule(load, [(5.2, 8), (2.0, 5)])
        times = [at for at, _, _ in schedule]
        self.assertEqual((len(times), times[0], times[42]), (52, 0, 8))
        self.assertEqual(times, sorted(times))
        self.assertAlmostEqual(times[41], 41 / 5.2)
        self.assertAlmostEqual(times[51], 8 + 9 / 2)

    def test_a_message_may_quote_a_lone_surrogate(self):
        stream = io.StringIO()
        with mock.patch("builtins.print"):
            run.log(stream, "odd \ud800")
        self.assertIn("odd \\ud800", stream.getvalue())

    def test_metrics_that_are_not_text_fail_the_check(self):
        ctx = InferenceContext.__new__(InferenceContext)
        ctx.endpoints = {"services": {"metrics": ["a:1"]}}
        with mock.patch.object(wire, "request", return_value=wire.Response(status=200, raw=b"\xff")), \
                self.assertRaises(TestFailure):
            ctx.metrics()


if __name__ == "__main__":
    unittest.main()
