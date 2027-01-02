"""The judgments of scenarios.py on synthetic observations."""
import itertools
import math
import os
from pathlib import Path
import random
import shutil
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import DEFAULT, Mock, patch

from staging import HERE, HIDDEN, MODEL, MS, SECOND, Clock, Judged, fake, refusal

from native_grader.context import Inconclusive, InfraError, TestFailure
from native_grader.f2 import wire
import scenarios


def request(ctx, prompt_tokens, **members):
    """In place of cases.lasting(), without the oracle."""
    return members


class Speed(Judged):
    def test_clock_is_shared_across_checks_sides_and_retries(self):
        ctx = fake(empty=Mock())
        with TemporaryDirectory() as directory, patch.object(scenarios, "device_baseline", return_value=.125) as measure, \
                patch.dict(os.environ, ICB_PAIR_DIR=directory, ICB_PAIR_SEED="d" * 64, ICB_PAIR_SIDE="reference"):
            with self.assertRaises(InfraError):
                scenarios.clock_scale(ctx)
            for side in ("submission", "submission", "reference", "reference"):
                os.environ["ICB_PAIR_SIDE"] = side
                self.assertEqual(scenarios.clock_scale(ctx), .125)
            measure.assert_called_once_with(ctx)
            self.assertEqual(ctx.notes["paired_clock"], {"scale": .125, "reused": True})
            os.environ["ICB_PAIR_SEED"] = "a" * 64
            with self.assertRaises(InfraError):
                scenarios.clock_scale(ctx)
            (Path(directory) / "f2-d3-clock.json").write_text("{}")
            with self.assertRaises(InfraError):
                scenarios.clock_scale(ctx)

    def run_slo(self, *, late=False, overlap_error=None, short=False, arrivals=600):
        start, scale = 100 * SECOND, .125

        def send(body, **kwargs):
            # The client sent 500 ns after its planned time. TTFT must include the wait.
            i = body["index"]
            arrival = start + i * (SECOND // 8)
            n = 15 if i == 2 or short else 16
            first = 187_500_600 * (2 if i == 0 else 1)
            gap = 625_500 * (3 if i == 1 else 9 if i == 2 else 1)
            times = [arrival + first + j * gap for j in range(n)]
            return wire.Response(status=200, body=body, sent_ns=arrival + 500, body_sent_ns=arrival + 550,
                                 event_ns=[arrival + 600, *times], ended_ns=arrival + 61 * SECOND if late else times[-1],
                                 expected=dict(prompt_tokens=5, completion_tokens=n, finish_reason="stop"))
        ctx = fake(seed=1789, test={"id": "F2-D3-SLO-002"}, chat=send, verify_many=Mock(),
                   params={"device": {"latency_ns": dict(c0=800, c1=0, c2=0, c3=0, c4=0)}})
        schedule = [(i, dict(index=i, model=MODEL, stream=True, max_tokens=128), "bench", []) for i in range(arrivals)]
        clock = SimpleNamespace(monotonic_ns=lambda: start, sleep=lambda _: None, monotonic=lambda: start / SECOND)
        with patch.object(scenarios, "Workloads") as load, patch.object(scenarios, "time", clock), \
                patch.object(scenarios, "clock_scale", return_value=scale), \
                patch.object(scenarios, "batching_overlap", side_effect=overlap_error) as overlap:
            load.return_value.schedule.return_value = schedule
            scenarios.objectives(ctx)
            overlap.assert_called_once_with(ctx)
        records, = ctx.verify_many.call_args.args
        self.assertEqual(len(records), 459)
        self.assertTrue(all(r.body["max_tokens"] == 32 for r in records))
        self.assertEqual(ctx.cal, HIDDEN["calibration"])
        return ctx

    def test_worst_latency_ratios_are_recorded(self):
        ctx = self.run_slo()
        self.assertEqual(ctx.notes["performance_metrics"], {"slo_002_ttft_max": 2, "slo_002_tpot_max": 3})
        self.assertEqual(ctx.notes["slo"], {"requests": 459, "tpot_requests": 458, "misses": 2,
                                            "allowed": 0, "absolute_pass": False})
        self.assertRegex(ctx.notes["performance_workload"], "^[0-9a-f]{64}$")
        with self.assertRaisesRegex(TestFailure, "no overlap"):
            self.run_slo(overlap_error=TestFailure("no overlap"))
        self.rejects(self.run_slo, late=True)
        for shortfall in (dict(short=True), dict(arrivals=458)):
            with self.assertRaises(InfraError):
                self.run_slo(**shortfall)

    def test_event_lag(self):
        for late, passes in ((1, True), (2, False)):
            produced = [{"position": i, "produced_ns": i * SECOND} for i in range(100)]
            arrived = [i * SECOND + (300 if i < late else 200) * MS for i in range(100)]
            ctx = fake(devices=[SimpleNamespace(token_events_for=lambda tags: {"t": produced})])
            records = [wire.Response(tag="t", event_ns=[0, *arrived, 0, 0])]
            scenarios.event_lag(ctx, records) if passes else self.rejects(scenarios.event_lag, ctx, records)

    def test_a_short_request_overtakes_a_long_stream(self):
        def overlap(first_ms, begins=True):
            """The finish event of the long stream arrives after 513 ms."""
            def chat(body, verify, on_event=None):
                if on_event is None:
                    return wire.Response(event_ns=[0, first_ms * MS])
                if begins:
                    on_event(SimpleNamespace(events=[None] * 3))
                return wire.Response(event_ns=[at * MS for at in range(515)], expected={"completion_tokens": 512})
            ctx = fake(chat=chat, body=lambda **members: members, prompt=lambda tokens: tokens, verify_many=Mock())
            begun = SimpleNamespace(set=lambda: None, wait=lambda seconds: begins)
            with patch.multiple(scenarios, lasting=request, threading=SimpleNamespace(Event=lambda: begun)):
                scenarios.batching_overlap(ctx)
        overlap(512)
        self.rejects(overlap, 513)
        self.rejects(overlap, 1, begins=False)

    def test_overload_goodput(self):
        def sustained(served, later, *, delayed=False, duration=MS):
            """42 requests in the overload phase of 8 s and 10 in the 5 s after it, with so many successes."""
            phases = ((served, 1000, 8000, 42), (later, 9000, 5000, 10))
            records = [wire.Response(status=200 if i < successes else 503, scheduled_ns=(begin + i * length // count) * MS)
                       for successes, begin, length, count in phases for i in range(count)]
            for r in records:
                r.body_sent_ns = r.scheduled_ns
                if delayed and r is records[served - 1]:
                    r.body_sent_ns = 9 * SECOND
                r.ended_ns = r.body_sent_ns + duration
            ctx = fake(empty=Mock())
            with patch.object(scenarios, "replay", return_value=records), patch.object(scenarios, "judge_admission") as judge:
                scenarios.sustained(ctx)
            judge.assert_called_once_with(ctx, records)
            return ctx.notes
        quick = sustained(16, 9)
        self.assertEqual(quick["overload_goodput"], {"requests_per_s": 2, "requests": [42, 10], "served": [16, 9]})
        slow = sustained(16, 9, duration=16 * SECOND)
        self.assertEqual(slow["overload_goodput"], quick["overload_goodput"])
        self.assertEqual(quick["overload_progress"]["completed"], [16, 9])
        self.assertEqual(slow["overload_progress"]["completed"], [0, 0])
        self.assertEqual(slow["overload_progress"]["outstanding"], [42, 52])
        self.assertEqual(slow["overload_progress"]["drain_ms"], 15500)
        self.rejects(sustained, 16, 9, delayed=True)
        self.rejects(sustained, 15, 10)
        self.rejects(sustained, 42, 0)

    def test_sustained_overload_checks_every_required_refusal(self):
        held = [wire.Response(status=200, scheduled_ns=SECOND, body_sent_ns=SECOND, ended_ns=6 * SECOND)
                for _ in range(32)]
        later = wire.Response(status=200, scheduled_ns=9 * SECOND, body_sent_ns=9 * SECOND, ended_ns=10 * SECOND)
        for delay in (100 * MS, 100 * MS + 1):
            probe = refusal(2 * SECOND, delay)
            ctx = fake(empty=Mock())
            with patch.object(scenarios, "replay", return_value=[*held, probe, later]):
                if delay == 100 * MS:
                    scenarios.sustained(ctx)
                else:
                    self.rejects(scenarios.sustained, ctx)
                self.assertEqual(ctx.notes["overload"]["latencies_ms"], [delay / MS])

    def test_requests_that_stop_early_do_not_wait(self):
        def stopping(slow=0, tokens=24):
            """The first `slow` of 464 requests get their first token after 1001 ms, the others after 1000 ms."""
            numbers = itertools.count()

            def parallel(bodies, clients):
                return [wire.Response(body=body, body_sent_ns=1, event_ns=[1, 1 + (1001 if next(numbers) < slow else 1000) * MS],
                                      expected=dict(completion_tokens=tokens, finish_reason="stop")) for body in bodies]
            ctx = fake(empty=Mock(), parallel=parallel)
            with patch.object(scenarios, "Workloads") as load:
                load.return_value.sample.return_value = (dict(max_tokens=1280), "bench", [])
                scenarios.early_stopping(ctx)
            return ctx.notes["earlystop_ttft"]
        self.assertEqual(stopping(), {"requests": 464, "misses": 0, "max_ns": 1000 * MS, "min_wave_budget_tokens": 16 * 1280})
        self.rejects(stopping, slow=1)
        self.rejects(stopping, tokens=65)


class Memory(Judged):
    def test_a_service_that_exits_or_restarts_is_seen(self):
        def scenario(kind, offset):
            now = int(time.time() * 1000)
            cluster = SimpleNamespace(nodes=["n1"], events=lambda node: [{"kind": kind, "time_ms": now + offset}])
            scenarios.keeps_running(lambda ctx: None)(fake(cluster=cluster))
        scenario("start", 5000)
        scenario("exit", -5000)
        self.rejects(scenario, "exit", 5000)
        self.rejects(scenario, "restart", 5000)

    def test_resident_memory(self):
        limit = HIDDEN["params"]["limits"]["rss_budget_bytes"]
        for reply, error in (([{"total_rss_bytes": limit}] * 9, None), ([{"total_rss_bytes": limit + 1}] * 9, TestFailure),
                             (OSError("no answer"), InfraError)):
            ctx = fake(cluster=SimpleNamespace(nodes=["n1"], procstat=Mock(side_effect=reply)))
            check = scenarios.within_memory(lambda ctx: time.sleep(.05))
            if error:
                self.assertRaises(error, check, ctx)
            else:
                check(ctx)

    def test_flush_of_an_idle_server(self):
        for blocks, passes in ((0, True), (3, False)):
            ctx = fake(endpoints={"services": {"admin": ["a"]}}, admin=lambda *_, **__: {"kv_blocks_used": blocks},
                       chat=lambda: None, empty=lambda flush: None)
            scenarios.idle_flush(ctx) if passes else self.rejects(scenarios.idle_flush, ctx)

    def test_flushes_during_the_load_and_no_flush_after_it(self):
        order, flushed = [], threading.Event()
        ctx = fake(flush=flushed.set, empty=lambda flush: order.append("flush" if flush else "look"),
                   chat=lambda body, verify: order.append("answer"), verify_many=lambda responses: order.append(len(responses)))
        with patch.object(scenarios, "closed", lambda *args: self.assertTrue(flushed.wait(10))), \
                patch.object(scenarios, "Workloads") as load:
            load.return_value.sample.return_value = ({}, "bench", [])
            scenarios.flush_under_load(ctx)
        self.assertEqual(order, ["answer"] * 32 + ["look", 32, "look"])

    def test_kinds_of_requests_that_outgrow_the_device(self):
        sent = []
        ctx = fake(parallel=lambda bodies, clients: bodies, empty=lambda flush: None)
        with patch.multiple(scenarios, growing=lambda ctx: {"stream": True, "temperature": 0, "seed": 1},
                            preempted=lambda ctx, responses: sent.extend(responses)):
            scenarios.outgrowing(ctx)
        self.assertEqual({(body["stream"], "seed" in body) for body in sent}, set(itertools.product((True, False), repeat=2)))
        self.assertTrue(all(body["temperature"] for body in sent if "seed" not in body))

    def test_text_is_held_back_when_its_request_is_preempted(self):
        def held(*instants):
            """The device recomputes at these instants. It produces token i at i, and the text of token 2 waits for token 3."""
            texts, plain = ["a", "b", "", "cd"], ["a", "b", "c", "d"]
            response = wire.Response(tag="t", body={"stop": ["c?"]})
            device = SimpleNamespace(token_events_for=lambda tags: {"t": [{"produced_ns": i} for i in range(4)]})
            other = wire.Response(tag="other", body={"stop": []})
            ctx = fake(devices=[device], empty=lambda flush: None, parallel=lambda bodies, clients: [response, other],
                       oracle=SimpleNamespace(expected=lambda body: ({}, texts if body["stop"] else plain)))
            with patch.multiple(scenarios, often_holding=lambda ctx: {},
                                preempted=lambda ctx, responses: {"t": [((1, 1, at), ()) for at in instants]}):
                scenarios.held_text(ctx)
            return ctx.notes["recomputations_with_held_text"]
        self.assertEqual(held(1, 2), 1)
        with self.assertRaises(Inconclusive):
            held(1, 3)

    def test_soak(self):
        clock, begin, order, numbers = Clock(), Clock().now, [], itertools.count()
        waiting, over = threading.Semaphore(0), threading.Event()

        class Rounds:
            """The time of the check. All 13 clients wait for their responses when the first pause ends."""
            monotonic = clock.monotonic

            @staticmethod
            def sleep(seconds):
                if clock.now == begin:
                    self.assertTrue(all(waiting.acquire(timeout=10) for _ in range(13)))
                clock.sleep(seconds)
                if clock.now >= begin + 25 * SECOND:
                    over.set()

        def chat(body, verify, on_sent, timeout, wait_ms):
            """A response ends when its client leaves, or after the last round of closes."""
            left = threading.Event()
            response = wire.Response(tag=f"r{next(numbers)}")
            on_sent(response, left.set)
            waiting.release()
            while not (left.is_set() or over.is_set()):
                time.sleep(.001)
            response.cancelled = left.is_set()
            if over.is_set():
                clock.sleep(10)
            return response
        parts = (("MIX", 8), ("PREEMPT", 4), ("LONGCTX", 1))
        soak = {"components": [{"workload": f"WL-F2-{name}.yaml", "clients": count} for name, count in parts],
                "window_s": 30, "cancellation": {"every_s": 5}}
        ctx = fake(rng=random.Random(1), chat=chat, empty=lambda flush: order.append(("empty", flush)),
                   verify_many=lambda responses: order.append(("verify", {response.cancelled for response in responses})))
        with patch.multiple(scenarios, time=Rounds, Workloads=DEFAULT, gone=DEFAULT) as fakes:
            fakes["Workloads"].return_value.cards = {"SOAK": soak, **{name: {} for name, _ in parts}}
            fakes["Workloads"].return_value.sample.return_value = ({}, "bench", [])
            fakes["gone"].side_effect = lambda ctx, clients: order.append(("gone", {client.cancelled for client in clients}))
            scenarios.soak(ctx)
        # The device is looked at first: a comparison with the oracle would give a leak time to go away.
        self.assertEqual(order, [("empty", False), ("verify", {False}), ("gone", {True})])
        self.assertGreaterEqual(ctx.notes["soak"]["left"], 4)     # of the first round, a quarter of 13


class Fairness(Judged):
    def test_turns_are_counted_from_the_last_earlier_request(self):
        def turn(ended, *, sent=10, limit=128):
            """Times in s. An earlier request ends at 20, a later one at 90."""
            ctx = fake()
            scenarios.judge_order(ctx, [
                wire.Response(body={"max_tokens": tokens}, body_sent_ns=round(at * SECOND), ended_ns=round(end * SECOND))
                for tokens, at, end in ((700, 5, 20), (700, 11, 90), (8, 1, 2), (limit, sent, ended))])
            return ctx.notes["longest_turn_ms"]
        self.assertEqual(turn(50), 30_000)
        self.rejects(turn, 50.001)
        # In these two cases the longest turn is that of the request with 8 tokens, which took 1 s.
        self.assertEqual(turn(60, sent=30), 1000)       # an earlier request still runs
        self.assertEqual(turn(300, limit=129), 1000)    # a longer generation has no bound of this kind

    def test_a_request_sent_at_the_same_time_counts_as_earlier(self):
        ctx = fake()
        scenarios.judge_order(ctx, [wire.Response(body={"max_tokens": 128}, body_sent_ns=at * MS, ended_ns=end * SECOND)
                                    for at, end in ((0, 40), (99, 39))])
        self.assertEqual(ctx.notes["longest_turn_ms"], 1000)

    def test_small_requests_beside_large_ones(self):
        def beside(ttft_ms):
            clock, served = Clock(), threading.Event()

            def chat(body, verify):
                begin = clock.now
                if body["max_tokens"] > 32:
                    self.assertTrue(served.wait(10))
                else:
                    served.set()
                return wire.Response(body=body, body_sent_ns=begin, event_ns=[begin, begin + ttft_ms * MS],
                                     ended_ns=begin + 3 * SECOND)
            ctx = fake(rng=random.Random(1), chat=chat, verify_many=Mock(), empty=lambda flush: None)
            with patch.multiple(scenarios, time=clock, lasting=request):
                scenarios.small_beside_large(ctx)
            requests, = ctx.verify_many.call_args.args
            self.assertEqual(sum(response.body["max_tokens"] > 32 for response in requests), 3)
            return ctx.notes["small_requests"]["slowest_ttft_ms"]
        self.assertEqual(beside(2000), 2000)
        self.rejects(beside, 2001)

    def test_a_large_request_among_small_ones(self):
        def among(seconds):
            """The server answers the large request after so many seconds, or when no other request has come for a while."""
            clock, lock, served = Clock(), threading.Lock(), []

            def chat(body, verify):
                begin = clock.now
                if body["large"]:
                    quiet = 0
                    while clock.now < begin + seconds * SECOND and quiet < 300:
                        count = len(served)
                        time.sleep(.001)
                        quiet = 0 if len(served) > count else quiet + 1
                else:
                    with lock:
                        clock.sleep(1 / 32)     # one of eight clients
                    time.sleep(.001)
                    served.append(body)
                return wire.Response(body=body, body_sent_ns=begin, ended_ns=clock.now)

            def lasting(ctx, prompt_tokens, **members):
                return {**members, "large": prompt_tokens > 550}
            ctx = fake(rng=random.Random(1), chat=chat, verify_many=Mock(), empty=lambda flush: None)
            with patch.multiple(scenarios, time=clock, lasting=lasting):
                scenarios.large_among_small(ctx)
            return ctx.notes["longest_turn_ms"]
        self.assertLessEqual(among(20), 21_000)
        self.rejects(among, math.inf)


class StartUp(Judged):
    def judge(self, accepted=1 * SECOND, ready=503, chat=None, loaded=8 * SECOND):
        probe = wire.Response(status=ready, ended_ns=2 * SECOND)
        scenarios.judge_startup(fake(), accepted, [probe], [chat or refusal(2 * SECOND, 5 * MS)], loaded)

    def test_probes_during_the_model_load(self):
        self.judge()
        self.judge(chat=refusal(2 * SECOND, 5 * MS), ready=0)
        late = refusal(2 * SECOND, 1200 * MS)
        served = wire.Response(status=200, body_sent_ns=2 * SECOND, ended_ns=9 * SECOND)
        for change in ({"accepted": None}, {"accepted": 9 * SECOND}, {"ready": 200}, {"chat": late}, {"chat": served}):
            with self.subTest(change):
                self.rejects(self.judge, **change)

    def test_a_reply_after_the_load_is_not_judged(self):
        served = wire.Response(status=200, body_sent_ns=7_500 * MS, ended_ns=9 * SECOND)
        with self.assertRaises(InfraError):
            self.judge(chat=served)

    def test_a_ready_status_before_the_load(self):
        clusters = [SimpleNamespace(premature_readiness=claim) for claim in (None, "0 of 1 models loaded")]
        for before, after in ((0, 1), (1, 0)):
            ctx = fake(cluster=clusters[before], redeploy=lambda: setattr(ctx, "cluster", clusters[after]),
                       pkg=HERE.parent / "environment")
            with patch.object(scenarios.Startup, "watch"), patch.object(scenarios, "load_end", return_value=SECOND), \
                    patch.object(scenarios, "judge_startup") as judge, self.assertRaisesRegex(TestFailure, "0 of 1"):
                scenarios.readiness(ctx)
            judge.assert_not_called()


class DeployContract(Judged):
    def run_contract(self, status=b'{"ready": %s}\n', unknown=2, change=lambda app: None, first=None):
        with TemporaryDirectory() as directory:
            pkg, app = Path(directory, "pkg"), Path(directory, "app")
            (pkg / "task").mkdir(parents=True)
            shutil.copytree(HERE.parent / "environment/task/interfaces", pkg / "task/interfaces")
            app.mkdir()
            for name in ("selftest.sh", "STATUS.yaml"):
                shutil.copy2(HERE.parent / "solution/app" / name, app)
            change(app)
            down = []

            def command(args):
                if args == ["down"]:
                    down.append(1)
                code = {"status": int(bool(down)), "unknown": unknown, "down": 0}[args[0]]
                out = status % (b"false" if down else b"true") if b"%" in status else status
                return subprocess.CompletedProcess(args, code, out if args == ["status"] else b"", b"")
            cluster = SimpleNamespace(app_dir=app, nodes=[SimpleNamespace(name="n1")],
                                      services=lambda node: {"n1": [{"state": "exited"}]})
            ctx = fake(cluster=cluster, _deploy_cli=command, redeploy=lambda: None, pkg=pkg)
            with patch.object(scenarios, "closed"):
                scenarios.deploy_contract(ctx, first)

    def test_reference_files_pass(self):
        self.run_contract()

    def test_violations(self):
        for case in ({"status": b"ready\n"}, {"status": b"log\n{\"ready\": true}\n"}, {"status": b'{"ready": true}\n'},
                     {"unknown": 0}, {"first": "deploy.sh up exited 1"},
                     {"change": lambda app: (app / "selftest.sh").unlink()},
                     {"change": lambda app: (app / "STATUS.yaml").write_text("claims: 1")}):
            with self.subTest(case):
                self.rejects(self.run_contract, **case)


if __name__ == "__main__":
    unittest.main()
