"""The judgments of scenarios.py and of the patched library on synthetic observations."""
from collections import Counter
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import yaml

from cbtools.grader.context import InfraError, TestFailure
from cbtools.grader.f2 import registry
from cbtools.grader.promparse import parse
import scenarios
from test_deployment import staged

with TemporaryDirectory() as directory, patch.dict(registry.CHECKS, clear=True):
    wire = staged(Path(directory), "f2/wire.py")
    operations = staged(Path(directory), "f2/operations.py")
    workloads = staged(Path(directory), "f2/workloads.py")

HERE = Path(__file__).resolve().parent
HIDDEN = json.loads((HERE / "package/tests/params.json").read_text())
SECOND = 1_000_000_000
MODEL = "sim-7b-v1"
OVERLOADED = json.dumps({"error": {"message": "", "type": "overloaded", "param": None, "code": None}}).encode()


def refusal(sent, took, **fields):
    return wire.Response(status=503, headers={"retry-after": "1"}, raw=OVERLOADED, sent_ns=sent, body_sent_ns=sent,
                         header_ns=sent + took, ended_ns=sent + took, **fields)


def context(**fields):
    return SimpleNamespace(params=HIDDEN["params"], cal=HIDDEN["calibration"], check=wire.require,
                           note=lambda *_: None, sleep=lambda _: None, pkg=HERE / "package", **fields)


class PairedScenarios(unittest.TestCase):
    def case(self, **fields):
        ctx = context(**fields)
        ctx.notes = {}
        ctx.note = ctx.notes.__setitem__
        return ctx

    def test_clock_is_shared_across_checks_sides_and_retries(self):
        ctx = self.case(empty=Mock())
        with TemporaryDirectory() as directory, patch.object(scenarios, "device_baseline", return_value=.125) as measure, \
                patch.dict(os.environ, ICB_PAIR_DIR=directory, ICB_PAIR_SEED="d" * 64, ICB_PAIR_SIDE="reference"):
            with self.assertRaises(InfraError):
                scenarios.clock_scale(ctx)
            os.environ["ICB_PAIR_SIDE"] = "submission"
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

    def run_slo(self, *, late=False, overlap_error=None, short=False):
        start = 100 * SECOND
        scale = .125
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

        ctx = self.case(seed=1789, test={"id": "F2-D3-SLO-002"}, depth=3, chat=send, verify_many=Mock())
        ctx.params = {"device": {"latency_ns": dict(c0=800, c1=0, c2=0, c3=0, c4=0)}}
        schedule = [(i, dict(index=i, model=MODEL, stream=True, max_tokens=128), "bench", []) for i in range(600)]
        clock = SimpleNamespace(monotonic_ns=lambda: start, sleep=lambda _: None, monotonic=lambda: start / SECOND)
        with patch.object(scenarios, "Workloads") as load, patch.object(scenarios, "time", clock), \
                patch.object(scenarios, "clock_scale", return_value=scale), \
                patch.object(scenarios, "judge_slo", workloads.judge_slo), \
                patch.object(scenarios, "batching_overlap", side_effect=overlap_error) as overlap:
            load.return_value.schedule.return_value = schedule
            scenarios.objectives(ctx)
            overlap.assert_called_once_with(ctx)
        records, = ctx.verify_many.call_args.args
        self.assertEqual(len(records), 459)
        self.assertTrue(all(r.body["max_tokens"] == 32 for r in records))
        self.assertEqual(ctx.cal, HIDDEN["calibration"])
        return ctx

    def test_distinct_worst_requests_and_no_old_speed_gate(self):
        ctx = self.run_slo()
        self.assertEqual(ctx.notes["performance_metrics"], {"slo_002_ttft_max": 2, "slo_002_tpot_max": 3})
        self.assertEqual(ctx.notes["slo"], {"requests": 459, "tpot_requests": 458, "misses": 2,
                                          "allowed": 0, "absolute_pass": False})
        self.assertRegex(ctx.notes["performance_workload"], "^[0-9a-f]{64}$")
        with self.assertRaisesRegex(TestFailure, "no interleaving"):
            self.run_slo(overlap_error=TestFailure("no interleaving"))
        with self.assertRaisesRegex(TestFailure, "60-second"):
            self.run_slo(late=True)
        with self.assertRaises(InfraError):
            self.run_slo(short=True)

    def test_overload_counts_eventual_success_separately_from_completion(self):
        ctx = self.case(empty=Mock())
        ctx.cal = dict(ctx.cal, over_high_s=8, over_low_s=5)
        records = [wire.Response(status=status, scheduled_ns=scheduled * SECOND, ended_ns=ended * SECOND)
                   for status, scheduled, ended in ((200, 1, 5), (503, 4, 4), (200, 7, 12), (200, 9, 11))]
        with patch.object(scenarios, "replay", return_value=records), patch.object(scenarios, "judge_admission") as check:
            scenarios.sustained(ctx)
            check.assert_called_once_with(ctx, records)
        note = ctx.notes["overload_goodput"]
        self.assertEqual((note["requests_per_s"], note["rejected"], note["completed_in_window"]), (.25, 1, 1))
        self.assertEqual((note["backlog_at_cutoff"], note["high_drain_ns"]), (1, 3 * SECOND))
        self.assertEqual(note["recovery_completed_in_window"], 1)
        self.assertNotIn("performance_metrics", ctx.notes)

    def test_early_stop_timeout_stays_hard_and_reports_activity(self):
        device = Mock()
        device.completed_entries.return_value = [
            ("a", 1, [1, 1, 10, 10, 30], [1, 1]), ("b", 1, [2, 1, 20, 20, 45], [2, 2])]
        rows = [wire.Response(tag=t, body={"max_tokens": 1280}) for t in ("a", "b")]
        self.assertEqual(scenarios.active_budgets(device, rows), 2560)
        def parallel(bodies, clients):
            return [wire.Response(body=b, body_sent_ns=1, event_ns=[1, SECOND + 2],
                                  expected=dict(completion_tokens=24, finish_reason="stop")) for b in bodies]
        ctx = self.case(empty=Mock(), parallel=parallel, devices=[device])
        with patch.object(scenarios, "Workloads") as load, self.assertRaisesRegex(TestFailure, "early-stop"):
            load.return_value.sample.return_value = (dict(max_tokens=1280), "bench", [])
            scenarios.early_stopping(ctx)
        self.assertEqual(ctx.notes["earlystop_ttft"]["requests"], 464)
        self.assertEqual(ctx.notes["earlystop_ttft"]["misses"], 464)
        self.assertNotIn("performance_metrics", ctx.notes)


class StartupTests(unittest.TestCase):
    def judge(self, accepted=1 * SECOND, ready=503, chat=None, loaded=8 * SECOND):
        probe = wire.Response(status=ready, ended_ns=2 * SECOND)
        scenarios.judge_startup(context(), accepted, [probe], [chat or refusal(2 * SECOND, 5_000_000)], loaded)

    def test_probes_during_the_model_load(self):
        self.judge()
        self.judge(chat=refusal(2 * SECOND, 5_000_000), ready=0)
        late = refusal(2 * SECOND, 1_200_000_000)
        served = wire.Response(status=200, body_sent_ns=2 * SECOND, ended_ns=9 * SECOND)
        for change in ({"accepted": None}, {"accepted": 9 * SECOND}, {"ready": 200}, {"chat": late}, {"chat": served}):
            with self.subTest(change), self.assertRaises(TestFailure):
                self.judge(**change)

    def test_a_ready_status_before_the_load(self):
        clusters = [SimpleNamespace(premature_readiness=claim) for claim in (None, "0 of 1 models loaded")]
        for before, after in ((0, 1), (1, 0)):
            ctx = context(cluster=clusters[before], redeploy=lambda: setattr(ctx, "cluster", clusters[after]))
            ctx.pkg = HERE.parent / "environment"
            with patch.object(scenarios.Startup, "watch"), patch.object(scenarios, "load_end", return_value=SECOND), \
                    patch.object(scenarios, "judge_startup") as judge, self.assertRaisesRegex(TestFailure, "0 of 1"):
                scenarios.readiness(ctx)
            judge.assert_not_called()

    def test_a_reply_after_the_load_is_not_judged(self):
        served = wire.Response(status=200, body_sent_ns=7_500_000_000, ended_ns=9 * SECOND)
        with self.assertRaises(InfraError):
            self.judge(chat=served)


class MetricsTests(unittest.TestCase):
    def judge(self, **change):
        before = Counter({("200", MODEL): 1}), Counter(ttft_seconds_count=1, ttft_seconds_sum=9, tpot_seconds_count=1,
                                                       tpot_seconds_sum=9, tokens_generated_total=5)
        after = (Counter({("200", MODEL): 3, ("400", "unknown"): 1}),
                 Counter(ttft_seconds_count=3, ttft_seconds_sum=9.4, tpot_seconds_count=2, tpot_seconds_sum=9.01,
                         tokens_generated_total=14))
        for key, value in change.items():
            after[1 if isinstance(key, str) else 0][key] = value
        scenarios.judge_metrics(context(), before, after, [200, 200, 400], 9, 0, [(.2, .01), (.25, None)])

    def test_each_metric_is_compared(self):
        self.judge()
        for name, value in dict(tokens_generated_total=15, queue_depth=1, kv_blocks_used=4, ttft_seconds_count=4,
                                tpot_seconds_count=3, ttft_seconds_sum=400.0, tpot_seconds_sum=9.001).items():
            with self.subTest(name), self.assertRaises(TestFailure):
                self.judge(**{name: value})

    def test_responses_are_counted_per_code_and_model(self):
        with self.assertRaises(TestFailure):
            self.requests({("200", MODEL): 4})
        with self.assertRaises(TestFailure):
            self.requests({("400", "unknown"): 0})
        with self.assertRaises(TestFailure):
            self.requests({("200", MODEL): 2, ("200", "unknown"): 1})
        with self.assertRaises(TestFailure):
            self.requests({("500", MODEL): 1})

    def requests(self, change):
        before = Counter({("200", MODEL): 1}), Counter()
        after = Counter({("200", MODEL): 3, ("400", "unknown"): 1}), Counter()
        after[0].update({key: value - after[0][key] for key, value in change.items()})
        with patch.object(scenarios, "fmean", side_effect=AssertionError("the responses were not compared")):
            scenarios.judge_metrics(context(), before, after, [200, 200, 400], 0, 0, [])

    def test_client_latency(self):
        stream = wire.Response(body={"stream": True}, body_sent_ns=SECOND, expected={"completion_tokens": 3},
                               event_ns=[SECOND, 2 * SECOND, 3 * SECOND, 4 * SECOND, 5 * SECOND, 5 * SECOND])
        self.assertEqual(scenarios.client_latency(stream, []), (1, 1))
        whole = wire.Response(body={}, body_sent_ns=SECOND, expected={"completion_tokens": 1}, ended_ns=9 * SECOND)
        self.assertEqual(scenarios.client_latency(whole, [3 * SECOND]), (2, None))

    def test_metrics_are_complete_before_the_first_request(self):
        names = [(m["name"].replace("{p}", "llm_"), m["type"], m["labels"])
                 for m in yaml.safe_load((HERE / "package/tests/metrics.yaml").read_text())]

        def text(answered, left_out=""):
            lines = []
            for name, kind, labels in names:
                if name == left_out:
                    continue
                lines.append(f"# TYPE {name} {kind}")
                if kind == "histogram":
                    lines += [name + '_bucket{le="+Inf"} 0', name + "_sum 0", name + "_count 0"]
                elif not labels or answered:
                    lines.append(name + "{" + ",".join(f'{label}="x"' for label in labels) + "} 0")
            return parse("\n".join(lines))

        def check(*expositions):
            ctx = context(metrics=Mock(side_effect=[[e] for e in expositions]), chat=lambda body: None)
            with patch.object(scenarios, "full_length"):
                scenarios.metrics_schema(ctx)
        check(text(False), text(True))
        for before, after in ((text(False, "llm_queue_depth"), text(True)), (text(False), text(False)),
                              (text(False, "llm_requests_total"), text(True))):
            with self.assertRaises(TestFailure):
                check(before, after)


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.open = [wire.Response(status=200, sent_ns=0, body_sent_ns=1, header_ns=10, ended_ns=5 * SECOND)
                     for _ in range(32)]

    def test_limit_reached(self):
        probe = refusal(2 * SECOND, 3_000_000)
        self.assertEqual(scenarios.judge_admission(context(), [*self.open, probe]), [3_000_000])
        accepted = wire.Response(status=200, sent_ns=2 * SECOND, body_sent_ns=2 * SECOND, ended_ns=6 * SECOND)
        with self.assertRaisesRegex(TestFailure, "accepted beyond"):
            scenarios.judge_admission(context(), [*self.open, accepted])

    def test_refusal_below_the_limit(self):
        with self.assertRaisesRegex(TestFailure, "at most 31"):
            scenarios.judge_admission(context(), [*self.open[1:], refusal(2 * SECOND, 3_000_000)])

    def test_requests_in_transit_are_not_judged(self):
        # The 32nd request reaches the server while the probe is decided: either answer is right.
        self.open[0].sent_ns = self.open[0].body_sent_ns = 2 * SECOND + 1_000_000
        for probe in (refusal(2 * SECOND, 3_000_000),
                      wire.Response(status=200, sent_ns=2 * SECOND, body_sent_ns=2 * SECOND, ended_ns=6 * SECOND)):
            self.assertEqual(scenarios.judge_admission(context(), [*self.open, probe]), [])


class ResourceTests(unittest.TestCase):
    def test_restart_or_exit_is_seen(self):
        for after, passes in (({"a"}, True), ({"b"}, False), (set(), False)):
            check = scenarios.keeps_running(lambda ctx: None)
            with patch.object(scenarios, "processes", side_effect=[{"a"}, after]):
                if passes:
                    check(context())
                else:
                    with self.assertRaises(TestFailure):
                        check(context())

    def test_resident_memory(self):
        limit = HIDDEN["params"]["limits"]["rss_budget_bytes"]
        for reply, error in (([{"total_rss_bytes": limit}] * 9, None), ([{"total_rss_bytes": limit + 1}] * 9, TestFailure),
                             (OSError("no answer"), InfraError)):
            ctx = context(cluster=SimpleNamespace(nodes=["n1"], procstat=Mock(side_effect=reply)))
            check = scenarios.within_memory(lambda ctx: time.sleep(.05))
            if error:
                self.assertRaises(error, check, ctx)
            else:
                check(ctx)

    def test_flush_result(self):
        for blocks, passes in ((0, True), (3, False)):
            ctx = context(endpoints={"services": {"admin": ["a"]}}, admin=lambda *_, **__: {"kv_blocks_used": blocks})
            if passes:
                scenarios.flush(ctx)
            else:
                self.assertRaises(TestFailure, scenarios.flush, ctx)

    def test_event_lag(self):
        for late, passes in ((1, True), (2, False)):
            produced = [{"position": i, "produced_ns": i * SECOND} for i in range(100)]
            arrived = [i * SECOND + (300 if i < late else 200) * 1_000_000 for i in range(100)]
            ctx = context(devices=[SimpleNamespace(token_events_for=lambda tags: {"t": produced})])
            records = [wire.Response(tag="t", event_ns=[0, *arrived, 0, 0])]
            if passes:
                scenarios.event_lag(ctx, records)
            else:
                self.assertRaises(TestFailure, scenarios.event_lag, ctx, records)

    def test_full_length_request(self):
        lengths = iter([5, 256])
        ctx = context(prompt=lambda tokens, prefix: prefix, body=lambda **fields: fields,
                      oracle=SimpleNamespace(expected=lambda body: ({"completion_tokens": next(lengths)}, [])))
        self.assertEqual(scenarios.full_length(ctx, 256, 256)["messages"], "1 ")


class DeployContractTests(unittest.TestCase):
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
            ctx = context(cluster=cluster, _deploy_cli=command, redeploy=lambda: None)
            ctx.pkg = pkg
            with patch.object(scenarios, "closed"):
                scenarios.deploy_contract(ctx, first)

    def test_reference_files_pass(self):
        self.run_contract()

    def test_violations(self):
        for case in ({"status": b"ready\n"}, {"status": b"log\n{\"ready\": true}\n"}, {"status": b'{"ready": true}\n'},
                     {"unknown": 0}, {"first": "deploy.sh up exited 1"},
                     {"change": lambda app: (app / "selftest.sh").unlink()},
                     {"change": lambda app: (app / "STATUS.yaml").write_text("claims: 1")}):
            with self.subTest(case), self.assertRaises(TestFailure):
                self.run_contract(**case)


class PatchedLibraryTests(unittest.TestCase):
    def test_cancelled_request(self):
        closed = time.monotonic_ns() - 2 * SECOND
        response = wire.Response(tag="t", cancelled=True, ended_ns=closed)
        for produced, still_open, passes in ((closed + SECOND, 0, True), (closed + SECOND + 1, 0, False),
                                             (closed, 1, False)):
            ctx = context(tokens=lambda tag: [{"produced_ns": produced}],
                          tag_stats=lambda tag: {"seqs_open": still_open, "table_blocks": 0})
            if passes:
                operations.cancelled(ctx, response)
            else:
                self.assertRaises(TestFailure, operations.cancelled, ctx, response)

    def test_idle_connection_closed_by_the_server(self):
        server = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(server.close)
        address = "127.0.0.1:%d" % server.getsockname()[1]

        def serve():
            for _ in range(2):
                client, _ = server.accept()
                client.recv(65536)
                client.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                client.close()
        thread = threading.Thread(target=serve)
        thread.start()
        pool = wire.ConnectionPool()
        for _ in range(2):
            response = wire.request(address, "/", {}, pool=pool, timeout=5)
            self.assertEqual((response.status, response.error), (200, None))
            time.sleep(.1)
        thread.join()
        pool.close()


if __name__ == "__main__":
    unittest.main()
