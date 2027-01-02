"""Offline checks of D4 evidence from the trusted collector through result.json."""
from contextlib import nullcontext
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, patch

from native_grader.context import InfraError, Inconclusive, TestFailure

HERE = Path(__file__).resolve().parent
from native_grader.f2 import workloads
from native_grader.cluster import deployment_salt
from native_grader.f2.paired import workload_digest
import corpus
import evaluate
from native_grader import grade
from native_grader.f2 import inference, operations, wire

CONFIG = json.loads((HERE / "package/tests/params.json").read_text())
MS = 1_000_000
SEC = 1_000_000_000


def context(suffix):
    owner = "F2-D4-" + suffix
    case = next(c for c in evaluate.PROFILE["coverage"]["case_ids"] if c.startswith(owner + ":"))
    notes = {"case_identity": case}
    return SimpleNamespace(test={"id": owner}, seed=int(case.split(":")[1]),
                           cal=CONFIG["calibration"], params=CONFIG["params"], depth=4, quick=False,
                           notes=notes, note=notes.__setitem__, check=wire.require, sealed_reads=nullcontext,
                           devices=[], produced=lambda tags: {tag: [] for tag in tags})


def response(i, start=SEC, count=16, prompt=128, delay_ms=50, gap_ms=10):
    start += i * SEC
    body = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": str(i)}],
            "max_tokens": count, "stream": True}
    times = [start + (delay_ms + j * gap_ms) * MS for j in range(count)]
    return wire.Response(status=200, body=body, tenant="bench", tag=str(i),
                         expected={"prompt_tokens": prompt, "completion_tokens": count, "finish_reason": "length"},
                         scheduled_ns=start, sent_ns=start + MS, sent_complete_ns=start + 2 * MS,
                         event_ns=[start + 3 * MS, *times, times[-1] + MS, times[-1] + 2 * MS],
                         ended_ns=times[-1] + 3 * MS)


class PairContextTests(unittest.TestCase):
    def test_salt_matches_both_sides_and_retries_but_changes_across_cases_and_pairs(self):
        def run(side, seed="a" * 64, suffix="001"):
            with patch.dict(os.environ, {"ICB_PAIR_SEED": seed, "ICB_PAIR_SIDE": side,
                                         "ICB_PAIR_DIR": "/pair", "CB_F2_PAIRED": "1"}, clear=True):
                grader = object.__new__(grade.Grader)
                grader.a = SimpleNamespace(quick=False, tests=None)
                grader.pair_seed = evaluate.take_pair_seed()
                test = {"id": "F2-D4-SLO-" + suffix, "suite": "slo", "method": "statistical", "seeds": 1}

                def provision(_):
                    a = grader.inference_cluster()
                    self.assertEqual(a, grader.inference_cluster())
                    self.assertFalse(any(k.startswith("ICB_PAIR_") for k in os.environ))
                    return a

                with patch.object(grade, "Cluster", side_effect=lambda: deployment_salt(4)), \
                        patch.object(grade.NativeGrader, "run_test", side_effect=provision):
                    result = grader.run_test(test)
                    self.assertIsNone(grader.pair_case)
                    return result

        first = run("submission")
        self.assertEqual(len(first), 16)
        self.assertEqual(first, run("reference"))
        self.assertNotEqual(first, run("reference", suffix="002"))
        self.assertNotEqual(first, run("reference", seed="b" * 64))

    def test_no_silent_fallback_for_missing_context(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(evaluate.take_pair_seed())
            self.assertNotEqual(deployment_salt(4), deployment_salt(4))
            os.environ["CB_F2_PAIRED"] = "1"
            with self.assertRaises(ValueError):
                evaluate.take_pair_seed()
            os.environ["ICB_PAIR_SEED"] = "a" * 64
            with self.assertRaises(InfraError):
                deployment_salt(4)
            os.environ["ICB_PAIR_CASE"] = "F2-D3-SLO-001:1509"
            with self.assertRaises(InfraError):
                deployment_salt(4)


class MeasurementTests(unittest.TestCase):
    def collect(self, number, *, rows=None, bad_lag=False, reject=False, late=False):
        ctx = context(f"SLO-{number:03}")
        warm = 3 if number == 4 else 2
        if rows is None:
            rows = [response(i) for i in range(warm + 20)]
        if reject:
            rows[0].status = 503
        if late:
            rows[-1].ended_ns = rows[-1].scheduled_ns + 120 * SEC + 1
        plan = [(i, r.body, r.tenant, []) for i, r in enumerate(rows)]
        ctx.chat = lambda body, **_: rows[int(body["messages"][0]["content"])]
        ctx.verify_many = lambda records: wire.require(all(r.status == 200 for r in records), "invalid response")
        ctx.tokens = lambda tag: [
            {"position": j, "produced_ns": stamp - (251 if bad_lag and tag == "0" else 1) * MS}
            for j, stamp in enumerate(rows[int(tag)].event_ns[1:-2])]
        with patch("baseline.measure"), patch.object(inference, "admission") as admission, \
                patch.object(workloads, "Workloads") as load, \
                patch.object(workloads, "time", SimpleNamespace(monotonic_ns=lambda: SEC, monotonic=lambda: 100)):
            load.return_value.schedule.return_value = plan
            inference.objectives(ctx)
        self.assertEqual(admission.call_count, int(number == 2))
        return ctx

    def test_original_bounds_are_diagnostic_and_warmup_only_affects_digest(self):
        for number, warm, add in ((1, 2, 500), (2, 2, 1000), (3, 2, 20000), (4, 3, 2000)):
            with self.subTest(number=number):
                rows = [response(i) for i in range(warm + 20)]
                rows[0] = response(0, delay_ms=40000, gap_ms=100)
                rows[warm] = response(warm, delay_ms=21000, count=15, gap_ms=500)
                rows[-1] = response(len(rows) - 1, gap_ms=80)
                ctx = self.collect(number, rows=rows)
                fields = ctx.notes["performance_metrics"]
                self.assertEqual(ctx.notes["latency_ms"]["ttft_max"], 21000)
                self.assertEqual(ctx.notes["latency_ms"]["tpot_max"], 80)
                first = fields[f"slo_{number:03}_ttft_max"]
                next_token = fields[f"slo_{number:03}_tpot_max"]
                prefill = 8680000 + 57700 * 128 + 4.25 * 128 * 129 / 2
                decode = 8680000 + 57700 + 284 * (128 + 16 / 2)
                self.assertAlmostEqual(first, 21000 * MS / (6 * prefill + add * MS))
                self.assertAlmostEqual(next_token, 80 * MS / (5 * decode + 5 * MS))
                self.assertEqual(ctx.notes["slo"], {"requests": 20, "tpot_requests": 19,
                                                    "misses": 2, "allowed": 0, "absolute_pass": False})
                rows[0].tenant = "globex"
                changed = self.collect(number, rows=rows)
                self.assertEqual(fields, changed.notes["performance_metrics"])
                self.assertNotEqual(ctx.notes["performance_workload"], changed.notes["performance_workload"])

    def test_warmup_rejection_drain_lag_and_missing_samples_still_block(self):
        with self.assertRaisesRegex(TestFailure, "invalid response"):
            self.collect(1, reject=True)
        with self.assertRaisesRegex(TestFailure, "drain"):
            self.collect(2, late=True)
        rows = [response(i, delay_ms=900) for i in range(22)]
        with self.assertRaisesRegex(TestFailure, "buffered"):
            self.collect(1, rows=rows, bad_lag=True)
        with self.assertRaises(InfraError):
            self.collect(1, rows=rows[:-1])
        with self.assertRaises(InfraError):
            self.collect(1, rows=[response(i, count=15) for i in range(22)])

    def test_digest_matches_only_equivalent_schedules(self):
        ctx = context("SLO-002")
        def digest(rows):
            return workload_digest(ctx, rows, plan={"warmup_s": 2})
        baseline = digest([response(0), response(1)])
        self.assertEqual(baseline, digest([response(1, start=100 * SEC), response(0, start=100 * SEC)]))
        for other in (response(1, start=SEC + 1), response(1, prompt=127), response(1, count=15)):
            self.assertNotEqual(baseline, digest([response(0), other]))

    def test_longmix_real_plan_contains_long_and_short_requests(self):
        ctx = context("SLO-005")
        ctx.body = lambda **kwargs: kwargs
        ctx.prompt = lambda n, **_: n
        ctx.pkg = HERE.parent / "environment"
        ctx.cluster = SimpleNamespace(topology={"devices": [{}]}, runtime=HERE)
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"CB_F2_TRACE_ROOT": tmp}):
            corpus.generate(Path(tmp))
            rows = workloads.Workloads(ctx).schedule("LONGMIX", ctx.cal["rate_longmix"],
                                                    ctx.cal["warmup_s"], ctx.cal["chk_window_s"])
        self.assertEqual(len(rows), 68)
        self.assertEqual([at for at, body, _, _ in rows if body["messages"] >= 7168], [8, 20, 32])

    def test_longmix_nearest_rank_counts_finish_and_usage_but_excludes_role_and_done(self):
        ctx = context("SLO-005")
        short = response(0, count=99, prompt=4096)
        long = response(1, prompt=7680, gap_ms=900)
        for misses in (1, 2):
            gaps = [250] * (100 - misses) + [251] * misses
            times = [SEC + 500 * MS]
            for gap in gaps:
                times.append(times[-1] + gap * MS)
            short.event_ns = [SEC, *times, times[-1] + SEC]
            short.ended_ns = short.event_ns[-1]
            short.body["stream_options"] = {"include_usage": True}
            inference.record_longmix(ctx, [short, long], [short, long], {})
            self.assertEqual(ctx.notes["longmix"]["rank"], 99)
            self.assertEqual(ctx.notes["longmix"]["absolute_pass"], misses == 1)
            self.assertEqual(ctx.notes["performance_metrics"]["slo_005_gap_p99_ms"], 249 + misses)
        with self.assertRaises(Inconclusive):
            inference.record_longmix(ctx, [short], [short], {})
        with self.assertRaises(Inconclusive):
            inference.record_longmix(ctx, [short, response(40, prompt=7680)], [short], {})

    def test_prefill_diagnoses_wait_and_device_progress_without_replacing_pooled_p99(self):
        ctx = context("SLO-005")
        long = response(0, prompt=7680, delay_ms=700)
        short = [response(0, count=10, gap_ms=80, delay_ms=delay) for delay in (50, 100, 650)]
        for i, row in enumerate(short):
            row.tag = f"s{i}"
        device = Mock(node="n1")
        device.completed_entries.return_value = [
            (long.tag, 1, (1, 1, SEC + 150*MS, 0, SEC + 300*MS), (1, 1, 0, 4000, 3)),
            (long.tag, 1, (3, 1, SEC + 400*MS, 0, SEC + 600*MS), (3, 1, 4000, 3680, 1))]
        ctx.devices = [device]
        ctx.produced = lambda tags: {"s0": [dict(node="n1", produced_ns=SEC + 360*MS)],
                                     "s1": [dict(node="n2", produced_ns=SEC + 200*MS)], "s2": []}
        inference.record_longmix(ctx, short + [long], short + [long], {})
        self.assertEqual(ctx.notes["longmix_prefill"], {
            "prefill_spans": 1, "overlap_pairs": 3, "first_token_after_prefill": 1,
            "same_device_progress": 1, "other_device_progress_only": 1, "max_intersecting_gap_ms": 80})
        self.assertEqual(ctx.notes["performance_metrics"], {"slo_005_gap_p99_ms": 80})
        device.completed_entries.side_effect = InfraError("missing extra observation")
        inference.record_longmix(ctx, short + [long], short + [long], {})
        self.assertIn("unavailable", ctx.notes["longmix_prefill"])
        self.assertEqual(ctx.notes["performance_metrics"], {"slo_005_gap_p99_ms": 80})

    def test_longmix_missing_send_or_event_times_are_not_fast_measurements(self):
        ctx = context("SLO-005")
        short, long = response(0, gap_ms=100), response(1, prompt=7680)
        long.sent_complete_ns = 0
        with self.assertRaises(InfraError):
            inference.record_longmix(ctx, [short, long], [short, long], {})
        long.sent_complete_ns = long.sent_ns + MS
        short.event_ns[2] = short.event_ns[1] - 1
        with self.assertRaises(TestFailure):
            inference.record_longmix(ctx, [short, long], [short, long], {})

    def test_adapter_exports_only_complete_passed_evidence(self):
        rows = []
        for number in range(1, 6):
            stream = None
            if number == 5:
                stream = [response(i, prompt=7680 if i == 2 else 128, gap_ms=120) for i in range(22)]
            ctx = self.collect(number, rows=stream)
            rows.append({"id": ctx.test["id"], "status": "PASS", "notes": [ctx.notes]})

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / "native").mkdir()
            def report():
                (out / "native/tests.json").write_text(json.dumps(rows))
                evaluate.report(out)
                return json.loads((out / "result.json").read_text())

            result = report()
            self.assertEqual(set(result["performance_metrics"]), set(evaluate.PERFORMANCE))
            self.assertEqual(len(result["performance_metrics"]), 9)
            self.assertEqual(len(result["performance_workloads"]), 5)
            rows[0]["status"] = "FAIL"
            rows[1]["notes"][0]["performance_workload"] = ""
            rows[2]["notes"][0]["performance_metrics"].pop("slo_003_ttft_max")
            rows[3]["notes"][0]["case_identity"] = "wrong-case"
            result = report()
            self.assertEqual(list(result["performance_metrics"]), ["slo_005_gap_p99_ms"])
            self.assertEqual(list(result["performance_workloads"]), ["F2-D4-SLO-005"])


class DiagnosticsTests(unittest.TestCase):
    def test_overload_admission_is_distinct_from_completing_in_window(self):
        ctx = context("OPS-003")
        ctx.notes["workload"] = {"start_ns": SEC, "last_scheduled_ns": 12 * SEC, "window_s": 12}
        rows = [response(1), response(11, delay_ms=2000), response(4)]
        rows[-1].status = 503
        operations.overload_observation(ctx, "overload_phase", rows)
        self.assertEqual(ctx.notes["overload_phase"]["accepted"], 2)
        self.assertEqual(ctx.notes["overload_phase"]["completed_in_window"], 1)
        self.assertEqual(ctx.notes["overload_phase"]["rejected_503"], 1)
        self.assertEqual(ctx.notes["overload_phase"]["successful_sends_in_window"], 2)
        self.assertNotIn("performance_metrics", ctx.notes)

    def test_overload_counts_sends_in_window_and_reports_each_address_and_device_wait(self):
        ctx = context("OPS-003")
        ctx.notes["workload"] = {"start_ns": SEC, "last_scheduled_ns": 12 * SEC, "window_s": 12}
        rows = [response(0, delay_ms=13_000) for _ in range(66)]
        for i, row in enumerate(rows):
            row.tag = str(i)
            row.endpoint = f"n{i % 2}:80"
        device = Mock()
        device.completed_entries.return_value = [
            ("1", 1, (1, 1, 1), (1, 1, 0, 100, 1)), ("1", 1, (2, 1, 2), (2, 2, 0, 100, 3))]
        device.seqs.side_effect = lambda tag: [{"opened": SEC + (150 if tag == "2" else 5) * MS}]
        ctx.devices = [device]
        self.assertEqual(operations.overload_observation(ctx, "overload_phase", rows), 5.5)
        note = ctx.notes["overload_phase"]
        self.assertEqual(note["completed_in_window"], 0)
        self.assertEqual(note["peak_in_flight_by_address"], {"n0:80": 33, "n1:80": 33})
        self.assertEqual(note["device_pressure"], {"no_sequence_after_100ms": 1, "recomputed_requests": 1})
        rows[-1].sent_complete_ns = 13 * SEC
        self.assertLess(operations.overload_observation(ctx, "overload_phase", rows), 5.5)
        rows[-1].first_attempt = {"endpoint": "n0:80", "sent_complete_ns": 13 * SEC - 2, "ended_ns": 13 * SEC - 1}
        self.assertEqual(operations.overload_observation(ctx, "overload_phase", rows), 5.5)
        self.assertEqual(ctx.notes["overload_phase"]["peak_in_flight_by_address"], {"n0:80": 34, "n1:80": 32})

    def test_overload_goodput_excludes_a_request_still_queued_at_the_client(self):
        ctx = context("OPS-003")
        ctx.empty, ctx.settled = Mock(), Mock()
        rows = [response(0, delay_ms=13_000) for _ in range(66)]
        for i, row in enumerate(rows):
            row.tag, row.endpoint = str(i), f"n{i % 2}:80"

        def replay(ctx, name, *, rate, window, **options):
            high = rate == ctx.cal["over_high_rate"]
            start = SEC if high else 20 * SEC
            ctx.notes["workload"] = {"start_ns": start, "last_scheduled_ns": start + 11 * SEC, "window_s": window}
            return rows if high else [response(0, start=start) for _ in range(round(rate * window))]

        with patch.object(operations, "processes"), patch.object(operations, "still_running"), \
                patch.object(operations, "replay", side_effect=replay):
            operations.sustained(ctx)
            self.assertEqual(ctx.notes["overload_phase"]["completed_in_window"], 0)
            rows[-1].sent_complete_ns = 13 * SEC
            with self.assertRaisesRegex(TestFailure, "minimum goodput"):
                operations.sustained(ctx)

    def test_earlystop_times_from_complete_send_and_requires_kv_pressure(self):
        ctx = context("E2E-006")
        ctx.cluster = SimpleNamespace(topology={"devices": [{"kv_capacity_tokens": 21504}] * 3})
        ctx.tokens = lambda tag: [{"produced_ns": SEC + MS}]
        rows = [response(0, delay_ms=1002) for _ in range(16)]
        for row in rows:
            row.body["max_tokens"] = 4096
        with patch.object(inference, "closed", return_value=rows):
            inference.concurrent_work(ctx)
            self.assertEqual(ctx.notes["earlystop_timing"]["max_after_send_ms"], 1000)
            self.assertTrue(ctx.notes["earlystop_timing"]["absolute_pass"])
            rows[0].event_ns[1] += 1
            with self.assertRaisesRegex(TestFailure, "EARLYSTOP"):
                inference.concurrent_work(ctx)
            self.assertFalse(ctx.notes["earlystop_timing"]["absolute_pass"])
            rows.pop()
            with self.assertRaises(Inconclusive):
                inference.concurrent_work(ctx)
        self.assertNotIn("performance_metrics", ctx.notes)
