"""Offline regressions for paired F1 measurements, without a server or a load process."""
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from native_grader.context import Inconclusive, TestContext, TestFailure
import result

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS / "package/tests/suites"))
import b2_slo  # noqa: E402
import _b2_load  # noqa: E402
from _b2_load import exact_bound, judge_load  # noqa: E402


class Context:
    check, note = TestContext.check, TestContext.note
    quick, seed = False, 1380
    cal = {"window_s": 60, "rate_A": 24000, "p99_A_ms": 4.7, "p99_rob_ms": 9.4}

    def __init__(self, out):
        self.out, self.notes = out, {}

    def kvp_json(self):
        return "kvp.json"

    def endpoints_file(self):
        return "endpoints.json"

    def workload(self, name):
        return str(TESTS.parent / "environment/task/workload" / (name + ".yaml"))


def sample(**kw):
    # At 1000 observations the last passing count is 2. The histogram
    # deliberately rounds both sides of the threshold to the same value.
    return dict({"count": 1000, "timeouts": 0, "wrong": 0, "statuses": {"OK": 1000},
                 "exceed": 2, "corrected_us": {"p99": 4700}, "p99_max_bad": 2,
                 "p99_bound_ns": 4700000}, **kw)


def load(limit=4.7):
    return {"classes": {"GET": sample(exceed=3, p99_bound_ns=int(limit * 1e6) + 1),
                        "PUT": sample(p99_bound_ns=int(limit * 1e6))},
            "workload": "WL-F1-A", "thresholds_ms": {"GET": limit, "PUT": limit},
            "measured": 2000, "rate": 24000, "connections": 64, "warmup_s": 60,
            "window_s": 60, "load_phase_s": 3, "broken_connections": 0,
            "loader_ok": True, "loader_problems": [], "seed": Context.seed,
            "put_witness_key": "k000000000000123", "put_witness_version": 4,
            "key_errors": 0, "verified_keys": [{"key": "k000000000000147", "version": 4,
                                                "sha256": hashlib.sha256(b"x" * 1024).hexdigest()}]}


class BoundTest(unittest.TestCase):
    def test_non_ok_and_timed_out_samples_are_charged(self):
        ctx = Context(None)
        data = sample(timeouts=1, statuses={"OK": 998, "OVERLOADED": 1}, p99_bound_ok_ns=9900001)
        self.assertEqual(exact_bound(ctx, data), 4700000)
        self.assertEqual(exact_bound(ctx, data, ok_only=True), 9900001)
        data["statuses"] = {"OK": 997, "OVERLOADED": 2}
        with self.assertRaisesRegex(TestFailure, "error budget"):
            exact_bound(ctx, data, ok_only=True)

    def test_overwrite_witness_distinguishes_preloaded_and_empty_workloads(self):
        data = dict(load(), put_witness_version=1)
        with patch.object(_b2_load, "Wire") as wire:
            wire.return_value.__enter__.return_value.get.return_value = {"Version": 1, "Value": b"x" * 1024}
            _b2_load.verify_put_witness(Context(None), data, preloaded=False)
            with self.assertRaisesRegex(TestFailure, "PUT evidence"):
                _b2_load.verify_put_witness(Context(None), data)

    def test_rejects_impossible_or_missing_bounds(self):
        for invalid in ({"p99_max_bad": 3}, {"p99_max_bad": 1}, {"p99_bound_ns": -1},
                        {"p99_bound_ns": None}, {"p99_bound_ns": False}, {"p99_bound_ns": 1.25},
                        {"count": 458, "statuses": {"OK": 458}, "p99_max_bad": -1},
                        {"timeouts": 3, "statuses": {"OK": 997}}, {"statuses": {"OK": 999}}):
            with self.subTest(invalid=invalid), self.assertRaises(TestFailure):
                exact_bound(Context(None), sample(**invalid))


class WorkloadTest(unittest.TestCase):
    def run_load(self, data, idle=False, stored_version=4, fault_error=None, calibration=None):
        with TemporaryDirectory() as directory:
            ctx = Context(Path(directory))
            if calibration:
                ctx.cal = calibration
            name = "idle-slowloris" if idle else "baseline"
            (ctx.out / (name + ".json")).write_text(json.dumps(data))
            with patch.object(b2_slo, "tool_result") as run, \
                    patch.object(b2_slo, "Wire") as wire, patch.object(_b2_load, "Wire", wire), \
                    patch.object(b2_slo, "IdleSlowloris") as fault:
                c = wire.return_value.__enter__.return_value
                record = {"Value": b"x" * 1024, "Version": stored_version}
                c.get.return_value = record
                c.scan.side_effect = lambda start, **_: {"Entries": [{"Key": start, **record}]}
                injection = fault.return_value.__enter__.return_value
                injection.check.side_effect = fault_error
                (b2_slo.idle_slowloris if idle else b2_slo.baseline)(ctx)
                args = run.call_args.args[1]
                self.assertNotIn("--no-load-phase", args)
                self.assertIn("--verify-keys", args)
                for flag, key in (("--rate", "rate"), ("--window", "window_s"),
                                  ("--warmup", "warmup_s"), ("--seed", "seed")):
                    self.assertEqual(args[args.index(flag) + 1], str(data[key]))
                self.assertEqual(c.scan.call_count, 3)
                c.get.assert_any_call(data["put_witness_key"].encode())
                if idle:
                    injection.check.assert_called_once()
            return ctx.notes

    def test_absolute_failure_keeps_remaining_checks_and_every_metric(self):
        for idle, limit, prefix in ((False, 4.7, "a"), (True, 9.4, "idle")):
            notes = self.run_load(load(limit), idle)
            self.assertFalse(notes["absolute_slo"]["GET"]["pass"])
            self.assertTrue(notes["absolute_slo"]["PUT"]["pass"])
            self.assertEqual(notes["performance_metrics"],
                             {prefix + "_get_p99_ns": int(limit * 1e6) + 1,
                              prefix + "_put_p99_ns": int(limit * 1e6)})
        with self.assertRaisesRegex(TestFailure, "idle client closed"):
            self.run_load(load(9.4), True, fault_error=TestFailure("idle client closed"))

    def test_shared_workload_keeps_each_depths_rate_and_window(self):
        for depth, rate, limit, window, warmup in ((3, 12000, 7.9, 60, 60), (4, 4000, 25, 30, 20)):
            with self.subTest(depth=depth):
                cal = {"window_s": 60, "rate_A": rate, "p99_A_ms": limit}
                if depth == 4:
                    cal.update(fast_load_window_s=window, fast_load_warmup_s=warmup)
                data = dict(load(limit), rate=rate, window_s=window, warmup_s=warmup)
                notes = self.run_load(data, calibration=cal)
                self.assertEqual(notes["performance_metrics"]["a_get_p99_ns"], int(limit * 1e6) + 1)
                self.assertEqual(notes["performance_workload"]["window_s"], window)

    def test_exact_bound_that_disagrees_with_the_exceed_count_fails(self):
        data = load()
        data["classes"]["GET"]["p99_bound_ns"] -= 1
        with self.assertRaisesRegex(TestFailure, "disagrees"):
            self.run_load(data)

    def test_preload_without_writes_and_invalid_loads_fail(self):
        for op in ("GET", "PUT"):
            data = load()
            data["classes"][op]["statuses"] = {"OK": 999, "NOT_FOUND": 1}
            with self.subTest(op=op), self.assertRaisesRegex(TestFailure, "preloaded"):
                self.run_load(data)
        with self.assertRaisesRegex(TestFailure, "last write"):
            self.run_load(load(), stored_version=3)
        with self.assertRaises(Inconclusive):
            self.run_load(dict(load(), loader_ok=False))
        for change in ({"measured": 1999}, {"broken_connections": 1}, {"window_s": 30},
                       {"load_phase_s": 0}, {"seed": 99}, {"put_witness_key": None}):
            with self.subTest(change=change), self.assertRaises(TestFailure):
                self.run_load(dict(load(), **change))

    def test_wrong_key_or_version_during_load_and_afterwards(self):
        for idle, limit in ((False, 4.7), (True, 9.4)):
            data = load(limit)
            witness = data["verified_keys"][0]
            for change in ({"key_errors": 1}, {"key_errors": None}, {"verified_keys": []},
                           {"verified_keys": [dict(witness, version=3)]},
                           {"verified_keys": [dict(witness, sha256=hashlib.sha256(b"y" * 1024).hexdigest())]}):
                with self.subTest(idle=idle, change=change), self.assertRaises(TestFailure):
                    self.run_load(dict(data, **change), idle)

    def test_plan_does_not_depend_on_observed_latency_or_write_order(self):
        before = self.run_load(load())
        data = dict(load(), load_phase_s=500, put_witness_key="k000000000000456")
        data["classes"]["GET"]["p99_bound_ns"] *= 2
        after = self.run_load(data)
        self.assertEqual(before["performance_workload"], after["performance_workload"])
        self.assertNotEqual(before["performance_metrics"], after["performance_metrics"])

    def test_unpaired_scan_diagnostic_still_checks_its_threshold(self):
        summary = dict(load(), classes={"SCAN": sample(count=2000, statuses={"OK": 2000}, exceed=100)},
                       thresholds_ms={"SCAN": 4.7})
        with self.assertRaisesRegex(TestFailure, "SCAN p99"):
            judge_load(Context(None), summary, summary["thresholds_ms"])


class AdapterTest(unittest.TestCase):
    def export(self, plan=None, missing=False):
        profile = TESTS / "profile.json"
        config = json.loads(profile.read_text())
        owner = config["task"] + "-B-SLO-001"
        seed = config["seeds"][0]
        note = {"performance_metrics": {"a_get_p99_ns": 100, "a_put_p99_ns": 20,
                                        "idle_put_p99_ns": 1, "unexpected": 0},
                "performance_workload": plan or {"rate": 12000, "window": 60}}
        rows = [{"id": owner, "status": "PASS", "notes": [note],
                 "observed_runs": [{"case": owner + "/run-1", "seed": seed, "status": "PASS"}],
                 "missing_seeds": [seed] if missing else []},
                {"id": config["task"] + "-B-SLO-003", "status": "FAIL", "notes": [note]}]
        with TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "native").mkdir()
            (out / "native/tests.json").write_text(json.dumps(rows))
            self.assertEqual(result.main(profile, out), 1)
            return json.loads((out / "result.json").read_text())

    def test_partial_failure_only_exports_observed_passing_owner(self):
        doc = self.export()
        self.assertEqual(doc["performance_metrics"], {"a_get_p99_ns": 100, "a_put_p99_ns": 20})
        self.assertEqual(set(doc["performance_workloads"]), {"F1-D2-B-SLO-001"})
        self.assertRegex(doc["performance_workloads"]["F1-D2-B-SLO-001"], r"^[0-9a-f]{64}$")
        self.assertEqual(self.export(missing=True)["performance_metrics"], {})
        self.assertEqual(self.export(plan={"window": 60, "rate": 12000})["performance_workloads"],
                         doc["performance_workloads"])
        self.assertNotEqual(self.export(plan={"rate": 12001})["performance_workloads"],
                            doc["performance_workloads"])

    def test_invalid_scalar_cannot_become_a_zero_latency(self):
        policy = json.loads((TESTS / "performance.json").read_text())
        doc = self.export()
        row = next(c for c in doc["checks"] if c["id"] == "F1-D2-B-SLO-001")
        values = row["detail"]["notes"][0]["performance_metrics"]
        for invalid in (None, float("inf"), float("nan"), -1, False, "100"):
            values["a_get_p99_ns"] = invalid
            with self.subTest(invalid=invalid):
                fields = result.paired_observations(doc, policy)
                self.assertEqual(fields["performance_metrics"], {"a_put_p99_ns": 20})
