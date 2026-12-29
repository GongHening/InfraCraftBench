# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline measurement and correctness boundaries. No timers or network."""
import json
import math
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import evidence
import seal_evidence
from grader import reduction
from performance import collect
from predicates import View, recovery, require_progress, retries, routing


class PerformanceTests(unittest.TestCase):
    def test_progress_requires_real_in_phase_work(self):
        for start, end in ((60000, 120000), (120000, 240000), (240000, 600000)):
            # A single late-in-window success suffices, even when recovery
            # cannot reach the baseline or occur in the first 60 seconds.
            ok = dict(scheduled_ms=end-2000, started_ms=end-1500, finished_ms=end-1, timeout_ms=1500)
            require_progress([ok], start, end, "phase")
            for invalid in ([], [dict(ok, scheduled_ms=start-1)],
                            [dict(ok, finished_ms=end)], [dict(ok, timeout_ms=1498)]):
                with self.assertRaisesRegex(AssertionError, "no useful completion"):
                    require_progress(invalid, start, end, "phase")

    def test_recovery_at_search_end_is_distinct_from_right_censoring(self):
        def sample(at):
            return dict(scheduled_ms=at, started_ms=at, finished_ms=at, timeout_ms=10000)
        # One healthy completion gives 1/60 RPS. Five useful completions
        # suffice for the 300 s window, but the 60 s window must include one.
        healthy = [sample(60000+i) for i in range(720)]
        view = Mock()
        view.edges.side_effect = lambda c: [dict(sent_ms=c["started_ms"])]
        for at, status in ((math.nextafter(360000, 0), "recovered"), (360000, "right_censored")):
            after = [sample(at) for _ in range(5)]
            view.phase.return_value = healthy + after
            with patch("predicates.incident_successes", return_value=healthy[:1] + after):
                row = recovery(view)
            self.assertEqual(row["recovery_status"], status)
            self.assertEqual((row["recovery_window_ms"], row["recovery_observed_ms"]), (60000, 60000))
            self.assertEqual(row["recovery_ms"], 60000 if status == "recovered" else None)

    def test_overload_latency_and_definiteness(self):
        run = dict(calls=[], wire=[], sequences=[])
        for i in range(20):
            key = f"s2-{i}"
            run["calls"].append(dict(id=key, started_ms=i, phase="incident", client="c", body={}))
            run["wire"].append(dict(id=key, logical_id=key, parent=None, layer="sdk", method="POST",
                                    request_body="{}", status=503, sent_ms=i, ended_ms=i+500,
                                    response_headers={"retry-after": "1", "x-idd-definite": "true"}))
        self.assertEqual(retries(View(run))["overload_max_ms"], 500)
        del run["wire"][0]["response_headers"]["x-idd-definite"]
        with self.assertRaisesRegex(AssertionError, "indefinite overload"):
            retries(View(run))

    def test_slow_share_retains_every_dispatch_window(self):
        run = dict(calls=[], sequences=[], faults=[dict(kind="SLOW", target="n2", started_ms=120000)],
                   wire=[dict(id=f"wire-{t}", parent=None, tag=f"tag-{t}",
                              logical_id=f"s2-{t}", layer="backend", node="n2", sent_ms=t)
                         for t in range(150000, 240000, 100)])
        self.assertEqual(routing(View(run)), dict(max_slow_share=1, windows=81))
        run["wire"].pop()
        with self.assertRaisesRegex(AssertionError, "stopping dispatch"):
            routing(View(run))

    def test_metrics_and_verdict_are_independent(self):
        seeds, plans = (1, 2, 3), ("a", "b")
        rows = [dict(seed=seed, plan=p, status="PASS",
                     detail=dict(interactive_rps=seed + (2 if p == "a" else 0),
                                 ttft_p99_ms=1000*seed, rejected=0, rejected_p99_ms=None))
                for p in plans for seed in seeds]
        identifier = "S2-GP-001"
        specs = {name: dict(check=identifier, direction=direction)
                 for name, direction in (("interactive_rps", "higher"), ("ttft_p99_ms", "lower"))}
        specs["rejected_p99_ms"] = dict(check=identifier, direction="lower", optional=True)
        checks = [dict(id=identifier, gate=True, detail=rows)]
        self.assertEqual(collect(checks, specs, seeds, plans),
                         {"interactive_rps": 2, "ttft_p99_ms": 2000})
        rows[0]["detail"]["rejected"] = 1
        rows[0]["detail"]["rejected_p99_ms"] = 0
        self.assertEqual(collect(checks, specs, seeds, plans)["rejected_p99_ms"], 0)
        rows[1]["detail"]["rejected"] = 1
        self.assertNotIn("rejected_p99_ms", collect(checks, specs, seeds, plans))
        for bad in (None, -1, True, float("inf"), float("nan")):
            rows[0]["detail"]["ttft_p99_ms"] = bad
            self.assertNotIn("ttft_p99_ms", collect(checks, specs, seeds, plans))
        rows[0]["status"] = "FAIL"
        self.assertEqual(reduction(rows), "FAIL")
        self.assertEqual(collect(checks, specs, seeds, plans), {})
        rows[0]["status"] = "INCONCLUSIVE"
        self.assertEqual(reduction(rows), "INCONCLUSIVE")
        rows.pop(0)
        self.assertEqual(collect(checks, specs, seeds, plans), {})

    def test_seal_rejects_an_out_of_scope_trial_and_the_grader_still_checks_structure(self):
        self.assertEqual(evidence.PLANS, ("burst-slow-billing-restart",))
        profile = json.loads((Path(__file__).resolve().parents[1] / "profile.json").read_text())
        self.assertEqual(profile["coverage"]["case_ids"], ["burst-slow-billing-restart-82021"])
        with tempfile.TemporaryDirectory() as temp:
            raw, key, signed = (Path(temp) / name for name in ("raw", "key", "signed"))
            key.write_bytes(bytes(range(32)))
            argv = ["seal_evidence.py", "--raw", str(raw), "--key-file", str(key), "--out", str(signed)]
            payload = dict(schema="s2-raw-evidence-v1", source_sha256="a"*64, collector="s2-topology-driver-v1",
                           oracle_sha256=evidence.oracle_digest(), oracle_version="simaccel-core/v0+simtok/v0",
                           run_id="test", runs=[dict(plan="burst-slow", seed=82021)])
            raw.write_text(json.dumps(payload))
            with patch("sys.argv", argv), patch("sys.stderr"), self.assertRaises(SystemExit):
                seal_evidence.main()
            self.assertFalse(signed.exists())

            payload["runs"][0]["plan"] = evidence.PLANS[0]
            raw.write_text(json.dumps(payload))
            with patch("sys.argv", argv):
                seal_evidence.main()
            with self.assertRaisesRegex(evidence.Missing, "raw-evidence schema"):
                evidence.load(signed, key, payload["source_sha256"])

    def test_worst_nested_handoff_and_sdk_values(self):
        handoff = dict(id="S2-FENCE-001", gate=True, detail=[
            dict(plan="a", seed=i, status="PASS", detail=[{"fresh_ms": i}, {"fresh_ms": 11000*i}])
            for i in (1, 2, 3)])
        sdk = dict(id="S2-SDK-001", gate=True, detail=[
            dict(seed=i, status="PASS", metrics={"sdk_wait_ms": i+10}) for i in (1, 2, 3)])
        specs = dict(fresh_ms=dict(check=handoff["id"], direction="lower"),
                     sdk_wait_ms=dict(check=sdk["id"], direction="lower"))
        self.assertEqual(collect([handoff, sdk], specs, (1, 2, 3), ("a",)),
                         dict(fresh_ms=33000, sdk_wait_ms=13))
