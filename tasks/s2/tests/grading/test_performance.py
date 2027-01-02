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
from performance import FLOORS, collect
from predicates import View, goodput, recovery, require_progress, retries, routing


def success(at):
    return dict(scheduled_ms=at, started_ms=at, finished_ms=at, timeout_ms=10000)


def after_trigger(rate, begin=240000):
    """Useful completions at a steady rate to the end of the incident."""
    return [success(begin + 1000*i/rate) for i in range(int(rate * (600000-begin) / 1000))]


def recovered(later, lost=0):
    """The verdict for a healthy minute that lost some of its 720 calls and for these later successes."""
    healthy = [success(60000+i) for i in range(720)]
    view = Mock()
    view.phase.return_value = healthy + later
    view.edges.side_effect = lambda c: [dict(sent_ms=c["started_ms"])]
    with patch("predicates.incident_successes", return_value=healthy[lost:] + later):
        return recovery(view)


class PerformanceTests(unittest.TestCase):
    def test_progress_requires_real_in_phase_work(self):
        start, end = 120000, 240000
        # A single late-in-window success of a class suffices.
        ok = dict(scheduled_ms=end-2000, started_ms=end-1500, finished_ms=end-1, timeout_ms=1500)
        require_progress([ok], start, end, "phase")
        for invalid in ([], [dict(ok, scheduled_ms=start-1)],
                        [dict(ok, finished_ms=end)], [dict(ok, timeout_ms=1498)]):
            with self.assertRaisesRegex(AssertionError, "no useful completion"):
                require_progress(invalid, start, end, "phase")

    def test_recovery_at_search_end_is_distinct_from_right_censoring(self):
        # 11 completions/s are enough work, but less than 95% of the baseline of 12/s. A cluster of further
        # completions lifts the 60 s window over that only if the window includes it.
        for at, status in ((math.nextafter(360000, 0), "recovered"), (360000, "right_censored")):
            row = recovered(after_trigger(11) + [success(at)]*200)
            self.assertEqual(row["recovery_status"], status)
            self.assertEqual((row["recovery_window_ms"], row["recovery_observed_ms"]), (60000, 60000))
            self.assertEqual(row["recovery_ms"], 60000 if status == "recovered" else None)

    def test_useful_throughput_before_and_after_the_trigger(self):
        row = recovered(after_trigger(12), lost=72)
        self.assertEqual((row["baseline_rps"], row["recovery_ms"]), (10.8, 0))
        with self.assertRaisesRegex(AssertionError, "before the trigger"):
            recovered(after_trigger(12), lost=73)
        # A platform that stays below the arrival rate, and one that is overloaded for 90 s more.
        for later in (after_trigger(10.7), after_trigger(12, begin=330000)):
            with self.assertRaisesRegex(AssertionError, "after the trigger"):
                recovered(later)

    def test_useful_throughput_in_the_burst(self):
        calls = [dict(success(120000+i), id=i, traffic_class="batch" if i % 5 == 4 else "interactive") for i in range(4320)]
        view = Mock(parsed=dict(edge=dict(times=[1, 2])))
        view.phase.return_value = calls
        view.edges.side_effect = lambda c: [dict(id="edge", status=200 if view.useful(c) else 503, sent_ms=0, ended_ms=5,
                                                response_headers={"x-idd-definite": "true"})]
        view.seqs.side_effect = lambda c: []
        with patch("predicates.class_admission"):
            view.useful.side_effect = lambda c: c["id"] < 1296
            row = goodput(view)
            self.assertEqual((row["accepted"], row["useful"], row["rejected"]), (1296, 1296, 3024))
            view.useful.side_effect = lambda c: c["id"] < 1295
            with self.assertRaisesRegex(AssertionError, "useful calls/s in the burst"):
                goodput(view)

    def test_the_wait_before_a_retry_is_no_latency_of_the_platform(self):
        # Every call is refused at first. A second later one half is admitted and the other half is refused again.
        calls = [dict(success(120000), id=i, finished_ms=121100 if i % 2 else 121011,
                      traffic_class="batch" if i % 5 == 4 else "interactive") for i in range(4320)]
        refused = dict(id="refused", status=503, ended_ms=121011, response_headers={"x-idd-definite": "true"})
        admitted = dict(id="admitted", status=200, sent_ms=121001)
        view = Mock(parsed=dict(refused=dict(times=[]), admitted=dict(times=[121050, 121062])))
        view.phase.return_value = calls
        view.edges.side_effect = lambda c: [dict(refused, sent_ms=120001, ended_ms=120002),
                                            admitted if c["id"] % 2 else dict(refused, sent_ms=121001)]
        view.seqs.side_effect = lambda c: []
        view.useful.side_effect = lambda c: c["id"] % 2 == 1
        with patch("predicates.class_admission"):
            row = goodput(view)
        self.assertEqual((row["accepted"], row["rejected"]), (2160, 2160))
        self.assertEqual((row["ttft_p99_ms"], row["token_gap_p99_ms"], row["rejected_p99_ms"]), (49, 12, 10))

    def test_rejection_needs_a_last_request_and_a_definite_response(self):
        calls = [dict(success(120000), id=i, submitted=i >= 100, finished_ms=129000,
                      traffic_class="batch" if i % 5 == 4 else "interactive") for i in range(4320)]
        admitted = dict(id="ok", status=200, sent_ms=120001)
        refused = dict(id="no", sent_ms=120001, ended_ms=120006, status=503, response_headers={"x-idd-definite": "true"})
        def edges(c):
            if c["id"] < 200:
                return []  # adapter did not submit, or the SDK did not send
            if c["id"] < 300:
                return [refused, dict(refused, sent_ms=121001, ended_ms=129000, status=0)]
            return [refused if c["id"] < 400 else admitted]
        view = Mock(parsed=dict(ok=dict(times=[120050, 120062]), no=dict(times=[])))
        view.phase.return_value = calls
        view.seqs.return_value = []
        view.edges.side_effect = edges
        view.useful.side_effect = lambda c: c["id"] >= 400
        view.result.side_effect = lambda c: (dict(result="no_result") if c["id"] < 100 else
                                             dict(code="timeout") if c["id"] < 200 else
                                             dict(code="connection") if c["id"] < 300 else {})
        with patch("predicates.class_admission"):
            result = goodput(view)
        self.assertEqual((result["accepted"], result["rejected"], result["rejected_p99_ms"]), (3920, 100, 5))
        self.assertEqual(result["arrivals"], dict(scheduled=4320, submitted=4220, first_http=4120, no_http=200,
                                                  no_result=100, timed_out=100, disconnected=100))

    def test_recovery_requires_the_sdk_to_send_every_arrival(self):
        calls = [dict(success(60000+i), id=i) for i in range(720)]
        view = Mock()
        view.phase.return_value = calls
        view.result.return_value = {}
        view.edges.side_effect = lambda c: [dict(sent_ms=c['started_ms'])] if c["id"] else []
        with patch("predicates.incident_successes", return_value=calls), self.assertRaisesRegex(AssertionError, "without HTTP"):
            recovery(view)

    def test_a_platform_that_serves_more_of_the_burst_does_not_lose_by_its_latencies(self):
        specs = {name: dict(check="S2-GP-001", direction="lower") for name in ("ttft_p99_ms", "token_gap_p99_ms")}
        # Engines with few calls, engines with many, and calls that wait for their turn.
        for measured, reported in (((105, 32), (500, 100)), ((160, 65), (500, 100)), ((1200, 110), (1200, 110))):
            row = dict(seed=1, plan="a", status="PASS", detail=dict(zip(specs, measured)))
            with self.subTest(measured):
                self.assertEqual(collect([dict(id="S2-GP-001", gate=True, detail=[row])], specs, (1,), ("a",)),
                                 dict(zip(specs, reported)))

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
        def trial(slow):
            """100 dispatches in each window. `slow(index)` tells which ones go to the slow replica."""
            return dict(calls=[], sequences=[], faults=[dict(kind="SLOW", target="n2", started_ms=120000)],
                        wire=[dict(id=f"wire-{t}", parent=None, tag=f"tag-{t}", logical_id=f"s2-{t}", layer="backend",
                                   node="n2" if slow(i) else "n3", sent_ms=t)
                              for i, t in enumerate(range(150000, 240000, 100))])
        run = trial(lambda i: i % 10 == 0)
        self.assertEqual(routing(View(run)), dict(max_slow_share=.1, windows=81))
        run["wire"].pop()
        with self.assertRaisesRegex(AssertionError, "stopping dispatch"):
            routing(View(run))
        # An equal share for each of five replicas, and calls that crowd at the slow one for a second.
        for slow in (lambda i: i % 5 == 0, lambda i: i % 10 == 0 or 400 <= i < 410):
            with self.assertRaisesRegex(AssertionError, "the slow replica got"):
                routing(View(trial(slow)))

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
        for value, reported in ((0, FLOORS["rejected_p99_ms"]), (700, 700)):
            rows[0]["detail"]["rejected_p99_ms"] = value
            self.assertEqual(collect(checks, specs, seeds, plans)["rejected_p99_ms"], reported)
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
