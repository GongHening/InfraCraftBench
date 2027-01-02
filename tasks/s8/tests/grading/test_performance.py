"""Reducer examples for S8. Run with python3 -B tests/grading/test_performance.py."""
import errno
import json
from pathlib import Path
import unittest

import clonechecks
import datachecks
import evidence
import performance
from common import (BASELINE_END_S, BASELINE_WARMUP_S, FAILOVER_AT_S, FAILOVER_OBSERVE_S,
                    GRADED_TOPOLOGY_SUBPLANS, OFFERED_RATE, Incomplete, SEEDS, Violation)
from ltp import Reply


def offered(count, rate):
    mix = [op for op, share in evidence.PERF_MIX.items() for _ in range(round(100 * share))]
    for index in range(count):
        start = index / rate
        yield [start, start + 0.25, start + 7, mix[index % 100], "error" if index % 10 == 0 else "ok"]


class PerformanceChecks(unittest.TestCase):
    def test_schedule_and_timing(self):
        rows = list(offered(100, 100))
        stats = evidence.load_stats(rows, 0, 1, 100)
        self.assertAlmostEqual(stats["p99_s"], 7)
        self.assertAlmostEqual(stats["success_fraction"], 0.9)
        self.assertAlmostEqual(stats["p99_send_lag_s"], 0.25)
        with self.assertRaises(Incomplete):
            evidence.load_stats(rows[:50], 0, 1, 100)
        rows[0][2] = 0
        with self.assertRaises(Incomplete):
            evidence.load_stats(rows, 0, 1, 100)
        with self.assertRaises(Violation):
            evidence.load_stats([[*r[:4], "error"] for r in offered(100, 100)], 0, 1, 100)

    def test_leader_must_change_on_the_selected_shard(self):
        victim = {"t": FAILOVER_AT_S, "process": "kv-1-0", "role": "leader"}
        successor = {"t": FAILOVER_AT_S + 15, "process": "kv-1-1", "role": "leader"}
        rows = [[t + FAILOVER_AT_S, sent + FAILOVER_AT_S, done + FAILOVER_AT_S, op, outcome]
                for t, sent, done, op, outcome in offered(FAILOVER_OBSERVE_S * OFFERED_RATE, OFFERED_RATE)]
        trial = {"seed": 8101, "ops": rows, "leaders": [victim, successor],
                 "faults": [{"t": FAILOVER_AT_S, "action": "SIGKILL", "process": "kv-1-0"}]}
        stats = evidence.perf_failover_trial(trial)
        self.assertEqual(stats["leader_s"], 15)
        self.assertIsNone(stats["namespace_readback_s"])
        trial["leaders"].append({"t": FAILOVER_AT_S + 14, "process": successor["process"], "role": "follower"})
        trial["readbacks"] = [{"mkdir_sent": 46, "mkdir_return": 61, "listing_sent": 62, "listing_return": 63}]
        stats = evidence.perf_failover_trial(trial)
        self.assertEqual(stats["leader_s"], 15)
        self.assertEqual(stats["successor_sample_gap_s"], 1)
        self.assertEqual(stats["namespace_readback_s"], 18)
        rows = {"S8-PERF-002": {"status": "PASS", "detail": {str(seed): [stats] for seed in SEEDS}}}
        observations = performance.diagnostics(rows)["S8-PERF-002"][str(SEEDS[0])]
        self.assertEqual(observations, {"leader_s": 15, "successor_sample_gap_s": 1, "namespace_readback_s": 18})
        self.assertEqual(performance.collect(rows)["failover_leader_s"], 15)
        self.assertEqual(stats["longest_empty_s"], 7)
        self.assertAlmostEqual(stats["worst_window_p99_s"], 7)
        for wrong in ("kv-1-0", "kv-2-0"):
            successor["process"] = wrong
            with self.assertRaises(Incomplete):
                evidence.perf_failover_trial(trial)

    def test_short_baseline_still_requires_the_full_observation_window(self):
        count = (BASELINE_END_S - BASELINE_WARMUP_S) * OFFERED_RATE
        rows = [[t + BASELINE_WARMUP_S, sent + BASELINE_WARMUP_S, done + BASELINE_WARMUP_S, op, outcome]
                for t, sent, done, op, outcome in offered(count, OFFERED_RATE)]
        self.assertEqual(evidence.perf_baseline_trial({"ops": rows})["scheduled"], count)
        with self.assertRaises(Incomplete):
            evidence.perf_baseline_trial({"ops": rows[:-2 * OFFERED_RATE]})

    def test_topology_reduction_and_profile_require_both_retained_trials(self):
        profile = json.loads((Path(__file__).resolve().parents[1] / "profile.json").read_text())
        seed = SEEDS[0]
        self.assertEqual({name for name in profile["coverage"]["case_ids"] if name.startswith("topology-")},
                         {f"topology-{name}-{seed}" for name in GRADED_TOPOLOGY_SUBPLANS})
        one = {"sub_plan": GRADED_TOPOLOGY_SUBPLANS[0]}
        for incomplete in ([], [one], [one, one]):
            with self.assertRaises(Incomplete):
                evidence.topology_seed(incomplete)

    def test_topology_needs_real_faults_and_nonempty_histories(self):
        partition = {"sub_plan": "kv-partition",
                     "faults": [{"action": "partition", "process": "kv-1-0", "t": 1},
                                {"action": "heal", "process": "kv-1-0", "t": 9}],
                     "cells": {}}
        with self.assertRaisesRegex(Incomplete, "namespace histories"):
            evidence.topology_trial(partition)
        partition["faults"][1]["t"] = 6
        with self.assertRaisesRegex(Incomplete, "eight seconds"):
            evidence.topology_trial(partition)
        with self.assertRaisesRegex(Incomplete, "populated stage"):
            evidence.topology_trial({"sub_plan": "client-kill", "faults": []})

    def test_sdk_timeout_is_an_actual_reply(self):
        check = clonechecks._check_publish_reply
        check(Reply("publish", [], 0, 12, ok=True))
        timeout = dict(errname="ETIMEDOUT", errno=errno.ETIMEDOUT, errclass="TimeoutError")
        check(Reply("publish", [], 0, 10, **timeout))
        for reply in (Reply("publish", [], 0, 10, lost=True), Reply("publish", [], 0, 2, **timeout),
                      Reply("publish", [], 0, 10, **{**timeout, "errno": errno.EIO})):
            with self.assertRaises(Violation):
                check(reply)

    def test_fsck_workloads_and_publish_outcomes_are_diagnostic(self):
        scans = {"a": {"bytes": 7, "files": [{"chunk": "a"}, {"path": "sidecar"}]},
                 "b": {"bytes": 5, "files": [{"chunk": "a"}, {"chunk": "b"}]}}
        planted = [("orphan_replica", "a", "n"), ("orphan_replica", "b", "n"), ("missing_chunk", "c", None)]
        seed, rows = str(SEEDS[0]), {}
        for i, cid in enumerate(("S8-FSCK-001", "S8-FSCK-002", "S8-CLONE-002")):
            work = datachecks.fsck_workload(scans, {"file": 6}, planted if i == 1 else ())
            data = {"fsck_s": i, "fsck_workload": work}
            rows[cid] = {"status": "PASS", "detail": {seed: {"evidence": data}}}
        report = performance.diagnostics(rows)
        self.assertEqual(report["S8-FSCK-001"]["fsck"][seed]["fsck_s"], 0)
        self.assertEqual(report["S8-FSCK-002"]["fsck"][seed], {
            "logical_bytes": 6, "physical_bytes": 12, "replicas": 3, "fsck_s": 1,
            "violations": {"orphan_replica": 2, "missing_chunk": 1}})
        self.assertEqual(report["S8-CLONE-002"]["fsck"][seed]["fsck_s"], 2)
        self.assertEqual(performance.collect(rows), {})
        for kind, outcome, error, elapsed in (("success", "ok", None, 0), ("explicit_error", "err", "EIO", 1),
                                               ("timeout", "info", "ETIMEDOUT", 10)):
            data["fault"] = dict(first_publish=outcome, first_errno=error, first_publish_s=elapsed)
            replies = performance.diagnostics(rows)["S8-CLONE-002"]["first_publish"]
            self.assertEqual(replies, {kind: {seed: {"elapsed_s": elapsed, "errno": error}}})
            data["fault"]["verified_read_s"] = 33
            replies = performance.diagnostics(rows)["S8-CLONE-002"]["first_publish"]
            self.assertEqual(replies[kind][seed]["verified_read_s"], 33)
            self.assertEqual(performance.collect(rows), {"clone_publish_s": elapsed})
        data["fault"]["first_errno"] = None
        data["fsck_s"] = float("nan")
        self.assertNotIn("S8-CLONE-002", performance.diagnostics(rows))
        rows["S8-FSCK-002"]["status"] = "FAIL"
        self.assertNotIn("S8-FSCK-002", performance.diagnostics(rows))

    def test_configured_seed_needs_complete_finite_evidence(self):
        detail = {str(seed): [{"p99_s": 12}] for seed in SEEDS}
        rows = {"S8-PERF-001": {"status": "PASS", "detail": detail}}
        self.assertEqual(performance.collect(rows), {"baseline_p99_s": 12})
        for bad in (False, None, float("nan"), float("inf"), -1):
            detail[str(SEEDS[0])][0]["p99_s"] = bad
            self.assertEqual(performance.collect(rows), {})
        del detail[str(SEEDS[0])]
        self.assertEqual(performance.collect(rows), {})

    def test_mapping_excludes_diagnostics(self):
        root = Path(__file__).resolve().parents[1]
        definitions = json.loads((root / "performance.json").read_text())
        gates = {row["id"] for row in json.loads((root / "profile.json").read_text())["checks"] if row["gate"]}
        self.assertEqual(set(definitions), set(performance.SOURCES))
        for name, spec in definitions.items():
            self.assertEqual(spec["check"], performance.SOURCES[name][0])
            self.assertIn(spec["check"], gates)
            self.assertEqual(spec["direction"], "higher" if name.endswith("_fraction") else "lower")


if __name__ == "__main__":
    unittest.main()
