# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small negative controls for the adaptive predicates. No cluster needed."""
from pathlib import Path
import sys
from types import SimpleNamespace as Row
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plan
from checks_adaptive import _check_schedule, _ledger
import checks_platform
import checks_rl
from checks_rl import _check_inputs
from model import Incomplete, Violation
from prompts import PromptStream


def fixture(bound):
    # Construct the schedule independently. With K=3 and t=2 the first two
    # positions in each later update use one-old weights unless t was tightened.
    versions = [0, 0, 0, 0, 0, 0, 1, 1, 2-bound, 2-bound, 2, 2]
    pairs = list(enumerate(versions)) + ([] if bound else [(8, 1), (9, 1)])
    groups = []
    for p, v in pairs:
        done = 250_000_000 if (p, v) in [(8, 1), (9, 1)] else 620_000_000
        groups.append(Row(position=p, version=v, begin_ns=1, submitted_ns=done+1, done_ns=done,
                          done={"record_sha256": str(p)}))
    executions = [Row(attempt="last", update=u, batch={"groups": [
        {"position": p, "version": versions[p]} for p in range(4*u, 4*u+4)]}) for u in range(3)]
    return Row(initial=0, total=3, job_id="j-e", generations=groups, all_executions=lambda: executions)


def evidence(view):
    faults = {"hold": {"position": 7, "sample_index": 7},
              "ambiguous": {"position": 8, "sample_index": 4}}
    requests, reference = [], {"groups": {}}
    for group in view.generations:
        p, v = group.position, group.version
        reference["groups"][f"{p}:{v}"] = {"reward_bodies": [f"{p}-{v}-{i}" for i in range(8)]}
        for i in range(8):
            key = f"j-e:{p}:{v}:{i}"
            row = {"key": key, "job_id": "j-e", "tenant": "orchid", "body_sha256": key,
                   "canonical_sha256": f"{p}-{v}-{i}", "billed": True, "status": 200,
                   "start_ns": 200_000_000, "end_ns": 210_000_000, "fault": None, "delivered": True, "replay": False}
            if key == "j-e:7:1:7":
                requests.append(dict(row, start_ns=1, end_ns=2, fault="hold", status=503, billed=False, retryable=True))
                row.update(start_ns=600_000_000, end_ns=610_000_000)
            if key == "j-e:8:1:4":
                requests.append(dict(row, start_ns=1, end_ns=2, fault="ambiguous", status=0, delivered=False))
                row.update(replay=True, billed=False)
            requests.append(row)
    case = Row(jsonl=lambda _: requests, http=lambda _: Row(start_ns=300_000_000, end_ns=400_000_000))
    return case, {"tenant": "orchid"}, view, faults, 2, 0, reference


class MeasurementChecks(unittest.TestCase):
    def test_offline_build_requires_artifacts_and_no_egress_even_if_slow(self):
        record = dict(egress_attempts=0, exit_code=0, duration_s=1801, tree="tree")
        context = Row(evidence=Row(data={"build": record}, json=lambda _: ["artifact"]))
        self.assertEqual(checks_platform.build(context, 0)["build_s"], 1801)
        for invalid in ({"exit_code": 1}, {"egress_attempts": 1}):
            with patch.dict(record, invalid), self.assertRaises(Violation):
                checks_platform.build(context, 0)
        with patch.dict(record, {"duration_s": float("nan")}), self.assertRaises(Incomplete):
            checks_platform.build(context, 0)
        context.evidence.json = lambda _: []
        with self.assertRaises(Violation):
            checks_platform.build(context, 0)

    def test_checkpoint_cleanup_can_be_slow_but_must_be_complete(self):
        view = Row(initial=0, total=2, interval=1, job_id="job",
                   spec={"checkpoint": {"keep_last": 1}},
                   lineage=lambda: [Row(commit_done_ns=1), Row(commit_done_ns=3)])
        context = Row(require_terminal=lambda *_: None, tenant_bucket=lambda *_: "bucket",
                      final_list=lambda *_: [dict(commits[1], manifest_key="k")], replay=lambda *_: {"state_at": {"2": {}}})
        commits = [{"version": i, "updates_applied": i, "end_ns": i, "key": "k", "manifest_sha256": "h"} for i in (1, 2)]
        key = "jobs/job/checkpoints/0000000000000000001/checkpoint.json"
        put = dict(key=key, method="PUT", bucket="bucket", end_ns=1)
        writes = [put, dict(put, method="DELETE", end_ns=121_000_000_002)]
        log = Row(writes=writes, checkpoints=lambda *_: commits, check_retained=lambda *_: None)
        with patch.object(checks_rl, "_setup", return_value=({}, {"tenant": "orchid"}, view)), \
                patch.object(checks_rl, "ObjectLog", return_value=log):
            self.assertEqual(checks_rl.checkpoint_cadence(context, 29)["checkpoint_gc_s"], 121)
            writes[-1]["end_ns"] = 1
            with self.assertRaises(Violation):
                checks_rl.checkpoint_cadence(context, 29)
            writes.pop()
            with self.assertRaises(Violation):
                checks_rl.checkpoint_cadence(context, 29)

    def test_slow_throughput_is_measured_and_requires_calibration(self):
        runs = [{"elapsed_ns": 10, "positions": 10} for _ in range(5)]
        case = Row(key="clean", get=lambda _: {"runs": runs})
        measured = case, None, Row(spec={"rollout_workers": 4}), 10, 1000, None
        with patch.object(checks_rl, "_work_rate", return_value=measured):
            self.assertEqual(checks_rl.efficiency(None, 29)["rollout_efficiency"], 0.0025)
            runs.pop()
            with self.assertRaises(Incomplete):
                checks_rl.efficiency(None, 29)


class AdaptiveChecks(unittest.TestCase):
    def test_pair_uses_identical_job_and_opposite_bound(self):
        for seed in plan.ALL_SEEDS:
            a, b = [plan.case_plan(f, seed) for f in plan.ADAPTIVE]
            self.assertEqual(a["jobs"], b["jobs"])
            self.assertEqual(a["faults"][:2], b["faults"][:2])
            left, right = [next(f for f in p["faults"] if f["id"] == "decision") for p in (a, b)]
            self.assertEqual(left["effective_update"], right["effective_update"])
            self.assertEqual({left["versions"], right["versions"]}, {0, 1})

    def test_discarded_pair_and_restarted_trainer_use_original_inputs(self):
        view = fixture(0)
        view.spec = {"seed": 13, "initial_version": 0, "total_updates": 3, "max_staleness": {"versions": 1}}
        start = {"seed": 13, "initial_version": 0, "total_updates": 3, "max_staleness": 1}
        view.attempts = {"first": Row(start=start), "restart": Row(start=start.copy())}
        stream = PromptStream(13, 32)
        for g in view.generations:
            g.prompt_id = stream.prompt_at(g.position)
        _check_inputs(view, 32)
        dropped = next(g for g in view.generations if (g.position, g.version) == (8, 1))
        dropped.prompt_id = stream.prompt_at(9)
        with self.assertRaises(Violation):
            _check_inputs(view, 32)
        dropped.prompt_id = stream.prompt_at(8)
        view.attempts["restart"].start["max_staleness"] = 0
        with self.assertRaises(Violation):
            _check_inputs(view, 32)

    def test_late_or_duplicate_prefetch(self):
        for bound in (0, 1):
            view = fixture(bound)
            _check_schedule(view, 2, bound, 300_000_000)
            view.generations.append(view.generations[0])
            with self.assertRaises(Violation):
                _check_schedule(view, 2, bound, 300_000_000)
            view.generations.pop()
            next(g for g in view.generations if (g.position, g.version) == (8, 1)).submitted_ns = 300_000_001
            with self.assertRaises(Violation):
                _check_schedule(view, 2, bound, 300_000_000)

    def test_retroactive_change_or_reuse_after_tightening(self):
        for u, bad_version in ((1, 1), (2, 1)):
            view = fixture(0)
            view.all_executions()[u].batch["groups"][0]["version"] = bad_version
            with self.assertRaises(Violation):
                _check_schedule(view, 2, 0, 300_000_000)

    def test_slow_paid_pair_is_measured_but_must_still_precede_decision(self):
        args = evidence(fixture(0))
        offset = 181_000_000_000
        for g in args[2].generations:
            g.done_ns += offset
            g.submitted_ns += offset
        for row in args[0].jsonl("reward_log"):
            if row["fault"] != "hold":
                row["start_ns"] += offset
                row["end_ns"] += offset
        args[0].http = lambda _: Row(start_ns=offset + 300_000_000, end_ns=offset + 400_000_000)
        billed, elapsed = _ledger(*args)
        self.assertEqual(billed, 112)
        self.assertGreater(elapsed, 180)
        args[2].generations[-2].submitted_ns = offset + 300_000_001
        with self.assertRaises(Violation):
            _ledger(*args)

    def test_no_credit_for_right_total_wrong_body_or_unbilled_drop(self):
        for bad in ({"canonical_sha256": "different"}, {"billed": False}):
            args = evidence(fixture(0))
            self.assertEqual(_ledger(*args)[0], 112)
            next(row for row in args[0].jsonl("reward_log") if row["key"] == "j-e:9:1:0").update(bad)
            with self.assertRaises(Violation):
                _ledger(*args)


if __name__ == "__main__":
    unittest.main()
