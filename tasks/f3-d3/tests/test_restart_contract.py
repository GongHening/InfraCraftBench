"""Automatic restarts, completed recoveries and manual resume have separate meanings."""
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import verify
finally:
    del sys.path[:2]


class RestartContractTests(unittest.TestCase):
    def setUp(self):
        self.case = dict(
            id="partition-43", kind="partition", config={"world_size": 2},
            faults=[dict(kind="partition", rank=1, observed_trigger_step=40, scope="all_worker_tcp",
                         trace_ref="packet.trace", dropped_packets=84, attempt_id="a", at_ns=10**9,
                         release_ns=41 * 10**9)],
            attempts=[dict(attempt_id=name, rank=rank, start_ns=t * 10**9 + rank,
                           end_ns=end * 10**9, restore_step=40 if name != "a" else None)
                      for name, t, end in (("a", 0, 10), ("b", 11, 25), ("c", 31, 100))
                      for rank in range(2)],
            recoveries=[dict(attempt_id="c", reason="worker_unavailable", source_step=40,
                             started_ns=31 * 10**9, first_step=41, first_step_ns=91 * 10**9,
                             manual_commands=[])],
            events=[dict(type="restart", details=dict(previous_attempt_id=name, reason="worker_unavailable"))
                    for name in ("a", "b")],
            overlapping_worker_intervals=[], commits=[dict(step=40, durable_ns=10**9)])

    def test_incomplete_rendezvous_is_also_a_restart(self):
        self.assertEqual(verify.restart_counts(self.case), {"worker_unavailable": 2})

    def test_events_must_identify_the_observed_attempts_in_order(self):
        a, b = self.case["events"]
        for events in ([a], [b, a], [a, a], [a, b, b]):
            with self.subTest(events=events), self.assertRaises(verify.Failure):
                verify.restart_counts(dict(self.case, events=events))

    def test_explicit_resume_does_not_increment_automatic_restarts(self):
        case = dict(self.case, kind="enospc_fail", recoveries=[], events=[dict(type="resumed")])
        self.assertFalse(verify.restart_counts(case))

    def test_both_deadlines_apply_to_the_same_restored_cohort(self):
        case = self.case
        plan = dict(kind="partition", rank=1, trigger_step=40)
        recovery, = case["recoveries"]
        rows = [dict(record=dict(event="step_end", rank=r, attempt_id="c", step=41),
                     at_ns=recovery["first_step_ns"] - r) for r in range(2)]
        rows.append(dict(record=dict(event="eval_end"), at_ns=95 * 10**9))
        evidence = SimpleNamespace(all_cases=lambda *args: [case], audit=lambda _: rows,
                                   missing=[], expected={case["id"]: {"faults": [plan]}})
        trial = patch.object(verify, "check_partition_trial")
        trial.start()
        self.addCleanup(trial.stop)
        verify.check_worker_restart(evidence)
        for seconds, first in ((41, 50), (30, 91)):
            recovery.update(started_ns=(1 + seconds) * 10**9, first_step_ns=(1 + first) * 10**9)
            for worker in case["attempts"][-2:]:
                worker["start_ns"] = recovery["started_ns"] + worker["rank"]
            for rank in range(2):
                rows[rank]["at_ns"] = recovery["first_step_ns"] - rank
            with self.subTest(seconds=seconds, first=first), self.assertRaisesRegex(
                    verify.Failure, "limits 30s and 90s"):
                verify.check_worker_restart(evidence)


if __name__ == "__main__":
    unittest.main()
