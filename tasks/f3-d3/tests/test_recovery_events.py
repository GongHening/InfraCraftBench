"""Synthetic public event histories at the first restored step, and the observations that delimit them."""
from copy import deepcopy
from pathlib import Path
import sys
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import verify
    from multinode import multinode_training as training
finally:
    del sys.path[:2]


def event(seq, attempt=None, source=9):
    return {"seq": seq, "job_id": "j", "type": "recovery", "attempt_id": attempt, "timestamp_ms": 1000,
            "details": {"from_step": source, "next_step": 0 if source is None else source + 1}}


def replacement(place, attempt, start, source=9):
    step = 0 if source is None else source + 1
    return {"fault": place, "attempt_id": attempt, "source_step": source, "started_ns": start,
            "first_begin_step": step, "first_begin_ns": start + 100_000,
            "first_step": step, "first_step_ns": start + 200_000}


def observed(events, *samples):
    """Both faults and both recoveries in the same Unix millisecond. Each sample sees a prefix."""
    polls, histories = [], []
    for at_ns, length in samples:
        clock = {"mono_ns": at_ns, "wall_ns": 10**9 + at_ns, "uncertainty_ns": 20}
        polls.append({"request_ns": at_ns - 100, "at_ns": at_ns, "clock": clock, "history": len(histories)})
        histories.append(deepcopy(events[:length]))
    return {"job_id": "j", "faults": [{"at_ns": 50_000}, {"at_ns": 500_000}], "events": events,
            "recovery_event_views": {"histories": histories, "polls": polls, "last_error": None}}


class AttributionTests(unittest.TestCase):
    def setUp(self):
        self.first = replacement(0, "b", 100_000)
        self.second = replacement(1, "c", 600_000)
        self.samples = [(40_000, 0), (180_000, 1), (210_000, 1), (650_000, 2), (710_000, 2)]

    def test_distinct_events_even_with_identical_steps_and_timestamps(self):
        for b, c in ((None, None), ("b", None), (None, "c"), ("b", "c")):
            with self.subTest(first=b, second=c):
                case = observed([event(4, b), event(7, c)], *self.samples)
                # The verdict also works when separate checks are run in the opposite order.
                self.assertEqual(verify.check_recovery_event(case, self.second), 7)
                self.assertEqual(verify.check_recovery_event(case, self.first), 4)

    def test_a_single_untagged_event_cannot_cover_two_recoveries(self):
        case = observed([event(4)], *self.samples)
        self.assertEqual(verify.check_recovery_event(case, self.first), 4)
        with self.assertRaisesRegex(verify.Failure, "outside"):
            verify.check_recovery_event(case, self.second)
        # One event observed only in the second window cannot be borrowed by the first, either.
        case = observed([event(4)], (40_000, 0), (210_000, 0), (650_000, 1))
        self.assertEqual(verify.check_recovery_event(case, self.second), 4)
        with self.assertRaisesRegex(verify.Failure, "absent"):
            verify.check_recovery_event(case, self.first)

    def test_named_events_cannot_be_reassigned(self):
        for bad in (event(4, "a"), {**event(4), "job_id": "other"}, event(4, "b", 19),
                    {**event(4), "details": {"from_step": 9, "next_step": 10.0}}):
            with self.subTest(bad=bad), self.assertRaisesRegex(verify.Failure, "no recovery event"):
                verify.check_recovery_event(observed([bad], *self.samples), self.first)
        case = observed([event(4, "b"), event(4, "c")], *self.samples)
        with self.assertRaisesRegex(verify.Failure, "sequence"):
            verify.check_recovery_event(case, self.second)

    def test_first_read_at_step_boundary_and_proven_late_report(self):
        # The event can appear after the last background poll, including during should_stop().
        case = observed([event(4)], (40_000, 0), (180_000, 0), (201_000, 1))
        self.assertEqual(verify.check_recovery_event(case, self.first), 4)
        # A later appearance before the next checkpoint cannot cure a miss at step_begin.
        case = observed([event(4)], (40_000, 0), (201_000, 0), (220_000, 1))
        with self.assertRaisesRegex(verify.Failure, "absent"):
            verify.check_recovery_event(case, self.first)
        for stamp in (980, 1020):
            case = observed([{**event(4), "timestamp_ms": stamp}], *self.samples)
            with self.subTest(stamp=stamp), self.assertRaisesRegex(verify.Failure, "outside"):
                verify.check_recovery_event(case, self.first)

    def test_an_overlapping_request_and_a_final_query_are_not_a_boundary(self):
        case = observed([event(4)], (40_000, 0), (201_000, 1), (400_000, 1))
        case["recovery_event_views"]["polls"][1]["request_ns"] = 190_000
        with self.assertRaisesRegex(verify.MissingEvidence, "first restored step"):
            verify.check_recovery_event(case, self.first)
        without_prior = observed([event(4)], (180_000, 1))
        with self.assertRaisesRegex(verify.MissingEvidence, "before the fault"):
            verify.check_recovery_event(without_prior, self.first)

    def test_request_during_first_step_with_reply_after_completion_is_insufficient(self):
        case = observed([event(4)], (40_000, 0), (180_000, 0), (310_000, 1))
        case["recovery_event_views"]["polls"][-1]["request_ns"] = 205_000
        with self.assertRaisesRegex(verify.MissingEvidence, "first restored step"):
            verify.check_recovery_event(case, self.first)

        # An earlier complete observation remains usable even if a later reply was delayed.
        case = observed([event(4)], (40_000, 0), (180_000, 1), (310_000, 1))
        self.assertEqual(verify.check_recovery_event(case, self.first), 4)

    def test_rewriting_a_seen_row_and_backfilling_before_a_commit(self):
        case = observed([event(4, "b")], *self.samples)
        case["events"][0]["attempt_id"] = None
        with self.assertRaisesRegex(verify.Failure, "history changed"):
            verify.check_recovery_event(case, self.first)
        commit = {**event(3, "b"), "type": "checkpoint_committed", "details": {"step": 19}}
        case = observed([commit, event(4)], (40_000, 0), (180_000, 2))
        with self.assertRaisesRegex(verify.Failure, "follows restored steps"):
            verify.check_recovery_event(case, self.first)

    def test_early_decision_and_an_interrupted_step(self):
        # A controller may pick the source after the fault but before launching any rank.
        case = observed([event(4)], (40_000, 0), (90_000, 1))
        unfinished = {**self.first, "first_step": None, "first_step_ns": None}
        self.assertEqual(verify.check_recovery_event(case, unfinished), 4)
        with self.assertRaisesRegex(verify.Failure, "no recovery event"):
            verify.check_recovery_event(observed([]), unfinished)
        unfinished.update(first_begin_step=None, first_begin_ns=None)
        self.assertIsNone(verify.check_recovery_event(observed([]), unfinished))

    def test_corruption_must_precede_the_actual_fallback(self):
        corrupt = {**event(5), "type": "checkpoint_corrupt",
                   "details": {"step": 19, "path": "p", "reason": "CHECKSUM_MISMATCH"}}
        case = observed([event(4), corrupt, event(7)], (40_000, 0), (180_000, 1), (210_000, 1), (650_000, 3))
        with self.assertRaisesRegex(verify.Failure, "checkpoint_corrupt"):
            verify.corruption_events(case["events"], [19], verify.check_recovery_event(case, self.first))
        verify.corruption_events(case["events"], [19], verify.check_recovery_event(case, self.second))


class ObservationTests(unittest.TestCase):
    def test_earliest_begin_is_not_the_last_completion_or_another_jobs_record(self):
        def row(job, rank, kind, at):
            return {"at_ns": at, "record": {"attempt_id": "b", "job_id": job, "rank": rank, "event": kind, "step": 0}}

        workers = [{"job_id": "j", "rank": rank, "attempt_id": attempt, "start_ns": start, "pid": start + rank,
                    "world_size": 2} for attempt, start in (("a", 1), ("b", 12)) for rank in (0, 1)]
        faults = [{"at_ns": 10, "target": "worker", "kind": "SIGKILL"}]
        rows = [row("k", 1, "step_begin", 2), row("j", 0, "step_begin", 19), row("j", 1, "step_begin", 18),
                row("j", 0, "step_end", 21), row("j", 1, "step_end", 20)]
        _, (record,) = training.bind_recovery(workers, rows, [], [], [], faults, "parser.trace")
        self.assertEqual((record["first_begin_ns"], record["first_begin_step"], record["first_step_ns"]), (18, 0, 21))

    def test_a_restarting_controller_does_not_create_an_empty_observation(self):
        survey = training.RecoveryEvents("http://controller", "j", None)
        with patch.object(training, "http_all", side_effect=[OSError("down"), [event(1)], [event(1)]]):
            survey.sample()
            self.assertEqual(survey.snapshot()["polls"], [])
            survey.sample()
            earlier = survey.snapshot()
            survey.sample()
        self.assertEqual(len(earlier["polls"]), 1)
        self.assertEqual([row["history"] for row in survey.snapshot()["polls"]], [0, 0])

    def test_first_step_query_runs_outside_the_audit_lock(self):
        condition = threading.Condition(threading.Lock())
        rows = [{"record": {"job_id": "j", "attempt_id": "a", "event": "step_begin"}}]
        survey = training.RecoveryEvents("http://controller", "j", SimpleNamespace(condition=condition, rows=rows))

        def sample():
            survey.stopped.set()
            self.assertTrue(condition.acquire(blocking=False))
            condition.release()

        with patch.object(survey, "sample", side_effect=sample) as queried:
            survey.first_steps()
        queried.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
