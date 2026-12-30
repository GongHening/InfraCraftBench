"""Strict leader lifetime bounds for two attempts that overlap in polling."""
from pathlib import Path
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import verify
    from multinode.multinode_lifecycle import worker_intervals
finally:
    del sys.path[:2]


class NativeSeparationTests(unittest.TestCase):
    def setUp(self):
        self.old = dict(pid=11, attempt_id="a", start_time_ticks=1, start_ns=15_000_000, end_ns=197_000_000)
        self.new = dict(pid=23, attempt_id="b", start_time_ticks=18, start_ns=192_000_000, end_ns=300_000_000)
        self.wait = dict(pid=11, attempt_id="a", start_time_ticks=1, attached_ns=16_000_000,
                         wall_ns=180_822_000)
        self.exit = (1817, "sched_process_exit", 11, 180_346_000, "comm=python pid=11 prio=120")
        self.birth = (1827, "task_newtask", 19, 187_638_000, "pid=23 comm=python3 clone_flags=4100 oom_score_adj=0")

    def classify(self, *tasks):
        anchors = [dict(wall_ns=t, mono_ns=t, uncertainty_ns=0) for t in (100_000_000, 200_000_000)]
        return worker_intervals([self.old, self.new], lambda _: self.wait, anchors,
                                dict(ticks_per_second=100, boot_offset_upper_ns=0),
                                tasks=tasks, trace_file="example/audit-send.trace")

    def test_strict_tick_separation_without_trace(self):
        self.wait["wall_ns"] = 179_998_000
        overlaps, separated = self.classify()
        self.assertFalse(overlaps)
        self.assertEqual(separated[0]["classification"], "native_separation")

    def test_same_tick_requires_independent_native_bounds(self):
        overlaps, separated = self.classify(self.exit, self.birth)
        self.assertFalse(overlaps)
        self.assertEqual(separated[0]["classification"], "native_task_separation")
        self.assertEqual(separated[0]["task_trace"], dict(
            file="example/audit-send.trace", old_exit_line=1817, old_exit_tid=11, old_exit_ns=180_346_000,
            new_task_line=1827, new_parent_tid=19, new_task_pid=23, new_task_ns=187_638_000, clone_flags=0x4100))

    def test_verifier_binds_native_bounds_to_the_polled_workers(self):
        overlaps, proofs = self.classify(self.exit, self.birth)
        case = dict(id="example", attempts=[self.old, self.new],
                    overlapping_worker_intervals=overlaps, native_worker_separations=proofs)
        verify.check_separation(case)
        overlapping = dict(case, overlapping_worker_intervals=[{"start_ns": self.new["start_ns"]}])
        with self.assertRaises(verify.Failure):
            verify.check_separation(overlapping)
        # A fault answers only for the ranks that were started between it and the next one.
        verify.check_separation(overlapping, 0, self.new["start_ns"])
        verify.check_separation(overlapping, self.new["start_ns"] + 1)
        proof, = proofs
        for rows in ([], [dict(proof, native_wait=dict(self.wait, attempt_id="other"))],
                     [dict(proof, new_start_time_ticks=17)],
                     [dict(proof, task_trace=dict(proof["task_trace"], new_task_pid=24))],
                     [dict(proof, task_trace=dict(proof["task_trace"], new_task_ns=180_824_000))]):
            with self.subTest(rows=rows), self.assertRaises(verify.MissingEvidence):
                verify.check_separation(dict(case, native_worker_separations=rows))

    def test_unbound_or_overlapping_native_events(self):
        e, b = self.exit, self.birth
        for rows in ((), (e,), (b,), (e, b, b), (e, e, b),
                     (e, (*b[:3], 180_824_000, b[4])),  # upper bound touches lower bound
                     (e, (*b[:3], 180_100_000, b[4])),  # true overlap
                     (e, (*b[:3], 193_000_000, b[4])),  # creation after observation
                     (e, (*b[:4], b[4].replace("4100", "14100"))),  # CLONE_THREAD
                     (e, (*b[:4], b[4].replace("pid=23", "pid=24"))),
                     ((*e[:4], e[4].replace("pid=11", "pid=12")), b),
                     ((*e[:3], 187_640_000, e[4]), b)):
            with self.subTest(rows=rows):
                overlaps, separated = self.classify(*rows)
                self.assertEqual(len(overlaps), 1)
                self.assertFalse(separated)

    def test_a_rank_that_ended_before_its_observer_attached(self):
        self.wait = None
        overlaps, proofs = self.classify(self.exit, self.birth)
        self.assertFalse(overlaps)
        self.assertEqual(proofs[0]["classification"], "native_task_order")
        case = dict(id="example", attempts=[self.old, self.new], overlapping_worker_intervals=[],
                    native_worker_separations=proofs)
        verify.check_separation(case)
        for at_ns in (180_346_500, 193_000_000):
            changed = dict(proofs[0], task_trace=dict(proofs[0]["task_trace"], new_task_ns=at_ns))
            with self.subTest(at_ns=at_ns), self.assertRaises(verify.MissingEvidence):
                verify.check_separation(dict(case, native_worker_separations=[changed]))
        for rows in ((), (self.exit,), (self.birth,)):
            with self.subTest(rows=rows):
                self.assertEqual(self.classify(*rows)[0][0]["classification"], "polling_without_native_wait")


if __name__ == "__main__":
    unittest.main()
