# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import unittest

from heron import schedule


class GPipeScheduleTest(unittest.TestCase):
    def test_each_microbatch_forward_before_backward(self):
        for count in (4, 8, 16):
            for stage in range(4):
                ops = schedule.build("gpipe", 4, stage, count)
                forwards = [op.microbatch for op in ops if op.kind == schedule.FORWARD]
                backwards = [op.microbatch for op in ops if op.kind == schedule.BACKWARD]
                self.assertEqual(sorted(forwards), list(range(count)))
                self.assertEqual(sorted(backwards), list(range(count)))
                position = {(op.kind, op.microbatch): index for index, op in enumerate(ops)}
                for j in range(count):
                    self.assertLess(position[(schedule.FORWARD, j)], position[(schedule.BACKWARD, j)])

    def test_fill_drain_keeps_every_microbatch(self):
        self.assertEqual(schedule.peak_inflight(schedule.build("gpipe", 4, 0, 8)), 8)

    def test_describe(self):
        self.assertEqual(schedule.describe(schedule.build("gpipe", 4, 3, 2)), "F0 F1 B0 B1")

    def test_one_f_one_b_for_every_stage_and_batch_count(self):
        for count in range(1, 33):
            for stage in range(4):
                ops = schedule.build("1f1b", 4, stage, count)
                self.assertEqual(schedule.peak_inflight(ops), min(4 - stage, count))
                for kind in (schedule.FORWARD, schedule.BACKWARD):
                    self.assertEqual([op.microbatch for op in ops if op.kind == kind], list(range(count)))

    def test_unknown_schedule(self):
        with self.assertRaises(ValueError):
            schedule.build("zigzag", 4, 0, 8)


if __name__ == "__main__":
    unittest.main()
