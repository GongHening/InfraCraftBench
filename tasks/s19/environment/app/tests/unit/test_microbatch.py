# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import unittest

from heron import microbatch


class PlanTest(unittest.TestCase):
    def test_default_job_splits_evenly(self):
        self.assertEqual(microbatch.rows(microbatch.plan(32, 4)), [4] * 8)

    def test_plan_covers_global_batch_contiguously(self):
        for size in range(1, 33):
            slices = microbatch.plan(32, size)
            self.assertEqual(sum(item.rows for item in slices), 32)
            self.assertEqual(slices[0].start, 0)
            for previous, current in zip(slices, slices[1:]):
                self.assertEqual(previous.stop, current.start)

    def test_receive_shape(self):
        self.assertEqual(microbatch.receive_shape(4, 128), (4, 128, 256))

    def test_rejects_empty(self):
        with self.assertRaises(ValueError):
            microbatch.plan(32, 0)


if __name__ == "__main__":
    unittest.main()
