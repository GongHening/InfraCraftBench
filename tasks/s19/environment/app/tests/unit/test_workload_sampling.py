# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import hashlib
import struct
import unittest

from heron_workload import sampling


class SamplingContractTest(unittest.TestCase):
    def test_microbatch_sizes(self):
        self.assertEqual(sampling.microbatch_sizes(6), [6, 6, 5, 5, 5, 5])
        self.assertEqual(sampling.microbatch_sizes(12), [3] * 8 + [2] * 4)
        for count in range(1, 33):
            sizes = sampling.microbatch_sizes(count)
            self.assertEqual(sum(sizes), 32)
            self.assertLessEqual(max(sizes) - min(sizes), 1)
        with self.assertRaises(ValueError):
            sampling.microbatch_sizes(33)

    def test_offsets(self):
        self.assertEqual(sampling.microbatch_offsets(5), [0, 7, 14, 20, 26])

    def test_dropout_seed_is_stable_and_distinct(self):
        first = sampling.dropout_seed(19, 3, 2, 1)
        self.assertEqual(first, sampling.dropout_seed(19, 3, 2, 1))
        self.assertNotEqual(first, sampling.dropout_seed(19, 3, 2, 2))
        self.assertLess(first, 1 << 63)

    def test_permutation(self):
        order = sampling.permutation(1000, 7)
        self.assertEqual(sorted(order), list(range(1000)))
        self.assertEqual(order, sampling.permutation(1000, 7))
        self.assertNotEqual(order, sampling.permutation(1000, 8))

    def test_sample_digest(self):
        expected = hashlib.sha256(struct.pack("<QQ", 5, 9)).hexdigest()
        self.assertEqual(sampling.sample_digest([5, 9]), expected)

    def test_schedule_predicates(self):
        self.assertTrue(sampling.is_eval_step(39, 120))
        self.assertTrue(sampling.is_eval_step(119, 120))
        self.assertFalse(sampling.is_eval_step(40, 120))
        self.assertTrue(sampling.is_checkpoint_step(15, 120, 16))
        self.assertFalse(sampling.is_checkpoint_step(16, 120, 16))


if __name__ == "__main__":
    unittest.main()
