# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import tempfile
import unittest
from pathlib import Path

from helpers import tiny_dataset
from wrenloader.fallback import EOS, PAD, Tokenizer, pack_shard


class FallbackTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = tiny_dataset(Path(self.tmp.name), {"web": [b"the data loader"]})
        self.tokenizer = Tokenizer.from_dataset(self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def test_ascii_text_is_unchanged(self):
        self.assertEqual(self.tokenizer.normalize(b"the data loader"), b"the data loader")

    def test_windows_line_endings_fold(self):
        self.assertEqual(self.tokenizer.normalize(b"a\r\nb"), b"a\nb")

    def test_greedy_longest_match(self):
        ids = self.tokenizer.encode(b"the data loader")
        # "the", " ", "data", " ", "loader" with the longest pieces available
        self.assertEqual(len(ids), 5)
        self.assertEqual(self.tokenizer.encode(b"x"), [4 + ord("x")])

    def test_packing_appends_eos_and_pads_long_tail(self):
        documents = [(b"word%d " % i) * 20 for i in range(12)]
        samples = pack_shard(self.tokenizer, documents)
        self.assertTrue(all(len(s) == 129 for s in samples))
        flat = [t for s in samples for t in s]
        self.assertIn(EOS, flat)
        if flat[-1] == PAD:
            self.assertNotEqual(flat[-129], PAD)

    def test_exact_duplicates_are_dropped(self):
        once = pack_shard(self.tokenizer, [b"the data loader " * 30])
        twice = pack_shard(self.tokenizer, [b"the data loader " * 30, b"the data loader " * 30])
        self.assertEqual(once, twice)


if __name__ == "__main__":
    unittest.main()
