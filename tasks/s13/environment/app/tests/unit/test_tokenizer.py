# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Pre-tokenizer and chat-format tests of the Python SDK (no deployment needed)."""
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))
from halyard import templates  # noqa: E402
from halyard.tokenizer import Tokenizer, pretokenize  # noqa: E402

MERGES = os.environ.get("HALYARD_SIMTOK_MERGES", "/opt/infracraftbench/share/simtok-v0.merges")


class PretokenizerTest(unittest.TestCase):
    def test_card_examples(self):
        cases = {
            "Hello, world!": ["Hello", ",", " world", "!"],
            "a  b": ["a", " ", " b"],
            "x = 12345": ["x", " =", " 123", "45"],
            "a\n b": ["a", "\n", " b"],
            "end \n\n": ["end", " \n\n"],
            "naïve": ["na", "ï", "ve"],
            "1,000.5": ["1", ",", "000", ".", "5"],
        }
        for text, pieces in cases.items():
            self.assertEqual([p.decode() for p in pretokenize(text.encode())], pieces, text)

    def test_length_cap(self):
        self.assertEqual([len(p) for p in pretokenize(b"a" * 150)], [64, 64, 22])


@unittest.skipUnless(os.path.isfile(MERGES), "simtok merges file not provisioned")
class EncodeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tokenizer = Tokenizer(MERGES)

    def test_chat_example(self):
        tokens = templates.render(self.tokenizer, [{"role": "user", "content": "Hi"}])
        self.assertEqual(tokens, [1, 5, 88, 121, 7, 6])

    def test_special_token_text_is_ordinary(self):
        tokens = self.tokenizer.encode("<|end|>")
        self.assertTrue(all(t >= 16 for t in tokens))
        self.assertEqual(self.tokenizer.decode(tokens), b"<|end|>")


if __name__ == "__main__":
    unittest.main()
