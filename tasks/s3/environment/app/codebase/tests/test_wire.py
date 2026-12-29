# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Existing unit checks for the language-neutral handoff ABI, not SLO tests."""
from pathlib import Path
import struct
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from io_client import encode


class Wire(unittest.TestCase):
    def test_large_size_is_little_endian_u64(self):
        header, name = encode("job/9/padding.bin", 1536 * 1024**2)
        self.assertEqual(header[:8], b"S3IO\x01\x00\x01\x00")
        self.assertEqual(struct.unpack("<IQ", header[8:]), (len(name), 1610612736))

    def test_escape_rejected(self):
        for path in ("/absolute", "a/../b", "a//b", "./x"):
            with self.assertRaises(ValueError):
                encode(path, 1)


if __name__ == "__main__":
    unittest.main()
