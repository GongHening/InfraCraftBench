# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import tempfile
import unittest
from pathlib import Path

from wrenloader.shardio import ShardError, read_records, write_records


class ShardIOTest(unittest.TestCase):
    def test_round_trip_including_invalid_utf8(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "s.wrs"
            records = [b"hello", b"", b"\xff\xfe broken", "café".encode()]
            write_records(path, records)
            self.assertEqual(read_records(path), records)

    def test_detects_crc_corruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "s.wrs"
            write_records(path, [b"hello world"])
            data = bytearray(path.read_bytes())
            data[-1] ^= 0x01
            path.write_bytes(bytes(data))
            with self.assertRaises(ShardError):
                read_records(path)

    def test_detects_truncation(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "s.wrs"
            write_records(path, [b"hello", b"world"])
            path.write_bytes(path.read_bytes()[:-3])
            with self.assertRaises(ShardError):
                read_records(path)


if __name__ == "__main__":
    unittest.main()
