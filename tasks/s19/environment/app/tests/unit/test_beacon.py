# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import tempfile
import unittest
from pathlib import Path

from heron import beacon


class BeaconTest(unittest.TestCase):
    def test_pack_round_trip(self):
        data = beacon.pack(2, 1234, 10, 111, 222)
        self.assertEqual(len(data), beacon.LAYOUT.size)
        decoded = beacon.unpack(data + bytes(beacon.FILE_SIZE - len(data)))
        self.assertEqual((decoded["stage"], decoded["pid"], decoded["step"]), (2, 1234, 10))
        self.assertEqual((decoded["heartbeat_ns"], decoded["progress_ns"]), (111, 222))

    def test_writer_publishes_step(self):
        with tempfile.TemporaryDirectory() as directory:
            writer = beacon.Beacon(Path(directory), 1).open()
            try:
                writer.mark_step(4)
                raw = beacon.beacon_path(Path(directory), 1).read_bytes()
            finally:
                writer.close()
            self.assertEqual(len(raw), beacon.FILE_SIZE)
            decoded = beacon.unpack(raw)
            self.assertEqual((decoded["stage"], decoded["step"]), (1, 5))
            self.assertGreaterEqual(decoded["heartbeat_ns"], decoded["progress_ns"])

    def test_rejects_foreign_file(self):
        with self.assertRaises(ValueError):
            beacon.unpack(bytes(beacon.FILE_SIZE))


if __name__ == "__main__":
    unittest.main()
