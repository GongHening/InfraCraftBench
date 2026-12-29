# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "tools"))

from inspectlib.v1format import HEADER, CheckpointError, V1Checkpoint  # noqa: E402
from v1_fixture import write_v1  # noqa: E402


def sample_tensors():
    return {"model/w": ((2, 2), [1.0, -2.0, 0.5, 4.0]),
            "optim/w/exp_avg": ((2, 2), [0.1, 0.2, 0.3, 0.4]),
            "optim/w/exp_avg_sq": ((2, 2), [1.0, 2.0, 3.0, 4.0]),
            "optim/w/step": ((), [7.0])}


class V1ContainerTest(unittest.TestCase):
    def test_header_matches_ckptd_struct(self):
        self.assertEqual(HEADER.size, 56)

    def test_roundtrip_float32(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = write_v1(Path(tmp) / "step-19", sample_tensors(), {"job_id": "j-1"}, 19, 4)
            checkpoint = V1Checkpoint(directory)
            self.assertEqual((checkpoint.step, checkpoint.world_size), (19, 4))
            self.assertEqual(checkpoint.values("model/w"), [1.0, -2.0, 0.5, 4.0])
            self.assertEqual(checkpoint.verify(), [])

    def test_compacted_flag(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = write_v1(Path(tmp) / "step-19", sample_tensors(), {}, 19, 4, compact=True)
            checkpoint = V1Checkpoint(directory)
            self.assertEqual(checkpoint.flags & 1, 1)
            self.assertEqual(checkpoint.tensors["optim/w/exp_avg_sq"]["dtype"], "bfloat16")

    def test_detects_size_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = write_v1(Path(tmp) / "step-19", sample_tensors(), {}, 19, 4)
            with (directory / "state.osck").open("ab") as stream:
                stream.write(b"\0" * 8)
            self.assertIn("size differs from manifest", V1Checkpoint(directory).verify())

    def test_rejects_wrong_magic(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = write_v1(Path(tmp) / "step-19", sample_tensors(), {}, 19, 4)
            data = bytearray((directory / "state.osck").read_bytes())
            data[0:8] = b"NOTOSPRY"
            (directory / "state.osck").write_bytes(bytes(data))
            with self.assertRaises(CheckpointError):
                V1Checkpoint(directory)


if __name__ == "__main__":
    unittest.main()
