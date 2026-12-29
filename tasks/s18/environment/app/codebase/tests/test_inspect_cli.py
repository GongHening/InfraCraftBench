# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
INSPECT = HERE.parent / "tools" / "osprey-inspect"

from v1_fixture import write_v1  # noqa: E402


def tensors():
    return {"model/a": ((64,), [float(i) for i in range(64)]),
            "model/b": ((3,), [1.0, 2.0, 3.0]),
            "optim/a/exp_avg": ((64,), [0.0] * 64),
            "optim/a/exp_avg_sq": ((64,), [0.0] * 64),
            "optim/a/step": ((), [3.0])}


class InspectCliTest(unittest.TestCase):
    def run_tool(self, *args):
        return subprocess.run([sys.executable, "-I", str(INSPECT), *args], capture_output=True, text=True,
                              timeout=60)

    def test_show(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = write_v1(Path(tmp) / "step-9", tensors(), {"job_id": "j-cli"}, 9, 4)
            result = self.run_tool("show", str(directory))
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads(result.stdout)
            self.assertEqual((report["format"], report["step"], report["world_size"]), ("osprey-ckpt-v1", 9, 4))
            self.assertEqual(report["job_id"], "j-cli")
            self.assertEqual(len(report["flat_param_sha256"]), 64)

    def test_verify_and_diff(self):
        with tempfile.TemporaryDirectory() as tmp:
            left = write_v1(Path(tmp) / "l", tensors(), {}, 9, 4)
            right = write_v1(Path(tmp) / "r", tensors(), {}, 19, 4)
            self.assertEqual(self.run_tool("verify", str(left)).returncode, 0)
            same = self.run_tool("diff", str(left), str(right))
            self.assertEqual(same.returncode, 0, same.stdout)
            self.assertTrue(json.loads(same.stdout)["equal"])

    def test_missing_manifest_is_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertNotEqual(self.run_tool("show", tmp).returncode, 0)


if __name__ == "__main__":
    unittest.main()
