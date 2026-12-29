# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Framing tests for the Python ckptd client and, when built, an end-to-end transfer."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

HERE = Path(__file__).resolve().parent
CODEBASE = HERE.parent
sys.path.insert(0, str(CODEBASE / "tools"))

from inspectlib.v1format import V1Checkpoint  # noqa: E402


def load(name, relative):
    spec = importlib.util.spec_from_file_location(name, CODEBASE / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


client = load("osprey_ckptd_client", "osprey/ckptd_client.py")
CKPTD = Path(os.environ.get("OSPREY_CKPTD_BIN", CODEBASE / "ckptd" / "build" / "ckptd"))


class FrameTest(unittest.TestCase):
    def test_header_layout(self):
        raw = client.frame(client.DATA, 0x01020304, b"abc")
        self.assertEqual(raw[:4], b"OPSW")
        self.assertEqual(raw[4], client.DATA)
        self.assertEqual(int.from_bytes(raw[8:12], "little"), 0x01020304)
        self.assertEqual(int.from_bytes(raw[12:16], "little"), 3)
        self.assertEqual(raw[16:], b"abc")


@unittest.skipUnless(CKPTD.is_file(), "ckptd binary not built")
class CkptdTransferTest(unittest.TestCase):
    def test_transfer_writes_v1_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            socket_path = str(Path(tmp) / "ckptd.sock")
            root = Path(tmp) / "ckpt"
            daemon = subprocess.Popen([str(CKPTD), "--socket", socket_path, "--root", str(root),
                                       "--metrics-port", "0"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                deadline = time.monotonic() + 10
                writer = client.CkptdClient(socket_path)
                while True:
                    try:
                        if writer.ping():
                            break
                    except OSError:
                        if time.monotonic() > deadline:
                            raise
                        time.sleep(0.1)
                payload = bytes(range(256)) * 16
                begin = {"job_id": "j-selftest", "attempt_id": "a1", "step": 9, "world_size": 4,
                         "payload_bytes": len(payload), "meta": json.dumps({"job_id": "j-selftest"}),
                         "tensors": [{"name": "model/w", "dtype": "float32", "shape": [1024],
                                      "offset": 0, "bytes": len(payload)}]}
                reply = writer.write_checkpoint(begin, [payload], hashlib.sha256(payload).hexdigest())
                checkpoint = V1Checkpoint(reply["path"])
                self.assertEqual((checkpoint.step, checkpoint.world_size), (9, 4))
                self.assertEqual(checkpoint.read("model/w"), payload)
                self.assertEqual(checkpoint.verify(), [])
            finally:
                daemon.terminate()
                daemon.wait(timeout=10)


if __name__ == "__main__":
    unittest.main()
