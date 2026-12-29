# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""CLI regression tests using valid OspreyLM legacy containers, including missing memory moments."""
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
import zlib

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from osprey_format.layout import layout
from osprey_format.legacy import HEADER

INSPECT = HERE.parent / "tools" / "osprey-inspect"


def fixture(parent, step):
    desc = layout(12)
    entries, writes, cursor = [], [], 0
    for p in desc["params"]:
        name, shape = p["name"], p["shape"]
        tensors = [("model/" + name, shape, p["numel"])]
        if p["group"] == "dense":
            tensors.extend(("optim/" + name + "/" + s, shape, p["numel"]) for s in ("exp_avg", "exp_avg_sq"))
            tensors.append(("optim/" + name + "/step", [], 1))
        for key, dims, elements in tensors:
            entries.append(dict(name=key, dtype="float32", shape=dims, offset=cursor, bytes=4 * elements))
            if key.endswith("/step"):
                writes.append((cursor, struct.pack("<f", step + 1)))
            cursor += 4 * elements
    job = "j-000000000001"
    meta = dict(job_id=job, attempt_id="a1", step=step, world_size=4,
                model=dict(memory_log2_rows=12, memory_warmup_steps=20), seed=42, max_steps=100,
                rank_states=[dict(rank=r, eval_rng="abcd", loader=dict(cursor=48 * (step + 1)),
                                  slot_noise=[dict(format="osprey-slot-noise-v1", slot=s, state=f"{s:032x}")
                                              for s in range(r, 12, 4)]) for r in range(4)])
    index = json.dumps(dict(meta=meta, tensors=entries)).encode()
    header = HEADER.pack(b"OSPCKPT1", 1, 0, len(index), cursor, step, 4, 17, zlib.crc32(index))
    directory = Path(parent) / f"step-{step}"
    directory.mkdir()
    path = directory / "state.osck"
    with path.open("wb") as stream:
        stream.write(header + index)
        stream.truncate(stream.tell() + cursor)
        for offset, raw in writes:
            stream.seek(len(header) + len(index) + offset)
            stream.write(raw)
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    manifest = dict(format="osprey-ckpt-v1", job_id=job, attempt_id="a1", step=step, world_size=4,
                    file=path.name, bytes=path.stat().st_size, sha256=digest.hexdigest(), created_unix_ms=17)
    (directory / "manifest.json").write_text(json.dumps(manifest))
    return directory


class InspectCliTest(unittest.TestCase):
    def run_tool(self, *args):
        return subprocess.run([sys.executable, "-I", "-S", "-B", str(INSPECT), *args], capture_output=True,
                              text=True, timeout=60)

    def test_show(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = fixture(tmp, 9)
            result = self.run_tool("show", str(directory))
            self.assertEqual(result.returncode, 0, result.stdout)
            report = json.loads(result.stdout)
            self.assertEqual((report["format"], report["step"], report["world_size"]), ("osprey-ckpt-v1", 9, 4))
            self.assertEqual(report["job_id"], "j-000000000001")
            self.assertEqual(report["digests"]["params"], hashlib.sha256(bytes(layout(12)["n_pad"] * 4)).hexdigest())
            self.assertEqual(report["optimizer"], {"dense_step": 10, "memory_step": 0})

    def test_verify_and_diff(self):
        with tempfile.TemporaryDirectory() as tmp:
            left, right = fixture(tmp, 9), fixture(tmp, 19)
            valid = self.run_tool("verify", str(left))
            self.assertEqual(valid.returncode, 0, valid.stdout)
            self.assertEqual(json.loads(valid.stdout), {"valid": True, "format": "osprey-ckpt-v1"})
            same = self.run_tool("diff", str(left), str(right))
            self.assertEqual(same.returncode, 0, same.stdout)
            self.assertTrue(json.loads(same.stdout)["equal"])

    def test_missing_manifest_is_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.run_tool("show", tmp)
            self.assertEqual(result.returncode, 3)
            self.assertEqual(json.loads(result.stdout)["error"], "uncommitted")
