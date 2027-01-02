# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from trainkit import ckptfs as layout


def fake_checkpoint(root: Path, step: int, corrupt: bool = False) -> None:
    staging = root / f".staging-{step}-a"
    staging.mkdir(parents=True)
    files = []
    for name in layout.FILES:
        data = f"{name}:{step}".encode()
        if name == "extra.json":
            data = json.dumps({"world_size": 4, "rank_states": [{"rank": i} for i in range(4)]}).encode()
        (staging / name).write_bytes(data)
        files.append({"path": name, "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)})
    manifest = {"format": layout.FORMAT, "job": "j", "step": step, "world_size": 4, "attempt_id": "a",
                "files": files}
    final = layout.publish(staging, root, step, manifest)
    if corrupt:
        (final / "extra.json").write_bytes(b"tampered")


class LayoutTest(unittest.TestCase):
    def test_latest_valid_skips_corrupt_newest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "job"
            root.mkdir()
            fake_checkpoint(root, 24)
            fake_checkpoint(root, 49, corrupt=True)
            step, manifest = layout.latest_valid(root)
            self.assertEqual(step, 24)
            self.assertEqual(manifest["world_size"], 4)

    def test_retention_keeps_newest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "job"
            root.mkdir()
            for step in (24, 49, 74, 99):
                fake_checkpoint(root, step)
            (root / ".staging-124-b").mkdir()
            removed = layout.retain(root, 2)
            self.assertEqual(removed, [24, 49])
            self.assertEqual(layout.committed(root), [74, 99])
            self.assertFalse((root / ".staging-124-b").exists())

    def test_manifest_must_match_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "job"
            root.mkdir()
            fake_checkpoint(root, 24)
            manifest = json.loads((root / "24" / "manifest.json").read_text())
            manifest["step"] = 25
            (root / "24" / "manifest.json").write_text(json.dumps(manifest))
            self.assertIsNone(layout.latest_valid(root))


if __name__ == "__main__":
    unittest.main()
