# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from test_checkpoint_layout import fake_checkpoint
from trainkit import ckptfs as layout


class DamageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "job"
        self.root.mkdir()

    def write(self, *steps, corrupt=False):
        for step in steps:
            fake_checkpoint(self.root, step, corrupt)

    def test_damaged_checkpoints_displace_nothing(self):
        self.write(4, 9)
        self.write(14, 19, 24, corrupt=True)
        self.assertEqual(layout.latest_valid(self.root, "j")[0], 9)
        self.write(14)  # The job repeats the step and replaces the directory.
        self.assertEqual(layout.latest_valid(self.root, "j")[0], 14)
        self.assertEqual(layout.retain(self.root, 2, "j", {14}), [4, 19, 24])
        self.assertEqual(sorted(path.name for path in self.root.iterdir()), ["14", "9"])

    def test_any_damage_of_the_manifest_is_detected(self):
        self.write(4)
        path = self.root / "4" / "manifest.json"
        intact = path.read_bytes()
        manifest = json.loads(intact)
        damaged = [intact[:-1], b"", b"\xff" + intact, b"null", b"[]", b"{}"]
        for key, value in (("step", 5), ("step", "4"), ("job", "k"), ("format", "s20"), ("files", None),
                           ("files", manifest["files"][:2]), ("files", manifest["files"] + manifest["files"][:1]),
                           ("files", [dict(entry, bytes=entry["bytes"] + 1) for entry in manifest["files"]])):
            damaged.append(json.dumps({**manifest, key: value}).encode())
        for key in manifest:
            damaged.append(json.dumps({k: v for k, v in manifest.items() if k != key}).encode())
        for data in damaged:
            path.write_bytes(data)
            self.assertIsNone(layout.latest_valid(self.root, "j"), data)
        path.write_bytes(intact)
        self.assertEqual(layout.latest_valid(self.root, "j"), (4, manifest))

    def test_manifest_must_describe_the_writing_world(self):
        self.write(4, 9)
        newer = self.root / "9" / "manifest.json"
        manifest = json.loads(newer.read_bytes())
        for world in (0, 2, 4.0, True):
            newer.write_text(json.dumps(dict(manifest, world_size=world)))
            self.assertEqual(layout.latest_valid(self.root, "j")[0], 4)
        self.assertEqual(layout.retain(self.root, 1, "j"), [9])
        self.write(9)
        self.assertEqual(layout.latest_valid(self.root, "j")[0], 9)

    def test_an_io_error_is_no_damage(self):
        self.write(4)
        with mock.patch.object(Path, "read_bytes", side_effect=OSError(5, "Input/output error")):
            for use in (lambda: layout.latest_valid(self.root, "j"), lambda: layout.retain(self.root, 1, "j")):
                with self.assertRaises(OSError):
                    use()
        self.assertEqual(layout.latest_valid(self.root, "j")[0], 4)


if __name__ == "__main__":
    unittest.main()
