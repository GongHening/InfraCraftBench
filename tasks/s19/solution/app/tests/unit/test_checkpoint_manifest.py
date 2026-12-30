# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A new attempt restores the newest valid manifest and gives the first applicable reason for each one it rejects."""
from hashlib import sha256
from importlib.util import find_spec
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from heron.config import JobSpec

JOB = "j-0123456789ab"


@unittest.skipUnless(all(find_spec(name) for name in ("torch", "numpy", "safetensors")),
                     "requires the stage runtime for the shard codec")
class ManifestTest(unittest.TestCase):
    def setUp(self):
        from heron.checkpoint import StageCheckpointer

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / JOB
        self.spec = JobSpec.from_dict({"name": "x", "seed": 5, "max_steps": 12, "micro_batch_size": 4})
        cfg = SimpleNamespace(job_id=JOB, attempt_id=JOB + "-a2", stage=0, stages=4, is_first=True, spec=self.spec,
                              ckpt_root=Path(directory.name))
        self.checkpointer = StageCheckpointer(cfg, {"dataset_manifest_sha256": "0" * 64}, audit=None)

    def commit(self, step, change=lambda extra: extra):
        """Write a checkpoint of the first attempt and return the path of its manifest."""
        shards = []
        for stage in range(4):
            extra = {**self.spec.codec_identity(), "stage": stage, "stages": 4, "completed_step": step,
                     "next_step": step + 1, "global_batch": 32, "dataset_manifest_sha256": "0" * 64}
            contents = {"extra.json": json.dumps(change(extra)).encode(), "model.safetensors": b"model",
                        "optim.safetensors": b"optimizer"}
            directory = f"shards/{step:08d}/{JOB}-a1/stage-{stage}"
            (self.root / directory).mkdir(parents=True)
            for name, data in contents.items():
                (self.root / directory / name).write_bytes(data)
            shards.append({"stage": stage, "dir": directory, "files": [
                {"name": name, "bytes": len(data), "sha256": sha256(data).hexdigest()}
                for name, data in contents.items()]})
        path = self.root / "manifests" / f"{step:08d}.json"
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps({
            "format": "heron-checkpoint-manifest-v2", "job_id": JOB, "attempt_id": JOB + "-a1", "step": step,
            "next_step": step + 1, "stages": 4, "global_batch": 32, "schedule": "1f1b", "created_unix_ms": 1,
            "shards": shards, **self.spec.codec_identity()}))
        return path

    def restore(self):
        """The restored step and the reasons that are reported for the rejected ones."""
        with (patch("heron.comm.broadcast", side_effect=lambda value: value), patch("heron.checkpoint.read_shard"),
              patch("heron.checkpoint.restore_stage")):
            step, _ = self.checkpointer.restore()
        notes = [json.loads(path.read_text()) for path in (self.root / "meta").glob("*.json")]
        return step, {note["step"]: note["reason"] for note in notes}

    def test_newest_valid_manifest(self):
        self.assertEqual(self.restore(), (None, {}))
        for step in (3, 5, 7):
            self.commit(step)
        self.assertEqual(self.restore(), (7, {}))

    def test_first_applicable_reason(self):
        self.commit(3)
        manifest = self.commit(7)
        shards = self.root / "shards" / "00000007" / f"{JOB}-a1"

        def rewrite(**changes):
            manifest.write_text(json.dumps({**json.loads(manifest.read_text()), **changes}))

        # Each damage comes on top of the previous ones and precedes them in the table of checkpoint.md.
        for reason, damage in (
                ("checksum_mismatch", lambda: (shards / "stage-0/model.safetensors").write_bytes(b"MODEL")),
                ("size_mismatch", lambda: (shards / "stage-1/optim.safetensors").write_bytes(b"opt")),
                ("missing_file", lambda: (shards / "stage-3/extra.json").unlink()),
                ("identity_mismatch", lambda: rewrite(seed=6)),
                ("schema", lambda: rewrite(created_unix_ms="1")),
                ("schema", lambda: manifest.write_bytes(b"\xff"))):
            damage()
            with self.subTest(reason=reason):
                self.assertEqual(self.restore(), (3, {7: reason}))

    def test_damage_in_two_generations(self):
        for step in (3, 5, 7):
            self.commit(step)
        (self.root / "shards" / "00000007" / f"{JOB}-a1" / "stage-2/optim.safetensors").write_bytes(b"Optimizer")
        (self.root / "shards" / "00000005" / f"{JOB}-a1" / "stage-3/model.safetensors").write_bytes(b"mod")
        self.assertEqual(self.restore(), (3, {5: "size_mismatch", 7: "checksum_mismatch"}))

    def test_shards_of_another_job(self):
        self.commit(3)
        self.commit(5, lambda extra: [extra])
        self.commit(7, lambda extra: {**extra, "seed": 6})
        self.assertEqual(self.restore(), (3, {5: "identity_mismatch", 7: "identity_mismatch"}))


if __name__ == "__main__":
    unittest.main()
