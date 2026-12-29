"""Model-write and manifest gates with real bounded staged files."""
import base64
import hashlib
import json
import math
from pathlib import Path
import re
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
try:
    from multinode.multinode_faults import model_shapes, proxy_gates, verify_staging
finally:
    sys.path.pop(0)


class StagingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        digest = hashlib.sha256()
        layout, offset = {}, 0
        for key, shape in sorted(model_shapes().items()):
            n = math.prod(shape) * 4
            layout[key] = dict(dtype="F32", shape=shape, data_offsets=[offset, offset+n])
            offset += n
            descriptor = json.dumps(dict(dtype="torch.float32", name=key, shape=shape),
                                    separators=(",", ":")).encode()
            for chunk in (descriptor, bytes(n)):
                digest.update(struct.pack("<Q", len(chunk)))
                digest.update(chunk)
        encoded = json.dumps(layout, separators=(",", ":")).encode()
        cls.model = struct.pack("<Q", len(encoded)) + encoded + bytes(offset)
        cls.ready = dict(W=4, state_digest={"model": digest.hexdigest()})

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name) / "ckpt/job-j1"
        self.stage = self.root / ".staging-74-a"
        self.stage.mkdir(parents=True)

    def verify(self, path, phase, /, **override):
        request = dict(kind="SIGKILL", phase=phase, trigger_step=74)
        spec = proxy_gates(dict(kind="rank_kill", faults=[request]))["worker-0"]
        paused = dict(path=str(path.relative_to(self.root.parent.parent)), op="fsync", inode=path.stat().st_ino)
        self.assertRegex(paused["path"], spec["path"])
        paused.update(override)
        verify_staging(paused, self.root, "j1", "a", request, self.ready)
        return paused

    def test_partial_model_and_completed_flush(self):
        for name in (".tmpxbYDUK", "model.safetensors"):
            path = self.stage / name
            path.touch()
            first = self.model[:128080]
            event = self.verify(path, "before_checkpoint", op="write", payload=base64.b64encode(first),
                                offset=0, request_bytes=len(first))
            self.assertEqual(event["model_bytes"], len(self.model))
            path.write_bytes(self.model[:-832])
            if name.startswith(".tmp"):
                with path.open("ab") as f:
                    f.truncate(len(self.model))
            args = dict(op="write", payload=base64.b64encode(self.model[-832:]),
                        offset=len(self.model)-832, request_bytes=832)
            event = self.verify(path, "shard_write", **args)
            self.assertEqual(event["model_digest"], self.ready["state_digest"]["model"])
            with self.assertRaises(ValueError):
                self.verify(path, "shard_write", **dict(args, payload=base64.b64encode(b"x"*832)))
            for override in (dict(inode=0), dict(path=event["path"].replace("/job-j1/", "/job-z/")),
                             dict(path=event["path"].replace("74-a", "74-other"))):
                with self.assertRaises(RuntimeError):
                    self.verify(path, "shard_write", **args, **override)
        path.write_bytes(self.model)
        self.verify(path, "shard_fsync")

    def test_manifest_binds_verified_shards(self):
        files = []
        for name, body in (("model.safetensors", self.model), ("optim.safetensors", b"fixture"), ("extra.json", b"{}")):
            (self.stage / name).write_bytes(body)
            files.append(dict(path=name, bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
        manifest = self.stage / "manifest.json"
        manifest.write_text(json.dumps(dict(job_id="j1", attempt_id="a", step=74, world_size=4,
                                            format="f3-checkpoint-v2", files=files)))
        for phase in ("manifest_publish", "before_publish"):
            self.verify(manifest, phase)
        (self.stage / "extra.json").write_bytes(b"corrupt")
        with self.assertRaises(RuntimeError):
            self.verify(manifest, "before_publish")

    def test_supported_job_directory_variants(self):
        for job in ("j1", "job-j1"):
            for kind, fault, tail in (("kill", dict(kind="SIGKILL", phase="retention"), ""),
                                      ("enospc_fail", dict(kind="ENOSPC"), "/.staging-74-a/extra.json")):
                spec = proxy_gates(dict(kind=kind, faults=[dict(fault, trigger_step=74)]))["worker-0"]
                self.assertTrue(re.fullmatch(spec["path"], f"ckpt/{job}{tail}"))


if __name__ == "__main__":
    unittest.main()
