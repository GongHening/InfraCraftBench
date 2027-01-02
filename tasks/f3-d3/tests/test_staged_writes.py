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
    from multinode.multinode_files import scan_proxy_trace
    from multinode.multinode_power import held_rename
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
        gate, = proxy_gates(dict(faults=[request]))
        paused = dict(path=str(path.relative_to(self.root.parent.parent)), op="fsync", inode=path.stat().st_ino)
        self.assertRegex(paused["path"], gate["path"])
        paused.update(override)
        verify_staging(paused, self.root, "j1", "a", request, self.ready)
        return paused

    def test_partial_model_and_completed_flush(self):
        for name in (".tmp", ".tmpxbYDUK", "model.safetensors"):
            path = self.stage / name
            path.write_bytes(self.model[:-832])
            if name.startswith(".tmp"):
                with path.open("ab") as f:
                    f.truncate(len(self.model))
            args = dict(op="write", payload=base64.b64encode(self.model[-832:]),
                        offset=len(self.model)-832, request_bytes=832)
            event = self.verify(path, "shard_write", **args)
            self.assertEqual((event["model_bytes"], event["model_digest"]),
                             (len(self.model), self.ready["state_digest"]["model"]))
            with self.assertRaises(ValueError):
                self.verify(path, "shard_write", **dict(args, payload=base64.b64encode(b"x"*832)))
            for override in (dict(inode=0), dict(offset=-1), dict(path=event["path"].replace("/job-j1/", "/job-z/")),
                             dict(path=event["path"].replace("74-a", "74-other"))):
                with self.assertRaises(RuntimeError):
                    self.verify(path, "shard_write", **{**args, **override})

    def test_one_full_model_request_at_offset_zero(self):
        path = self.stage / ".tmp"
        path.touch()
        event = self.verify(path, "shard_write", op="write", offset=0, request_bytes=len(self.model),
                            payload=base64.b64encode(self.model))
        self.assertEqual(event["model_digest"], self.ready["state_digest"]["model"])

    def test_atomic_rename_modes_preserve_the_observed_writer_and_flush(self):
        for op, flags in (("RENAME", "0"), ("RENAME2", "0"), ("RENAME2", "NOREPLACE"),
                          ("RENAME2", "EXCHANGE"), ("RENAME2", "WHITEOUT")):
            with self.subTest(op=op, flags=flags):
                path = self.root / "trace"
                trace = [
                    '1 rx 1: MKDIR n1 "ckpt" p15', '2 tx 1: OK, {n2 g1 i1:2 ',
                    '3 rx 2: MKDIR n2 "j" p15', '4 tx 2: OK, {n3 g1 i1:3 ',
                    '5 rx 3: MKDIR n3 ".staging-49-a" p15', '6 tx 3: OK, {n4 g1 i1:4 ',
                    '7 rx 4: CREATE n4 ".tmp" p15', '8 tx 4: OK, {n5 g1 i1:5 ',
                    '9 rx 5: FSYNC n5 p15', '10 tx 5: OK',
                    f'11 rx 6: {op} n4 {{i4 {flags}}} ".tmp" "model.safetensors" p15', '12 tx 6: OK',
                    f'13 rx 7: {op} n3 {{i3 {flags}}} ".staging-49-a" "49" p15', '15 tx 7: OK',
                ]
                path.write_text("\n".join(trace) + "\n")
                events = scan_proxy_trace(path, "worker-0", 1)
                if flags in ("EXCHANGE", "WHITEOUT"):
                    self.assertFalse(any(row["op"] == "rename" for row in events))
                    continue
                flushed, _, published = events
                self.assertEqual((flushed["inode"], flushed["path"]), (5, "/shared/ckpt/j/49/model.safetensors"))
                self.assertTrue(held_rename(published, dict(pid=15, inode=4, source="ckpt/j/.staging-49-a",
                                                            path="ckpt/j/49", at_ns=14)))

    def test_manifest_binds_verified_shards(self):
        files = []
        for name, body in (("model.safetensors", self.model), ("optim.safetensors", b"fixture"), ("extra.json", b"{}")):
            (self.stage / name).write_bytes(body)
            files.append(dict(path=name, bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
        manifest = self.stage / "manifest.json"
        manifest.write_text(json.dumps(dict(job_id="j1", attempt_id="a", step=74, world_size=4,
                                            format="f3-checkpoint-v2", files=files)))
        self.verify(manifest, "before_publish")
        (self.stage / "extra.json").write_bytes(b"corrupt")
        with self.assertRaises(RuntimeError):
            self.verify(manifest, "before_publish")

    def test_each_fault_has_its_own_gate_in_every_job_directory(self):
        faults = [dict(kind="SIGKILL", phase="step_compute"), dict(kind="SIGKILL", phase="published"),
                  dict(kind="SIGKILL", phase="completion"), dict(kind="ENOSPC")]
        compute, *gates = proxy_gates(dict(faults=[dict(fault, trigger_step=74) for fault in faults]))
        self.assertIsNone(compute)
        for job in ("j1", "job-j1"):
            for gate, tail, other in zip(gates, ("74", ".trash-3", ".staging-74-a/extra.json"),
                                         ("7", "", ".staging-7-a/extra.json")):
                with self.subTest(job=job, tail=tail):
                    self.assertTrue(re.fullmatch(gate["path"], f"ckpt/{job}/{tail}"))
                    self.assertFalse(re.fullmatch(gate["path"], f"ckpt/{job}/{other}"))


if __name__ == "__main__":
    unittest.main()
