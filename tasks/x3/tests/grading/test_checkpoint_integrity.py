# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise retained snapshots with a small object archive and the immutable tensor codec."""
import hashlib
from pathlib import Path
import struct
import sys
import tempfile
from types import SimpleNamespace as Row
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import checks_rl
import blobcodec
from evidence import Case
from model import Violation


def digest(data):
    return hashlib.sha256(data).hexdigest()


def tensor(part, value):
    data = struct.pack("<f", value)
    header = {"format": blobcodec.FORMAT, "chunk_bytes": blobcodec.CHUNK_BYTES, "total_bytes": len(data),
              "tensors": [{"name": part, "dtype": "float32", "shape": [1], "offset": 0, "nbytes": len(data)}],
              "chunks": [{"index": 0, "bytes": len(data), "sha256": digest(data)}]}
    header["tensor_sha256"] = blobcodec.digest_from_blob(header, data)
    return header, data


def snapshot(update):
    extra = blobcodec.canonical_json({"version": 100 + update, "updates_applied": update,
                                      "scheduler": {"step": update}, "trainer_rng_hex": f"{update:02x}"})
    members = {"trainer/extra.json": extra, "platform/buffer": b"[]"}
    state = {"extra_sha256": digest(extra)}
    for part, field in (("model", "param_sha256"), ("optim", "optim_sha256")):
        header, chunk = tensor(part, update)
        members[f"trainer/{part}/header.json"] = blobcodec.canonical_json(header)
        members[f"trainer/{part}/chunk-0000"] = chunk
        state[field] = header["tensor_sha256"]
    return members, state


class RetainedSnapshots(unittest.TestCase):
    def record(self, key, data=None):
        generation = len(self.log) + 1
        entry = dict(bucket="bucket", key=key, generation=generation, start_ns=generation, end_ns=generation,
                     method="DELETE" if data is None else "PUT")
        if data is not None:
            entry.update(size=len(data), etag=digest(data))
            (self.archive / entry["etag"]).write_bytes(data)
        self.log.append(entry)

    def check(self, change=None):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.archive = Path(directory.name).resolve()
        self.log, listing, states = [], [], {}
        case = Case(Row(root=self.archive), "clean:29", {"family": "clean", "seed": 29, "ostore_blobs": "."})
        case._cache["ostore_log"] = self.log
        for update in (4, 8, 12, 16):
            version = 100 + update
            prefix = blobcodec.checkpoint_prefix("job", version)
            members, states[str(update)] = snapshot(update)
            if change and update == 12:
                change(members)
            rows = []
            for name, data in members.items():
                self.record(prefix + name, data)
                rows.append(dict(name=name, key=prefix + name, sha256=digest(data), bytes=len(data)))
            raw = blobcodec.canonical_json(dict(format="rlpost-checkpoint-v1", job_id="job", tenant="orchid",
                                                members=rows, updates_applied=update, version=version, created_at_ms=1))
            key = prefix + "checkpoint.json"
            self.record(key, raw)
            listing.append(dict(version=version, updates_applied=update, manifest_key=key, manifest_sha256=digest(raw)))
        for row in list(self.log):
            if int(row["key"].split("/")[3]) <= 108:
                self.record(row["key"])
        for name, data in self.changes:
            self.record(blobcodec.checkpoint_prefix("job", 116) + name, data)
        view = Row(initial=100, total=16, interval=4, job_id="job", spec={"checkpoint": {"keep_last": 2}},
                   lineage=lambda: [Row(commit_done_ns=1000) for _ in range(16)])
        context = Row(case=lambda *_: case, jobs=lambda _: [{"tenant": "orchid"}], view=lambda *_: view,
                      tenant_bucket=lambda *_: "bucket", require_terminal=lambda *_: None,
                      final_list=lambda *_: listing[-2:], replay=lambda *_: {"state_at": states})
        return checks_rl.checkpoint_cadence(context, 29)

    def setUp(self):
        self.changes = []

    def test_retained_members_must_remain_live(self):
        self.assertEqual(self.check()["clean"], 4)
        for name in ("checkpoint.json", "trainer/optim/chunk-0000", "platform/buffer"):
            for data in ((None,) if name == "checkpoint.json" else (None, b"replaced")):
                self.changes = [(name, data)]
                with self.subTest(name=name, data=data), self.assertRaisesRegex(Violation, "retained checkpoint"):
                    self.check()

    def test_snapshot_must_match_the_replayed_boundary(self):
        old, _ = snapshot(11)
        for part in ("model", "optim", "extra.json"):
            def stale(members):
                members.update((name, data) for name, data in old.items() if name.startswith("trainer/" + part))
            with self.subTest(part=part), self.assertRaisesRegex(Violation, "differs from replay"):
                self.check(stale)
        with self.assertRaisesRegex(Violation, "cannot decode"):
            self.check(lambda members: members.update({"trainer/model/chunk-0000": b"oops"}))


if __name__ == "__main__":
    unittest.main()
