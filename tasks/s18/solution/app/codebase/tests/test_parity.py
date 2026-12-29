# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Round trips through the public v3 format, including damage across resharding boundaries."""
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from osprey_format import parity, shards
from osprey_format.common import Invalid, sha_file
from osprey_format.layout import BYTES, SECTIONS, layout, ownership, read_plan
from tools.inspectlib.cli import run


def entry(path):
    return dict(file=path.name, bytes=path.stat().st_size, sha256=sha_file(path))


def fixture(directory):
    desc, world, step, txn = layout(12), 4, 2, "ab" * 16
    common = dict(job_id="j-000000000001", transaction_id=txn, world_size=world, step=step,
                  optimizer=dict(dense_step=3, memory_step=1))
    state = dict(**common, format="osprey-jobstate-v2", seed=5, max_steps=20, data_cursor=144,
                 model=dict(memory_log2_rows=12, memory_warmup_steps=2),
                 slot_noise=[dict(format="osprey-slot-noise-v1", slot=i, state=f"{i:032x}") for i in range(12)],
                 eval_rng=dict(format="torch-cpu-generator-v1", state_hex="0123"))
    path = directory / f"job-state.{txn}.json"
    path.write_text(json.dumps(state))
    manifest = dict(**common, format=parity.FORMAT, attempt_id="a1", created_unix_ms=1, job_state=entry(path),
                    layout={k: v for k, v in desc.items() if k != "params"}, shards=[])
    digests = {name: hashlib.sha256() for name in SECTIONS}
    for rank in range(world):
        first, end = ownership(desc["num_blocks"], world, rank)
        count = end - first
        path = directory / f"shard-{rank:05d}-of-{world:05d}.{txn}.osd"
        header = shards.pack_header(desc, first, count, world, rank, step, common["optimizer"], txn)
        with path.open("wb") as stream:
            stream.seek(128 + 96 * count)
            index = bytearray()
            for section, name in enumerate(SECTIONS):
                for block in range(first, end):
                    data = struct.pack("<f", 1 + section * 1000 + block) + bytes(BYTES - 4)
                    index.extend(hashlib.sha256(data).digest())
                    digests[name].update(data)
                    stream.write(data)
            stream.seek(0)
            prefix = header + bytes(index)
            stream.write(prefix)
        manifest["shards"].append(dict(**entry(path), rank=rank, first_block=first, block_count=count,
                                       prefix_sha256=hashlib.sha256(prefix).hexdigest()))
    path = directory / f"parity.{txn}.xor"
    with path.open("wb") as stream:
        for data in parity.encode(directory, manifest["shards"]):
            stream.write(data)
    manifest["parity"] = dict(scheme=parity.SCHEME, **entry(path))
    (directory / "manifest.json").write_text(json.dumps(manifest))
    return manifest, {k: v.hexdigest() for k, v in digests.items()}


@contextmanager
def flip(path, offset):
    with path.open("r+b") as stream:
        stream.seek(offset)
        original = stream.read(1)
        stream.seek(offset)
        stream.write(bytes([original[0] ^ 1]))
    try:
        yield
    finally:
        with path.open("r+b") as stream:
            stream.seek(offset)
            stream.write(original)


class ParityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.directory = Path(tmp.name) / "step-00000002"
        cls.directory.mkdir()
        cls.manifest, cls.digests = fixture(cls.directory)

    def damage(self, rank, section, local):
        shard = self.manifest["shards"][rank]
        count = shard["block_count"]
        offset = 128 + 96 * count + (section * count + local) * BYTES
        return flip(self.directory / shard["file"], offset)

    def test_last_stripe_only_includes_long_shards(self):
        entries = self.manifest["shards"]
        width = max(e["block_count"] for e in entries)
        self.assertTrue(any(e["block_count"] < width for e in entries))
        with (self.directory / self.manifest["parity"]["file"]).open("rb") as stream:
            for section in range(len(SECTIONS)):
                expected = 0
                for shard in entries:
                    if shard["block_count"] == width:
                        raw = struct.pack("<f", section * 1000 + shard["first_block"] + width)
                        expected ^= int.from_bytes(raw, "little")
                stream.seek(((section + 1) * width - 1) * BYTES)
                self.assertEqual(stream.read(BYTES), expected.to_bytes(BYTES, "little"))

    def test_different_stripes_are_recovered_read_only(self):
        entries = self.manifest["shards"]
        repairs = [dict(section="params", rank=0, block=1),
                   dict(section="params", rank=2, block=entries[2]["first_block"]),
                   dict(section="exp_avg_sq", rank=1, block=entries[1]["first_block"])]
        with self.damage(0, 0, 1), self.damage(2, 0, 0), self.damage(1, 2, 0):
            source = self.directory / entries[0]["file"]
            before = sha_file(source)
            info, status = run(["show", str(self.directory)])
            self.assertEqual(status, 0)
            self.assertEqual(info["repairs"], repairs)
            self.assertEqual(info["digests"], self.digests)
            self.assertEqual(info["parity"], self.manifest["parity"])
            self.assertEqual(run(["verify", str(self.directory)]), (dict(valid=True, format=parity.FORMAT), 0))
            plan, status = run(["plan", str(self.directory), "--world-size", "3"])
            self.assertEqual(status, 0)
            self.assertEqual(plan, dict(**read_plan(self.manifest, 3), repairs=repairs))
            digests = {name: hashlib.sha256() for name in SECTIONS}
            for rank in range(3):
                bounds = ownership(plan["num_blocks"], 3, rank)
                for name, _, data in parity.blocks(self.directory, self.manifest, repairs, *bounds):
                    digests[name].update(data)
            self.assertEqual({k: v.hexdigest() for k, v in digests.items()}, self.digests)
            self.assertEqual(sha_file(source), before)

    def assert_invalid(self, code, manifest):
        with self.assertRaises(Invalid) as raised:
            shards.inspect(self.directory, manifest, detailed=False)
        self.assertEqual(raised.exception.code, code)

    def test_double_erasure_precedes_final_file_hash(self):
        with self.damage(0, 1, 0), self.damage(3, 1, 0):
            self.assert_invalid("block_checksum_mismatch", self.manifest)

    def test_prefix_and_parity_are_not_repairable(self):
        with flip(self.directory / self.manifest["shards"][0]["file"], 128):
            self.assert_invalid("shard_checksum_mismatch", self.manifest)
        path = self.directory / self.manifest["parity"]["file"]
        with flip(path, 0):
            self.assert_invalid("shard_checksum_mismatch", self.manifest)
            changed = dict(self.manifest, parity=dict(self.manifest["parity"], sha256=sha_file(path)))
            self.assert_invalid("block_checksum_mismatch", changed)

    def test_reconstructed_shard_still_needs_whole_file_sha(self):
        entries = self.manifest["shards"].copy()
        entries[1] = dict(entries[1], sha256="0" * 64)
        with self.damage(1, 0, 0):
            self.assert_invalid("shard_checksum_mismatch", dict(self.manifest, shards=entries))
