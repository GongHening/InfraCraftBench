# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reads through the public v3 format, including damage across resharding boundaries."""
from pathlib import Path
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from checkpoints import expected_digests, flipped, section_digests, write_checkpoint
from osprey_format import parity, shards
from osprey_format.common import Invalid, sha_file
from osprey_format.layout import BYTES, SECTIONS, ownership, read_plan
from tools.inspectlib.cli import run


class ParityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.directory = Path(tmp.name) / "step-00000002"
        cls.manifest = write_checkpoint(cls.directory, protected=True)

    def damage(self, rank, section, local):
        shard = self.manifest["shards"][rank]
        count = shard["block_count"]
        return flipped(self.directory / shard["file"], 128 + 96 * count + (section * count + local) * BYTES)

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
        entries, digests = self.manifest["shards"], expected_digests()
        repairs = [dict(section="params", rank=0, block=1),
                   dict(section="params", rank=2, block=entries[2]["first_block"]),
                   dict(section="exp_avg_sq", rank=1, block=entries[1]["first_block"])]
        with self.damage(0, 0, 1), self.damage(2, 0, 0), self.damage(1, 2, 0):
            source = self.directory / entries[0]["file"]
            before = sha_file(source)
            info, status = run(["show", str(self.directory)])
            self.assertEqual(status, 0)
            self.assertEqual(info["repairs"], repairs)
            self.assertEqual(info["digests"], digests)
            self.assertEqual(info["parity"], self.manifest["parity"])
            self.assertEqual(run(["verify", str(self.directory)]), (dict(valid=True, format=parity.FORMAT), 0))
            plan, status = run(["plan", str(self.directory), "--world-size", "3"])
            self.assertEqual(status, 0)
            self.assertEqual(plan, dict(read_plan(self.manifest, 3), repairs=repairs))
            restored = (part for rank in range(3) for part in
                        shards.blocks(self.directory, self.manifest, *ownership(plan["num_blocks"], 3, rank)))
            self.assertEqual(section_digests(restored), digests)
            self.assertEqual(sha_file(source), before)

    def assert_invalid(self, code, manifest):
        with self.assertRaises(Invalid) as raised:
            shards.inspect(self.directory, manifest, detailed=False)
        self.assertEqual(raised.exception.code, code)

    def test_double_erasure_precedes_final_file_hash(self):
        with self.damage(0, 1, 0), self.damage(3, 1, 0):
            self.assert_invalid("block_checksum_mismatch", self.manifest)

    def test_prefix_and_parity_are_not_repairable(self):
        with flipped(self.directory / self.manifest["shards"][0]["file"], 128):
            self.assert_invalid("shard_checksum_mismatch", self.manifest)
        path = self.directory / self.manifest["parity"]["file"]
        with flipped(path, 0):
            self.assert_invalid("shard_checksum_mismatch", self.manifest)
            changed = dict(self.manifest, parity=dict(self.manifest["parity"], sha256=sha_file(path)))
            self.assert_invalid("block_checksum_mismatch", changed)

    def test_reconstructed_shard_still_needs_whole_file_sha(self):
        entries = self.manifest["shards"].copy()
        entries[1] = dict(entries[1], sha256="0" * 64)
        with self.damage(1, 0, 0):
            self.assert_invalid("shard_checksum_mismatch", dict(self.manifest, shards=entries))
