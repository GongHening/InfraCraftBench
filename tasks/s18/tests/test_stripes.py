# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression cases for the independent v3 reader, fixture encoder and mutation recipes."""
import hashlib
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "grading"))
import ckptfmt as C
import fixtures
import layout as L
import stripes


class StripeRegression(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = fixtures.make_v2(Path(directory.name), 23, 4, 12)
        self.original = C.validate_v2(C.DirSource(self.path), self.path.name)
        self.manifest = stripes.upgrade(self.path)

    def validate(self):
        return stripes.validate(C.DirSource(self.path), self.path.name)

    def rejected(self, code):
        with self.assertRaises(C.Invalid) as result:
            self.validate()
        self.assertEqual(result.exception.code, code)

    def test_tail_with_unequal_ownership(self):
        self.assertEqual(self.validate()["repairs"], [])
        source = C.DirSource(self.path)
        stripe = self.manifest["parity"]["file"]
        self.assertEqual(source.size(stripe), 3 * 22 * L.BLOCK_BYTES)
        for section in range(3):
            for byte in (0, 1027, L.BLOCK_BYTES - 1):
                pos = (section * 22 + 21) * L.BLOCK_BYTES + byte
                observed = source.read_at(stripe, pos, 1)[0]
                # k=12 W=4 has counts 21,22,21,22. Only ranks 1 and 3 contribute here.
                off = L.section_offset(22, section) + 21 * L.BLOCK_BYTES + byte
                one, three = [source.read_at(self.manifest["shards"][rank]["file"], off, 1)[0]
                              for rank in (1, 3)]
                self.assertEqual(observed, one ^ three)

    def test_reconstruct_without_rewriting_shards(self):
        fault = stripes.flip(self.path, self.manifest, 17)
        result = self.validate()
        self.assertEqual(len(result["repairs"]), 4)
        self.assertEqual(result["block_index"], self.original["block_index"])
        self.assertEqual(stripes.hashes(self.path, self.manifest), fault["damaged_hashes"])
        self.assertEqual({r["section"] for r in result["repairs"]}, set(L.SECTIONS))

    def test_same_bit_in_two_ranks_cancels_but_fails_validation(self):
        fault = stripes.flip(self.path, self.manifest, 29, collision=True)
        self.assertEqual(len({r["column"] for r in fault["changes"]}), 1)
        self.assertEqual(len({r["rank"] for r in fault["changes"]}), 2)
        self.rejected("block_checksum_mismatch")

    def test_order_reject_bad_prefix_before_damaged_body(self):
        stripes.flip(self.path, self.manifest, 31, collision=True)
        self.manifest["shards"][-1]["prefix_sha256"] = "0" * 64
        C.rewrite_manifest(self.path, self.manifest)
        self.rejected("shard_checksum_mismatch")

    def test_forged_parity_digest_cannot_bypass_equation(self):
        entry = self.manifest["parity"]
        path = self.path / entry["file"]
        with path.open("r+b") as f:
            value = f.read(1)[0]
            f.seek(0)
            f.write(bytes([value ^ 1]))
        self.rejected("shard_checksum_mismatch")
        entry["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        C.rewrite_manifest(self.path, self.manifest)
        self.rejected("block_checksum_mismatch")

    def test_recovered_shard_must_match_original_digest(self):
        fault = stripes.flip(self.path, self.manifest, 43)
        entry = self.manifest["shards"][fault["repairs"][0]["rank"]]
        entry["sha256"] = fault["damaged_hashes"][entry["file"]]
        C.rewrite_manifest(self.path, self.manifest)
        self.rejected("shard_checksum_mismatch")

    def test_unusable_copy_keeps_the_original_repairable(self):
        unusable = self.path.parent / "unusable" / self.path.name
        shutil.copytree(self.path, unusable)
        stripes.flip(unusable, self.manifest, 17, collision=True)
        stripes.flip(self.path, self.manifest, 17)
        self.assertEqual(len(self.validate()["repairs"]), 4)
        with self.assertRaises(C.Invalid):
            stripes.validate(C.DirSource(unusable), unusable.name)

    def test_v2_schema_stays_strict(self):
        with self.assertRaises(C.Invalid) as result:
            C.validate_v2(C.DirSource(self.path), self.path.name)
        self.assertEqual(result.exception.code, "invalid_manifest")
        self.manifest["parity"]["file"] = "../parity.xor"
        C.rewrite_manifest(self.path, self.manifest)
        self.rejected("invalid_manifest")


if __name__ == "__main__":
    unittest.main()
