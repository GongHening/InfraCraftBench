# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Chunked blob codec: header validation, digest and (with torch) tensor round trip."""
import array
import hashlib
import unittest

from common import have_torch
import blobcodec


def header_for(blob, tensors):
    chunks = [blob[i:i + blobcodec.CHUNK_BYTES] for i in range(0, len(blob), blobcodec.CHUNK_BYTES)] or [b""]
    header = {"format": blobcodec.FORMAT, "tensors": tensors, "total_bytes": len(blob),
              "chunk_bytes": blobcodec.CHUNK_BYTES, "tensor_sha256": "0" * 64,
              "chunks": [{"index": i, "bytes": len(c), "sha256": hashlib.sha256(c).hexdigest()} for i, c in enumerate(chunks)]}
    header["tensor_sha256"] = blobcodec.digest_from_blob(header, blob)
    return header, chunks


class BlobTests(unittest.TestCase):
    def test_pure_join(self):
        blob = array.array("f", [float(i) for i in range(1100000)]).tobytes()
        header, chunks = header_for(blob, [{"name": "w", "dtype": "float32", "shape": [1100000], "offset": 0, "nbytes": len(blob)}])
        self.assertEqual(len(chunks), 2)
        self.assertEqual(blobcodec.join_chunks(header, chunks), blob)
        with self.assertRaises(ValueError):
            blobcodec.join_chunks(header, [chunks[0], chunks[1][:-1] + b"\x01"])

    def test_keys(self):
        self.assertEqual(blobcodec.shard_key("j-abc", 42, 3), "jobs/j-abc/versions/0000000000000000042/shard-0003")
        self.assertEqual(blobcodec.manifest_key("j-abc", (1 << 63) - 1), "jobs/j-abc/versions/9223372036854775807/manifest.json")
        self.assertLess(blobcodec.version_prefix("j", 9), blobcodec.version_prefix("j", 10))

    @unittest.skipUnless(have_torch(), "torch/safetensors not installed")
    def test_tensor_roundtrip_matches_digest(self):
        import torch
        from state import tensor_digest
        tensors = {"b": torch.arange(10, dtype=torch.int64), "a": torch.randn(1200, 1000, generator=torch.Generator().manual_seed(1))}
        header, chunks = blobcodec.encode(tensors)
        self.assertEqual(header["tensor_sha256"], tensor_digest(tensors))
        decoded = blobcodec.decode(header, chunks)
        self.assertEqual(tensor_digest(decoded), tensor_digest(tensors))


if __name__ == "__main__":
    unittest.main()
