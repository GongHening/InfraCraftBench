# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The Python hng reference and, when built, libhng.so reproduce the golden vectors."""
import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "hng/python"))
import hng  # noqa: E402


def golden(name):
    for line in (ROOT / "hng/vectors" / name).read_text().splitlines():
        if line and not line.startswith("#"):
            model, data, values = line.split("\t")
            yield model, bytes.fromhex(data), [int(x) for x in values.split(",")]


class GoldenVectors(unittest.TestCase):
    def test_python_reference(self):
        count = 0
        for name in ("golden-v1.tsv", "golden-v2.tsv"):
            for model, data, expected in golden(name):
                self.assertEqual(hng.embed(model, data), expected, (model, data[:40]))
                count += 1
        self.assertGreaterEqual(count, 60)

    def test_wire_encoding_round_trip(self):
        v = hng.embed("hng-128-v1", b"wire encoding round trip")
        self.assertEqual(hng.decode_vector(hng.encode_vector(v)), v)
        self.assertEqual(len(hng.encode_vector(v)), 256)

    def test_models_differ(self):
        text = b"the same text under two models"
        self.assertNotEqual(hng.embed("hng-128-v1", text), hng.embed("hng-128-v2", text))

    def test_compiled_library(self):
        path = Path(os.environ.get("HNG_LIB", ROOT / ".quarry-build/lib/libhng.so"))
        if not path.is_file():
            self.fail("libhng.so not built; run build.sh --target sdk or set HNG_LIB")
        lib = hng.load_library(path)
        for name in ("golden-v1.tsv", "golden-v2.tsv"):
            for model, data, expected in golden(name):
                self.assertEqual(lib.embed(model, data), expected)
        a, b = hng.embed("hng-128-v1", b"alpha beta"), hng.embed("hng-128-v1", b"alpha gamma")
        self.assertEqual(lib.dot(a, b), hng.dot(a, b))


if __name__ == "__main__":
    unittest.main()
