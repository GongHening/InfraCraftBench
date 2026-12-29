# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import importlib.util
import sys
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parent


def load(name, relative):
    spec = importlib.util.spec_from_file_location(name, HERE.parent / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


flat = load("osprey_flat", "osprey/flat.py")


class FlatLayoutTest(unittest.TestCase):
    def test_offsets_are_aligned(self):
        layout = flat.FlatLayout.from_shapes([("a", (3,)), ("b", (64, 2)), ("c", (5, 5)), ("d", (1,))])
        for entry in layout.entries:
            self.assertEqual(entry.offset % flat.ALIGN, 0, entry)
        self.assertEqual(layout.total % flat.ALIGN, 0)

    def test_entries_do_not_overlap(self):
        layout = flat.FlatLayout.from_shapes([("a", (100,)), ("b", (7, 9)), ("c", (64,))])
        for left, right in zip(layout.entries, layout.entries[1:]):
            self.assertLessEqual(left.end, right.offset)
        self.assertLessEqual(layout.entries[-1].end, layout.total)

    def test_describe_lists_every_parameter(self):
        layout = flat.FlatLayout.from_shapes([("x", (2, 3)), ("y", (4,))])
        self.assertEqual([row[0] for row in layout.describe()["entries"]], ["x", "y"])
        self.assertEqual(len(layout.digest()), 64)

    def test_partition_even_split(self):
        self.assertEqual(flat.partition(1024, 4), [(0, 256), (256, 512), (512, 768), (768, 1024)])


if __name__ == "__main__":
    unittest.main()
