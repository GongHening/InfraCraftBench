# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small counterexamples for the independent same-term retirement checks."""
import unittest

if __package__:
    from .replica_aba import REPLICATED, Violation, check_cut, receipts
else:
    from replica_aba import REPLICATED, Violation, check_cut, receipts


class RetirementTest(unittest.TestCase):
    def test_receipts_require_actual_issuer_time_cycle_and_success(self):
        event = {"time": 7, "source": "meta-b", "target": "c02", "background": False,
                 "replica_delete": "/v1/chunks/19/0", "status": 204, "epoch": "3", "cycle": "9"}

        def read(*events):
            return receipts(events, 6, "meta-b", "3", "19", 9, {("c02", 0)})

        self.assertEqual(read(event)[("c02", 0)], event)
        for bad in ({"time": 5}, {"source": "core"}, {"target": "c01"}, {"status": 409}):
            self.assertIsNone(read({**event, **bad}))
        for bad in ({"epoch": "4"}, {"cycle": None}, {"cycle": "0"}, {"background": True}):
            with self.assertRaises(Violation):
                read({**event, **bad})

    def test_correct_bytes_with_old_cycle_cannot_count(self):
        nodes = {name: {"rack": rack} for name, rack in zip(("a", "b", "c"), ("r1", "r2", "r3"))}
        entry = {"object_id": "19", "version": "2", "data": b"payload"}
        layout = {"state": REPLICATED, "live": True, "version": "2", "size": "7",
                  "pending_stripes": [], "stripes": [], "replica_cycle": 12,
                  "chunks": [{"index": i, "replicas": [{"node": n} for n in nodes]} for i in (0, 1)]}
        row = {"cluster": {"meta-b": {"status": 200, "body": {"role": "primary", "meta_epoch": "3"}}},
               "views": {"19": layout}, "invalid": [],
               "containers": [{"node": n, "identity": ("r", 19, i), "object_size": 7,
                               "header_version": 2, "replica_cycle": 12} for n in nodes for i in (0, 1)]}

        def inspect():
            return check_cut(row, entry, nodes, "meta-b", "3", REPLICATED, 12)

        self.assertEqual(len(inspect()[2]), 6)
        row["containers"][0]["replica_cycle"] = 9
        with self.assertRaises(Violation):
            inspect()
        row["containers"][0]["replica_cycle"] = 12
        row["containers"].append(row["containers"][0].copy())
        with self.assertRaises(Violation):
            inspect()
        row["containers"].pop()
        row["cluster"]["meta-b"]["body"]["meta_epoch"] = "4"
        with self.assertRaises(Violation):
            inspect()


if __name__ == "__main__":
    unittest.main()
