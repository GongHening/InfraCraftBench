# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small regression fixtures for evidence-view decisions, without a cluster or a device."""
import unittest
from types import SimpleNamespace

from common import Violation
from view_checks import check_rows, eligible, exact


def version(doc, clock, created, removed=None):
    return SimpleNamespace(collection="kb", doc_id=doc, version=clock, labels={"kind":"guide"},
                           created_ack=created, removed=None if removed is None else (removed-1, removed),
                           spans=[(0, 3)], chunk_text=lambda _: b"abc",
                           chunk_id=lambda ordinal:f"{doc}~{clock}~{ordinal}")


class Tied:
    def vector(self, model, text):
        return [1]

    def dot(self, a, b):
        return 1


class ViewChecks(unittest.TestCase):
    def test_same_name_and_bytes_never_restore_a_member(self):
        before, after = version("a", 17, 10, 30), version("a", 19, 40)
        survivor = version("b", 9, 12)
        docs = [before, after, survivor]
        self.assertEqual(eligible(docs, 20, 21, {}), [before, survivor])
        self.assertEqual(eligible(docs, 20, 30, {}), [survivor])
        self.assertEqual(eligible(docs, 20, 45, {}), [survivor])
        self.assertEqual(eligible(docs, 44, 45, {}), [after, survivor])
        self.assertEqual(eligible(docs, 20, 45, {"doc_id_prefix":"a"}), [])

    def test_opening_membership_uses_commit_order_and_filters_before_topk(self):
        old = version("b", 999, 3)
        later = version("a", 1, 7)
        self.assertEqual(eligible([old, later], 4, 8, {}), [old])
        later.labels["kind"] = "faq"
        self.assertEqual(eligible([old, later], 8, 8, {"labels":{"kind":["guide"]}}), [old])

    def test_refill_and_exact_rank_ties(self):
        docs = [version("c", 1, 1), version("a", 1, 2, 4), version("b", 1, 3)]
        wanted = exact(Tied(), "fixture", "question", eligible(docs, 3, 10, {}), 2)
        self.assertEqual([r["doc_id"] for r in wanted], ["b", "c"])
        check_rows(wanted, wanted, "ok")
        for invalid in (wanted[:-1], list(reversed(wanted)), [wanted[0]]*2,
                        [dict(wanted[0], score="2"), wanted[1]],
                        [dict(wanted[0], doc_version="9"), wanted[1]],
                        [dict(wanted[0], rank=True), wanted[1]]):
            with self.assertRaises(Violation):
                check_rows(invalid, wanted, "bad")


if __name__ == "__main__":
    unittest.main()
