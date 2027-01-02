# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The synthetic workload generator is deterministic and produces the documented shapes."""
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "task/workload"))
import generate  # noqa: E402
sys.path.insert(0, str(ROOT / "tools"))
from public_probe import check_answer_complete, check_answer_recall, check_full_list  # noqa: E402


class AnswerEvidence(unittest.TestCase):
    def test_answer_success_includes_normal_completion(self):
        end = dict(finish_reason="length", usage=dict(prompt_tokens=8, completion_tokens=1))
        check_answer_complete(dict(end, answer="x"))
        meta, token, done = ("meta", {"citations": []}), ("token", {"index": 0, "text": "x"}), ("done", end)
        error = ("error", {"error": {"code": "UNAVAILABLE"}})
        check_answer_complete([meta, token, done], stream=True)
        for events in ([meta], [meta, error], [meta, error, done], [meta, token, ("done", {})]):
            with self.subTest(events=events), self.assertRaises(AssertionError):
                check_answer_complete(events, stream=True)
        with self.assertRaises(AssertionError):
            check_answer_complete({"answer": "x"})

    def test_complete_result_counts(self):
        rows = [dict(collection="kb", chunk_id=str(i)) for i in range(8)]
        for matches in (0, 3, 8, 20):
            check_full_list(rows[:matches], 8, matches)
        # Three citations may fit, but all eight retrieved entries must remain.
        with self.assertRaises(AssertionError):
            check_full_list(rows[:3], 8, 20)
        with self.assertRaises(AssertionError):
            check_full_list(rows[:7] + rows[:1], 8, 20)

    def test_mean_and_per_k_boundaries(self):
        hits = {k: [k] * 12 for k in range(1, 9)}
        for k in (1, 2, 3):
            hits[k][:3] = [0] * 3
        hits[5][0] = 2
        check_answer_recall(hits)  # 9 + 3/5 misses in 96 questions, exactly 0.90
        hits[8][0] -= 1
        with self.assertRaisesRegex(AssertionError, "group mean"):
            check_answer_recall(hits)
        hits = {k: [k] * 12 for k in range(1, 9)}
        hits[1][:4] = [0] * 4
        with self.assertRaisesRegex(AssertionError, "k=1"):
            check_answer_recall(hits)  # 92/96 overall, only 8/12 at k=1


class Generator(unittest.TestCase):
    def test_deterministic(self):
        a = generate.document(1001, "alpha", 17, 2)
        b = generate.document(1001, "alpha", 17, 2)
        self.assertEqual(a.as_json(), b.as_json())
        self.assertNotEqual(a.text, generate.document(1001, "alpha", 17, 3).text)

    def test_identity_stable_across_revisions(self):
        a, b = generate.document(1002, "beta", 5, 0), generate.document(1002, "beta", 5, 4)
        self.assertEqual((a.collection, a.doc_id, a.labels), (b.collection, b.doc_id, b.labels))
        self.assertNotEqual(a.marker, b.marker)
        self.assertIn(b.marker, b.text)

    def test_ingest_body_is_canonical_ascii(self):
        doc = generate.document(1001, "alpha", 3)
        body = generate.ingest_body(doc)
        body.decode("ascii")
        self.assertEqual(json.loads(body), {"labels": doc.labels, "text": doc.text})

    def test_filters_match_labels(self):
        docs = list(generate.corpus(1001, "gamma", 0, 400))
        for f in generate.FILTERS:
            share = sum(generate.matches(d, f) for d in docs) / len(docs)
            self.assertLess(share, 0.6, f)

    def test_queries(self):
        qs = generate.queries(1003, "alpha", "filtered", 5)
        self.assertEqual(len(qs), 5)
        self.assertTrue(all(q["filter"] in generate.FILTERS and q["query"] for q in qs))


if __name__ == "__main__":
    unittest.main()
