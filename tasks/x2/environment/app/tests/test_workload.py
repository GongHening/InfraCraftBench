# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The synthetic workload generator is deterministic and produces the documented shapes."""
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "task/workload"))
import generate  # noqa: E402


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
