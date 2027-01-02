#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Public smoke probe of a Quarry deployment plus the library tests; writes JUnit XML.

    public_probe.py --root REPO --junit FILE [--endpoints FILE --credentials FILE]

This is a development aid, not the evaluator: it checks basic shapes, a few invariants and the
hng scores of one retrieval, using the public development seed 1001. Passing it says little about
the graded requirements. Exit status 0 when every test passed, 1 otherwise.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import traceback
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

TENANT_SEED = 1001


class Probe:
    def __init__(self, root, endpoints, credentials):
        sys.path.insert(0, str(root / "clients/python"))
        sys.path.insert(0, str(root / "hng/python"))
        sys.path.insert(0, str(root / "task/workload"))
        import quarry_client  # noqa: E402
        import hng  # noqa: E402
        import generate  # noqa: E402
        self.qc, self.hng, self.gen = quarry_client, hng, generate
        self.endpoints = quarry_client.load_endpoints(endpoints)
        self.credentials = json.loads(Path(credentials).read_text())
        self.tenants = sorted(self.credentials["tenants"])
        self.tenant = self.tenants[0]
        gateways = self.endpoints["gateway"]
        self.clients = [quarry_client.RawClient(quarry_client.url(g), self.credentials["tenants"][self.tenant]) for g in gateways]
        self.run = "probe-%d" % int(time.time())
        self.docs = [generate.document(TENANT_SEED, "alpha", 100000 + i) for i in range(3)]

    def client(self, i=0):
        return self.clients[i % len(self.clients)]

    def headers(self, name):
        return {"Idempotency-Key": "%s-%s" % (self.run, name), "X-Quarry-Request-Id": "%s-%s" % (self.run, name)}


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def check_full_list(results, k, matches):
    """Count and uniqueness for settled, complete results before prompt fitting."""
    check(len(results) == min(k, matches), "incorrect result count")
    identities = {(row["collection"], row["chunk_id"]) for row in results}
    check(len(identities) == len(results), "duplicate chunk")


def check_answer_complete(payload, stream=False):
    """A successful answer must end normally, including when no evidence matches."""
    if stream:
        names = [n for n, _ in payload]
        check(len(names) >= 2 and names[0] == "meta" and names[-1] == "done"
              and all(n == "token" for n in names[1:-1]), "event order or failed stream")
        check(all(isinstance(data, dict) for _, data in payload), "invalid event payload")
        end = payload[-1][1]
    else:
        end = payload
        check(isinstance(end, dict) and isinstance(end.get("answer"), str), "missing answer text")
    check(end.get("finish_reason") in ("stop", "length"), "finish_reason")
    usage = end.get("usage")
    check(isinstance(usage, dict) and all(type(usage.get(k)) is int and usage[k] >= 0
                                         for k in ("prompt_tokens", "completion_tokens")), "usage")


def check_answer_recall(hits_by_k):
    """One tenant and filter class. Supply 12 hit counts against the exact top k for each k."""
    check(set(hits_by_k) == set(range(1, 9)), "expected k from 1 through 8")
    # 840 is the least common multiple of 1 through 8. One complete
    # question contributes 840 units regardless of its requested k.
    total = 0
    for k, hits in hits_by_k.items():
        check(len(hits) == 12 and all(type(h) is int and 0 <= h <= k for h in hits), "invalid sample")
        check(sum(hits) >= 9 * k, "recall below 0.75 at k=%d" % k)
        total += sum(hits) * (840 // k)
    check(10 * total >= 9 * 96 * 840, "group mean below 0.90")


def chunk_list_ok(text, chunks):
    data = text.encode("utf-8")
    check(chunks and chunks[0]["start"] == 0 and chunks[-1]["end"] == len(data), "chunks must cover the text")
    previous = -1
    for i, c in enumerate(chunks):
        check(c["ordinal"] == i and c["start"] < c["end"] and c["start"] > previous, "chunk order")
        data[c["start"]:c["end"]].decode("utf-8")
        previous = c["start"]


def platform_tests(probe):
    p = probe
    tests = []

    def test(name):
        def register(function):
            tests.append((name, function))
            return function
        return register

    state = {}

    @test("readyz")
    def _():
        for endpoint in p.endpoints["health"]:
            r = p.qc.RawClient(p.qc.url(endpoint), p.credentials["health"]).ready()
            check(r.status == 200, "readyz %s returned %d" % (endpoint, r.status))

    @test("ingest")
    def _():
        for i, doc in enumerate(p.docs):
            r = p.client(i).put_document(doc.collection, doc.doc_id, doc.text, doc.labels, p.headers("put-%d" % i))
            check(r.status in (200, 201), "ingest status %d" % r.status)
            body = r.json()
            check(int(body["version"]) > 2 ** 53, "version must be a hybrid logical clock value")
            check(r.header("x-quarry-session", "").startswith("s"), "session token missing")
            state[doc.doc_id] = body

    @test("ingest-replay")
    def _():
        doc = p.docs[0]
        r = p.client(1).put_document(doc.collection, doc.doc_id, doc.text, doc.labels, p.headers("put-0"))
        check(r.header("idempotent-replay") == "true", "replay header missing")
        check(r.json() == state[doc.doc_id], "replay body differs")

    @test("get-document")
    def _():
        doc = p.docs[0]
        r = p.client().get_document(doc.collection, doc.doc_id)
        check(r.status == 200, "get status %d" % r.status)
        body = r.json()
        check(body["text"] == doc.text and body["labels"] == doc.labels, "text or labels differ")
        chunk_list_ok(doc.text, body["chunks"])
        state["chunks"] = body["chunks"]

    @test("retrieve-first-chunk")
    def _():
        time.sleep(3.5)
        doc = p.docs[0]
        first = state["chunks"][0]
        query = doc.text.encode("utf-8")[first["start"]:first["end"]].decode("utf-8")
        r = p.client(1).retrieve(query, k=5)
        check(r.status == 200, "retrieve status %d" % r.status)
        check(r.header("idempotent-replay") != "true", "first retrieval marked as a replay")
        body = r.json()
        # The deployment may already have data. These ingests give a lower bound.
        known = sum(state[d.doc_id]["chunks"] for d in p.docs)
        if known >= 5:
            check_full_list(body["results"], 5, known)
        ids = [x["chunk_id"] for x in body["results"]]
        check(first["chunk_id"] in ids, "first chunk not retrieved 3.5 s after ingest")
        scores = [int(x["score"]) for x in body["results"]]
        check(scores == sorted(scores, reverse=True), "results not ordered by score")
        q = p.hng.embed(body["embedding_model"], query.encode("utf-8"))
        for x in body["results"]:
            c = p.hng.embed(body["embedding_model"], x["text"].encode("utf-8"))
            check(p.hng.dot(q, c) == int(x["score"]), "score differs from hng dot product")
        check(r.header("x-quarry-embedding-model") == body["embedding_model"], "model header")

    @test("answer")
    def _():
        r = p.client().answer(p.docs[1].text[:200], k=3, seed=7)
        check(r.status == 200, "answer status %d" % r.status)
        check(r.header("idempotent-replay") != "true", "first answer marked as a replay")
        body = r.json()
        # Each freshly ingested, nonempty document supplies at least one chunk.
        check_full_list(body["retrieval"]["results"], 3, len(p.docs))
        prefix = [x["chunk_id"] for x in body["retrieval"]["results"][:len(body["citations"])]]
        check([c["chunk_id"] for c in body["citations"]] == prefix, "citations are not a prefix of the retrieval")
        check_answer_complete(body)
        state["answer"] = body

    @test("answer-stream")
    def _():
        events = list(p.client(1).answer_stream(p.docs[1].text[:200], k=3, seed=7))
        check(events[0][0] == "http" and events[0][1].status == 200, "stream status")
        check(events[0][1].header("idempotent-replay") != "true", "first stream marked as a replay")
        check_answer_complete(events[1:], stream=True)
        check_full_list(events[1][1]["retrieval"]["results"], 3, len(p.docs))
        text = "".join(d["text"] for e, d in events[1:] if e == "token")
        check(text == state["answer"]["answer"], "streamed text differs from the non-streaming answer")

    @test("delete")
    def _():
        doc = p.docs[2]
        r = p.client().delete_document(doc.collection, doc.doc_id, p.headers("delete"))
        check(r.status == 200, "delete status %d" % r.status)
        r = p.client(1).get_document(doc.collection, doc.doc_id)
        check(r.status == 404 and r.error and r.error["code"] == "DOCUMENT_NOT_FOUND", "deleted document still readable")

    @test("error-contract")
    def _():
        r = p.client().request("PUT", "/v1/collections/kb/documents/x", b"{")
        check(r.status == 400 and r.error and r.error["code"] == "BAD_REQUEST", "malformed JSON")
        check(r.header("x-quarry-definite") == "true", "definite header")

    @test("cross-tenant")
    def _():
        if len(p.tenants) < 2:
            return
        doc = p.docs[0]
        other = p.qc.RawClient(p.qc.url(p.endpoints["gateway"][0]), p.credentials["tenants"][p.tenants[1]])
        r = other.get_document(doc.collection, doc.doc_id)
        check(r.status == 404, "foreign document visible")

    @test("usage")
    def _():
        now = int(time.time())
        r = p.client().usage(now - 3600, now + 60)
        check(r.status == 200 and "units" in r.json(), "usage shape")

    return tests


def library_tests(root):
    loader = unittest.defaultTestLoader
    suite = loader.discover(str(root / "tests"), pattern="test_*.py", top_level_dir=str(root / "tests"))
    cases = []

    def flatten(s):
        for item in s:
            if isinstance(item, unittest.TestSuite):
                flatten(item)
            else:
                cases.append(item)
    flatten(suite)
    tests = []
    for case in cases:
        def run(case=case):
            result = unittest.TestResult()
            case.run(result)
            problems = result.failures + result.errors
            if result.skipped:
                raise AssertionError("skipped: " + result.skipped[0][1])
            if problems:
                raise AssertionError(problems[0][1])
        tests.append(("library." + case.id(), run))
    return tests


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--junit", type=Path, required=True)
    parser.add_argument("--endpoints")
    parser.add_argument("--credentials")
    args = parser.parse_args(argv)
    tests = library_tests(args.root)
    if args.endpoints and args.credentials:
        try:
            tests += platform_tests(Probe(args.root, args.endpoints, args.credentials))
        except Exception as exc:  # the deployment description itself is unusable
            def broken(exc=exc):
                raise AssertionError("cannot set up the platform probe: %s" % exc)
            tests.append(("platform.setup", broken))
    suite = ET.Element("testsuite", name="quarry-public", tests=str(len(tests)))
    failures = 0
    for name, function in tests:
        start = time.monotonic()
        element = ET.SubElement(suite, "testcase", classname="quarry", name=name)
        try:
            function()
        except Exception:
            failures += 1
            ET.SubElement(element, "failure", message="failed").text = traceback.format_exc(limit=3)
        element.set("time", "%.3f" % (time.monotonic() - start))
    suite.set("failures", str(failures))
    args.junit.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(suite).write(args.junit, encoding="utf-8", xml_declaration=True)
    print("%d tests, %d failures" % (len(tests), failures), file=sys.stderr)
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
