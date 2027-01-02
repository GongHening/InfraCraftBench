# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Ordinary answer evidence and full result lists, including prompt truncation and optional versions."""
import base64
from copy import copy
import json
from pathlib import Path
import sys
from types import SimpleNamespace as Row
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "grading"))

from common import Incomplete, NS, Violation
from embedder import Embedder
from evidence import Exchange
import predicates as pred
from retrieval import Context, answer_check
from world import Version, World, workload

CONFIG = json.loads((HERE / "grading/config.json").read_text())
MODEL = CONFIG["embedding"]["model"]


def response(stream, **fields):
    done = dict(finish_reason="length", usage=dict(prompt_tokens=16, completion_tokens=1))
    body = dict(done, answer="ok")
    events = [("meta", {}, 1), ("token", {"text": "ok", "index": 0}, 2), ("done", done, 3)]
    return Row(status=200, sut_status=200, complete=True, sut_complete=True, is_stream=stream,
               events=lambda: events, obj=lambda: body, response_json=lambda: body, **fields)


class AnswerRecall(unittest.TestCase):
    """Keep the oracle, citations and ordinary response counts valid while varying hit counts."""

    def setUp(self):
        self.checked, self.ops = [], {}
        self.samples = {}
        self.controls = []
        for tenant in ("alpha", "beta"):
            for filtered in (False, True):
                for k in range(1, 9):
                    self.samples[tenant, filtered, k] = [
                        self.add(tenant, k, 20 if filtered else 100, filtered) for _ in range(12)]
            for n in (0, 3, 8):
                self.controls.extend(self.add(tenant, 8, n, True) for _ in range(2))
        for i in range(12):
            self.add("alpha", 1, 100, False, replay=True)
        for i in range(3):
            key = f"long-{i}"
            self.ops[key] = Row(id=key, purpose="prompt-too-long", request_id=key, x=None)
        self.case = Row(ops=self.ops, attempts=lambda op: [op.x])

    def add(self, tenant, k, n, filtered, replay=False):
        key = str(len(self.ops))
        stream = len(self.ops) % 2 == 0
        template = "rag-v1" if len(self.ops) % 4 < 2 else "rag-v2"
        x = response(stream, id=key, tenant=tenant, route="answer",
                     req_header=lambda _: key, header=lambda _: "true" if replay else None,
                     request_json=lambda: {"stream": stream, "template": template})
        label = ("rag-v1", "default-v1", "rag-v2", "default-v2")[len(self.ops) % 4]
        self.ops[key] = Row(id=key, purpose="template:replay" if replay else "template:" + label,
                            x=x, tenant=tenant, key=key)
        a = Row(x=x, tenant=tenant, query=key, k=k, filter={"labels": {"region": "r3"}} if filtered else None,
                required_count=n, partial=False, missing=[], allowed_present=False, model=MODEL,
                results=[None]*min(k, n), body={"citations":[None]*min(3, k, n)}, hits=min(k, n),
                violations=[], recall=1)
        self.checked.append((a, []))
        return a

    def measure(self):
        with patch.object(pred, "_answer_problems", return_value=self.checked), \
                patch.object(pred, "device_sequences", return_value={}), patch.object(pred, "error_problem", return_value=None):
            return pred.citations(Row(config=CONFIG), self.case)["answer_recall_at_k"]

    def templates(self):
        with patch.object(pred, "_answer_problems", return_value=self.checked):
            return pred.templates(Row(config=CONFIG), self.case)

    def test_exact_group_boundary_then_one_more_missing_hit(self):
        for k in (1, 2, 3):
            for a in self.samples["alpha", True, k][:3]:
                a.hits, a.recall = 0, 0
        a = self.samples["alpha", True, 5][0]
        a.hits, a.recall = 2, .4
        report = self.measure()
        self.assertEqual(report["alpha"]["filtered"]["recall"], .9)
        self.assertEqual(report["alpha"]["filtered"]["by_k"]["1"]["recall"], .75)
        self.assertEqual(report["alpha"]["unfiltered"]["recall"], 1)
        self.assertEqual(report["beta"]["filtered"]["recall"], 1)
        a = self.samples["alpha", True, 8][0]
        a.hits, a.recall = 7, 7/8
        with self.assertRaisesRegex(Violation, "alpha filtered mean"):
            self.measure()

    def test_full_lists_and_high_aggregate_cannot_hide_a_bad_k(self):
        for a in self.samples["beta", False, 1][:4]:
            a.hits, a.recall = 0, 0
        with self.assertRaisesRegex(Violation, "beta unfiltered k=1"):
            self.measure()

    def test_incomplete_or_repeated_first_answer_never_counts(self):
        a, b = self.samples["alpha", False, 1][:2]
        self.assertEqual(self.measure()["alpha"]["unfiltered"]["by_k"]["1"]["count"], 12)
        for target, field, value in ((a.x, "header", lambda _: "true"), (a.x, "complete", False),
                                     (a.x, "sut_complete", False), (a.x, "sut_status", 503),
                                     (a.x, "status", 503), (a, "query", b.query), (a, "allowed_present", True),
                                     (a, "partial", True), (a, "results", []), (a, "model", "hng-128-v2")):
            with self.subTest(field=field), patch.object(target, field, value), self.assertRaises(Violation):
                self.measure()
        self.checked.remove((a, []))
        with self.assertRaises(Violation):
            self.measure()

    def test_http_200_error_stream_does_not_fill_an_empty_control(self):
        sample = next(a for a in self.controls if a.tenant == "beta" and not a.required_count and a.x.is_stream)
        key = sample.x.id
        req = workload.answer_body(key, k=8, filter={"doc_id_prefix": "absent"}, template="rag-v2", stream=True)
        meta = dict(template_version="rag-v2", model=CONFIG["generation"]["model"], embedding_model=MODEL,
                    index_generation="g", retrieval=dict(partial=False, missing_shards=[], results=[]), citations=[])
        events = [("meta", meta), ("error", {"error": {"code": "UNAVAILABLE", "message": "generation failed"}})]
        wire = "".join(f"event: {event}\ndata: {json.dumps(payload)}\n\n" for event, payload in events)
        x = Exchange(dict(id=key, op=key, credential="tenant:beta", method="POST", target="/v1/answer", status=200,
                          outcome="complete", sut_complete=False, start_ns=10*NS, end_ns=11*NS,
                          req_headers={"idempotency-key": key}, req_b64=base64.b64encode(req),
                          resp_headers={"content-type": "text/event-stream", "x-quarry-embedding-model": MODEL,
                                        "x-quarry-template": "rag-v2", "x-quarry-index-generation": "g"},
                          resp_b64=base64.b64encode(wire.encode()),
                          sse=[dict(event=name, t_ns=10*NS+i+1) for i, (name, _) in enumerate(events)]))
        self.assertTrue(x.complete and x.ok and not x.sut_complete)
        fixture = RetrievalLists()
        fixture.setUp()
        fixture.ctx.case = case = Row(ops={key: self.ops[key]}, exchanges=[x], cached=lambda k, build: build())
        with patch.object(pred, "context", return_value=fixture.ctx):
            pair, = pred._answer_problems(None, case)
        self.assertEqual(pair[1][0][0], "stream")
        self.ops[key].x = x
        self.checked[self.checked.index((sample, []))] = pair
        with self.assertRaisesRegex(Violation, "unsuccessful"):
            self.measure()
        with self.assertRaisesRegex(Violation, "incomplete template answer"):
            self.templates()

    def test_invalid_endings_and_separate_content_scoring(self):
        stream, plain = self.samples["alpha", False, 3][:2]
        meta, token, done = stream.x.events()
        error = ("error", {"error": {}}, 2)
        for events in ([meta], [meta, error], [meta, error, done], [meta, token, done, done],
                       [meta, token, ("done", None, 3)], [meta, token, ("done", {}, 3)]):
            with self.subTest(events=events), patch.object(stream.x, "events", return_value=events):
                for predicate in (self.measure, self.templates):
                    with self.assertRaises(Violation):
                        predicate()
        with patch.object(plain.x, "response_json", return_value={"answer": "unfinished"}):
            with self.assertRaises(Violation):
                self.measure()
        # Successful completion and evidence quality do not imply correct generated text.
        self.checked[self.checked.index((plain, []))] = plain, [("oracle", "text mismatch")]
        self.measure()
        with self.assertRaisesRegex(Violation, "text mismatch"):
            self.templates()

    def test_template_coverage_requires_successful_first_requests(self):
        self.templates()
        self.checked = [(a, p) for a, p in self.checked if self.ops[a.x.id].purpose != "template:default-v2"]
        with self.assertRaisesRegex(Violation, "completed pinned or default"):
            self.templates()

    def test_controls_are_exact_and_cannot_replace_large_sets(self):
        for control in self.controls:
            with self.subTest(n=control.required_count), patch.object(control, "hits", -1), self.assertRaises(Violation):
                self.measure()
        a = self.samples["alpha", True, 8][0]
        a.required_count = 8
        with self.assertRaises(Violation):
            self.measure()

    def replays(self, originals=12):
        def record(i, repeat):
            def header(name, default=None):
                if name == "content-type" and i % 2:
                    return "text/event-stream"
                return "true" if name == "idempotent-replay" and repeat else default
            x = response(bool(i % 2), id=f"{i}-{repeat}", tenant="alpha", req_bytes=b"same", endpoint=repeat,
                         route="answer", ok=True,
                         start=2*repeat, end=2*repeat+1, request_json=lambda: {"stream": bool(i % 2)},
                         req_header=lambda _: str(i), header=header)
            return Row(id=x.id, key=str(i), tenant="alpha", request_id=x.id, kind="answer",
                       purpose="template:replay" if repeat else "template:rag-v1", x=x)

        ops = [record(i, 0) for i in range(originals)] + [record(i, 1) for i in range(12)]
        case = Row(ops=dict(enumerate(ops)), attempts=lambda op: [op.x], exchanges=[op.x for op in ops])
        return case, ops

    def test_cross_gateway_replays_match_json_and_sse_events(self):
        case, ops = self.replays()
        self.assertEqual(pred.check_answer_replays(case), 12)
        with patch.object(ops[12].x, "response_json", return_value=dict(ops[12].x.obj(), answer="changed")), \
                self.assertRaises(Violation):
            pred.check_answer_replays(case)
        with patch.object(ops[13].x, "events", return_value=[]), self.assertRaises(Violation):
            pred.check_answer_replays(case)
        for i in (0, 1, 12, 13):
            with self.subTest(i=i), patch.object(ops[i].x, "sut_complete", False), self.assertRaises(Violation):
                pred.check_answer_replays(case)
        error = [("meta", {}, 1), ("error", {}, 2)]
        with patch.object(ops[1].x, "events", return_value=error), \
                patch.object(ops[13].x, "events", return_value=error), self.assertRaises(Violation):
            pred.check_answer_replays(case)
        with patch.object(ops[14].x, "endpoint", 0), self.assertRaises(Incomplete):
            pred.check_answer_replays(case)

    def test_replay_window_begins_at_completion_and_excludes_the_endpoint(self):
        case, ops = self.replays()
        original, repeat = ops[0].x, ops[12].x
        original.end = 59 * NS
        for seconds in (CONFIG["idempotency"]["retention_s"], 7):
            config = dict(CONFIG, idempotency={"retention_s": seconds})
            for gap in (-1, 0, seconds * NS - 1, seconds * NS, seconds * NS + 1):
                with self.subTest(seconds=seconds, gap=gap):
                    repeat.start = original.end + gap
                    repeat.end = repeat.start + NS
                    if 0 <= gap < seconds * NS:
                        self.assertEqual(pred.check_answer_replays(case, config), 12)
                        with patch.object(repeat, "header", return_value=None), self.assertRaises(Violation):
                            pred.check_answer_replays(case, config)
                    else:
                        with self.assertRaisesRegex(Incomplete, "outside key retention"):
                            pred.check_answer_replays(case, config)
                        with patch.object(repeat, "header", return_value=None), self.assertRaises(Incomplete):
                            pred.check_answer_replays(case, config)
                        # A different repeat, observed in time, still failed its contract.
                        with patch.object(ops[14].x, "header", return_value=None), self.assertRaises(Violation):
                            pred.check_answer_replays(case, config)

    def test_late_replay_does_not_mask_device_or_response_failures(self):
        case, ops = self.replays(396)
        runtime = Row(config=CONFIG)
        sequence = dict(model=CONFIG["generation"]["model"], completed=True, tokens=1, opened_ns=1)
        tags = {op.request_id: [sequence] for op in ops[:396]}
        with patch.object(pred, "device_sequences", return_value=tags), patch.object(pred, "check_promptness", return_value=8):
            report = pred.streaming_and_tags(runtime, case)
            self.assertEqual((report["answers"], report["replays"]), (396, 12))
            late, timely = ops[396], ops[398]
            late.x.start = ops[0].x.end + CONFIG["idempotency"]["retention_s"] * NS
            late.x.end = late.x.start + NS
            with self.assertRaisesRegex(Incomplete, "outside key retention"):
                pred.streaming_and_tags(runtime, case)
            # An expired key may be executed afresh. This cannot prove replay compliance.
            with patch.object(late.x, "header", return_value=None), \
                    patch.dict(tags, {late.request_id: [sequence]}), self.assertRaises(Incomplete):
                pred.streaming_and_tags(runtime, case)
            with patch.dict(tags, {timely.request_id: [sequence]}), self.assertRaisesRegex(Violation, "device sequences"):
                pred.streaming_and_tags(runtime, case)
            with patch.object(timely.x, "response_json", return_value=dict(timely.x.obj(), answer="changed")), \
                    self.assertRaisesRegex(Violation, "inconsistent answer replay"):
                pred.streaming_and_tags(runtime, case)


class RetrievalLists(unittest.TestCase):
    """Exercise the real ranking oracle and prompt check with a deterministic three-source budget."""

    def setUp(self):
        world = World.__new__(World)
        world.versions, world.coverage_in, world.probe_index = {}, {}, {}
        world.tainted, world._max_ack, world._any_removed = set(), {"beta": 1}, {}
        for i in range(16):
            doc = workload.document(1001, "beta", workload.TINY_BASE + i)
            text = doc.text.encode()
            v = Version(1001, "beta", doc, i + 1, 0, 1, [(0, len(text))], text, True)
            world.versions["beta", v.collection, v.doc_id, v.version] = v
        config = dict(CONFIG, generation=dict(CONFIG["generation"], max_prompt_tokens=3))
        self.oracle = Row(count=lambda model, chat: chat[-1]["content"].count("<source "),
                          run=lambda *args: dict(text="ok", completion_tokens=1, finish_reason="length"))
        self.ctx = Context(None, world, Embedder(), config, lambda: self.oracle)
        self.question = "A test question"
        vector = self.ctx.embedder.vector(MODEL, self.question.encode())
        universe = self.ctx.universe("beta", MODEL)
        self.rows = []
        for i in universe.top(vector, 16):
            collection, cid = universe.keys[i]
            v, n = world.chunk("beta", collection, cid)
            self.rows.append(dict(collection=collection, chunk_id=cid, doc_id=v.doc_id, doc_version=str(v.version),
                                  text=v.chunk_text(n).decode(), ordinal=n, start=0, end=v.nbytes,
                                  score=str(universe.score_of(vector, i))))

    def analyze(self, rows, k=8, route="answer", condition=None, partial=False):
        req = workload.answer_body(self.question, k=k, filter=condition) if route == "answer" else \
            workload.retrieve_body(self.question, k=k, filter=condition)
        results = [dict(row, rank=i) for i, row in enumerate(rows, 1)]
        retrieval = dict(results=results, partial=partial, missing_shards=[1] if partial else [])
        body = dict(embedding_model=MODEL, index_generation="g")
        if route == "answer":
            fields = ("collection", "chunk_id", "doc_id", "doc_version", "start", "end")
            citations = [dict(n=i, **{f:r[f] for f in fields}) for i,r in enumerate(results[:3],1)]
            body.update(template_version="rag-v2", model=CONFIG["generation"]["model"], retrieval=retrieval,
                        answer="ok", citations=citations, finish_reason="length",
                        usage=dict(prompt_tokens=len(citations), completion_tokens=1))
        else:
            body.update(retrieval)
        headers = {"X-Quarry-Embedding-Model": MODEL, "X-Quarry-Index-Generation": "g", "X-Quarry-Template": "rag-v2"}
        x = Exchange(dict(id=str(id(body)), credential="tenant:beta", method="POST", target="/v1/"+route,
                          status=200, outcome="complete", start_ns=10*NS, end_ns=11*NS, resp_headers=headers,
                          req_b64=base64.b64encode(req), resp_b64=base64.b64encode(json.dumps(body).encode())))
        return self.ctx.analysis(x)

    def test_full_count_precedes_citation_budget_and_recall(self):
        full = self.analyze(self.rows[:8])
        self.assertEqual((full.hits, full.recall, full.violations), (8, 1, []))
        self.assertFalse(answer_check(self.ctx, full))
        self.assertEqual(len(full.body["citations"]), 3)
        poor = self.analyze(self.rows[:3] + self.rows[8:13])
        self.assertFalse(answer_check(self.ctx, poor))
        self.assertEqual((poor.hits, poor.recall, poor.violations), (3, 3/8, []))
        for route in ("retrieve", "answer"):
            for count in (0, 3, 7, 9):
                with self.subTest(route=route, count=count):
                    self.assertTrue(self.analyze(self.rows[:count], route=route).kinds("count"))
            self.assertFalse(self.analyze([], route=route, condition={"doc_id_prefix":"absent"}).violations)
            one = {"doc_id_prefix":self.rows[0]["doc_id"]}
            self.assertTrue(self.analyze([], route=route, condition=one).kinds("count"))
            self.assertFalse(self.analyze(self.rows[:1], route=route, condition=one).violations)

    def test_partial_and_matching_optional_versions(self):
        partial = self.analyze(self.rows[:3], route="retrieve", partial=True)
        self.assertIsNone(partial.recall)
        self.assertFalse(partial.violations)
        w = self.ctx.world
        top = self.rows[0]
        version, _ = w.chunk("beta", top["collection"], top["chunk_id"])
        w._max_ack["beta"] = version.created_ack = 9*NS
        a = self.analyze(self.rows[1:8])
        self.assertTrue(a.allowed_present)
        self.assertEqual((a.hits, a.recall, a.violations), (7, 7/8, []))
        self.assertEqual(self.analyze(self.rows[:8]).hits, 8)
        self.assertEqual(self.analyze(self.rows[1:9]).hits, 8)
        other = {"doc_id_prefix":self.rows[1]["doc_id"]}
        self.assertTrue(self.analyze([], condition=other).kinds("count"))

    def test_only_a_proven_replay_survives_growth_and_none_survive_revocation(self):
        world = self.ctx.world
        for row in self.rows[3:]:
            version, _ = world.chunk("beta", row["collection"], row["chunk_id"])
            version.created_start, version.created_ack = 12*NS, 13*NS
        world._max_ack["beta"] = 13*NS
        first, _ = world.chunk("beta", self.rows[0]["collection"], self.rows[0]["chunk_id"])
        for route in ("retrieve", "answer"):
            original = self.analyze(self.rows[:3], route=route)
            self.assertEqual((original.required_count, original.violations), (3, []))
            old = original.x
            old.req_headers["idempotency-key"] = "kept"
            self.ctx.case = Row(exchanges=[old])

            def replay(label):
                x = copy(old)
                x.id, x.start, x.end = route + label, 20*NS, 21*NS
                x.resp_headers = dict(old.resp_headers, **{"idempotent-replay": "true"})
                return x

            kept = self.ctx.analysis(replay("kept"))
            self.assertEqual((kept.recall, kept.violations), (None, []))
            for field, value in (("req_headers", {}), ("req_headers", {"idempotency-key": "other"}),
                                 ("credential", "tenant:gamma"), ("end", 21*NS), ("sut_complete", False),
                                 ("_req_json", dict(old.request_json(), k=7)),
                                 ("_resp_json", dict(old.response_json(), index_generation="other"))):
                with self.subTest(route=route, field=field), patch.object(old, field, value):
                    x = replay(field + str(value))
                    x.req_headers, x.credential = {"idempotency-key": "kept"}, "tenant:beta"
                    x._req_json, x._resp_json = json.loads(x.req_bytes), json.loads(x.resp_bytes)
                    self.assertTrue(self.ctx.analysis(x).kinds("count"))
            late = replay("expired")
            late.start, late.end = 3700*NS, 3701*NS
            self.assertTrue(self.ctx.analysis(late).kinds("count"))
            with patch.object(first, "removed", (16*NS, 17*NS)):
                self.assertTrue(self.ctx.analysis(replay("revoked")).kinds("forbidden"))
