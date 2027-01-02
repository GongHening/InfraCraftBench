# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Behavioral fixtures for the X2 workload and its independent observations."""
from collections import Counter
import json
import os
from pathlib import Path
import struct
import sys
import tempfile
import threading
from types import SimpleNamespace as Row
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "grading"))
import chunker
from common import Incomplete, NS, Violation
import driver
import faults
import load
import observe
import operations
import predicates as pred
import quality
import sdk_checks
import stateful
import telemetry
import view_race
from workload import Workload

CONFIG = json.loads((HERE / "grading/config.json").read_text())


def capture(purpose, attempts, sequences=()):
    ops = [Row(id=str(n), purpose=purpose, request_id=str(n), x=x) for n, x in enumerate(attempts)]
    return Row(ops={op.id:op for op in ops}, attempts=lambda op: [op.x],
               cached=lambda name, build: build(), jsonl=lambda _: sequences)


class Measurements(unittest.TestCase):
    def test_paired_device_input(self):
        with patch.dict(os.environ, ICB_PAIR_SEED="test", ICB_PAIR_SIDE="reference"):
            first = driver.device_salt(1)
            os.environ["ICB_PAIR_SIDE"] = "submission"
            self.assertEqual(len(first), 16)
            self.assertEqual(first, driver.device_salt(1))
            self.assertNotEqual(first, driver.device_salt(2))
            os.environ["ICB_PAIR_SEED"] = "another"
            self.assertNotEqual(first, driver.device_salt(1))
            del os.environ["ICB_PAIR_SEED"]
            with self.assertRaises(RuntimeError):
                driver.device_salt(1)

    def test_slo_tenant_questions_and_gateways(self):
        work = Workload(Mock(endpoints={"gateway":["a", "b"]}), 5, CONFIG)
        calls = []
        work.answer = lambda q, tenant="alpha", **kw: calls.append((q, tenant, kw))
        work.query = work.put = work.remove = Mock()
        work.case = Mock(side_effect=StopIteration)
        def dispatch(jobs):
            for offset, fn in jobs:
                fn(int(offset*NS))
            return 0, []
        with patch("load.run_open_loop", dispatch), self.assertRaises(StopIteration):
            load.service_load(None, work)
        self.assertEqual(len(calls), 48)
        for w in range(3):
            group = calls[w*16:(w+1)*16]
            self.assertEqual(Counter(t for _,t,_ in group), {"alpha":8, "beta":8})
            self.assertEqual(Counter((t, kw["gateway"]) for _,t,kw in group),
                             {(t,g):4 for t in ("alpha","beta") for g in (0,1)})
            answers = [Row(id=str(i), tenant=t, scheduled=kw["scheduled"], x=Row(
                       tenant=t, endpoint=work.cluster.endpoints["gateway"][kw["gateway"]],
                       request_json=lambda q=q: {"question":q})) for i,(q,t,kw) in enumerate(group)]
            case = Row(attempts=lambda op:[op.x])
            load.check_answer_schedule(work, case, w, answers)
            answers[0].tenant = answers[0].x.tenant = "alpha"
            with self.assertRaises(Incomplete):
                load.check_answer_schedule(work, case, w, answers)

    def test_five_pauses_need_five_observed_batches(self):
        pauses = [(i*NS, i*NS + 300_000_000) for i in range(5)]
        attempts = [Row(start=t+1, end=t+2) for t,_ in pauses for _ in range(8)]
        data = capture("fault:worker-delay", attempts)
        self.assertEqual(faults.pause_coverage(data, pauses)["sends_per_pause"], [8]*5)
        attempts[-1].start, attempts[-1].end = 1, 2
        with self.assertRaises(Incomplete):
            faults.pause_coverage(data, pauses)
        with self.assertRaises(Incomplete):
            faults.pause_coverage(data, [(a+6*NS,b+6*NS) for a,b in pauses])

    def test_alert_delay_brackets_state_change(self):
        for firing in (True, False):
            for delay in (.0011, .107, 1.11):
                now = [0.]
                def status(*_):
                    active = (now[0] >= delay) == firing
                    return {"alerts":[{"name":"a","state":"firing"}] if active else []}
                work = Row(admin=status, ok=lambda body, label: body)
                with patch("telemetry.time") as clock:
                    clock.monotonic.side_effect = lambda: now[0]
                    clock.sleep.side_effect = lambda seconds: now.__setitem__(0, now[0]+seconds)
                    lower, upper = telemetry.observe_alert(work, "a", firing)
                self.assertLess(lower, delay)
                self.assertGreaterEqual(upper, delay)
                self.assertLessEqual(upper - lower, max(.00101, .03*delay))

    def test_poll_does_not_wait_for_restart_or_client_replies(self):
        polled = {"rebuild":threading.Event(), "compact":threading.Event()}
        seen = Counter()
        def admin(path, purpose, *_):
            kind, stage = purpose.split(":")
            if stage == "start":
                return 202, {}, b'{"operation_id":"i"}'
            if stage == "poll":
                polled[kind].set()
            return 200, {}, json.dumps({"state":"SWITCHED" if kind=="rebuild" else "COMPLETED"}).encode()
        def request(q, purpose, ingress, **kwargs):
            seen[purpose] += 1
            ingress.set()
            self.assertTrue(polled[purpose.split(":")[0]].wait(2))
            return 200, {}, b"{}"
        def restart(roles):
            self.assertTrue(polled["rebuild"].wait(2))
        work = Row(admin=admin, body=Workload.body, parallel=Workload.parallel, query=request,
                   answer=lambda *a, **kw:request(*a, **kw), cluster=Row(restart=restart))
        _, outcome, _, batch, _ = operations.index_load(work, "q")
        self.assertEqual((outcome, len(batch)), ("SWITCHED",30))
        self.assertEqual(seen, {"rebuild:load":30, "rebuild:answer":1, "compact:load":1, "compact:answer":1})

    def test_compaction_rejects_failed_or_wrong_generation_answers(self):
        ops = {}
        for i, suffix in enumerate(("poll","load","answer")):
            x = Row(id=str(i), start=10, end=20, ok=True, status=200, complete=True, obj=lambda: {"state":"COMPLETED"})
            ops[i] = Row(id=str(i), purpose="compact:"+suffix, x=x)
        case = Row(ops=ops, attempts=lambda op:[op.x])
        a = Row(x=ops[2].x, violations=[], partial=False, missing=[], model="hng-128-v2")
        ctx = Row(analyses=lambda route, **_: [a if route == "answer" else Row(
            x=ops[1].x, violations=[], partial=False, missing=[], model="hng-128-v2")])
        def reduce():
            return operations.operation_load(case, ctx, "compact", 5, 20, 1)
        with patch.object(pred, "answer_check", return_value=[]):
            self.assertEqual(reduce()["answer"]["completed_in_window"],1)
            a.x.ok = False
            with self.assertRaises(Violation):
                reduce()
            a.x.ok, a.model = True, "hng-128-v1"
            with self.assertRaises(Violation):
                reduce()


class DeviceEvidence(unittest.TestCase):
    def test_stream_loss_needs_output_open_target_and_continuation(self):
        def counts(first=5, target="w5", epoch=2, close=None, resumed=True):
            x = Row(start=1, end=100, complete=True, is_stream=True,
                    events=lambda: [("token",{},first), ("token",{},90)])
            rows = [dict(tag="0", device=target, opened_ns=3, first_token_ns=4, closed_ns=close, epoch=1,
                         completed=close is not None, tokens=1)]
            if resumed:
                rows.append(dict(tag="0", device="w6", opened_ns=55, first_token_ns=60, last_token_ns=85, closed_ns=105,
                                 epoch=3, completed=True, tokens=2))
            return faults.stream_impact(capture("wave", [x], rows), "wave", "w5", 40, 50, epoch)
        self.assertEqual(counts()["interrupted"], ["0"])
        self.assertEqual(counts(epoch=None, close=65)["interrupted"], ["0"])
        for bad in [counts(first=60), counts(target="w6"), counts(epoch=1), counts(close=35), counts(resumed=False)]:
            self.assertFalse(bad["interrupted"])

    def test_slowdown_step_is_joined_to_the_answer(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            def write(kind, magic, version, entry):
                header = struct.pack("<8sIIIIQ", magic, version, len(entry), 0, 1, 0)
                (path / (kind + "-1.bin")).write_bytes(header + entry)
            (path/"tags.log").write_text("# incarnation 1\n0\t0\n")
            write("tok", b"SIMATOK1", 2, observe.TOKEN_LAYOUT.pack(1,18,3,4,0,0,0,0,0,9,0))
            seq = observe.SEQ_LAYOUT
            opened = seq.pack(11,3,4,0,9,0,0,0,0,1,0)
            closed = seq.pack(20,3,4,0,0,0,0,0,0,2,0)
            (path/"seq-1.bin").write_bytes(struct.pack("<8sIIIIQ", b"SIMASEQ1",1,seq.size,0,1,0) + opened + closed)
            def check(step, flags, effects=1):
                write("step", b"SIMASTP1", 1, struct.pack("<16Q4IQ", step,4,13,*([0]*13),0,0,0,flags,0))
                records = list(observe.sequences(path,"w6",{9:"model"}))
                case = capture("fault:device-reset", [Row(id="x", ok=True,start=10,end=22)], records)
                fault = dict(id=3, kind="FAULT_SLOW", factor=8, label="x2-device-slow", effects=effects,
                             applied_ns="10", ended_ns="0", end_ns="50", first_effect_ns="13")
                return faults.verify_slowdown(case, "w6", {"fault":fault}, {"fault":[fault]})
            self.assertEqual(check(1,2), ["0"])
            for args in ((2,2), (1,0), (1,2,0)):
                with self.assertRaises(Incomplete):
                    check(*args)


class EvidenceQuality(unittest.TestCase):
    def test_cache_hit_omits_only_skipped_work(self):
        a = Row(x=Row(id="x"), tenant="alpha", generation="g", model="m", query="q", k=3, filter=None,
                partial=False, violations=[])
        spans = [{"name":"quarry.embed","attributes":{"quarry.embedding_model":"m","quarry.texts":1}}]
        spans += [{"name":"quarry.shard.search","attributes":{"quarry.embedding_model":"m","quarry.pod":"p",
                   "quarry.shard":n,"quarry.index_generation":"g"}} for n in range(4)]
        cache = set()
        def check(entries):
            pred.trace_search(a, entries, set(range(4)), cache)
        for bad in ([], spans[1:], spans[:-1]):
            with self.assertRaises(Violation):
                check(bad)
        check(spans)
        check([])
        check(spans[1:3])
        a.tenant = "beta"
        with self.assertRaises(Violation):
            check([])
        a.tenant, a.generation = "alpha", "next"
        with self.assertRaises(Violation):
            check(spans)

    def test_generated_selectivity_and_sparse_coverage(self):
        work = Workload(Mock(), 5, CONFIG)
        for tenant, count in quality.CORPUS.items():
            docs = [work.doc(tenant, n) for n in range(count)]
            sizes = [len(chunker.chunk(d.text.encode(),768,96)) for d in docs]
            probes = quality.filtered_queries(work, tenant, count)
            counts = [sum(n for n,d in zip(sizes, docs) if quality.workload.matches(d, cond)) for _,cond in probes]
            self.assertEqual(sum(.001 <= n/sum(sizes) <= .5 for n in counts),24)
            self.assertEqual(counts.count(0),6)
            self.assertGreaterEqual(sum(0 < n <= 8 for n in counts),5)

    def test_empty_controls_and_other_tenants_cannot_raise_recall(self):
        rows = [Row(tenant=t, x=Row(header=lambda name: None),
                    required_count=5 if i<5 else 30 if i<24 else 0, k=10, results=[], recall=1)
                for t in quality.CORPUS for i in range(30)]
        def recall():
            return quality.tenant_recall(rows, 24, "filtered", dict.fromkeys(quality.CORPUS,100))
        self.assertEqual(recall()["alpha"]["count"], 24)
        for i in (0, 24):
            with patch.object(rows[i].x, "header", return_value="true"), self.assertRaisesRegex(Violation, "replay"):
                recall()
        with patch.object(rows[0].x, "header", return_value="true"), self.assertRaisesRegex(Violation, "replay"):
            quality.tenant_recall([r for r in rows if r.required_count], 24, "unfiltered")
        for row in rows[5:20]:
            row.recall = .9
        self.assertGreaterEqual(sum(r.recall for r in rows[:30])/30, .95)
        with self.assertRaises(Violation):
            recall()
        with self.assertRaises(Violation):
            quality.tenant_recall([r for r in rows if r.required_count],6,"post-switch")

    def test_answer_sample_and_replay_coverage(self):
        profile = json.loads((HERE.parent / "environment/app/task/workload/profiles.json").read_text())
        plan = profile["profiles"]["WL-X2-QUALITY"]
        for seed in (5, 1001, 1002, 1003):
            work = Workload(Mock(), seed, CONFIG)
            captured = []
            work.answer = lambda **kw: captured.append((threading.get_ident(), kw))
            quality.send_answers(work)
            last = {}
            for worker, row in captured:
                if row["purpose"] == "template:replay":
                    self.assertEqual(last[worker], row["key"])
                last[worker] = row["key"]
            self.assertLessEqual(len(last), 4)
            calls = [row for _, row in captured]
            first = {r["key"]: r for r in calls if r["purpose"] != "template:replay"}
            repeats = [r for r in calls if r["purpose"] == "template:replay"]
            self.assertEqual(len(calls), len(first) + len(repeats))
            self.assertEqual(len(first), plan["answers"])
            self.assertEqual(sum(r["stream"] for r in first.values()), plan["streaming_answers"])
            self.assertEqual(len(repeats), plan["answer_replays"])
            self.assertEqual(len(set(r["key"] for r in repeats)), 12)
            for row in repeats:
                original = first[row["key"]]
                self.assertEqual(row, dict(original, gateway=1-original["gateway"], purpose="template:replay"))
            for tenant in ("alpha", "beta"):
                docs, sizes = quality.corpus_sizes(work, tenant, quality.CORPUS[tenant])
                large, controls = [], Counter()
                for row in first.values():
                    if row["tenant"] != tenant:
                        continue
                    count = sum(n for d, n in zip(docs, sizes) if quality.workload.matches(d, row["condition"]))
                    if count > row["k"]:
                        self.assertGreater(count, 8)
                        if row["condition"]:
                            self.assertTrue(.001 <= count/sum(sizes) <= .5)
                        large.append(row)
                    else:
                        controls["empty" if not count else "equal" if count == row["k"] else "smaller"] += 1
                self.assertEqual(controls, plan["answer_evidence"]["controls_per_tenant"])
                self.assertEqual(len({r["text"] for r in large}), 192)
                for k in range(1, 9):
                    for filtered in (False, True):
                        rows = [r for r in large if r["k"] == k and bool(r["condition"]) == filtered]
                        self.assertEqual(len(rows), 12)
                        self.assertEqual(sum(r["stream"] for r in rows), 6)
                        self.assertEqual(sum(r["gateway"] for r in rows), 6)
                        self.assertEqual(sum(r["template"] is None for r in rows), 3)
                        self.assertEqual(Counter(r["max_tokens"] for r in rows), {8: 3, 2: 9})
                        default = CONFIG["tenants"][tenant]["default_template"]
                        self.assertEqual(Counter(r["template"] or default for r in rows), {"rag-v1": 6, "rag-v2": 6})

    def test_replay_immediately_even_when_the_batch_outlives_key_retention(self):
        work = Workload(Mock(), 5, CONFIG)
        questions = quality.answer_questions(work)
        for duration_ms in (1, 38_000, 59_900):
            # Each worker takes the next item when it becomes free. No real sleeps.
            clocks = [0] * 4
            worker = None
            first, repeats = {}, set()

            def parallel(call, numbers, workers):
                nonlocal worker
                self.assertEqual(workers, 4)
                for number in numbers:
                    worker = min(range(workers), key=clocks.__getitem__)
                    call(number)
                worker = None

            def answer(key, gateway, purpose, **request):
                self.assertIsNotNone(worker, "replay escaped the four-client pool")
                if purpose == "template:replay":
                    self.assertNotIn(key, repeats)
                    self.assertEqual(first[key], (worker, clocks[worker], 1 - gateway, request))
                    repeats.add(key)
                    clocks[worker] += 100
                else:
                    self.assertNotIn(key, first)
                    clocks[worker] += duration_ms
                    first[key] = worker, clocks[worker], gateway, request

            work.parallel, work.answer = parallel, answer
            with self.subTest(duration_ms=duration_ms), patch.object(quality, "answer_questions", return_value=questions):
                quality.send_answers(work)
                self.assertEqual((len(first), len(repeats)), (396, 12))
                self.assertEqual(max(clocks) > CONFIG["idempotency"]["retention_s"] * 1000, duration_ms > 1)

    def test_removal_requires_refill_even_at_threshold(self):
        rows = [Row(k=10, required_count=20, recall=r, results=[None]*10, allowed_present=False, violations=[])
                for r in (1,.9)]
        self.assertEqual(quality.check_refill(rows),.95)
        rows[1].results.pop()
        with self.assertRaises(Violation):
            quality.check_refill(rows)

    def test_first_sdk_request_must_match_inputs(self):
        def check(name, args, method, path, body=None):
            request = dict(method=method,path=path,headers={},body=json.dumps(body).encode() if body else b"")
            sdk_checks.check_wire("fixture", name, args, [request])
        doc = {"collection":"kb","doc_id":"doc"}
        check("ingest", {**doc,"text":"hello","labels":{}}, "PUT", "/v1/collections/kb/documents/doc", {"text":"hello"})
        check("usage", {"from":1,"to":2}, "GET", "/v1/usage?to=2&from=1")
        for args in [("delete", doc, "DELETE", "/v1/collections/kb/documents/other"),
                     ("delete", doc, "GET", "/v1/collections/kb/documents/doc"),
                     ("usage", {"from":1,"to":2}, "GET", "/v1/usage?from=1&to=2&to=3"),
                     ("retrieve", {"query":"q","filter":{"doc_id_prefix":"a"}}, "POST","/v1/retrieve", {"query":"q"}),
                     ("answer", {"question":"q","stream":True}, "POST","/v1/answer", {"question":"q","stream":1})]:
            with self.assertRaises(Violation):
                check(*args)


class Views(unittest.TestCase):
    def test_every_opening_needs_both_reads_and_a_unique_token(self):
        work = Workload(Mock(), 5, CONFIG)
        race = view_race.Race.__new__(view_race.Race)
        race.work, race.tenant, race.changes = work, "alpha", []
        race.documents = {"keep":[]}
        def opened(token):
            model = CONFIG["embedding"]["model"]
            body = {"view":token, "index_generation":"g", "embedding_model":model,
                    "results":[], "partial":False,"missing_shards":[]}
            headers = {"x-quarry-view":token,"x-quarry-index-generation":"g","x-quarry-embedding-model":model}
            reply = (200,headers,json.dumps(body).encode())
            return (1,2,"q",reply,[(stage,3,4,"other",reply) for stage in view_race.STAGES])
        control = Row(tenant="alpha", route="retrieve", ok=True, complete=True, end=0,
                      header=lambda name: "g" if name=="x-quarry-index-generation" else None)
        ctx = Row(case=Row(exchanges=[control]), world=Row(tenant_versions=lambda t:[]), embedder=Mock())
        race.views = [opened("a"*32), opened("b"*32)]
        self.assertEqual(race.judge(ctx,view_race.STAGES), (0,4))
        for token in ("", "!", "a"*32):
            race.views[1] = opened(token)
            with self.assertRaises(Violation):
                race.judge(ctx,view_race.STAGES)
        race.views[1] = opened("b"*32)
        race.views[1][3][1]["x-quarry-index-generation"] = "g2"
        with self.assertRaises(Violation):
            race.judge(ctx,view_race.STAGES)
        race.views[1] = opened("b"*32)
        race.views[1][4].pop()
        with self.assertRaises(Incomplete):
            race.judge(ctx,view_race.STAGES)

    def test_purge_waits_for_the_last_view_removal(self):
        work = Workload(Mock(), 5, CONFIG)
        work.purge_due = 605
        ops = {i:Row(purpose=p,tenant="alpha",doc={"index":i,"revision":0})
               for i,p in enumerate(("view:seed","view-race:seed"))}
        work.case = lambda phase: Row(ops=ops)
        versions = [Row(ref=(5,"alpha",i,0,None), removed=(0,t*NS),marker=str(i)) for i,t in enumerate((100,200))]
        now = [605*NS]
        with patch("stateful.acknowledged_versions",return_value=versions), \
                patch("stateful.bucket_markers",return_value={"0":set(),"1":{"plain"}}), \
                patch("stateful.time.monotonic_ns",side_effect=lambda:now[0]), \
                patch("stateful.time.sleep",side_effect=lambda s:now.__setitem__(0,now[0]+int(s*NS))):
            stateful.purge(Mock(),work)
            self.assertEqual(work.after_purge("view:seed",1)["scan_ns"],800*NS)
            with self.assertRaises(Incomplete):
                work.after_purge("view-race:seed",1)
            with self.assertRaises(Incomplete):
                work.after_purge("view:seed",2)
