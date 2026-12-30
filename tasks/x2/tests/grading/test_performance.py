# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""X2 performance reductions over small, independent evidence fixtures."""
import json
import math
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from common import Incomplete, MS, NS, Violation
from performance import aggregate, duration_s, observed_p99, reduce_windows
import predicates

ROOT = Path(__file__).resolve().parents[1]


def recorded(ident, kind, due, purpose="slo", tenant="alpha", tokens=64):
    """A 60 ms late send with a token at 70 ms and completion at 75 ms."""
    rid = str(ident)
    streamed = kind == "answer"
    headers = {"x-quarry-request-id": rid, "content-type": "text/event-stream" if streamed else "application/json"}
    events = [("meta", {}, due + 65*MS), ("token", {"index": 0, "text": "x"}, due + 70*MS),
              ("done", {"usage": {}}, due + 75*MS)]
    attempt = SimpleNamespace(id=rid + "-1", op=rid, route="ingest" if kind == "overwrite" else kind,
                              tenant=tenant, start=due + 60*MS, end=due + 75*MS, ok=True, complete=True,
                              status=200, req_header=headers.get, header=headers.get, is_stream=streamed,
                              obj=lambda: {}, events=lambda: events,
                              request_json=lambda: {"query": "q", "stream": streamed, "max_tokens": tokens})
    return SimpleNamespace(id=rid, request_id=rid, key=None, tenant=tenant, kind=kind, scheduled=due,
                           purpose=purpose, extra={"stream": streamed}, receipts=[attempt])


def fixture(ops):
    case = SimpleNamespace(ops=ops, attempts=lambda op: op.receipts)
    analysis = SimpleNamespace(violations=[], partial=False, missing=[], recall=1, results=[{}], required_count=1)
    ctx = SimpleNamespace(analysis=lambda x: analysis, universe=lambda *args: SimpleNamespace(top=lambda *args: []),
                          embedder=SimpleNamespace(vector=lambda *args: []))
    return case, ctx


class Measurements(unittest.TestCase):
    def test_slow_measurements_and_joint_windows(self):
        rows = [{"ttft": 2100, "done": 4700}, {"ttft": 2600, "done": 5100}, None]
        self.assertEqual(reduce_windows(rows), rows[1])
        self.assertEqual(observed_p99(970), 970)
        self.assertEqual(duration_s({"start_ns": 1, "end_ns": 4000 * NS + 1}), 4000)
        with self.assertRaises(Incomplete):
            duration_s({"start_ns": 1, "end_ns": 2, "timed_out": True})
        with self.assertRaises(Incomplete):
            reduce_windows([rows[0], None, None])
        with self.assertRaises(Violation):
            reduce_windows([rows[0], {"ttft": math.inf, "done": 1}, {"ttft": 1, "done": math.inf}])
        with self.assertRaises(Violation):
            observed_p99(math.inf)

    def test_native_slow_worker_keeps_coverage_and_fault(self):
        ops = {i: recorded(i, "retrieve", 30*NS + i*MS) for i in range(1000)}
        case, ctx = fixture(ops)
        case.fault = lambda kind: [{"start_ns": 0, "end_ns": 180*NS}]
        with patch.object(predicates, "context", return_value=ctx):
            stats = predicates.slow_worker(None, case)
            self.assertEqual(stats["slow_worker_p99_ms"], 75)
            self.assertEqual(stats["late_after_50_ms"], 1000)
            ctx.analysis(None).results = []
            with self.assertRaises(Violation):
                predicates.slow_worker(None, case)
            ctx.analysis(None).results = [{}]
            for op in ops.values():
                op.receipts[0].ok = False
            with self.assertRaises(Violation):
                predicates.slow_worker(None, case)
            ops.pop(0)
            with self.assertRaises(Incomplete):
                predicates.slow_worker(None, case)

    def test_real_send_and_valid_identity_required(self):
        op = recorded(0, "retrieve", 30*NS)
        case, ctx = fixture({0: op})
        x = op.receipts[0]
        x.header = lambda name: "foreign"
        with self.assertRaises(Violation):
            predicates.verify_load_response(ctx, case, op)
        for attr, value in (("op", "foreign"), ("start", op.scheduled-1), ("end", x.start-1)):
            with patch.object(x, attr, value), self.assertRaises(Incomplete):
                predicates.late_after_50_ms(case, [op])
        op.receipts.clear()
        with self.assertRaises(Incomplete):
            predicates.late_after_50_ms(case, [op])

    def test_native_streams_include_dispatch_delay_and_require_oracle(self):
        ops = {i: recorded(i, "answer", i*NS) for i in range(900)}
        case, ctx = fixture(ops)
        case.need = lambda key: [{"start_ns": t*NS, "end_ns": (t+300)*NS} for t in (0, 300, 600)]
        with patch.object(predicates, "context", return_value=ctx), \
                patch.object(predicates, "answer_check", return_value=[]) as oracle:
            stats = predicates.slo_answer(None, case)
            self.assertEqual(stats["late_after_50_ms"], [300]*3)
            self.assertEqual((stats["ttft_p99_ms"], stats["done_p99_ms"]), (70, 75))
            self.assertEqual(oracle.call_count, 900)
            oracle.return_value = [("oracle", "incorrect text")]
            with self.assertRaises(Violation):
                predicates.slo_answer(None, case)
            oracle.return_value = []
            ops[0].receipts.clear()
            ops[300].receipts.clear()
            with self.assertRaises(Incomplete):
                predicates.slo_answer(None, case)

    def test_adapter_all_240_requests_late_and_last_answer_wrong(self):
        with patch.object(sys, "path", [str(ROOT), *sys.path]):
            import load
        case, ctx = fixture({})
        def send(kind, due, purpose, tenant="alpha"):
            i = len(case.ops)
            case.ops[i] = recorded(i, kind, due, purpose, tenant, tokens=8)

        def dispatch(jobs):
            anchor = (1 + len(case.ops))*NS
            return anchor, [fn(anchor + int(offset*NS)) for offset, fn in jobs]

        runner = runpy.run_path(str(ROOT / "driver.py"))
        with TemporaryDirectory() as temp, patch.object(load, "run_open_loop", dispatch), \
                patch.object(load, "seed_question", return_value="q"), \
                patch.object(load.workload, "query", return_value={"query": "q"}), \
                patch.object(predicates, "context", return_value=ctx), \
                patch.object(predicates, "answer_check", return_value=[]) as oracle:
            work = SimpleNamespace(seed=5, config={"embedding": {"model": "test"}}, case=lambda name: case,
                cluster=SimpleNamespace(path=Path(temp)),
                doc=lambda t, i, rev=0: SimpleNamespace(tenant=t, index=i, revision=rev),
                query=lambda q, t="alpha", purpose="", scheduled=None, **kw: send("retrieve", scheduled, purpose, t),
                answer=lambda q, purpose, scheduled, **kw: send("answer", scheduled, purpose),
                put=lambda d, p, scheduled: send("overwrite" if d.revision else "ingest", scheduled, p, d.tenant),
                remove=lambda d, p, scheduled: send("delete", scheduled, p, d.tenant))
            grade = runner["Results"](Path(temp) / "results.jsonl", 5)
            grade.runtime = lambda data: None
            load.service_load(grade, work)
            self.assertEqual([r["status"] for r in grade.rows], ["PASS"]*3)
            self.assertEqual(grade.rows[0]["detail"]["retrieve_p99_ms"], 75)
            detail = grade.rows[1]["detail"]
            self.assertEqual(detail["late_after_50_ms"], [80]*3)
            self.assertEqual(detail["oracle_verified_answers"], 48)
            self.assertEqual((detail["ttft_p99_ms"], detail["done_p99_ms"]), (70, 75))
            case.ops.clear()
            grade.rows.clear()
            oracle.side_effect = [[]]*47 + [[("oracle", "last answer mismatch")]]
            load.service_load(grade, work)
            self.assertEqual([r["status"] for r in grade.rows], ["PASS", "FAIL", "PASS"])

    def test_missing_metric_does_not_change_observed_functional_result(self):
        runner = runpy.run_path(str(ROOT / "driver.py"))
        check = "X2-SLO-002"
        profile = dict(runner["PROFILE"], checks=[{"id": check, "gate": True}])
        with TemporaryDirectory() as temp:
            out = Path(temp)
            (out / "authored-checks.json").write_bytes((ROOT / "grading/checks.json").read_bytes())
            rows = [dict(id=check, seed=s, status="PASS", detail={}) for s in profile["seeds"]]
            self.assertEqual(runner["finish"](out, rows, True, profile), 0)
            result = json.loads((out / "result.json").read_bytes())
            self.assertEqual(result["checks"][0]["status"], "PASS")
            self.assertEqual(result["performance_metrics"], {})
            self.assertEqual(runner["finish"](out, rows[:-1], True, profile), 2)

    def test_no_missing_seed_or_placeholder(self):
        spec = {"p99": {"direction": "lower", "check": "X2-SLO-001"}}
        declared = {"X2-SLO-001": [5, 23, 71]}
        rows = [dict(id="X2-SLO-001", seed=s, status="PASS", detail={"p99": v})
                for s, v in zip((5, 23, 71), (700, 940, 730))]
        self.assertEqual(aggregate(spec, declared, rows), {"p99": 940})
        self.assertEqual(aggregate(spec, declared, rows[:-1]), {})
        self.assertEqual(aggregate(spec, declared, rows + rows[:1]), {})
        for value in (None, False, -1, math.inf, math.nan):
            rows[-1]["detail"]["p99"] = value
            self.assertEqual(aggregate(spec, declared, rows), {})

    def test_gate_mapping(self):
        root = Path(__file__).resolve().parents[1]
        specs = json.loads((root / "performance.json").read_bytes())
        gates = {c["id"] for c in json.loads((root / "profile.json").read_bytes())["checks"] if c["gate"]}
        self.assertTrue(specs)
        for definition in specs.values():
            self.assertIn(definition["check"], gates)
            self.assertIn(definition["direction"], ("lower", "higher"))


if __name__ == "__main__":
    unittest.main()
