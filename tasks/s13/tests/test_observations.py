# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small, synthetic combinations of independent wire, clock, device and billing observations."""
from collections import defaultdict
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "grading"))
from common import ROOT, Violation
from evidence import View
from predicates import V1, V2, billing, compare_output, provenance, reconcile_metrics, split, stickiness, unit_bounds
from simtok_ref import Catalog


class DeviceTests(unittest.TestCase):
    def setUp(self):
        self.v = v = View.__new__(View)
        v.catalog = Catalog(ROOT / "contracts/release-catalog.json")
        self.call = c = dict(id="call", request_id="r", tenant="acme", key="k", started_ms=0, abort_after_events=None,
                             body=dict(stream=True, stream_options=dict(include_usage=True)))
        tokens = list(range(48))
        usage = dict(prompt_tokens=512, completion_tokens=48, total_tokens=560)
        self.parsed = dict(text="x"*48, finish="length", stream=True, events=["x"]*48, usage=usage,
                           headers={"x-halyard-release": V1}, replay=False, complete=True)
        v.parsed = lambda leg: self.parsed
        v.run = dict(calls=[c])
        v.legs = {c["id"]: [dict(id="leg", sent_ms=1, status=200, first_byte_ms=5, ended_ms=100,
                                request_body_b64="same")]}
        v.served = lambda call: (V1, None, "hy-chat/1")
        v.prompt = lambda call, release: [1]*512
        v.oracle = lambda *args: dict(text="x"*48, finish_reason="length", events=["x"]*48, token_ids=tokens)
        v.sdk_result = lambda call: dict(value=dict(text="x"*48, finish_reason="length",
                                                    usage={k: str(n) for k, n in usage.items()}))
        v.success = lambda call: self.parsed["complete"]
        v.exempt = lambda call: False
        v.by_tag = {"r": [dict(tag="r", opened_ms=2, model_release=V1, lora_release=None,
                               tokens=[[511+i, t, 10+i] for i, t in enumerate(tokens)],
                               prefill=[[0, 256, 3], [256, 256, 10]])]}
        self.seq = v.by_tag["r"][0]
        self.pre = {"at_ms": 0, "text": ""}
        self.post = {"at_ms": 200, "text":
                     'halyard_requests_total{model="sim-7b",release="sim-7b-v1",outcome="success"} 1\n'
                     'halyard_prompt_tokens_total{release="sim-7b-v1"} 512\n'
                     'halyard_completion_tokens_total{release="sim-7b-v1"} 48\n'}

    def test_all_samples_count_including_discarded_chunk_samples(self):
        v, call = self.v, self.call
        for fn in (lambda: compare_output(v, call), lambda: unit_bounds(v, [call]),
                   lambda: reconcile_metrics(v, [call], self.pre, self.post)):
            with self.subTest(predicate=fn):
                fn()
                for sample in ([255, 3, 3], [511, 0, 10], [559, 1, 99]):
                    self.seq["tokens"].append(sample)
                    try:
                        with self.assertRaisesRegex(Violation, "sample"):
                            fn()
                    finally:
                        self.seq["tokens"].pop()

    def test_split_execution_and_replay(self):
        v, call = self.v, self.call
        v.legs["call"].insert(0, dict(id="refused", status=409, sent_ms=0, ended_ms=0.5))
        v.by_tag["r"].append(dict(self.seq, opened_ms=30, tokens=self.seq["tokens"][20:]))
        del self.seq["tokens"][20:]
        compare_output(v, call)
        self.parsed["replay"] = True
        with self.assertRaises(Violation):
            compare_output(v, call)
        v.by_tag["original"] = v.by_tag.pop("r")
        with self.assertRaisesRegex(Violation, "replay"):
            compare_output(v, call)
        first = dict(call, id="first", request_id="original")
        v.run["calls"].insert(0, first)
        v.legs["first"] = [dict(id="first", sent_ms=1, status=200, ended_ms=99, request_body_b64="same")]
        v.final(call).update(sent_ms=101, first_byte_ms=102, ended_ms=103)
        compare_output(v, call)
        first["tenant"] = "other"
        with self.assertRaisesRegex(Violation, "replay"):
            compare_output(v, call)

    def test_interrupted_stream_charge(self):
        v, call = self.v, self.call
        v.exempt = lambda c: True
        self.parsed.update(complete=False, events=["", "x", "y", ""])
        self.seq["tokens"] = self.seq["tokens"][:7]
        charge = unit_bounds(v, [call])
        self.assertEqual(charge["requests"], (1, 1))
        self.assertEqual(charge["completion_tokens"], (4, 7))
        self.assertEqual(charge["prompt_tokens"], (512, 512))
        self.parsed["events"] = []
        self.seq["tokens"].clear()
        self.assertEqual(unit_bounds(v, [call])["requests"], (0, 0))

    def test_missing_engine_interruption_charge_fails_the_final_ledger(self):
        v, call = self.v, self.call
        call.update(phase="main", transport="sdk", finished_ms=100)
        v.final(call).update(first_event_ms=6, client_closed=False)
        self.parsed.update(complete=False, events=["x"]*4, error=None, finish=None)
        self.seq["tokens"] = self.seq["tokens"][:7]
        v.sdk_result = lambda c: dict(result="error", code="cancelled" if c["abort_after_events"] else "connection")
        # The control units supply the required retry and cancellation coverage.
        for index in range(100):
            tag = str(index)
            copy = dict(call, phase="billing-retry", id=tag, key=str(index//2), request_id=tag, abort_after_events=4)
            v.run["calls"].append(copy)
            v.legs[tag] = [dict(v.final(call), client_closed=True)]
            v.by_tag[tag] = [dict(self.seq, tag=tag)]
        rows = [dict(tenant="acme", unit_key=key, unit_id=i, admitted_ms=1, release=V1, adapter=None,
                     template="hy-chat/1", requests=1, prompt_tokens=512, completion_tokens=4)
                for i, key in enumerate(["k", *map(str, range(50))], 1)]
        usage = dict(release=V1, requests=51, prompt_tokens=512*51, completion_tokens=4*51, total_tokens=516*51)
        queries = [dict(label="usage", sent_ms=sent, status=200, tenant=tenant,
                        body=dict(data=[usage] if tenant == "acme" else []), **{"from": 0, "to": 1})
                   for sent in (10000, 40000) for tenant in ("acme", "globex")]
        v.billing_kill_ms = 20000
        v.run.update(ledger_snapshots=[dict(label="final", exit_code=0, at_ms=40000, rows=rows)],
                     epoch_ms=0, probes=[], usage_queries=queries)
        self.assertEqual(billing(v)["charged_rows"], 51)
        rows[0]["completion_tokens"] = 3
        with self.assertRaisesRegex(Violation, "outside"):
            billing(v)
        rows.pop(0)
        with self.assertRaisesRegex(Violation, "was not charged"):
            billing(v)


class ProvenanceTests(unittest.TestCase):
    def test_model_changes_rebuild_the_shared_pool(self):
        v = View.__new__(View)
        v.catalog = Catalog(ROOT / "contracts/release-catalog.json")
        v.prompt = lambda c, release: list(range(32))
        calls = [dict(request_id=str(i), tenant="acme") for i in range(100)]
        v.run = {"calls": calls}
        rows = [dict(model_release=V1, lora_release=None, tag=str(i), epoch=1,
                     opened_ms=i*10, prefill=[[16, 16, i*10+1]]) for i in range(100)]
        v.by_device = {"r": rows}
        rows[0]["prefill"] = [[0, 32, 1]]
        v.loads = {"r": [dict(kind="model", release=V1, event="load_end", at_ms=-1)]}
        self.assertEqual(provenance(v)["reusing_sequences"], 99)
        for event in ("load_end", "unload"):
            with self.subTest(event=event):
                v.loads["r"].append(dict(kind="adapter", release="support-r5", event=event, at_ms=9))
                provenance(v)
                v.loads["r"][-1].update(kind="model", release=V2)
                with self.assertRaisesRegex(Violation, "without an earlier"):
                    provenance(v)
                rows[1]["prefill"] = [[0, 32, 11]]
                provenance(v)
                rows[1]["prefill"] = [[16, 16, 11]]
                v.loads["r"].pop()


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.v = v = View.__new__(View)
        v.plan = "canary-rollback"
        v.times = dict(create=120000, weight=240000, rollback=420000)
        v.catalog = Catalog(ROOT / "contracts/release-catalog.json")
        v.run = dict(calls=[])
        v.by_tag, v.legs = defaultdict(list), defaultdict(list)
        v.success = lambda call: True
        v.served = lambda call: (call["release"], None, "")
        for group, (start, count) in enumerate(((150000, 12), (260000, 30))):
            for i in range(60):
                self.add(f"{group}-{i}", start, start+1, start+2, V2 if i < count else V1)

    def add(self, session, queued, sent, first, release):
        v, ident = self.v, str(len(self.v.run["calls"]))
        v.run["calls"].append(dict(id=ident, request_id=ident, phase="main", started_ms=queued,
                                   session=session, model="sim-7b", release=release))
        v.legs[ident].append(dict(status=200, sent_ms=sent, first_byte_ms=first, ended_ms=first+100))
        return ident

    def test_split_uses_the_admitted_attempt_and_handles_straddling(self):
        ident = self.add("queued", 239000, 251000, 251005, V2)
        self.v.legs[ident].insert(0, dict(status=409, sent_ms=239100, ended_ms=239200))
        self.add("crossing", 239000, 239900, 240100, V2)
        self.assertEqual([r["sessions"] for r in split(self.v)], [60, 61])

    def test_stickiness_brackets_admission_with_device_or_first_byte(self):
        self.add("0-0", 419100, 420100, 420200, V1)
        ident = self.add("0-0", 419200, 419800, 420300, V1)
        stickiness(self.v)
        self.v.by_tag[ident].append(dict(tag=ident, opened_ms=419900))
        with self.assertRaisesRegex(Violation, "before the boundary"):
            stickiness(self.v)

    def test_post_grace_violation_after_queuing(self):
        self.add("0-0", 419900, 425100, 425110, V2)
        with self.assertRaisesRegex(Violation, "after the boundary"):
            stickiness(self.v)


if __name__ == "__main__":
    unittest.main()
