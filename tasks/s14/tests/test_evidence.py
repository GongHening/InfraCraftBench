# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""S14 device, wire, workload coverage and timed usage observations without containers."""
import codecs
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import test_checks as fixture
import evaluator
import sdk_matrix


class WireTests(unittest.TestCase):
    def test_complete_first_choice_event_and_write_clock(self):
        row = dict(raw="", chunks=[], started_ns=0)
        connection = evaluator.TimedConnection("localhost")
        lines = [b'data: {"choices":[{"delta":{}},{"delta":{"content":"other"}}]}\n', b"\n",
                 b'data: {"choices":[{"delta":{"content":""}}]}\r\n', b"\r\n"]
        with patch.object(evaluator.HTTPConnection, "send"), \
                patch.object(evaluator.time, "monotonic_ns", side_effect=[100, 101, 102, 103, 3_000_100]):
            connection.send(b"headers")
            connection.send(b"body")
            row["sent_ns"] = connection.sent_ns
            evaluator.capture_stream(lines, row)
        self.assertEqual(row["sent_ns"], 100)
        self.assertEqual(evaluator.ttft(row), 3)
        partial = dict(raw="", chunks=[], sent_ns=0)
        evaluator.capture_stream(lines[:-1], partial)
        self.assertTrue(partial["malformed_sse"])
        self.assertIsNone(evaluator.ttft(partial))

    def test_multibyte_text_and_eos(self):
        # Simtok reserves IDs 16 through 271 for individual bytes.
        class Decoder:
            eos_id = 2

            def stream(self):
                self.decoder = codecs.getincrementaldecoder("utf-8")("replace")
                return self

            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

            def push(self, token):
                return self.decoder.decode(bytes([token - 16]))

            def finish(self):
                return self.decoder.decode(b"", final=True)

        with patch.object(evaluator, "tokenizer", return_value=Decoder()):
            self.assertEqual(evaluator.token_events([16 + b for b in "é".encode()] + [2]), ["", "é", ""])
            self.assertEqual(evaluator.token_events([16 + 0xe2, 16 + 0x82]), ["", "\ufffd"])
            self.assertEqual(evaluator.token_events([16 + 0xe2, 2]), ["", "\ufffd"])

    def test_stream_events_match_device_samples(self):
        pieces = ["", "é", ""]
        tokens = [211, 185, 2]
        oracle = dict(text="é", tokens=tokens, token_events=pieces, prompt_tokens=11, completion_tokens=3,
                      finish_reason="stop")
        admission = dict(tag="request", p0=0, tokens=tokens, productions=[
            dict(tag="request", pos_last=10+i, token=t, produced_ns=50+i) for i, t in enumerate(tokens)])

        def check(sent, info=admission):
            raw = sdk_matrix.sse_body(sent).decode().replace('"length"', '"stop"')
            events = [json.loads(line[6:]) for line in raw.splitlines() if line.startswith("data: {")]
            events[-1]["usage"].update(completion_tokens=3, total_tokens=14)
            lines = ["data: " + json.dumps(e) for e in events] + ["data: [DONE]"]
            row = dict(body=dict(stream=True), oracle=oracle, raw="".join(s + "\n\n" for s in lines),
                       chunks=[[100+i, s] for i, s in enumerate(lines)])
            return {problem["field"] for problem in evaluator.mismatches(row, info)}

        self.assertEqual(check(pieces), set())
        for changed in (["é"], ["", "", "é"], ["é", "", ""]):
            self.assertIn("token events", check(changed))
        for field, value in (("produced_ns", 101), ("tag", "other"), ("pos_last", 9), ("token", 4)):
            info = copy.deepcopy(admission)
            info["productions"][0][field] = value
            self.assertEqual(check(pieces, info), {"token production"})

    def test_adjacent_writes_never_rewind(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(evaluator, "EVENTS", Path(folder)), \
                patch.object(evaluator, "DEVICES", ("d1",)):
            path = Path(folder) / "d1/events"
            path.mkdir(parents=True)
            (path / "tags.log").write_text("1\ttag\n")
            rows = {"r": dict(tenant=1, oracle=dict(prompt_ids=list(range(17)), tokens=[8]))}
            for start in (0, 8, 16, 17):
                traces = {"seq": [(1, 2, 0, 1, 1, 0, 1, 0, 0, 1, 0)],
                          "ent": [(1, 2, 0, 16, 3), (2, 2, start, 1, 1)],
                          "tok": [(2, 5, 2, 0, 1, 16, 8, 1, 0, 1, 0)],
                          "step": [(1, 0, 2, 0, 3), (2, 0, 4, 0, 5)]}
                with patch.object(evaluator, "bin_records", side_effect=lambda d, p, *args: traces[p.split("-")[0]]):
                    data = evaluator.replay(rows, {}, {"tag": "r"})
                self.assertEqual(bool(data["block_errors"]), start != 16)
                self.assertEqual(data["observed"]["r"]["productions"],
                                 [dict(tag="tag", pos_last=16, token=8, produced_ns=5)])


class WorkloadTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.checks, cls.ev = fixture.run_evaluation()
        cls.context = cls.ev.context
        cls.records = cls.context["records"]

    def test_quota_requires_paired_requests_and_all_devices(self):
        quota = self.context["quota"]
        self.assertEqual(sorted(self.checks["S14-EVC-001"]["paired_prompts"].values()), [15, 15])
        for phase in ("first", "second"):
            for missing in (1, 15):
                self.ev.quota_bound(self.records, dict(quota, **{phase: quota[phase][missing:]}))
                self.assertFalse(self.ev.checks["S14-EVC-001"]["ok"])
        self.ev.quota_bound(self.records, dict(quota, sample={"d1": quota["sample"]["d1"]}))
        self.assertIsNone(self.ev.checks["S14-EVC-001"]["ok"])
        live = self.context["live-policy"]
        self.ev.live_quotas(self.records, dict(live, views=live["views"][:-1]))
        self.assertFalse(self.ev.checks["S14-EVC-004"]["ok"])
        for label in ("new-tenant", "quota-lowered"):
            observed = dict(self.records["observed"])
            first, second = live["probes"][label][0]
            rid = second["request_id"]
            self.assertEqual(observed[first["request_id"]]["device"], observed[rid]["device"])
            observed[rid] = dict(observed[rid], p0=0)
            self.ev.live_quotas(dict(self.records, observed=observed), live)
            self.assertFalse(self.ev.checks["S14-EVC-004"]["ok"])

    def test_only_real_arrivals_count(self):
        ids = list(range(evaluator.CROWD))
        done = [Mock() for _ in ids]
        for request in done:
            request.done.return_value = True
        with patch.object(evaluator, "time", fixture.Clock()), patch.object(evaluator, "arrivals") as arrivals:
            arrivals.return_value = dict.fromkeys(ids[:11])
            self.assertFalse(evaluator.wait_for_crowd(ids, done)["ready"])
            arrivals.return_value = dict.fromkeys(ids[:12])
            status = evaluator.wait_for_crowd(ids, done)
            self.assertEqual(status["count"], 12)
            self.assertGreaterEqual(status["quiet_s"], .3)

    def test_fairness_reports_pending_and_already_drained_queues(self):
        phase = self.context["crowd"]
        self.assertGreater(self.checks["S14-EVC-005"]["probes_with_backlog"], 0)
        probes = [dict(row, sent_ns=10**17) for row in phase["probes"]]
        observed = dict(self.records["observed"])
        for probe in probes:
            rid = probe["request_id"]
            observed[rid] = dict(observed[rid], accept_ns=probe["sent_ns"] + 1)
        self.ev.fair_admission(dict(self.records, observed=observed), dict(phase, probes=probes))
        result = self.ev.checks["S14-EVC-005"]
        self.assertTrue(result["ok"])
        self.assertEqual(result["probes_with_backlog"], 0)

    def test_pressure_demand_is_distinct_from_allocated_blocks(self):
        self.assertEqual(evaluator.peak_demand([(0, 4, 2), (1, 4, 2), (4, 5, 3)]), 4)
        result = self.checks["S14-EVC-002"]
        self.assertEqual(result["running_budget_blocks"], 288)
        self.assertGreaterEqual(result["running_budget_blocks"], 2 * (2048 // evaluator.BLOCK))
        self.assertLess(result["running_budget_blocks"] + evaluator.ENGINE_RESERVE,
                        3 * min(r["demand_blocks"] for r in result["outcomes"]))
        self.assertEqual([r["quota"] for r in result["quota_updates"]], [896, 32])
        self.assertGreater(result["completion_rate_per_s"], 0)
        self.assertGreater(sum(r["demand_blocks"] for r in result["outcomes"]), result["running_budget_blocks"])
        self.assertTrue(all(0 < r["demand_blocks"] <= 128 for r in result["outcomes"]))
        self.assertEqual(sum(d["dispatched"] for d in result["pressure_devices"].values()), 24)

    def test_pressure_requires_updates_and_restores_quota_after_failure(self):
        phase = self.context["pressure"]
        self.ev.pressure(self.records, dict(phase, quota_updates=phase["quota_updates"][:1]))
        self.assertFalse(self.ev.checks["S14-EVC-002"]["ok"])
        test = evaluator.Evaluation.__new__(evaluator.Evaluation)
        test.tenants = copy.deepcopy(self.ev.tenants)
        test.request = Mock(return_value=dict(status=200))
        test.pressure_requests = Mock(side_effect=RuntimeError("unavailable"))
        with patch.object(evaluator.time, "sleep") as sleep:
            with self.assertRaisesRegex(RuntimeError, "unavailable"):
                test.pressure_phase()
            self.assertEqual([call.kwargs["body"]["cache_quota_blocks"] for call in test.request.call_args_list],
                             [896, 32])
            self.assertEqual(len(sleep.call_args_list), 2)
            self.assertTrue(all(call.args[0] >= 5 for call in sleep.call_args_list))
        self.assertEqual(test.tenants[2]["cache_quota_blocks"], 32)

    def test_residency_after_a_timely_warmup(self):
        reads = self.context["residency"]
        rid = reads[-1]["request_id"]
        observed = dict(self.records["observed"])
        observed[rid] = dict(observed[rid], p0=0)
        self.ev.shared_capacity(dict(self.records, observed=observed), self.context["shared"], self.context["capacity"], reads)
        check = self.ev.checks["S14-SHR-003"]
        self.assertFalse(check["ok"])
        self.assertEqual(check["not_resident_in_time"], [])
        self.assertEqual(check["mature_misses"], [rid])
        sample = copy.deepcopy(self.records["sample"])
        sample["d2"]["GetAdminStats"]["device"]["kv_blocks_allocated"] = 0
        self.ev.shared_capacity(dict(self.records, sample=sample), self.context["shared"], self.context["capacity"], reads)
        self.assertFalse(self.ev.checks["S14-SHR-003"]["ok"])

    def test_late_usage_fails_even_if_final_ledger_matches(self):
        normal = copy.deepcopy(self.context["normal-visibility"])
        late = normal["samples"][0][-1]
        self.assertGreaterEqual(late["started_ns"] - normal["ended_ns"], 5_000_000_000)
        late["raw"] = "{}"
        end = self.context["usage-end"]
        self.ev.usage(self.records, end - 3600, self.context["usage-split"], end, normal)
        self.assertEqual(self.ev.checks["S14-BIL-002"]["problems"], [])
        self.assertFalse(self.ev.checks["S14-BIL-002"]["ok"])
        recovery = copy.deepcopy(self.context["recovery-visibility"])
        late = recovery[0][-1]
        self.assertGreaterEqual(late["started_ns"] - self.context["usage-faults"]["ready_ns"], 10_000_000_000)
        late["raw"] = "{}"
        self.ev.settled_faults(self.records, self.context["usage-faults"], self.context["fault-totals"],
                               self.context["audit"], self.context["ledger"], recovery)
        self.assertEqual(self.ev.checks["S14-BIL-004"]["wrong_totals"], [])
        self.assertFalse(self.ev.checks["S14-BIL-004"]["ok"])

    def test_sdk_must_keep_the_stream_token_events(self):
        e2e = copy.deepcopy(self.context["sdk-e2e"])
        self.assertTrue(self.ev.sdk_calls_ok(e2e, {}))
        e2e["typescript"][-1]["value"]["token_events"] = []
        self.assertFalse(self.ev.sdk_calls_ok(e2e, {}))


if __name__ == "__main__":
    unittest.main()
