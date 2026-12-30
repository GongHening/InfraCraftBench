# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Populations behind the measured metrics, and the rules for batching, decode stalls and routing."""
from types import SimpleNamespace
import unittest

from evidence import Missing, Violation, WORKLOAD
from predicates import affinity, load_stalls, mixed_batching, slow_device, ttft_classes
from trial import finish_result


def steps_and_tokens(sequences, steps):
    """A device log of sequences (release index, first token, last token) and Steps (accept time, lora_count)."""
    tokens = [[t, str(number), "1", 0, 0, 0, release]
              for number, (release, first, last) in enumerate(sequences) for t in (first, last)]
    return {"releases": [str(index) for index in range(10)], "tokens": tokens,
            "steps": [[t, t + 9, 1, loras, loras, 1, 1, 0] for t, loras in steps]}


class Batching(unittest.TestCase):
    begin = WORKLOAD.WINDOWS["shared_steps"][0]

    def judged(self, decoding=5, loras=5, steps=200, streams=20, interval=1, first=1):
        end = self.begin + 10 * steps
        log = steps_and_tokens([(first + n, self.begin - 10, end) for n in range(decoding)],
                               [(self.begin + 10 * n, loras) for n in range(steps)])
        call = dict(body={"stream": True}, tenant="owner", adapter_ref="guide")
        response = SimpleNamespace(events=[("a", i * interval) for i in range(301)])
        return mixed_batching(SimpleNamespace(
            run={"devices": {"d1": log}}, phase=lambda phase: [call] * streams, success=lambda c: True,
            first_send=lambda c: WORKLOAD.WINDOWS["zipf_batching"][0], final=lambda c: response))

    def test_adapters_share_steps(self):
        detail = self.judged()
        self.assertEqual((detail["shared_steps"], detail["sharing_median"], detail["adapter_gap_ratio"]), (200, 1, 1))
        with self.assertRaisesRegex(Violation, "only 0.20 of the adapters"):
            self.judged(loras=1)

    def test_only_adapters_that_decode_together_count(self):
        # Three adapters, or four with one of them the base model (release 0), do not make a Step eligible.
        for change in ({"decoding": 3}, {"decoding": 4, "first": 0}):
            with self.subTest(change), self.assertRaisesRegex(Violation, "only 0 Steps"):
                self.judged(loras=3, **change)
        with self.assertRaisesRegex(Violation, "only 99 Steps"):
            self.judged(steps=99)

    def test_gap_ratio_needs_an_eligible_adapter_and_a_median(self):
        self.assertIsNone(self.judged(streams=19)["adapter_gap_ratio"])
        self.assertIsNone(self.judged(interval=0)["adapter_gap_ratio"])
        with self.assertRaisesRegex(Missing, "too few inter-token gaps"):
            self.judged(streams=10)


class Storm(unittest.TestCase):
    begin, end = WORKLOAD.WINDOWS["storm_measure"]

    def judged(self, loads, node="d1", streams=32):
        cold = [{"id": f"cold-{i}", "request_id": f"cold-{i}"} for i in range(64)]
        decode = [{"id": f"decode-{i}", "request_id": f"decode-{i}"} for i in range(32)]
        times = [self.begin + 20 * n for n in range(500)]
        return load_stalls(SimpleNamespace(
            case=lambda case: cold if case == "storm-cold" else decode, first_send=lambda call: 620000,
            tokens={call["request_id"]: [("d1", t, "7", "1", n, 5, "hot") for n, t in enumerate(times)]
                    for call in decode[:streams]},
            load_events=[(node, self.begin + offset, "load_start", "adapter", "cold", {}) for offset in loads],
            final=lambda call: SimpleNamespace(events=[("a", t) for t in times])))

    def test_loads_between_two_tokens(self):
        self.assertEqual(self.judged([21, 22, 45])["loads_between_tokens_max"], 2)
        with self.assertRaisesRegex(Violation, "3 adapter loads between two tokens"):
            self.judged([21, 22, 23])
        self.assertEqual(self.judged([21, 22, 23], node="d2")["loads_between_tokens_max"], 0)
        with self.assertRaisesRegex(Missing, "fewer than 24 streams"):
            self.judged([21], streams=23)


class Warmth(unittest.TestCase):
    def judged(self, warm=500, cold=20):
        calls = [{"id": str(n), "adapter_ref": "warm" if n < warm else "cold", "body": {"stream": True}}
                 for n in range(warm + cold)]
        wait = {"warm": 10, "cold": 300}
        return ttft_classes(SimpleNamespace(
            phase=lambda phase: calls, case=lambda case: [calls[0]] * 63 + [calls[-1]], success=lambda call: True,
            first_send=lambda call: 200000, fault_window=lambda at: False,
            final=lambda call: SimpleNamespace(first_content_ms=200000 + wait[call["adapter_ref"]]),
            bound_release=lambda call: (call["adapter_ref"], False),
            intervals=SimpleNamespace(where=lambda release, at: {"d1"} if release == "warm" else set())))

    def test_two_classes(self):
        detail = self.judged()
        self.assertEqual((detail["slot_warm_ttft_p95_ms"], detail["cold_ttft_p95_ms"], detail["storm_cold_ttft_max_ms"]),
                         (10, 300, 300))
        for change in ({"warm": 499}, {"cold": 19}):
            with self.subTest(change), self.assertRaisesRegex(Missing, "too few warm or cold"):
                self.judged(**change)


class Routing(unittest.TestCase):
    def residency(self, hits=700, misses=300, cold=100):
        """Requests served by d1, which holds their release, by d2, which does not, and for a release that no device holds."""
        begin = WORKLOAD.WINDOWS["zipf_affinity"][0]
        calls = [{"adapter_ref": "loaded" if n < hits + misses else "cold", "device": "d1" if n < hits else "d2"}
                 for n in range(hits + misses + cold)]
        return affinity(SimpleNamespace(
            phase=lambda phase: calls, first_send=lambda call: begin, success=lambda call: True,
            bound_release=lambda call: (call["adapter_ref"], False), first_device=lambda call: call["device"],
            intervals=SimpleNamespace(where=lambda release, at: {"d1"} if release == "loaded" else set()),
            healthy=lambda device, at: True, load_events=[("d2", begin, "load_start", "adapter", "cold", {})] * cold))

    def test_requests_go_where_their_release_is_loaded(self):
        detail = self.residency()
        self.assertEqual((detail["judged"], detail["hit_ratio"], detail["loads_per_request"]), (1000, 0.7, 100 / 1100))
        with self.assertRaisesRegex(Violation, "only 69.9% of the requests"):
            self.residency(hits=699, misses=301)
        with self.assertRaisesRegex(Missing, "only 499 requests"):
            self.residency(hits=499, misses=0)

    def slow_share(self, *counts):
        """The largest share for windows of 100 sequences, of which the given numbers open on the slow device."""
        begin, end = WORKLOAD.WINDOWS["slow"]
        sequences = {f"{window}/{n}": [("d2" if n < count else "d1", "1", "1", "guide",
                                        begin + 20000 + 10000 * window + 100 * n, None, None)]
                     for window, count in enumerate(counts) for n in range(100)}
        return slow_device(SimpleNamespace(
            faults_of=lambda kind: [{"target": "d2", "started_ms": begin, "ended_ms": end}], sequences=sequences,
            tags=sequences, phase=lambda phase: [{"id": "served"}], success=lambda call: True,
            hasty_refusal=lambda call, wait: False))["slow_max_share"]

    def test_a_slow_device_gets_few_new_sequences(self):
        self.assertEqual(self.slow_share(20, 3, 0, 1), 0.2)
        with self.assertRaisesRegex(Violation, "21.0% of the sequences"):
            self.slow_share(3, 0, 21, 0)


class Result(unittest.TestCase):
    def reduce(self, status):
        seed = 529177
        result = dict(status="INCONCLUSIVE", seeds=[seed], evidence=[],
                      checks=[dict(id="S12-BLD-001", gate=True, status="PASS"), dict(id="S12-REC-005", gate=True)])
        finish_result(result, [dict(seeds=[seed])] * 2,
                      {"S12-REC-005": {seed: (status, {"failover_gap_mean_ms": 80.0})}}, None)
        return result

    def test_metrics_belong_to_passing_checks(self):
        passed = self.reduce("PASS")
        self.assertEqual((passed["status"], passed["complete"], passed["performance_metrics"]),
                         ("PASS", True, {"failover_gap_mean_ms": 80.0}))
        for status, expected in (("FAIL", "FAIL"), ("INCONCLUSIVE", "INCONCLUSIVE"), ("VERIFIER_BUG", "INCONCLUSIVE")):
            with self.subTest(status):
                result = self.reduce(status)
                self.assertEqual((result["status"], result["performance_metrics"]), (expected, {}))


if __name__ == "__main__":
    unittest.main()
