"""The judgments of metrics.py on synthetic readings of the server and of the device."""
from types import SimpleNamespace
import unittest
from unittest import mock

import yaml

from staging import HERE, MODEL, MS, SECOND, Judged, fake

from native_grader import promparse
from native_grader.context import Inconclusive
from native_grader.f2 import wire
import metrics


class Metrics(Judged):
    def test_metrics_are_complete_before_the_first_request(self):
        rows = [(row["name"].replace("{p}", "llm_"), row["type"], row["labels"])
                for row in yaml.safe_load((HERE / "package/tests/metrics.yaml").read_text())]

        def text(answered, left_out=""):
            lines = []
            for name, kind, labels in rows:
                if name == left_out:
                    continue
                lines.append(f"# TYPE {name} {kind}")
                if kind == "histogram":
                    lines += [name + '_bucket{le="+Inf"} 0', name + "_sum 0", name + "_count 0"]
                elif not labels or answered:
                    lines.append(name + "{" + ",".join(f'{label}="x"' for label in labels) + "} 0")
            return promparse.parse("\n".join(lines))

        def schema(*expositions):
            readings = iter(expositions)
            with mock.patch.object(metrics, "lasting"):
                metrics.metrics_schema(fake(metrics=lambda: [next(readings)], chat=lambda body: None))
        schema(text(False), text(True))
        for before, after in ((text(False, "llm_queue_depth"), text(True)), (text(False, "llm_requests_total"), text(True)),
                              (text(False), text(False))):
            self.rejects(schema, before, after)

    def test_metrics_follow_the_responses_and_the_device(self):
        def answered(status, tokens=0, **members):
            model = MODEL if status == 200 else "missing-model"
            return wire.Response(status=status, body={"model": model}, expected={"completion_tokens": tokens}, **members)
        responses = [answered(200, 1), answered(200, 9), answered(404), answered(200, cancelled=True)]

        def reconcile(ok=3, missing=1, tokens=15, ttft=2, tpot=1, queue=0, used=4, unseen=0):
            """Two answers have 10 tokens together; the client of the last stream left after 5."""
            expositions = iter(["", f'llm_requests_total{{model="{MODEL}",code="200"}} {ok}\n'
                                    f'llm_requests_total{{model="unknown",code="404"}} {missing}\n'
                                    f'llm_tokens_generated_total{{model="{MODEL}"}} {tokens}\n'
                                    f'llm_ttft_seconds_count {ttft}\nllm_tpot_seconds_count {tpot}\n'])
            produced = iter([{"sys:probe": 3}, {"sys:probe": 8, "a": 1, "b": 9, "c": 5}])
            device = SimpleNamespace(stats=lambda: {"kv_blocks_allocated": 4}, tags=lambda: [
                {"tag": tag, "tokens_produced": str(count)} for tag, count in next(produced).items()])
            ctx = fake(devices=[device], metrics=lambda: [promparse.parse(next(expositions))],
                       metric={"queue_depth": queue, "kv_blocks_used": used}.get)
            metrics.reconcile(ctx, metrics.accounts(ctx), responses, unseen)
        reconcile()
        for wrong in (dict(ok=2, missing=2),      # the right total under the wrong codes
                      dict(ok=4), dict(ok=2), dict(tokens=10), dict(ttft=3), dict(tpot=2), dict(queue=1), dict(used=3)):
            with self.subTest(wrong):
                self.rejects(reconcile, **wrong)
        reconcile(unseen=2)                       # the server may have counted a client that left unseen, or not
        reconcile(ok=5, unseen=2)
        self.rejects(reconcile, ok=6, unseen=2)
        self.rejects(reconcile, ok=2, unseen=2)

    def test_latency_histograms_have_the_measured_means(self):
        # A stream with its tokens after 100, 200 and 300 ms, and a response in one piece with tokens after 300 and 500 ms.
        stream = wire.Response(tag="stream", body={"stream": True}, body_sent_ns=SECOND, expected={"completion_tokens": 3},
                               event_ns=[SECOND + at * MS for at in (50, 100, 200, 300, 301, 302)])
        whole = wire.Response(tag="whole", body={}, body_sent_ns=SECOND, expected={"completion_tokens": 2})
        produced = {"whole": [{"produced_ns": SECOND + 500 * MS}, {"produced_ns": SECOND + 300 * MS}]}
        ctx = fake(devices=[SimpleNamespace(token_events_for=lambda tags: {tag: produced[tag] for tag in tags})])

        def means(ttft, tpot):
            readings = [{"ttft_seconds_count": count, "ttft_seconds_sum": 7 + count * ttft,
                         "tpot_seconds_count": count, "tpot_seconds_sum": 7 + count * tpot} for count in (0, 2)]
            metrics.latency_means(ctx, [stream, whole], *readings)
        for near in ((.2, .15), (.11, .08), (.29, .22)):
            means(*near)
        for far in ((.09, .15), (.31, .15), (.2, .07), (.2, .23)):
            self.rejects(means, *far)

    def test_refused_and_given_up_requests_are_accounted_for(self):
        def accuracy(cancelled=True):
            def chat(body, verify=True, cancel_after=None):
                return wire.Response(status=200, cancelled=cancelled and cancel_after is not None)
            ctx = fake(chat=chat, body=lambda **members: members, empty=lambda flush: None)
            with mock.patch.multiple(metrics, accounts=mock.DEFAULT, reconcile=mock.DEFAULT, latency_means=mock.DEFAULT,
                                     lasting=mock.DEFAULT, closed=lambda *args: ["answer"]) as fakes, \
                    mock.patch.object(metrics.api, "rejected", return_value="refused"):
                metrics.metrics_accuracy(ctx)
            responses = fakes["reconcile"].call_args.args[2]
            return responses.count("refused"), len(responses), len(fakes["latency_means"].call_args.args[1])
        self.assertEqual(accuracy(), (5, 1 + 1 + 5 + 4, 2))
        self.rejects(accuracy, cancelled=False)


class Preemption(Judged):
    def test_recomputations_are_read_from_the_steps(self):
        def row(tag, epoch, at, position, size):
            return tag, 1, (at, epoch, at), (at, 1, position, size)
        rows = [row("a", 1, 10, 0, 100), row("a", 1, 20, 100, 1), row("a", 1, 40, 0, 102), row("a", 1, 50, 102, 1),
                row("chunks", 1, 10, 0, 64), row("chunks", 1, 20, 64, 36), row("chunks", 1, 40, 0, 64), row("chunks", 1, 50, 64, 37),
                row("chunks", 1, 60, 101, 1), row("fault", 1, 10, 0, 100), row("fault", 2, 30, 0, 100), row("fault", 2, 40, 100, 1)]
        for order in (rows, rows[::-1]):
            records = metrics.recomputations(SimpleNamespace(completed_entries=lambda tags: order), ["a", "chunks", "fault", "other"])
            self.assertEqual({tag: [step[2] for step, _ in found] for tag, found in records.items()},
                             {"a": [40], "chunks": [40, 50], "fault": [], "other": []})

    def test_a_test_without_a_preemption_says_nothing(self):
        responses = [wire.Response(tag=tag) for tag in ("a", "b")]
        ctx = fake(devices=[None])
        with mock.patch.object(metrics, "recomputations", return_value={"a": [1, 2], "b": []}):
            self.assertEqual(metrics.preempted(ctx, responses), {"a": [1, 2]})
        with mock.patch.object(metrics, "recomputations", return_value={"a": [], "b": []}), self.assertRaises(Inconclusive):
            metrics.preempted(ctx, responses)

    def test_the_counter_may_count_requests_or_their_records(self):
        def count(preemptions):
            readings = iter((5, 5 + preemptions))
            with mock.patch.multiple(metrics, closed=mock.DEFAULT, preempted=lambda ctx, responses: {"a": [1, 2], "b": [3]}):
                metrics.preemption_counter(fake(metric=lambda name: next(readings), empty=lambda flush: None))
        count(2)
        count(3)
        self.rejects(count, 1)
        self.rejects(count, 4)


if __name__ == "__main__":
    unittest.main()
