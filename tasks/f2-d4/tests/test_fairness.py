"""Synthetic client and device timelines for REQ-F2-PRE-003."""
from concurrent.futures import Future
from contextlib import nullcontext
import unittest
from unittest.mock import Mock, patch

from native_grader.context import Inconclusive, TestFailure
from native_grader.f2 import fairness, wire
from native_grader.f2.clients import SECOND, TRANSIT


def response(tag, sent, end, endpoint='llm-a'):
    return wire.Response(tag=tag, status=200, endpoint=endpoint, sent_ns=sent - 10, sent_complete_ns=sent,
                         event_ns=[sent + 1, sent + 2 * SECOND], ended_ns=end)


class TimingTests(unittest.TestCase):
    def setUp(self):
        self.ctx = Mock(check=wire.require)
        self.target = response('target', 2 * SECOND, 37 * SECOND)
        self.older = response('old', SECOND, 5 * SECOND)
        self.near = response('near', 2 * SECOND + TRANSIT - 1, 7 * SECOND, 'llm-b')
        self.later = response('new', 2 * SECOND + TRANSIT, 72 * SECOND, 'llm-b')

    def test_short_stream_limit_is_inclusive_from_the_complete_send(self):
        streams = [response(str(i), SECOND + i, 4 * SECOND) for i in range(6)]
        fairness.first_tokens(self.ctx, streams, 2000)
        streams[4].event_ns[1] += 1
        with self.assertRaisesRegex(TestFailure, 'first token'):
            fairness.first_tokens(self.ctx, streams, 2000)

    def test_role_alone_is_not_a_token(self):
        self.target.event_ns.pop()
        with self.assertRaisesRegex(TestFailure, 'missing'):
            fairness.first_tokens(self.ctx, [self.target], 2000)

    def test_last_predecessor_across_addresses_and_exactly_30_seconds(self):
        fairness.judge_progress(self.ctx, self.target, [self.near, self.later, self.older])
        note = self.ctx.note.call_args.args[1]
        self.assertEqual((note['last'], note['predecessors'], note['later']), ('near', 2, 1))

    def test_a_send_exactly_100_ms_later_cannot_extend_the_deadline(self):
        # The first token arrived in time. The final byte is one nanosecond late.
        self.target.ended_ns += 1
        with self.assertRaisesRegex(TestFailure, 'last predecessor'):
            fairness.judge_progress(self.ctx, self.target, [self.older, self.near, self.later])

    def test_target_may_finish_before_its_predecessors(self):
        self.target.ended_ns = 4 * SECOND
        fairness.judge_progress(self.ctx, self.target, [self.older, self.later])

    def test_no_later_traffic_before_completion_is_not_a_pass(self):
        self.later.sent_complete_ns = self.target.ended_ns
        with self.assertRaises(Inconclusive):
            fairness.judge_progress(self.ctx, self.target, [self.older, self.later])


class PressureTests(unittest.TestCase):
    def setUp(self):
        self.ctx = Mock(check=wire.require, sealed_reads=nullcontext, devices=[Mock() for _ in range(3)])
        self.ctx.params = {'model': {'id': 'sim'}, 'device': {'block_tokens': 16, 'kv_capacity_tokens': 21504}}
        self.ctx.oracle.get.return_value.encode_chat.side_effect = lambda messages: [messages[0]] * 7500
        self.records = [response(str(i), SECOND, 15 * SECOND) for i in range(10)]
        for index, record in enumerate(self.records):
            record.body = {'messages': [index]}
        self.tokens = {r.tag: [{'produced_ns': 2 * SECOND}, {'produced_ns': 8 * SECOND}] for r in self.records}
        self.ctx.produced.return_value = self.tokens
        for i, device in enumerate(self.ctx.devices):
            device.seqs.side_effect = lambda tag, i=i: (
                [{'opened': SECOND, 'closed': 3 * SECOND if tag == '9' else None}] if int(tag) % 3 == i else [])

    def test_preempted_request_counts_while_it_has_no_sequence(self):
        fairness.pressure(self.ctx, self.records, 3 * SECOND)
        self.assertEqual(self.ctx.note.call_args.args[1]['waiting'], ['9'])

    def test_resumption_on_another_replica_ends_the_wait(self):
        self.ctx.devices[1].seqs.side_effect = lambda tag: [{'opened': 3 * SECOND, 'closed': None}]
        with self.assertRaisesRegex(Inconclusive, 'without a sequence'):
            fairness.pressure(self.ctx, self.records, 3 * SECOND)

    def test_an_unread_response_is_not_a_memory_wait(self):
        self.tokens['9'][-1]['produced_ns'] = 3 * SECOND
        with self.assertRaisesRegex(Inconclusive, 'without a sequence'):
            fairness.pressure(self.ctx, self.records, 3 * SECOND)

    def test_shared_prompts_cannot_establish_excess_demand(self):
        self.records[9].body = self.records[0].body
        with self.assertRaisesRegex(Inconclusive, 'excess KV demand'):
            fairness.pressure(self.ctx, self.records, 3 * SECOND)

    def test_missing_sequence_records_do_not_prove_a_wait(self):
        for device in self.ctx.devices:
            device.seqs.side_effect = lambda tag: []
        with self.assertRaisesRegex(TestFailure, 'sequence history'):
            fairness.pressure(self.ctx, self.records, 3 * SECOND)

    def test_missing_device_evidence_fails(self):
        self.tokens['2'] = []
        with self.assertRaisesRegex(TestFailure, 'device production'):
            fairness.pressure(self.ctx, self.records, 3 * SECOND)


class ReplenishmentTests(unittest.TestCase):
    def test_replacements_start_after_the_boundary_and_stop_on_target_completion(self):
        ctx, pool, target = Mock(seed=7702), Mock(), Future()
        ctx.prompt.side_effect = lambda m, **kw: m
        ctx.body.side_effect = lambda **kw: kw

        def finished(tag):
            job = Future()
            job.set_result(response(tag, SECOND, 3 * SECOND))
            return job

        def submit(_, body, **kw):
            self.assertEqual(body['messages'] + body['max_tokens'], 1280)
            if pool.submit.call_count == 3:
                target.set_result(response('target', 2 * SECOND, 4 * SECOND))
            return finished('new' + str(pool.submit.call_count))

        pool.submit.side_effect = submit
        with patch.object(fairness.clients, 'wait_until') as until, \
             patch.object(fairness.time, 'monotonic_ns', return_value=3 * SECOND):
            others = fairness.replenish(ctx, pool, [finished(i) for i in range(58)], target, 2 * SECOND)
        until.assert_called_once_with(2 * SECOND + TRANSIT)
        self.assertEqual(len({r.tag for r in others}), 61)
        self.assertEqual(pool.submit.call_count, 3)
