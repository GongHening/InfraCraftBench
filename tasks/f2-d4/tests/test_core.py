"""Regression cases for D4 dispatch, transport, workload windows and independent device evidence."""
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import yaml

from native_grader.context import Inconclusive, InfraError, TestFailure
from native_grader.f2 import api, inference, metrics, registry, wire, workloads
from native_grader.f2.context import InferenceContext
from native_grader.simaccel import Device

SECOND = 1_000_000_000


def context(**values):
    notes = {}
    return SimpleNamespace(check=wire.require, note=notes.__setitem__, notes=notes, **values)


class RegistryTests(unittest.TestCase):
    def test_plan_and_dispatch_agree_exactly(self):
        tests = yaml.safe_load((Path(__file__).parent / 'package/tests/tests.yaml').read_text())
        registry.load()
        self.assertCountEqual([t['id'] for t in tests], [f'F2-D4-{name}' for name in registry.CHECKS])
        for test in tests:
            with self.subTest(test=test['id']):
                checker = registry.resolve(test['id'])
                self.assertEqual(f'{checker.__module__}:{checker.__name__}', test['implementation_entry'])
        with self.assertRaises(KeyError):
            registry.resolve('F2-D3-LEAF-001')
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            registry.check('LEAF-001')(api.validation)


class StreamTests(unittest.TestCase):
    def test_only_literal_done_and_unicode_objects(self):
        self.assertEqual(wire.stream_event('[DONE]'), '[DONE]')
        self.assertEqual(wire.stream_event('{"data":"\\ud83c\\udf0d"}'), {'data': '🌍'})
        with self.assertRaises(TestFailure):
            wire.stream_event('"[DONE]"')
        for value in ('{"unused":"\\ud800"}', '{"nested":[{"\\udc00":1}]}', '{"unused":NaN}'):
            with self.assertRaises(ValueError):
                wire.stream_event(value)


class AccountingTests(unittest.TestCase):
    def test_single_and_batched_snapshots(self):
        device = Device('n1', 0, '.', '.', '.')
        device.sync = Mock()
        device._events = {'x': [dict(token=5)]}
        self.assertEqual(device.token_events('x'), [dict(token=5)])
        self.assertEqual(device.token_events(['x', 'y']), {'x': [dict(token=5)], 'y': []})
        self.assertEqual(device.sync.call_count, 2)
        device.rpc = Mock(side_effect=lambda _, body: {'tag': [dict(tag=tag) for tag in body['tag']]})
        self.assertEqual(device.tag_stats('x'), {'tag': 'x'})
        tags = [str(i) for i in range(10001)]
        self.assertEqual([r['tag'] for r in device.tag_stats(tags)], tags)
        self.assertEqual([len(call.args[1]['tag']) for call in device.rpc.call_args_list], [1, 10000, 1])
        device.rpc = Mock(return_value={'tag': [{'tag': 'wrong'}]})
        with self.assertRaises(InfraError):
            device.tag_stats(['x'])

    def test_preemptions_are_local_to_device_incarnation_epoch_and_tag(self):
        def entry(start, n, at, tag='x', incarnation=1, epoch=1):
            return tag, incarnation, [at, epoch, at], [at, 1, start, n]
        first = [entry(0, 8, 1), entry(8, 8, 2), entry(0, 8, 3, tag='y'), entry(0, 8, 4, epoch=2),
                 entry(0, 8, 5, incarnation=2), entry(20, 10, 6), entry(16, 4, 7)]
        ctx = context(devices=[Mock(), Mock()])
        ctx.devices[0].completed_entries.return_value = first
        ctx.devices[1].completed_entries.return_value = [entry(0, 8, 3)]
        responses = [wire.Response(tag=tag) for tag in ('x', 'y')]
        with self.assertRaises(Inconclusive):
            metrics.preempted(ctx, responses)
        first.extend((entry(7, 30, 8), entry(31, 1, 9)))
        self.assertEqual(metrics.preempted(ctx, responses), {'x': [(row[2], row[3]) for row in first[-2:]]})

    def test_reopened_sequence_cannot_recompute_and_sample_in_one_entry(self):
        ctx = context(devices=[Mock()])
        reply = wire.Response(tag='x')
        rows = [('x', 1, (1, 4, 1), (1, 10, 0, 80, 1)),
                ('x', 1, (2, 4, 2), (2, 11, 16, 64, 3)),
                ('x', 1, (3, 4, 3), (3, 11, 80, 1, 0))]
        ctx.devices[0].completed_entries.return_value = rows
        self.assertEqual(len(metrics.preempted(ctx, [reply])['x']), 1)
        rows[1:] = [('x', 1, (2, 4, 2), (2, 11, 16, 65, 1))]
        with self.assertRaisesRegex(TestFailure, 'NO_SAMPLE'):
            metrics.preempted(ctx, [reply])
        reply.first_attempt['sent_complete_ns'] = 1
        self.assertEqual(len(metrics.preempted(ctx, [reply])['x']), 1)

    def test_hits_need_the_right_label_and_device_prefill(self):
        ctx = context(params={'device': {'block_tokens': 16}})
        row = wire.Response(tag='x', expected={'prompt_tokens': 34, 'completion_tokens': 2})
        before = {'prefix_cache_hit_tokens_total': 4}
        after = {'prefix_cache_hit_tokens_total': 20}
        work = {'prefill_tokens': 18, 'decode_tokens': 1}
        with patch.object(metrics, 'accounting', return_value=[[work]]), \
             patch.object(metrics, 'recomputations', return_value={'x': []}):
            self.assertEqual(metrics.judge_hits(ctx, before, after, [row]), [16])
            with self.assertRaises(TestFailure):
                metrics.judge_hits(ctx, before, before, [row])
            for prefilled, decoded in ((18, 2), (17, 1), (35, 1)):
                work.update(prefill_tokens=prefilled, decode_tokens=decoded)
                with self.assertRaises(TestFailure):
                    metrics.judge_hits(ctx, before, after, [row])

    def test_request_deadline_applies_even_with_a_schedule(self):
        ctx = object.__new__(InferenceContext)
        response = wire.Response(status=200, sent_complete_ns=10, scheduled_ns=3,
                                 ended_ns=120 * SECOND + 11)
        with self.assertRaisesRegex(TestFailure, '120000 ms'):
            ctx.verify(response)


class ClusterWorkloads(unittest.TestCase):
    def test_closed_loop_clients_keep_their_own_connections(self):
        ctx = context(seed=5, verify_many=Mock())

        def send(body, *, pool, **options):
            return SimpleNamespace(sent_complete_ns=1, status=200, pool=pool, body=body)

        ctx.chat = send
        records = workloads.closed_loop(ctx, 3, 0, lambda i: (i, 'bench', []))
        self.assertEqual([r.body for r in records], [0, 1, 2])
        self.assertEqual(len({r.pool for r in records}), 3)
        ctx.verify_many.assert_called_once_with(records)

    def test_every_flush_is_checked_against_all_views_and_devices(self):
        ctx = context(endpoints={'services': {'admin': ['a', 'b']}}, prompt=Mock(), body=Mock(), chat=Mock(),
                      admin=Mock(return_value={'kv_blocks_used': 0}), empty=Mock(), cached_blocks=Mock(return_value=[0, 0]))
        api.kv_view(ctx)
        self.assertEqual(ctx.cached_blocks.call_count, 2)
        self.assertEqual(ctx.empty.call_count, 2)
        ctx.cached_blocks.return_value = [0, 1]
        with self.assertRaisesRegex(TestFailure, 'propagated'):
            api.kv_view(ctx)
        ctx.admin.return_value = {'kv_blocks_used': 1}
        with self.assertRaisesRegex(TestFailure, 'idle flush'):
            api.kv_view(ctx)

    def test_admin_deadline_begins_at_the_complete_send(self):
        ctx = object.__new__(InferenceContext)
        ctx.params = {'admin': {'prefix': '/admin/v1'}}
        ctx.endpoints = {'services': {'admin': ['a']}}
        reply = wire.Response(status=200, raw=b'{}', sent_ns=1, sent_complete_ns=100, ended_ns=100 + 5 * SECOND)
        with patch.object(wire, 'request', return_value=reply):
            ctx.admin('/kv/flush', {}, method='POST')
            reply.ended_ns += 1
            with self.assertRaisesRegex(TestFailure, '5000 ms'):
                ctx.admin('/kv/flush', {}, method='POST')

    def test_batching_requires_simultaneous_occupancy_and_strict_admission(self):
        ctx = context()
        long = [wire.Response(event_ns=[0, i + 1, 20 + i, 30], expected={'completion_tokens': 1}) for i in range(9)]
        short = wire.Response(sent_complete_ns=10, event_ns=[10, 19])
        inference.judge_admission(ctx, long, short)
        short.event_ns[1] = 20
        with self.assertRaisesRegex(TestFailure, 'waited'):
            inference.judge_admission(ctx, long, short)
        short.sent_complete_ns = 20
        with self.assertRaises(Inconclusive):
            inference.judge_admission(ctx, long, short)

    def test_only_tags_sent_in_the_shared_routing_window_count(self):
        ctx = context(charged=Mock(return_value=[15, 15, 70]))
        times = (0, 3 * SECOND - 1, 3 * SECOND, 12 * SECOND - 1, 12 * SECOND)
        requests = [wire.Response(tag=str(i), sent_complete_ns=100 + t, ended_ns=20 * SECOND)
                    for i, t in enumerate(times)]
        inference.judge_shared_routing(ctx, requests)
        ctx.charged.assert_called_once_with(['2', '3'])
        for ns in ([15, 14, 71], [0, 0, 0], [50, 50]):
            ctx.charged.return_value = ns
            with self.assertRaises(TestFailure):
                inference.judge_shared_routing(ctx, requests)
        with self.assertRaises(Inconclusive):
            inference.judge_shared_routing(ctx, requests[:2])
