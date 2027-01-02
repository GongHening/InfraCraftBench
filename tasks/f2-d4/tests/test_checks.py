"""Each check accepts a compliant service and rejects a violation, on synthetic observations."""
from collections import Counter
from contextlib import nullcontext
import json
from pathlib import Path
import random
import subprocess
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import yaml

HERE = Path(__file__).parent
from native_grader.f2 import api, metrics, wire
from native_grader.f2 import context, inference, operations
from native_grader.f2.context import Inconclusive, InfraError, TestFailure

CONFIG = json.loads((HERE / 'package/tests/params.json').read_text())
MS = 1_000_000
BUSY = json.dumps({'error': {'message': '', 'type': 'overloaded', 'param': None, 'code': None}}).encode()


def busy(sent=0, wait_ms=1, **kw):
    return wire.Response(status=503, headers={'retry-after': '1'}, raw=BUSY, sent_ns=sent, sent_complete_ns=sent,
                         header_ns=sent + wait_ms * MS, ended_ns=sent + wait_ms * MS, **kw)


def device(node='n1', **stats):
    result = Mock(node=node)
    result.stats.return_value = {'kv_blocks_allocated': 0, 'seqs_open': 0, **stats}
    return result


def synthetic(check='X', **kw):
    """A context with the real parameters whose requests all succeed."""
    ctx = Mock(test={'id': 'F2-D4-' + check, 'timeout_s': 60}, seed=1123, depth=4, run_index=0, records=[], notes={},
               faulted=False, params=CONFIG['params'], cal=CONFIG['calibration'], devices=[device()], pkg=HERE / 'package',
               endpoints={'services': {'llm': ['n4:1'], 'admin': ['n4:2'], 'metrics': ['n4:2']}}, **kw)
    ctx.check = wire.require
    ctx.body = lambda **changes: {'model': 'sim-7b-v1', 'messages': [], 'max_tokens': 32, 'temperature': 0, **changes}
    ctx.prompt = lambda tokens, prefix='', **_: [{'role': 'user', 'content': f'{prefix}/{tokens}'}]
    ctx.sealed_reads = nullcontext
    ctx.tokens.return_value = []
    return ctx


class StartupTests(unittest.TestCase):
    LOAD = 7_000 * MS

    def judge(self, listening=100 * MS, ready=503, chat=None, missing=0):
        seen = {'listening_ns': listening, 'last_missing_ns': missing,
                'readyz': [wire.Response(status=ready, ended_ns=200 * MS)],
                'chat': [chat or busy(300 * MS)]}
        inference.judge_startup(synthetic(), seen, self.LOAD)

    def test_unready_server_that_listens_passes(self):
        self.judge()

    def test_endpoints_after_the_load(self):
        for late in (0, self.LOAD + 1):
            with self.assertRaisesRegex(TestFailure, 'listening addresses'):
                self.judge(listening=late, missing=self.LOAD)
            with self.assertRaisesRegex(InfraError, 'pre-load observation'):
                self.judge(listening=late, missing=self.LOAD - 1)

    def test_ready_before_the_load(self):
        with self.assertRaisesRegex(TestFailure, 'no model loaded'):
            self.judge(ready=200)

    def test_chat_before_the_load(self):
        with self.assertRaisesRegex(TestFailure, 'expected HTTP 503'):
            self.judge(chat=wire.Response(status=200, sent_complete_ns=300 * MS, ended_ns=301 * MS))
        with self.assertRaisesRegex(TestFailure, 'within 1000 ms'):
            self.judge(chat=busy(300 * MS, wait_ms=1001))

    def test_no_probe_before_the_load_is_not_a_pass(self):
        with self.assertRaises(InfraError):
            self.judge(chat=busy(self.LOAD - 10))

    def test_short_unloaded_interval_counts_complete_replies(self):
        sent = self.LOAD - 500 * MS
        response = busy(sent, wait_ms=20)
        self.judge(chat=response)
        response.headers.clear()
        with self.assertRaises(TestFailure):
            self.judge(chat=response)
        response.status = 200
        with self.assertRaisesRegex(TestFailure, 'expected HTTP 503'):
            self.judge(chat=response)
        with self.assertRaises(InfraError):
            self.judge(chat=busy(sent, wait_ms=501))

    def test_startup_deadline_is_inclusive_even_if_the_response_crosses_the_load(self):
        sent = self.LOAD - 1000 * MS
        self.judge(chat=busy(sent, wait_ms=1000))
        with self.assertRaisesRegex(TestFailure, 'within 1000 ms'):
            self.judge(chat=busy(sent, wait_ms=1001))

    def test_a_ready_status_before_the_load(self):
        clusters = [SimpleNamespace(premature_readiness=claim) for claim in (None, '0 of 3 models loaded')]
        for before, after in ((0, 1), (1, 0)):
            ctx = synthetic(cluster=clusters[before], redeploy=lambda: setattr(ctx, 'cluster', clusters[after]))
            with patch.object(inference, 'probe_startup'), self.assertRaisesRegex(TestFailure, '0 of 3'):
                inference.readiness(ctx)

    def test_probe_waits_for_the_new_endpoints_file(self):
        with tempfile.TemporaryDirectory() as root:
            old = object()
            new = SimpleNamespace(deploy_dir=Path(root), tenants={'bench': {'api_key': 'k'}})
            document = {'services': {'llm': ['10.0.0.4:1'], 'admin': ['10.0.0.4:2'], 'metrics': ['10.0.0.4:2']}}
            ctx = synthetic(cluster=old)
            ctx.pkg = Path(root)
            (ctx.pkg / 'task/interfaces').mkdir(parents=True)
            schema = HERE.parent / 'environment/task/interfaces/endpoints.schema.json'
            (ctx.pkg / 'task/interfaces/endpoints.schema.json').write_text(schema.read_text())
            turns = []
            def wait(_):
                turns.append(1)
                if len(turns) == 2:
                    ctx.cluster = new
                    (new.deploy_dir / 'endpoints.json').write_text('{"serv')
                elif len(turns) == 3:
                    (new.deploy_dir / 'endpoints.json').write_text(json.dumps(document))
                return len(turns) == 6
            answers = lambda address, path, *a, **kw: wire.Response(status=503, endpoint=address)
            with patch.object(inference.wire, 'request', side_effect=answers) as request, \
                 patch.object(inference.socket, 'create_connection') as connect:
                seen = inference.probe_startup(ctx, old, SimpleNamespace(wait=wait))
            self.assertEqual(connect.call_count, 2)
            self.assertTrue(seen['listening_ns'])
            self.assertEqual((len(seen['readyz']), len(seen['chat'])), (3, 3))
            self.assertEqual({call.args[0] for call in request.call_args_list}, {'10.0.0.4:1', '10.0.0.4:2'})


class ReadinessTests(unittest.TestCase):
    def settle(self, status=200, loaded=True, since=0, faulted=False, **answer):
        ctx = object.__new__(context.InferenceContext)
        ctx.params, ctx.cal = CONFIG['params'], CONFIG['calibration']
        ctx.missing_admin = {'n1:2'} if faulted else set()
        ctx.endpoints = {'services': {'admin': ['n1:2', 'n2:2']}}
        items = [{'release': 'sim-7b-v1', 'state': 'LOADED_LOADED', 't_load_end_ns': str(500 * MS)}] if loaded else []
        holder = Mock()
        holder.rpc.return_value = {'item': items}
        ctx._get_cluster = lambda: SimpleNamespace(devices=[holder])
        clock = SimpleNamespace(now=0)
        def sleep(seconds):
            clock.now += round(seconds * 1e9)
        probes = []
        def request(address, path, **kw):
            probes.append(clock.now)
            first = address == 'n1:2'
            return wire.Response(endpoint=address, status=status if first else 200, **(answer if first else {}))
        with patch.object(context, 'time', SimpleNamespace(sleep=sleep, monotonic=lambda: clock.now / 1e9,
                                                           monotonic_ns=lambda: clock.now)), \
             patch.object(context.wire, 'request', request):
            ctx.settled(since)
        return probes

    def test_probes_start_15_s_after_the_load_or_the_kill(self):
        self.assertTrue(all(at >= 15_500 * MS for at in self.settle()))
        self.assertTrue(all(at >= 24_000 * MS for at in self.settle(since=9_000 * MS)))

    def test_503_at_one_address_fails(self):
        with self.assertRaisesRegex(TestFailure, '/readyz answered'):
            self.settle(status=503)

    def test_only_a_fault_excuses_a_missing_process(self):
        self.settle(status=0, undelivered=True, faulted=True)
        with self.assertRaises(TestFailure):
            self.settle(status=0, undelivered=True)

    def test_missing_reload_is_not_a_pass(self):
        with self.assertRaises(Inconclusive):
            self.settle(loaded=False)


class MetricsTests(unittest.TestCase):
    def judge(self, allocated=7, **changes):
        records = []
        for i, stream in enumerate((True, False)):
            start = 1000 * MS * (i + 1)
            records.append(wire.Response(status=200, tag=str(i), body={'stream': stream, 'model': 'sim-7b-v1'},
                                         sent_complete_ns=start,
                                         event_ns=[start, start + 100 * MS, start + 110 * MS, start + 111 * MS],
                                         expected={'completion_tokens': 2}))
        ctx = synthetic()
        ctx.produced.return_value = {'1': [dict(position=p, produced_ns=2100 * MS + 10 * MS * p) for p in (0, 1)]}
        ctx.allocated_blocks.return_value = allocated
        ctx.metric.side_effect = {'queue_depth': changes.pop('queue_depth', 0),
                                  'kv_blocks_used': changes.pop('kv_blocks_used', 7)}.__getitem__
        key = ('200', 'sim-7b-v1')
        before = dict(responses=Counter({key: 1}), tokens_generated_total=5, produced=5,
                      ttft_seconds_count=0, ttft_seconds_sum=0, tpot_seconds_count=0, tpot_seconds_sum=0)
        after = dict(responses=Counter({key: changes.pop('model', 3), ('400', ''): changes.pop('errors', 1),
                                        ('500', ''): changes.pop('extra', 0)}),
                     tokens_generated_total=9, produced=9, ttft_seconds_count=2, ttft_seconds_sum=.2,
                     tpot_seconds_count=2, tpot_seconds_sum=.02)
        after.update(changes)
        with patch.object(metrics, 'accounts', return_value=after):
            metrics.reconcile(ctx, before, [*records, wire.Response(status=400, body={'model': 'unknown'})])
        metrics.latency_means(ctx, records, before, after)

    def test_accurate_metrics_pass(self):
        self.judge()

    def test_each_inaccuracy_fails(self):
        for change in (dict(errors=0), dict(extra=1), dict(model=2), dict(tokens_generated_total=10), dict(queue_depth=1),
                       dict(kv_blocks_used=6), dict(ttft_seconds_count=1), dict(tpot_seconds_count=3),
                       dict(ttft_seconds_sum=200), dict(tpot_seconds_sum=.004)):
            with self.subTest(change), self.assertRaises(TestFailure):
                self.judge(**change)

    def test_addresses_are_added_up(self):
        from native_grader import promparse
        text = ('llm_requests_total{model="sim-7b-v1",code="200"} 2\nllm_requests_total{model="unknown",code="200"} 1\n'
                'llm_requests_total{model="unknown",code="400"} 5\nllm_ttft_seconds_count 2\n')
        ctx = synthetic()
        ctx.metrics.return_value = [promparse.parse(text)] * 2
        ctx.devices[0].all_tags.return_value = [{'tag': 'user', 'tokens_produced': '4'},
                                                {'tag': 'sys:probe', 'tokens_produced': '10'}]
        total = metrics.accounts(ctx)
        self.assertEqual(total['responses'], {('200', 'sim-7b-v1'): 4, ('200', 'unknown'): 2, ('400', ''): 10})
        self.assertEqual((total['produced'], total['ttft_seconds_count']), (4, 4))


class OverloadTests(unittest.TestCase):
    def judge(self, first=200, open_ms=5000, extra=None, tokens=()):
        ctx = synthetic()
        ctx.tokens.return_value = list(tokens)
        ctx.devices[0].completed_entries.return_value = []
        held = [wire.Response(status=200, sent_complete_ns=i + 1, ended_ns=open_ms * MS) for i in range(64)]
        held[0].status = first
        operations.judge_overload(ctx, held, extra or [busy((1100 + i) * MS) for i in range(8)])
        return ctx

    def test_limit_is_enforced(self):
        self.assertEqual(self.judge().verify.call_count, 64)

    def test_503_below_the_limit(self):
        with self.assertRaisesRegex(TestFailure, 'below the in-flight limit'):
            self.judge(first=503)

    def test_accepted_above_the_limit(self):
        accepted = [wire.Response(status=200, sent_complete_ns=1100 * MS) for _ in range(8)]
        with self.assertRaisesRegex(TestFailure, 'expected HTTP 503'):
            self.judge(extra=accepted)

    def test_slow_or_working_rejection(self):
        with self.assertRaisesRegex(TestFailure, 'more than 100 ms'):
            self.judge(extra=[busy((1100 + i) * MS, wait_ms=150) for i in range(8)])
        with self.assertRaisesRegex(TestFailure, 'device work'):
            self.judge(tokens=[1])

    def test_each_full_rejection_including_the_body_has_100_ms(self):
        extra = [busy((1100 + i) * MS, wait_ms=100) for i in range(8)]
        self.judge(extra=extra)
        extra[-1].ended_ns += 1
        with self.assertRaisesRegex(TestFailure, 'more than 100 ms'):
            self.judge(extra=extra)

    def test_a_different_address_is_not_full(self):
        with self.assertRaisesRegex(TestFailure, 'below the in-flight limit'):
            self.judge(extra=[busy(1100 * MS, endpoint='peer:80')])

    def test_unfilled_limit_is_not_a_pass(self):
        with self.assertRaises(Inconclusive):
            self.judge(open_ms=1150)

    def test_enduring_stream_skips_an_early_end(self):
        ctx = synthetic()
        ctx.oracle.expected.side_effect = [({'completion_tokens': 9}, []), ({'completion_tokens': 256}, [])]
        body = operations.enduring_stream(ctx, 256, 256)
        self.assertIn('463 1 ', body['messages'][0]['content'])


class SharingTests(unittest.TestCase):
    def test_survivors_and_a_later_request_are_verified(self):
        ctx = synthetic()
        bodies = []
        def chat(body, *, verify=True, cancel_after=None, arm_disconnect=None):
            bodies.append(body)
            return wire.Response(status=200, body=body, cancelled=bool(cancel_after or arm_disconnect))
        ctx.chat.side_effect = chat
        inference.cancelled_sharers(ctx)
        self.assertEqual(ctx.verify.call_count, 12)
        self.assertEqual(bodies[0], bodies[-1])
        self.assertTrue(all('/2048' in body['messages'][0]['content'] for body in bodies))
        ctx.verify.side_effect = TestFailure('text differs')
        with self.assertRaisesRegex(TestFailure, 'text differs'):
            inference.cancelled_sharers(ctx)

    def test_no_closed_stream_is_not_a_pass(self):
        ctx = synthetic()
        ctx.chat.return_value = wire.Response(status=200)
        with self.assertRaises(Inconclusive):
            inference.cancelled_sharers(ctx)

    def test_shared_prefixes_cover_the_request_forms(self):
        ctx = synthetic()
        ctx.oracle.expected.return_value = ({'text': 'some generated text'}, [])
        cuts, bodies = [], []
        ctx.chat.side_effect = lambda body, cancel_after=None, verify=True: (cuts.append(cancel_after), bodies.append(body))
        ctx.parallel.side_effect = lambda batch, clients: bodies.extend(batch)
        inference.shared_prefixes(ctx)
        dialogues = [body for body in bodies if len(body['messages']) == 2]
        self.assertEqual(len({body['messages'][0]['content'] for body in dialogues}), 3)
        self.assertEqual(len({body['messages'][1]['content'] for body in dialogues}), 12)
        self.assertEqual({body['stream'] for body in dialogues}, {True, False})
        self.assertTrue(any('seed' in body for body in dialogues) and any('stop' in body for body in dialogues))
        self.assertEqual({cut for cut in cuts if cut}, {1, 6})
        ctx.parallel.side_effect = TestFailure('tokens differ')
        with self.assertRaisesRegex(TestFailure, 'tokens differ'):
            inference.shared_prefixes(ctx)

    def test_every_address_serves_every_tenant(self):
        ctx = synthetic()
        ctx.endpoints['services']['llm'] = ['a', 'b']
        ctx.cluster.tenants = {'bench': {'status': 'active'}, 'acme': {'status': 'active'}, 'paused': {'status': 'suspended'}}
        with patch.object(inference, 'rejected') as rejected:
            inference.every_tenant(ctx)
        self.assertCountEqual([(c.kwargs['address'], c.kwargs['tenant']) for c in ctx.chat.call_args_list],
                              [(a, t) for a in 'ab' for t in ('bench', 'acme')])
        self.assertEqual([(c.kwargs['address'], c.kwargs['tenant'], c.kwargs['code']) for c in rejected.call_args_list],
                         [('a', 'paused', 403), ('b', 'paused', 403)])


class CacheTests(unittest.TestCase):
    def test_idle_reuse_checks_each_pair_and_rejects_a_miss(self):
        ctx = synthetic("COMP-015")
        ctx.chat.return_value = SimpleNamespace(tag="t", sent_complete_ns=2, ended_ns=1)
        ctx.tag_stats.return_value = {"prefill_tokens": 0}
        inference.prefix_reuse(ctx)
        self.assertEqual([c.args[0] for c in ctx.sleep.call_args_list], [2, 28, 2, 28])
        messages = [c.args[0]["messages"][0]["content"] for c in ctx.chat.call_args_list]
        self.assertEqual(messages, [f"1123:{i}: cache /{n}" for i, n in
                                    enumerate((1024, 1500, 2048, 2999)) for _ in range(2)])
        self.assertEqual(ctx.verify.call_count, 8)
        ctx.note.assert_called_once_with("prefix_hits", [1.0] * 4)
        ctx.tag_stats.return_value = {"prefill_tokens": 1024}
        with self.assertRaisesRegex(TestFailure, "did not reuse"):
            inference.prefix_reuse(ctx)

    def test_view_is_bounded_by_the_devices(self):
        ctx = synthetic()
        ctx.allocated_blocks.return_value = 300
        ctx.cached_blocks.return_value = [300, 256]
        self.assertEqual(inference.bounded_cache_view(ctx), [300, 256])
        ctx.cached_blocks.return_value = [256, 301]
        with self.assertRaisesRegex(TestFailure, 'exceed'):
            inference.bounded_cache_view(ctx)

    def retention(self, views, flushed=(0,)):
        ctx = synthetic('OPS-009')
        ctx.cached_blocks.return_value = list(flushed)
        module = SimpleNamespace(bounded_cache_view=Mock(side_effect=views))
        with patch.dict('sys.modules', {'native_grader.f2.inference': module}), \
             patch.object(operations, 'wait_until_ns') as wait, \
             patch.object(operations, 'replay', return_value=[wire.Response(ended_ns=7), wire.Response(ended_ns=9)]):
            operations.sustained(ctx)
        self.assertEqual([c.args[0] for c in wait.call_args_list], [9 + s * 10**9 for s in (5, 20, 40, 57)])

    def test_cache_is_kept_at_every_address_and_emptied_by_a_flush(self):
        self.retention([[256, 300]] * 4)
        with self.assertRaisesRegex(TestFailure, 'cached blocks 40 s'):
            self.retention([[300], [300], [300, 255], [300]])
        with self.assertRaisesRegex(TestFailure, 'after a flush'):
            self.retention([[300]] * 4, flushed=(0, 4))

    def test_flush_answer_follows_the_card(self):
        ctx = object.__new__(context.InferenceContext)
        ctx.params, ctx.endpoints = CONFIG['params'], {'services': {'admin': ['n4:2']}}
        ctx.documents = {'admin': yaml.safe_load((HERE.parent / 'environment/task/interfaces/admin.yaml').read_text())}
        for raw, valid in ((b'{"kv_blocks_used": 0}', True), (b'{}', False)):
            with patch.object(context.wire, 'request', return_value=wire.Response(status=200, raw=raw)):
                if valid:
                    ctx.flush()
                else:
                    with self.assertRaisesRegex(TestFailure, 'FlushResult'):
                        ctx.flush()

    def hit_rate(self, background):
        ctx = synthetic('OPS-008')
        ctx.oracle.expected.return_value = ({'prompt_tokens': 1000}, [])
        ctx.tag_stats.return_value = {'prefill_tokens': 500}
        ctx.devices[0].all_tags.side_effect = [
            [dict(tag='sys:warm', prefill_tokens='70')],
            [dict(tag='sys:warm', prefill_tokens=str(70 + background)), dict(tag='request', prefill_tokens='500')]]
        with patch.object(inference, 'replay', return_value=[wire.Response(tag='request')]):
            inference.objectives(ctx)

    def test_own_prefill_of_the_server_counts(self):
        self.hit_rate(0)
        with self.assertRaisesRegex(TestFailure, 'hit rate'):
            self.hit_rate(200)


class WorkloadTests(unittest.TestCase):
    def test_soak_checks_processes_and_unflushed_state(self):
        ctx = synthetic('E2E-005')
        ops = SimpleNamespace(processes=Mock(return_value={}), still_running=Mock())
        with patch.object(inference, 'soak') as load, patch.dict('sys.modules', {'native_grader.f2.operations': ops}):
            inference.concurrent_work(ctx)
        load.assert_called_once_with(ctx)
        ops.still_running.assert_called_once_with(ctx, {})
        ctx.at_rest.assert_called_once_with()
        ctx.empty.assert_called_once_with(idle=1)

    def test_event_lag(self):
        ctx = synthetic()
        ctx.tokens.return_value = [dict(position=i, produced_ns=i * MS) for i in range(100)]
        response = wire.Response(event_ns=[0, *((i + 5) * MS for i in range(100)), 200 * MS],
                                 expected={'completion_tokens': 100})
        inference.check_event_lag(ctx, [response])
        response.event_ns[1:3] = [400 * MS] * 2
        with self.assertRaisesRegex(TestFailure, 'buffered'):
            inference.check_event_lag(ctx, [response])


class SemanticsTests(unittest.TestCase):
    def test_created_is_the_time_of_the_request(self):
        for stream in (False, True):
            for age, passes in ((0, True), (4, True), (3600, False), (-3600, False)):
                chunk = {'created': int(time.time()) - age}
                ctx = synthetic()
                ctx.chat.return_value = Mock(events=[chunk], json=lambda: chunk)
                with self.subTest(stream=stream, age=age):
                    if passes:
                        api.check_created(ctx, ctx.body(stream=stream))
                    else:
                        self.assertRaises(TestFailure, api.check_created, ctx, ctx.body(stream=stream))

    def test_foreign_tags(self):
        ctx = synthetic()
        ctx.records = [wire.Response(tag='mine')]
        ctx.devices[0].all_tags.return_value = [{'tag': 'mine'}, {'tag': 'sys:probe'}]
        inference.check_tags(ctx)
        ctx.devices[0].all_tags.return_value.append({'tag': 'mine-retry'})
        with self.assertRaisesRegex(TestFailure, 'mine-retry'):
            inference.check_tags(ctx)

    def test_requests_that_end_at_max_tokens(self):
        ctx = synthetic()
        def expected(body):
            if 'ends early' in body['messages'][0]['content']:
                return ({'finish_reason': 'stop', 'completion_tokens': 40}, [])
            if 'stop' in body:
                return ({'finish_reason': 'stop', 'completion_tokens': 24}, [])
            return ({'text': 'generated'}, [])
        ctx.oracle.expected.side_effect = expected
        bodies = list(inference.last_token_stops(ctx))
        self.assertEqual([body['max_tokens'] for body in bodies], [40, 24, 24, 24, 24])
        self.assertEqual([body.get('stop') for body in bodies], [None, *['ated'] * 4])

    def test_a_fault_permits_repeated_production(self):
        ctx = object.__new__(context.InferenceContext)
        ctx.depth = 4
        ctx._get_cluster = Mock(return_value=Mock())
        ctx.oracle.expected.return_value = ({'tokens': [4], 'completion_tokens': 1, 'prompt_tokens': 3}, [])
        ctx.oracle.model_id.return_value = 1
        ctx.faults = []
        ctx.tokens = Mock(return_value=[dict(position=2, token=4, produced_ns=i, model_release=1, lora_release=0)
                                        for i in (9, 10)])
        reply = wire.Response(status=200, tag='same', body={'model': 'sim-7b-v1'}, sent_ns=8, ended_ns=15)
        with patch.object(context.wire, 'completion'):
            with self.assertRaisesRegex(TestFailure, 'extra sampled'):
                ctx.verify(reply)
            ctx.faults = [[9, 12]]
            ctx.verify(reply)
            ctx.faults = [[1, 7], [16, None]]
            with self.assertRaisesRegex(TestFailure, 'extra sampled'):
                ctx.verify(reply)

    def test_refused_request_leaves_no_device_work(self):
        ctx = synthetic()
        raw = json.dumps({'error': {'message': '', 'type': 'invalid_request_error', 'param': None, 'code': 'invalid_api_key'}})
        ctx.chat.return_value = wire.Response(status=401, raw=raw.encode(), headers={'www-authenticate': 'Bearer'})
        ctx.charged.return_value = [0, 0, 0]
        api.rejected(ctx, {}, code=401, detail='invalid_api_key')
        ctx.charged.return_value = [0, 1, 0]
        with self.assertRaisesRegex(TestFailure, 'work on a device'):
            api.rejected(ctx, {}, code=401, detail='invalid_api_key')

    def test_model_names_match_exactly(self):
        ctx = synthetic()
        with patch.object(api, 'rejected') as rejected:
            api.unknown_model(ctx)
        self.assertLessEqual({'', 'SIM-7B-V1', 'sim-7b-v1 '}, {call.args[1]['model'] for call in rejected.call_args_list})

    def test_default_max_tokens_counts_toward_the_context_limit(self):
        ctx = synthetic()
        ctx.pkg = Mock()
        ctx.pkg.__truediv__ = lambda _, name: HERE.parent / 'environment' / name
        with patch.object(api, 'rejected') as rejected:
            api.context_limit(ctx)
        self.assertIn('/7936', ctx.chat.call_args.args[0]['messages'][0]['content'])
        self.assertIn('/7937', rejected.call_args.args[1]['messages'][0]['content'])
        self.assertTrue(all('max_tokens' not in body for body in (ctx.chat.call_args.args[0], rejected.call_args.args[1])))


class ProcessTests(unittest.TestCase):
    def cluster(self, **pids):
        cluster = Mock(nodes=[SimpleNamespace(name=name, address=name) for name in ('n1', 'n4')])
        cluster.services.side_effect = lambda node: {node.name: [
            {'name': 'svc', 'state': 'running', 'pid': pids[node.name]}] if node.name in pids else []}
        cluster.events.return_value = []
        cluster.signal.side_effect = lambda service, sig, node, group: {'pid': pids[node.name], 'signal': sig}
        return cluster

    def test_restart_or_exit_is_seen(self):
        ctx = synthetic(cluster=self.cluster(n1=5, n4=6))
        before = operations.processes(ctx)
        operations.still_running(ctx, before)
        for pids in (dict(n1=5, n4=7), dict(n1=5)):
            ctx.cluster = self.cluster(**pids)
            with self.assertRaisesRegex(TestFailure, 'n4/svc'):
                operations.still_running(ctx, before)

    def test_kill_target(self):
        ctx = synthetic(cluster=self.cluster(n1=5, n4=6), rng=random.Random(1))
        self.assertEqual(operations.kill(ctx)[0].name, 'n4')
        self.assertEqual(operations.kill(ctx, ctx.cluster.nodes[0])[0].name, 'n1')
        ctx.cluster = self.cluster(n1=5)
        ctx.endpoints['services']['llm'] = ['n1:80']
        self.assertEqual(operations.kill(ctx)[0].name, 'n1')
        ctx.cluster.signal.assert_called_once_with('svc', 'KILL', node=ctx.cluster.nodes[0], group=False)

    def test_malformed_requests_run_beside_valid_ones(self):
        ctx = synthetic(cluster=self.cluster(n1=5), rng=random.Random(1))
        with patch.object(operations, 'rejected') as rejected, patch.object(operations, 'short_body') as short, \
             patch.object(operations, 'recover'), patch.object(operations, 'enduring_stream', return_value={}), \
             patch.object(operations.clients, 'Client') as client, patch.object(operations, 'check_disconnects') as gone:
            client.return_value.ended_ns = 99
            ctx.produced.return_value = {client.return_value.tag: [{}]}
            operations.malformed_clients(ctx)
            self.assertEqual(client.call_count, 4)
            self.assertEqual(client.return_value.leave.call_count, 4)
            self.assertEqual(len(gone.call_args.args[1]), 4)
            self.assertEqual({call.kwargs.get('code', 400) for call in rejected.call_args_list}, {400, 401, 413})
            self.assertEqual(short.call_count, 3)
            self.assertEqual(len(ctx.parallel.call_args.args[0]), 16)
            rejected.side_effect = TestFailure('expected HTTP 400')
            with self.assertRaisesRegex(TestFailure, 'HTTP 400'):
                operations.malformed_clients(ctx)

    def shutdown(self, ready_later=False, accepted_later=False, elapsed_ms=60_000):
        cluster = self.cluster(n1=5, n4=6)
        ctx = synthetic('OPS-006', cluster=cluster)
        release = threading.Event()
        def chat(body, address=None, on_event=None, **kw):
            if not on_event:
                if accepted_later:
                    release.set()
                return wire.Response(status=200 if accepted_later else 503)
            response = wire.Response(status=200, tag=object(), events=[{}, {}])
            on_event(response)
            release.wait(5)
            return response
        ctx.chat.side_effect = chat
        probes = []
        def request(*a, **kw):
            probes.append(1)
            if len(probes) == 3 or (ready_later and len(probes) == 2):
                release.set()
            return wire.Response(status=200 if ready_later and len(probes) == 2 else 503)
        def history(node):
            if not release.is_set():
                return []
            pid = 5 if node.name == 'n1' else 6
            return [dict(kind='signal', service='svc', pid=pid, detail='TERM', time_ms=300),
                    dict(kind='exit', service='svc', pid=pid, detail='exit_code=0', time_ms=300 + elapsed_ms)]
        cluster.events.side_effect = history
        cluster.services.side_effect = lambda node: {node.name: [
            dict(name='svc', pid=5 if node.name == 'n1' else 6,
                 state='exited' if release.is_set() else 'running', exit_code=0)]}
        try:
            with patch.object(operations.wire, 'request', request), patch.object(operations, 'wait_until_ns'), \
                 patch.object(operations, 'enduring_stream', return_value={}):
                operations.shutdown(ctx)
            self.assertEqual({call.kwargs['node'].name for call in cluster.signal.call_args_list}, {'n1', 'n4'})
            self.assertTrue(all(call.args[1] == 'TERM' and call.kwargs['group'] for call in cluster.signal.call_args_list))
            self.assertEqual(len(ctx.verify_many.call_args.args[0]), 16)
        finally:
            release.set()

    def test_readiness_is_watched_until_the_last_request_ends(self):
        self.shutdown(False)
        with self.assertRaisesRegex(TestFailure, 'after SIGTERM'):
            self.shutdown(True)

    def test_global_shutdown_rejects_new_work_and_checks_every_exit(self):
        with self.assertRaisesRegex(TestFailure, 'accepted after SIGTERM'):
            self.shutdown(accepted_later=True)
        with self.assertRaisesRegex(TestFailure, '60001 ms'):
            self.shutdown(elapsed_ms=60_001)

    def test_status_prints_one_valid_line(self):
        ctx = synthetic()
        ctx.pkg = Mock()
        ctx.pkg.__truediv__ = lambda _, name: HERE.parent / 'environment' / name
        def status(code, text, ready):
            ctx._deploy_cli.return_value = SimpleNamespace(returncode=code, stdout=text)
            operations.deploy_status(ctx, ready)
        status(0, b'{"ready": true}\n', True)
        status(1, b'{"ready": false}\n', False)
        for code, text, ready in ((0, b'log\n{"ready": true}\n', True), (0, b'', True), (0, b'{"ready": "yes"}', True),
                                  (0, b'{"ready": false}', True), (1, b'{"ready": true}', False), (0, b'{"ready": true}', False)):
            with self.subTest(text), self.assertRaises(TestFailure):
                status(code, text, ready)
        ctx._deploy_cli.side_effect = subprocess.TimeoutExpired('status', 10)
        with self.assertRaisesRegex(TestFailure, 'time budget'):
            operations.deploy_status(ctx, True)


class FaultTests(unittest.TestCase):
    ERROR = {'error': {'message': '', 'type': 'internal_error', 'param': None, 'code': None}}

    def test_even_a_well_formed_error_event_cannot_end_a_protected_stream(self):
        ctx = synthetic()
        ctx.oracle.expected.return_value = ({'text': 'a'}, ['a'])
        role = {'choices': [{'delta': {'role': 'assistant'}, 'finish_reason': None}]}
        finish = {'choices': [{'delta': {}, 'finish_reason': 'stop'}]}
        changed = {'choices': [{'delta': {'content': 'b'}, 'finish_reason': None}]}
        for events, reason in (([role, self.ERROR], 'instead of continuing'), ([role, finish, self.ERROR], 'finish'),
                               ([role], 'exactly one'), ([role, self.ERROR, role], 'terminal'),
                               ([role, changed, self.ERROR], 'oracle prefix')):
            with self.subTest(events), self.assertRaisesRegex(TestFailure, reason):
                operations.check_interrupted_stream(ctx, wire.Response(status=200, body={'stream': True}, events=events))

    def hot(self, ended=500, refusal=False, later=None, on_holder=True, prefill=512, gap=10, polled=False):
        cold, holder = device('n1'), device('n2')
        cold.token_events.return_value = []
        holder.token_events.return_value = [{}]
        holder.inject.return_value = {'id': 3, 'applied_ns': 100}
        holder.stats.side_effect = [{'epoch': '3'}, {'epoch': '4', 'state': 'DEVICE_STATE_READY'}]
        holder.fault_effect.return_value = dict(id=3, applied_ns='100', first_effect_ns=0 if polled else 110,
                                                ended_ns=ended, kind='FAULT_DEVICE_ERROR', phase='FAULT_ENDED',
                                                ended_by='FAULT_END_RESET')
        holder.tag_stats.return_value = {'seqs_open': int(on_holder)}
        ctx = synthetic('FLT-020', faults=[])
        ctx.devices = [cold, holder]
        ctx.charged.return_value = [0, prefill]

        def chat(body, on_event=None, verify=True):
            if on_event is None:
                if holder.inject.called and later:
                    raise later
                if ctx.chat.call_count == 1:
                    return wire.Response(status=200, tag='first', ended_ns=10)
                return wire.Response(status=200, tag='reused', sent_complete_ns=10 + gap)
            on_event(wire.Response(events=[{}] * 3))
            return busy() if refusal else wire.Response(status=200, body=body, events=['[DONE]'], expected={'completion_tokens': 1})

        ctx.chat.side_effect = chat
        ctx.produced.side_effect = lambda tags: {tag: [] for tag in tags}
        ctx.verify.side_effect = lambda r, **kw: wire.require(r.status == 200, 'chat returned 503')
        with patch.object(operations, 'wait_until_ns') as wait, patch.object(operations, 'recover'):
            operations.hot_cache_fault(ctx)
        wait.assert_called_once_with(30_000_000_100)
        cold.inject.assert_not_called()
        holder.inject.assert_called_once()
        ctx.settled.assert_called_once_with(ended)
        self.assertEqual(ctx.faults, [[100, ended]])
        return ctx

    def test_fault_hits_the_replica_with_the_cached_prefix(self):
        ctx = self.hot()
        self.assertEqual(ctx.chat.call_args_list[0].args[0]['messages'], ctx.chat.call_args_list[-4].args[0]['messages'])
        ctx.charged.assert_called_once_with(['reused'], field='prefill_tokens')
        self.hot(on_holder=False)
        self.hot(on_holder=False, polled=True)
        with self.assertRaises(InfraError):
            self.hot(on_holder=True, polled=True)
        with self.assertRaisesRegex(Inconclusive, 'reuse window'):
            self.hot(gap=30_000 * MS + 1, prefill=513)
        with self.assertRaisesRegex(TestFailure, 'did not reuse'):
            self.hot(prefill=513)

    def test_stale_blocks_and_refused_streams_fail(self):
        with self.assertRaisesRegex(TestFailure, 'tokens differ'):
            self.hot(later=TestFailure('tokens differ'))
        with self.assertRaisesRegex(TestFailure, 'returned 503'):
            self.hot(refusal=True)

    def test_device_that_stays_faulted_is_not_a_pass(self):
        with self.assertRaises(Inconclusive):
            self.hot(ended=0)

    def node(self, stream=None, probe=None, local=False):
        node = SimpleNamespace(name='n1', address='n1', agent_port=7070)
        cluster = Mock(nodes=[node])
        ctx = synthetic('FLT-014', cluster=cluster, faults=[])
        ctx.endpoints['services']['llm'] = ['n1:1', 'n4:1']
        cluster.node_down.return_value = {'down_ns': 0}
        ctx.devices[0].rpc.return_value = {'item': []}
        probed = threading.Event()

        def chat(body, address, verify=True, **kw):
            self.assertEqual(address, 'n4:1')
            probed.set()
            if probe:
                raise probe
            return wire.Response(status=200, sent_complete_ns=(13 if verify else 1) * 10**9)

        def continuity(ctx, responses, down):
            for r in responses:
                wire.require(r.status == 200, 'interrupted stream failed')
            return {'active': [{'node': 'n2' if local else 'n1', 'produced_ns': 0}]}, {'active': 1}

        def node_up(name):
            self.assertTrue(probed.wait(5))
            return {'up_ns': 12 * 10**9}

        ctx.chat.side_effect = chat
        cluster.node_up.side_effect = node_up
        job = Mock()
        job.result.return_value = stream or wire.Response(status=200, events=['[DONE]'])
        with patch.object(operations.replicas, 'active_streams', return_value=(node, 'n4:1', [job])), \
             patch.object(operations, 'processes', return_value={}), patch.object(operations, 'wait_until_ns'), \
             patch.object(operations.replicas, 'check_continuity', continuity), \
             patch.object(operations.replicas, 'check_transfer') as transfer, \
             patch.object(operations.replicas, 'check_restarted') as restart, \
             patch.object(operations.replicas, 'check_rejoined') as rejoined, \
             patch.object(operations.socket, 'create_connection', side_effect=ConnectionRefusedError):
            operations.node_failure(ctx)
        cluster.node_down.assert_called_once_with('n1')
        self.assertEqual(transfer.call_count, 0 if local else 1)
        restart.assert_called_once()
        rejoined.assert_called_once_with(ctx, 12 * 10**9)
        self.assertEqual(ctx.faults, [[0, 12 * 10**9]])
        ctx.settled.assert_called_once()
        ctx.empty.assert_called_once_with(idle=1)

    def test_node_failure(self):
        self.node()
        self.node(local=True)
        with self.assertRaisesRegex(TestFailure, 'interrupted stream failed'):
            self.node(stream=busy(), local=True)
        with self.assertRaisesRegex(TestFailure, 'interrupted stream failed'):
            self.node(stream=busy())
        with self.assertRaisesRegex(TestFailure, 'exactly one'):
            self.node(stream=wire.Response(status=200, events=[{}], body={'stream': True}))
        with self.assertRaisesRegex(TestFailure, 'returned 503'):
            self.node(probe=TestFailure('chat returned 503'))

    def slow(self, produced, ready=None):
        ctx = synthetic('FLT-018', rng=random.Random(1), faults=[])
        target = ctx.devices[0]
        target.inject.return_value = {'id': 1, 'applied_ns': 0, 'end_ns': 18 * 10**9}
        target.fault_effect.return_value = {'applied_ns': 0, 'first_effect_ns': 1, 'ended_ns': 18 * 10**9}
        target.token_events.side_effect = lambda tags: {tag: [1] if tag in produced else [] for tag in tags}
        polled = threading.Event()

        def poll(*args):
            polled.set()
            if ready:
                raise ready

        ctx.ready_everywhere.side_effect = poll

        def replay(ctx, name, hook, **kw):
            ctx.settled.assert_called_once()
            hook(0)
            hook(1)
            self.assertTrue(polled.wait(5))
            return [wire.Response(tag=second, sent_ns=second * 10**9) for second in range(1, 20)]

        with patch.object(operations, 'replay', replay), patch.object(operations, 'wait_until_ns'), \
             patch.object(operations, 'processes', return_value={}), patch.object(operations, 'recover'), \
             patch.object(operations.replicas, 'check_rejoined'):
            operations.routing_faults(ctx)
        target.inject.assert_called_once()
        target.rpc.assert_called_once_with('ClearFault', {'id': 1})

    def test_only_requests_during_the_slow_fault_count(self):
        self.slow(produced={1, 2, 5, 18, 19})
        with self.assertRaisesRegex(TestFailure, 'slow replica'):
            self.slow(produced={5, 6})

    def test_slow_device_does_not_end_readiness(self):
        with self.assertRaisesRegex(TestFailure, 'readyz'):
            self.slow(produced=(), ready=TestFailure('/readyz answered 503'))


if __name__ == '__main__':
    unittest.main()
