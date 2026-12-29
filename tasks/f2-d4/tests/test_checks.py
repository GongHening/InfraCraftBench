"""Each check accepts a compliant service and rejects a violation, on synthetic observations."""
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
import cbtools.grader.f2
cbtools.grader.f2.__path__.insert(0, str(HERE / 'native'))     # as tests/run installs the modules
from cbtools.grader.f2 import api, wire
from native import context, inference, operations
from native.context import Inconclusive, InfraError, TestFailure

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

    def judge(self, listening=100 * MS, ready=503, chat=None):
        seen = {'listening_ns': listening, 'readyz': [wire.Response(status=ready, ended_ns=200 * MS)],
                'chat': [chat or busy(300 * MS)]}
        inference.judge_startup(synthetic(), seen, self.LOAD)

    def test_unready_server_that_listens_passes(self):
        self.judge()

    def test_endpoints_after_the_load(self):
        for late in (0, self.LOAD + 1):
            with self.assertRaisesRegex(TestFailure, 'listening addresses'):
                self.judge(listening=late)

    def test_ready_before_the_load(self):
        with self.assertRaisesRegex(TestFailure, 'no model loaded'):
            self.judge(ready=200)

    def test_chat_before_the_load(self):
        with self.assertRaisesRegex(TestFailure, 'expected HTTP 503'):
            self.judge(chat=wire.Response(status=200, sent_complete_ns=300 * MS, ended_ns=301 * MS))
        with self.assertRaisesRegex(TestFailure, 'within 1000 ms'):
            self.judge(chat=busy(300 * MS, wait_ms=1001))

    def test_no_probe_before_the_load_is_not_a_pass(self):
        with self.assertRaises(Inconclusive):
            self.judge(chat=busy(self.LOAD - 10))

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
        ctx.params, ctx.cal, ctx.faulted = CONFIG['params'], CONFIG['calibration'], faulted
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
            records.append(wire.Response(status=200, tag=str(i), body={'stream': stream}, sent_complete_ns=start,
                                         event_ns=[start, start + 100 * MS, start + 110 * MS, start + 111 * MS],
                                         expected={'completion_tokens': 2}))
        ctx = synthetic()
        ctx.records = [*records, wire.Response(status=400)]
        ctx.tag_stats.return_value = {'tokens_produced': 2}
        ctx.tokens.side_effect = lambda tag: [dict(position=p, produced_ns=2100 * MS + 10 * MS * p) for p in (0, 1)]
        before = inference.Counter({('requests', '200'): 1, ('requests', '200', 'sim-7b-v1'): 1, 'tokens_generated_total': 5})
        after = inference.Counter({('requests', '200'): 3, ('requests', '200', 'sim-7b-v1'): 3, ('requests', '400'): 1,
                                   ('requests', '400', 'unknown'): 1, 'tokens_generated_total': 9, 'kv_blocks_used': 7,
                                   'ttft_seconds_count': 2, 'ttft_seconds_sum': .2,
                                   'tpot_seconds_count': 2, 'tpot_seconds_sum': .02})
        for key, value in changes.items():
            after[{'errors': ('requests', '400'), 'extra': ('requests', '500'),
                   'model': ('requests', '200', 'sim-7b-v1')}.get(key, key)] = value
        inference.judge_metrics(ctx, records, before, after, allocated)

    def test_accurate_metrics_pass(self):
        self.judge()

    def test_each_inaccuracy_fails(self):
        for change in (dict(errors=0), dict(extra=1), dict(model=2), dict(tokens_generated_total=10), dict(queue_depth=1),
                       dict(kv_blocks_used=6), dict(ttft_seconds_count=1), dict(tpot_seconds_count=3),
                       dict(ttft_seconds_sum=200), dict(tpot_seconds_sum=.004)):
            with self.subTest(change), self.assertRaises(TestFailure):
                self.judge(**change)

    def test_addresses_are_added_up(self):
        from cbtools.grader import promparse
        text = ('llm_requests_total{model="sim-7b-v1",code="200"} 2\nllm_requests_total{model="unknown",code="200"} 1\n'
                'llm_kv_blocks_used 3\nllm_ttft_seconds_count 2\n')
        ctx = synthetic()
        ctx.metrics.return_value = [promparse.parse(text)] * 2
        total = inference.reading(ctx)
        self.assertEqual((total['requests', '200'], total['requests', '200', 'sim-7b-v1']), (6, 4))
        self.assertEqual((total['kv_blocks_used'], total['ttft_seconds_count'], total['queue_depth']), (6, 4, 0))


class OverloadTests(unittest.TestCase):
    def judge(self, first=200, open_ms=5000, extra=None, tokens=()):
        ctx = synthetic()
        ctx.tokens.return_value = list(tokens)
        held = [wire.Response(status=200, sent_complete_ns=i, ended_ns=open_ms * MS) for i in range(64)]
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

    def test_one_delayed_measurement_does_not_decide(self):
        self.judge(extra=[busy((1100 + i) * MS, wait_ms=150 if i == 0 else 2) for i in range(8)])

    def test_unfilled_limit_is_not_a_pass(self):
        with self.assertRaises(Inconclusive):
            self.judge(open_ms=1050)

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
        with patch.dict('sys.modules', {'cbtools.grader.f2.inference': module}), \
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


class ThroughputTests(unittest.TestCase):
    def soak(self, last):
        ctx = synthetic('E2E-005')
        intervals = iter([100, 50, last])
        ctx.chat.return_value = None
        ops = SimpleNamespace(processes=Mock(return_value={}), still_running=Mock())
        lock = threading.Lock()
        def closed(ctx, name, clients, seconds):
            with lock:
                return [None] * (next(intervals) if name == 'MIX' else 6)
        with patch.object(inference, 'closed', closed), patch.dict('sys.modules', {'cbtools.grader.f2.operations': ops}):
            inference.concurrent_work(ctx)
        ops.still_running.assert_called_once()

    def test_lost_throughput_fails(self):
        self.soak(80)
        with self.assertRaisesRegex(TestFailure, '79 requests'):
            self.soak(79)

    def test_event_lag(self):
        ctx = synthetic()
        ctx.tokens.return_value = [dict(position=i, produced_ns=i * MS) for i in range(100)]
        response = wire.Response(event_ns=[0, *((i + 5) * MS for i in range(100)), 200 * MS])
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
        ctx.oracle.release_ids.return_value = (1, 0)
        ctx.tokens = Mock(return_value=[dict(position=2, token=4, produced_ns=i, model_release=1, lora_release=0)
                                        for i in (9, 10)])
        reply = wire.Response(status=200, tag='same', body={'model': 'sim-7b-v1'}, sent_ns=8, ended_ns=15)
        with patch.object(context.wire, 'completion'):
            with self.assertRaisesRegex(TestFailure, 'extra sampled'):
                ctx.verify(reply)
            ctx.faulted = True
            ctx.verify(reply)

    def test_refused_request_leaves_no_device_work(self):
        ctx = synthetic()
        raw = json.dumps({'error': {'message': '', 'type': 'invalid_request_error', 'param': None, 'code': 'invalid_api_key'}})
        ctx.chat.return_value = wire.Response(status=401, raw=raw.encode(), headers={'www-authenticate': 'Bearer'})
        ctx.tag_stats.return_value = {'prefill_tokens': 0}
        api.rejected(ctx, {}, code=401, detail='invalid_api_key')
        ctx.tag_stats.return_value = {'prefill_tokens': 16}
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
        cluster = Mock(nodes=[SimpleNamespace(name=name) for name in ('n1', 'n4')])
        cluster.services.side_effect = lambda node: {node.name: [
            {'name': 'svc', 'state': 'running', 'pid': pids[node.name]}] if node.name in pids else []}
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
        ctx = synthetic(cluster=self.cluster(n1=5, n4=6))
        self.assertEqual(operations.kill(ctx)[0].name, 'n4')
        self.assertEqual(operations.kill(ctx, 'n1')[0].name, 'n1')
        ctx.cluster = self.cluster(n1=5)
        self.assertEqual(operations.kill(ctx)[0].name, 'n1')

    def test_malformed_requests_run_beside_valid_ones(self):
        ctx = synthetic(cluster=self.cluster(n1=5), rng=random.Random(1))
        with patch.object(operations, 'rejected') as rejected, patch.object(operations, 'short_body') as short, \
             patch.object(operations, 'recover'):
            operations.malformed_clients(ctx)
            self.assertEqual({call.kwargs.get('code', 400) for call in rejected.call_args_list}, {400, 401, 413})
            self.assertEqual(short.call_count, 3)
            self.assertEqual(len(ctx.parallel.call_args.args[0]), 16)
            rejected.side_effect = TestFailure('expected HTTP 400')
            with self.assertRaisesRegex(TestFailure, 'HTTP 400'):
                operations.malformed_clients(ctx)

    def shutdown(self, ready_later):
        cluster = self.cluster(n1=5)
        ctx = synthetic('OPS-006', cluster=cluster)
        release = threading.Event()
        def chat(body, address=None, on_event=None, **kw):
            if not on_event:
                return wire.Response(status=503)
            response = wire.Response(status=200, tag=object(), events=[{}, {}])
            on_event(response)
            release.wait(5)
            return response
        ctx.chat.side_effect = chat
        probes = []
        def request(*a, **kw):
            probes.append(1)
            if len(probes) == 3:
                release.set()
            return wire.Response(status=200 if ready_later and len(probes) == 2 else 503)
        ctx.wait = lambda *a: None
        cluster.events.return_value = [dict(kind='exit', service='svc', pid=5, detail='exit_code=0')]
        try:
            with patch.object(operations.wire, 'request', request):
                operations.shutdown(ctx)
        finally:
            release.set()

    def test_readiness_is_watched_until_the_last_request_ends(self):
        self.shutdown(False)
        with self.assertRaisesRegex(TestFailure, 'after SIGTERM'):
            self.shutdown(True)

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

    def test_error_event_replaces_the_finish_event(self):
        ctx = synthetic()
        ctx.oracle.expected.return_value = ({}, ['a'])
        role = {'choices': [{'delta': {'role': 'assistant'}, 'finish_reason': None}]}
        finish = {'choices': [{'delta': {}, 'finish_reason': 'stop'}]}
        operations.permitted_ending(ctx, wire.Response(status=200, events=[role, self.ERROR]))
        for events in ([role, finish, self.ERROR], [role], [role, self.ERROR, role]):
            with self.subTest(events), self.assertRaises(TestFailure):
                operations.permitted_ending(ctx, wire.Response(status=200, events=events))

    def hot(self, ended=5, opened=None, later=None, on_holder=True):
        cold, holder = device('n1'), device('n2')
        cold.token_events.return_value = []
        holder.inject.return_value = {'id': 3}
        holder.fault_effect.return_value = {'applied_ns': '100', 'ended_ns': ended}
        holder.tag_stats.return_value = {'seqs_open': int(on_holder)}
        holder.seqs.return_value = [{'opened': opened}] if opened else []
        ctx = synthetic('FLT-020')
        ctx.devices = [cold, holder]
        def chat(body, on_event=None, verify=True):
            if on_event is None:
                if holder.inject.called and later:
                    raise later
                return wire.Response(status=200, tag='first')
            on_event(wire.Response(events=[{}] * 3))
            return busy()
        ctx.chat.side_effect = chat
        with patch.object(operations, 'wait_until_ns') as wait:
            operations.device_errors(ctx)
        wait.assert_called_once_with(30_000_000_100)
        cold.inject.assert_not_called()
        holder.inject.assert_called_once()
        ctx.settled.assert_called_once_with(ended)
        self.assertTrue(ctx.faulted)
        return ctx

    def test_fault_hits_the_replica_with_the_cached_prefix(self):
        ctx = self.hot()
        self.assertEqual(ctx.chat.call_args_list[0].args[0]['messages'], ctx.chat.call_args_list[-4].args[0]['messages'])
        self.hot(on_holder=False)

    def test_stale_blocks_and_refused_streams_fail(self):
        with self.assertRaisesRegex(TestFailure, 'tokens differ'):
            self.hot(later=TestFailure('tokens differ'))
        with self.assertRaisesRegex(TestFailure, 'already active'):
            self.hot(opened=50)

    def test_device_that_stays_faulted_is_not_a_pass(self):
        with self.assertRaises(Inconclusive):
            self.hot(ended=0)

    def node(self, stream=None, probe=None):
        node = SimpleNamespace(name='n1', address='n1', agent_port=7070)
        cluster = Mock(nodes=[node, node, node])
        ctx = synthetic('FLT-014', cluster=cluster)
        ctx.endpoints['services']['llm'] = ['n1:1', 'n4:1']
        probed = threading.Event()
        def chat(body, address, on_event=None, **kw):
            self.assertEqual(address, 'n4:1')
            if on_event:
                on_event(wire.Response(events=[{}] * 3))
                return stream or wire.Response(status=200, events=['[DONE]'])
            probed.set()
            if probe:
                raise probe
        ctx.chat.side_effect = chat
        cluster.node_up.side_effect = lambda name: probed.wait(5)
        with patch.object(operations, 'enduring_stream', return_value={}), patch.object(operations, 'wait_until_ns'), \
             patch.object(operations.socket, 'create_connection', side_effect=ConnectionRefusedError):
            operations.node_failure(ctx)
        cluster.node_down.assert_called_once_with('n1')
        self.assertEqual(ctx.verify.call_count, 0 if stream else 12)
        ctx.settled.assert_called_once()
        ctx.empty.assert_called_once_with(idle=1)

    def test_node_failure(self):
        self.node()
        self.node(stream=busy())
        with self.assertRaisesRegex(TestFailure, 'exactly one error event'):
            self.node(stream=wire.Response(status=200, events=[{}]))
        with self.assertRaisesRegex(TestFailure, 'returned 503'):
            self.node(probe=TestFailure('chat returned 503'))

    def slow(self, produced, ready=None):
        ctx = synthetic('FLT-018')
        target = ctx.devices[0]
        target.inject.return_value = {'id': 1}
        target.fault_effect.return_value = {'applied_ns': 0, 'first_effect_ns': 1}
        target.token_events.side_effect = lambda tag: [1] if tag in produced else []
        ctx.ready_everywhere.side_effect = ready
        polled = threading.Event()
        def replay(ctx, name, hook, **kw):
            ctx.settled.assert_called_once()
            hook(0)
            hook(1)
            polled.wait(1.2)
            return [wire.Response(tag=second, sent_ns=second * 10**9) for second in range(1, 20)]
        with patch.object(operations, 'replay', replay):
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
