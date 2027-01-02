"""Regression tests for F2-D4 fault workloads that require live work."""
from contextlib import nullcontext
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from native_grader.f2 import wire
from native_grader.f2 import operations


class StagedDisconnectTests(unittest.TestCase):
    def samples(self, lengths, count):
        workload = Mock()
        workload.sample.side_effect = lambda name, i: (
            dict(max_tokens=3631, temperature=1.0, seed=i, stream=False), None, [])
        oracle = Mock()
        oracle.expected.side_effect = lambda body: (
            dict(completion_tokens=min(lengths.get(body['seed'], 100), body['max_tokens'])), [])
        with patch.object(operations, 'Workloads', return_value=workload):
            return list(operations.staged_disconnects(SimpleNamespace(oracle=oracle), count))

    def test_short_eos_is_replaced_before_dispatch(self):
        # A legal completion with two tokens can finish before the third client's cut.
        requests = self.samples({2: 2}, 24)
        self.assertEqual([cut for _, cut in requests], [2 + i % 16 for i in range(24)])
        self.assertEqual([b['seed'] for b, _ in requests], [0, 1, 24, *range(3, 24)])
        self.assertTrue(all(b['stream'] and b['max_tokens'] == 3072 for b, _ in requests))

    def test_no_eligible_stream_is_an_infrastructure_error(self):
        with self.assertRaises(operations.InfraError):
            self.samples(dict.fromkeys(range(8), 1), 1)

    def test_premature_server_eof_still_fails(self):
        def check(ok, message):
            if not ok:
                raise operations.TestFailure(message)
        with self.assertRaisesRegex(operations.TestFailure, 'outstanding stream'):
            operations.cancelled(SimpleNamespace(check=check), SimpleNamespace(cancelled=False))


def fault_context(*devices):
    ctx = Mock(devices=list(devices), faults=[], records=[], seed=42,
               params={'model': {'id': 'm'}, 'device': {'block_tokens': 16}})
    ctx.check = wire.require
    ctx.body = lambda **body: body
    ctx.rng.choice.side_effect = lambda choices: choices[0]
    ctx.oracle.get.return_value.encode_chat.side_effect = lambda messages: [1] * messages
    ctx.produced.side_effect = lambda tags: {tag: [{'position': 15, 'produced_ns': 200_000_000}] for tag in tags}
    ctx.verify.side_effect = lambda r, **kw: wire.require(r.status == 200, f'chat returned {r.status}')
    return ctx


class IdleDeviceFaultTests(unittest.TestCase):
    def burst(self, effect_ns, status=200, *, proof=None, epoch=2):
        events = []
        device = Mock(node='n1')
        device.inject.side_effect = lambda kind: events.append('inject') or {'id': 42, 'applied_ns': 100}
        device.stats.side_effect = [{'epoch': 1}, {'epoch': epoch, 'state': 'DEVICE_STATE_READY'}]
        device.fault_effect.return_value = {'first_effect_ns': effect_ns, 'applied_ns': 100, 'ended_ns': 999,
                                            **(proof or {})}
        ctx = fault_context(device)

        def send(body, **options):
            events.append('send')
            return wire.Response(status=status, body=body, events=['[DONE]'], expected={'completion_tokens': 1})

        ctx.chat.side_effect = send
        with patch.object(operations, 'enduring_stream',
                          side_effect=lambda *args: events.append('prepare') or {'stream': True}):
            try:
                operations.fault_burst(ctx, 24, idle=True)
            finally:
                device.rpc.assert_called_with('ClearFault', {'id': 42})
        return events, ctx

    def test_inject_once_after_preparing_the_burst(self):
        events, ctx = self.burst(123)
        self.assertEqual(events, ['prepare', 'inject'] + ['send'] * 24)
        self.assertEqual(ctx.verify.call_count, 24)
        self.assertEqual(ctx.faults, [[100, 999]])

    def test_missing_device_effect_is_still_an_error(self):
        with self.assertRaisesRegex(operations.InfraError, 'did not affect'):
            self.burst(0)

    def test_idle_fault_can_be_detected_by_polling_and_reset(self):
        proof = dict(id=42, kind='FAULT_DEVICE_ERROR', phase='FAULT_ENDED', ended_by='FAULT_END_RESET')
        events, ctx = self.burst(0, proof=proof)
        self.assertEqual(events, ['prepare', 'inject'] + ['send'] * 24)
        self.assertEqual(ctx.verify.call_count, 24)
        self.assertEqual(ctx.faults, [[100, 999]])
        ctx.note.assert_any_call('fault_reset', {'previous_epoch': 1, 'epoch': 2})
        with self.assertRaises(operations.TestFailure):
            self.burst(0, 503, proof=proof)
        with self.assertRaises(operations.InfraError):
            self.burst(0, proof=proof, epoch=1)
        for wrong in ({'id': 43}, {'kind': 'FAULT_SLOW'}, {'ended_ns': 99}, {'applied_ns': 0},
                      {'ended_by': 'FAULT_END_CLEARED'}):
            with self.subTest(wrong=wrong), self.assertRaises(operations.InfraError):
                self.burst(0, proof={**proof, **wrong})

    def test_new_requests_have_no_grace_period(self):
        for status in (500, 503):
            with self.subTest(status=status), self.assertRaisesRegex(operations.TestFailure, 'chat returned'):
                self.burst(123, status)


class RepeatedDeviceFaultTests(unittest.TestCase):
    def burst(self, live=True, effect=300_000_102):
        inactive, producer = Mock(node='n1'), Mock(node='n2')
        inactive.tag_stats.return_value = {'seqs_open': 0, 'tokens_produced': 0}
        producer.tag_stats.return_value = {'seqs_open': int(live), 'tokens_produced': 2}
        producer.seqs.return_value = [{'opened': 1, 'closed': 300_000_103}]
        producer.inject.return_value = {'id': 42}
        producer.fault_effect.return_value = {'first_effect_ns': effect, 'applied_ns': 300_000_100, 'ended_ns': 310_000_000}
        ctx = fault_context(inactive, producer)

        def chat(body, on_event=None, **kw):
            r = wire.Response(status=200, events=[{}, {}, {}], tag='request', body=body,
                              sent_complete_ns=1, ended_ns=500_000_000, event_ns=[1, 200_000_000, 400_000_000],
                              expected={'completion_tokens': 2})
            if on_event and body.get('stream'):
                on_event(r)
            r.events.append('[DONE]')
            return r
        ctx.chat.side_effect = chat
        body = {'stream': True, 'max_tokens': 384, 'messages': 512}
        with patch.object(operations, 'wait_until_ns') as wait, patch.object(operations, 'recover'), \
             patch.object(operations, 'enduring_stream', return_value=body):
            operations.device_errors_once(ctx)
        inactive.inject.assert_not_called()
        producer.inject.assert_called_once_with('FAULT_DEVICE_ERROR')
        producer.rpc.assert_called_once_with('ClearFault', {'id': 42})
        wait.assert_called_once_with(30_300_000_100)
        self.assertEqual(ctx.verify.call_count, 12)

    def test_second_fault_tracks_live_producer(self):
        self.burst()

    def test_no_live_request_still_inconclusive(self):
        with self.assertRaises(operations.Inconclusive):
            self.burst(live=False)

    def test_no_device_effect_is_not_a_pass(self):
        with self.assertRaises(operations.InfraError):
            self.burst(effect=0)

    def test_spacing_starts_only_after_reset_and_load(self):
        device = Mock()
        device.fault_effect.side_effect = [{'ended_ns': 0}, {'ended_ns': 21}, {'ended_ns': 21}]
        device.rpc.side_effect = [{'item': []}, {'item': [{'release': 'm', 'state': 'LOADED_LOADED',
                                                           't_load_end_ns': 32}]}]
        ctx = fault_context(device)
        ctx.faults.append([10, None])
        with patch.object(operations.time, 'sleep') as sleep, patch.object(operations, 'wait_until_ns') as wait, \
                patch.object(operations.replicas, 'check_rejoined') as rejoin:
            operations.wait_between_faults(ctx, device, {'id': 1})
        self.assertEqual([x.args[0] for x in sleep.call_args_list], [.25, .25])
        self.assertEqual(ctx.faults, [[10, 32]])
        rejoin.assert_called_once_with(ctx, 32)
        wait.assert_called_once_with(32 + 60 * operations.SECOND)
        ctx.chat.assert_called_once()

    def test_retained_model_rejoins_from_reset_and_must_take_mix_work(self):
        device = Mock()
        device.fault_effect.return_value = {'ended_ns': 90}
        device.rpc.return_value = {'item': [{'release': 'm', 'state': 'LOADED_LOADED', 't_load_end_ns': 5}]}
        ctx = fault_context(device)
        ctx.faults.append([10, None])
        ctx.charged.return_value = [0, 50, 50]
        with patch.object(operations.replicas, 'wait_until') as wait, \
                patch.object(operations.replicas, 'closed', return_value=[wire.Response(tag='mixed')]) as run, \
                patch.object(operations, 'wait_until_ns'), self.assertRaisesRegex(operations.TestFailure, '10%'):
            operations.wait_between_faults(ctx, device, {'id': 1})
        wait.assert_called_once_with(90 + 30 * operations.SECOND)
        run.assert_called_once_with(ctx, 'MIX', 12, 6, full_window=True)
        ctx.charged.assert_called_once_with(['mixed'])


class ContinuityTests(unittest.TestCase):
    def exercise(self, *, blocks=2150, sent=100_000_000, delay=5_000_000_000):
        at = 200_000_000
        ctx = fault_context()
        # Each stream has one position on the device at failure. The first
        # event of token 2 must arrive in time even if it carries empty text.
        responses = []
        for i, size in enumerate((400, 400, 400, 400, 400, blocks - 2000)):
            body = {'messages': size * 16 - 3072 if size > 192 else size * 16 - 64,
                    'max_tokens': 3072 if size > 192 else 64, 'stream': True}
            responses.append(wire.Response(status=200, body=body, tag=str(i), sent_complete_ns=sent,
                                           ended_ns=at + delay + 1, events=['[DONE]'], expected={'completion_tokens': 2},
                                           event_ns=[sent, at, at + delay]))
        operations.verify_device_streams(ctx, responses, at, require_live=False)
        return ctx

    def test_boundary_allows_exactly_five_seconds(self):
        self.assertEqual(self.exercise().verify.call_count, 6)
        with self.assertRaisesRegex(operations.TestFailure, '5000 ms'):
            self.exercise(delay=5_000_000_001)

    def test_memory_exception_does_not_waive_correctness(self):
        self.exercise(blocks=2151, delay=6_000_000_000).verify_many.assert_called_once()

    def test_transit_exception_still_requires_correct_responses(self):
        self.assertEqual(self.exercise(sent=100_000_001, delay=6_000_000_000).verify.call_count, 6)


class KillTimingTests(unittest.TestCase):
    def exercise(self, failed=None):
        endpoints = ['n1:80', 'n2:80']
        ctx = fault_context()
        ctx.endpoints = {'services': {'llm': endpoints}}
        ctx.cal = {'proc_recover_ms': 15000}
        times = []
        clock = SimpleNamespace(now=42)
        node = SimpleNamespace(address='n1')

        def chat(body, *, address, on_event=None, **kw):
            r = wire.Response(events=[{}, {}, {}], status=200, event_ns=[1, 2, 100_000_001])
            if on_event:
                on_event(r)
            else:
                times.append((address, clock.now))
                if address == failed and clock.now >= 15_000_000_042:
                    raise operations.TestFailure('unavailable after grace')
            r.events.append('[DONE]')
            return r

        ctx.chat.side_effect = chat

        def sleep(seconds):
            clock.now += int(seconds * 1e9)

        with patch.object(operations, 'kill', return_value=(node, 42, 0, {})), \
             patch.object(operations, 'confirm_kill'), patch.object(operations, 'enduring_stream', return_value={}), \
             patch.object(operations.time, 'monotonic_ns', lambda: clock.now), patch.object(operations.time, 'sleep', sleep):
            operations.process_kill(ctx, replica=False)
        self.assertEqual(len(times), 6)
        self.assertIn(('n1:80', 15_000_000_042), times)
        self.assertIn(('n2:80', 15_000_000_042), times)
        self.assertEqual(ctx.verify.call_count, 6)   # only streams entering at the surviving address

    def test_surviving_peer_cannot_end_recovery_early(self):
        self.exercise()

    def test_recovered_peer_does_not_mask_failed_logical_request(self):
        with self.assertRaisesRegex(operations.TestFailure, 'after grace'):
            self.exercise(failed='n2:80')

    def test_kill_acknowledgement_requires_the_same_pid_to_exit(self):
        node = SimpleNamespace(name='n1')
        ctx = fault_context()
        ctx.cluster.services.return_value = {'n1': [{'state': 'running', 'name': 'other'}]}
        event = dict(service='worker', kind='exit', pid=10, detail='signal=killed')
        ctx.cluster.events.return_value = [event]
        operations.confirm_kill(ctx, node, 0, {'worker': {'pid': 10}})
        for changed in (dict(pid=11), dict(detail='exit_code=0')):
            ctx.cluster.events.return_value = [{**event, **changed}]
            with self.assertRaisesRegex(operations.TestFailure, 'no SIGKILL exit'):
                operations.confirm_kill(ctx, node, 0, {'worker': {'pid': 10}})


class WaitingPhaseTests(unittest.TestCase):
    def exercise(self, *, low_pressure=False, admitted=False):
        devices = [Mock(node=node, sequences={}) for node in ('n1', 'n2', 'n3')]
        for device in devices:
            device.stats.return_value = {'kv_blocks_allocated': 80}
            device.seqs.return_value = []
        if low_pressure:
            devices[-1].stats.return_value = {'kv_blocks_allocated': 79}
        if admitted:
            devices[-1].seqs.return_value = [{'opened': 1}]
        ctx = Mock(seed=123, test={}, devices=devices, params={
            'device': {'kv_capacity_tokens': 1600, 'block_tokens': 16},
            'headers': {'request_id': 'tag'}})
        # All first-wave requests already have a sequence. Only clients sent
        # under pressure can still be waiting.
        ctx.new_tag.side_effect = [f'phase-7b-{i}' for i in range(60)]
        for i in range(36):
            devices[i % 3].sequences[i] = {'tag': f'phase-7b-{i}', 'closed': None}
        sent = threading.Event()
        lock = threading.Lock()
        tags = set()
        def chat(body, *, headers, on_sent, **kw):
            cancel = threading.Event()
            tag = headers[0][1]
            on_sent(wire.Response(sent_complete_ns=1), lambda: cancel.set() or 5)
            with lock:
                tags.add(tag)
                if len(tags) == 60:
                    sent.set()
            return wire.Response(cancelled=cancel.wait(5), tag=tag)
        ctx.chat.side_effect = chat
        now = [0]
        def tick(delay):
            if not low_pressure or now[0] > 2:
                sent.wait(1)
            now[0] += 1
        with patch.object(operations, 'recover'), patch.object(operations, 'cancelled') as cancelled, \
             patch.object(operations, 'check_disconnects'), patch.object(operations.time, 'monotonic', lambda: now[0]), \
             patch.object(operations.time, 'sleep', tick):
            operations.live_phase(ctx, 'waiting')
        self.assertEqual(len(tags), 60)
        cancelled.assert_called_once()
        self.assertTrue(cancelled.call_args.args[1].cancelled)

    def test_second_wave_can_witness_a_waiter(self):
        self.exercise()

    def test_one_unpressured_device_is_insufficient(self):
        with self.assertRaises(operations.Inconclusive):
            self.exercise(low_pressure=True)

    def test_admission_race_is_not_a_waiting_witness(self):
        with self.assertRaises(operations.Inconclusive):
            self.exercise(admitted=True)


class StormTests(unittest.TestCase):
    def storm(self, survivor=None):
        """Every stream has been preempted once and waits, then all clients are told to close."""
        sequences = {i: {'tag': f'phase-7b-{i}', 'closed': 1} for i in range(36)}
        sequences[36] = {'tag': 'phase-7b-0', 'closed': None}
        device = Mock(node='n1', sequences=sequences)
        device.stats.return_value = {'kv_blocks_allocated': 80}
        ctx = Mock(seed=123, test={}, devices=[device], params={
            'device': {'kv_capacity_tokens': 1600, 'block_tokens': 16}, 'headers': {'request_id': 'tag'}})
        ctx.new_tag.side_effect = [f'phase-7b-{i}' for i in range(36)]
        device._events = {f'phase-7b-{i}': [{}] for i in range(36)}
        ctx.body = lambda **changes: changes
        ctx.check = wire.require
        streams = []

        def chat(body, *, headers, on_sent, **kw):
            cancel = threading.Event()
            on_sent(wire.Response(sent_complete_ns=1), lambda: cancel.set() or 5)
            streams.append(body['stream'])
            cancel.wait(5)
            return wire.Response(cancelled=headers[0][1] != survivor, ended_ns=5, tag=headers[0][1])
        ctx.chat.side_effect = chat
        with patch.object(operations, 'recover'), patch.object(operations, 'check_disconnects') as steps, \
             patch.object(operations.cases, 'lasting', side_effect=lambda *a, **kw: dict(kw)), \
             patch.object(operations.clients, 'suspended', return_value=True), patch.object(operations, 'wait_until_ns'):
            operations.live_phase(ctx, 'preempted', storm=True)
        ctx.empty.assert_called()
        return streams, steps.call_args.args[1]

    def test_streaming_and_non_streaming_requests_close_together(self):
        streams, judged = self.storm()
        self.assertEqual((len(streams), streams.count(False)), (36, 9))
        self.assertEqual(len(judged), 36)
        self.assertEqual({r.tag for r in judged}, {f'phase-7b-{i}' for i in range(36)})

    def test_request_that_ignores_the_close_fails(self):
        with self.assertRaises(operations.TestFailure):
            self.storm(survivor='phase-7b-5')


class CancellationEvidenceTests(unittest.TestCase):
    def judge(self, *, close=1_000_000_010, step=1_000_000_010, token=1_000_000_010):
        device = Mock(node='n1')
        device.sealed_reads = nullcontext
        device.seqs.side_effect = lambda tag: [{'closed': close}] if tag == 'early' else []
        device.token_events.return_value = {'early': [{'produced_ns': token}], 'late': []}
        device.completed_entries.return_value = [('early', 0, (0, 0, step), ())]
        device.tag_stats.side_effect = lambda tags: [{'tag': tag, 'seqs_open': 0} for tag in tags]
        responses = [wire.Response(cancelled=True, ended_ns=10, tag='early', body={'stream': False}),
                     wire.Response(cancelled=True, ended_ns=100, tag='late', body={'stream': True})]
        with patch.object(operations.clients, 'wait_until'):
            operations.check_disconnects(fault_context(device), responses)

    def test_reset_is_the_implicit_end_only_for_the_old_sequence(self):
        device = Mock(node='n1')
        device.sealed_reads = nullcontext
        ctx = fault_context(device)
        response = wire.Response(cancelled=True, ended_ns=20, tag='cancelled')
        with patch.object(operations.clients, 'gone'):
            device.seqs.return_value = [{'opened': 10, 'closed': None}]
            operations.check_disconnects(ctx, [response], reset=(device, 30))
            device.seqs.return_value = [{'opened': 31, 'closed': None}]
            with self.assertRaisesRegex(operations.TestFailure, 'kept a sequence'):
                operations.check_disconnects(ctx, [response], reset=(device, 30))

    def test_each_deadline_uses_that_clients_close_time(self):
        self.judge()
        for key in ('close', 'step', 'token'):
            with self.subTest(key=key), self.assertRaises(operations.TestFailure):
                self.judge(**{key: 1_000_000_011})


class RecoveryTests(unittest.TestCase):
    def test_full_response_must_fit_in_fifteen_seconds(self):
        ctx = fault_context()
        with patch.object(operations.time, 'monotonic_ns', return_value=10):
            ctx.chat.return_value = wire.Response(status=200, events=['[DONE]'], ended_ns=15_000_000_010)
            operations.recover(ctx)
            ctx.chat.return_value.ended_ns += 1
            with self.assertRaisesRegex(operations.TestFailure, 'recovery deadline'):
                operations.recover(ctx)

    def test_success_after_an_explicit_refusal_does_not_erase_it(self):
        ctx = fault_context()
        ctx.chat.side_effect = [wire.Response(status=503), wire.Response(status=200, events=['[DONE]'])]
        with self.assertRaisesRegex(operations.TestFailure, 'returned 503'):
            operations.recover(ctx)
