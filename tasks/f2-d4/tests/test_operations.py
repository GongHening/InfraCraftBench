"""Regression tests for F2-D4 fault workloads that require live work."""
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
        self.assertTrue(all(b['stream'] and b['max_tokens'] == 3631 for b, _ in requests))

    def test_no_eligible_stream_is_an_infrastructure_error(self):
        with self.assertRaises(operations.InfraError):
            self.samples(dict.fromkeys(range(8), 1), 1)

    def test_premature_server_eof_still_fails(self):
        def check(ok, message):
            if not ok:
                raise operations.TestFailure(message)
        with self.assertRaisesRegex(operations.TestFailure, 'outstanding stream'):
            operations.cancelled(SimpleNamespace(check=check), SimpleNamespace(cancelled=False))


class IdleDeviceFaultTests(unittest.TestCase):
    def burst(self, effect_ns):
        events = []
        device = Mock()
        device.rpc.return_value = {'item': [{'release': 'model', 'state': 'LOADED_LOADED'}]}
        device.inject.side_effect = lambda kind: events.append('inject') or {'id': 42}
        device.fault_effect.return_value = {'first_effect_ns': effect_ns}
        ctx = Mock(test={'id': 'F2-D4-FLT-002'}, depth=4, devices=[device],
                   params={'model': {'id': 'model'}})
        ctx.prompt.side_effect = lambda size: events.append('prepare') or ['prompt']
        ctx.chat.side_effect = lambda *a, **kw: events.append('send') or SimpleNamespace(
            status=200, events=['[DONE]'])
        with patch.object(operations, 'recover'):
            try:
                operations.device_errors(ctx)
            finally:
                device.rpc.assert_called_with('ClearFault', {'id': 42})
        return events, ctx

    def test_inject_once_after_preparing_the_burst(self):
        events, ctx = self.burst(123)
        self.assertEqual(events, ['prepare', 'inject'] + ['send'] * 24)
        self.assertEqual(ctx.verify.call_count, 24)

    def test_missing_device_effect_is_still_an_error(self):
        with self.assertRaisesRegex(operations.InfraError, 'did not affect'):
            self.burst(0)


class RepeatedDeviceFaultTests(unittest.TestCase):
    def burst(self, live=True, effect=102):
        inactive, producer = Mock(node='n1'), Mock(node='n2')
        inactive.tag_stats.return_value = {'seqs_open': 0, 'tokens_produced': 0}
        producer.tag_stats.return_value = {'seqs_open': int(live), 'tokens_produced': 2}
        producer.inject.return_value = {'id': 42}
        producer.fault_effect.return_value = {'first_effect_ns': effect, 'applied_ns': 100}
        ctx = Mock(devices=[inactive, producer])
        def chat(body, on_event=None, **kw):
            r = SimpleNamespace(status=200, events=[{}, {}, {}], tag='request')
            if on_event:
                on_event(r)
            r.events.append('[DONE]')
            return r
        ctx.chat.side_effect = chat
        with patch.object(operations, 'wait_until_ns') as wait:
            operations.device_errors_once(ctx)
        inactive.inject.assert_not_called()
        producer.inject.assert_called_once_with('FAULT_DEVICE_ERROR')
        producer.rpc.assert_called_once_with('ClearFault', {'id': 42})
        wait.assert_called_once_with(30_000_000_100)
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
        device.rpc.side_effect = [{'item': []}, {'item': [{'release': 'm', 'state': 'LOADED_LOADED'}]}]
        ctx = Mock(params={'model': {'id': 'm'}})
        with patch.object(operations.time, 'sleep') as sleep:
            operations.wait_between_faults(ctx, device, {'id': 1})
        self.assertEqual([x.args[0] for x in sleep.call_args_list], [.25, .25, 60])
        ctx.chat.assert_called_once()


class KillTimingTests(unittest.TestCase):
    def exercise(self, failed=None):
        endpoints = ['n1:80', 'n2:80']
        ctx = Mock(endpoints={'services': {'llm': endpoints}}, cal={'proc_recover_ms': 15000})
        ctx.check = operations.wire.require
        times = []
        clock = SimpleNamespace(now=42)
        def chat(body, *, address, on_event=None, **kw):
            r = SimpleNamespace(events=[{}, {}, {}], status=200)
            if on_event:
                on_event(r)
            else:
                times.append((address, clock.now))
                if address == failed:
                    raise operations.TestFailure('unavailable after grace')
            r.events.append('[DONE]')
            return r
        ctx.chat.side_effect = chat
        def sleep(seconds):
            clock.now += int(seconds * 1e9)
        with patch.object(operations, 'kill', return_value=(SimpleNamespace(address='n1'), {})), \
             patch.object(operations.time, 'monotonic_ns', lambda: clock.now), \
             patch.object(operations.time, 'sleep', sleep):
            operations.process_kill(ctx, None)
        self.assertCountEqual(times, [(a, 15_000_000_042) for a in endpoints])
        self.assertEqual(ctx.verify.call_count, 12)

    def test_surviving_peer_cannot_end_recovery_early(self):
        self.exercise()

    def test_recovered_peer_does_not_mask_failed_logical_request(self):
        with self.assertRaisesRegex(operations.TestFailure, 'after grace'):
            self.exercise(failed='n2:80')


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
        devices[0].sequences = {i: {'tag': f'phase-7b-{i}', 'closed': None} for i in range(36)}
        sent = threading.Event()
        lock = threading.Lock()
        tags = set()
        def chat(body, *, headers, arm_disconnect, **kw):
            cancel = threading.Event()
            tag = headers[0][1]
            arm_disconnect(cancel.set)
            with lock:
                tags.add(tag)
                if len(tags) == 60:
                    sent.set()
            return SimpleNamespace(cancelled=cancel.wait(2), tag=tag)
        ctx.chat.side_effect = chat
        now = [0]
        def tick(delay):
            if not low_pressure or now[0] > 2:
                sent.wait(1)
            now[0] += 1
        with patch.object(operations, 'recover'), patch.object(operations, 'cancelled') as cancelled, \
             patch.object(operations.time, 'monotonic', lambda: now[0]), \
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
        ctx.body = lambda **changes: changes
        ctx.check = wire.require
        streams = []

        def chat(body, *, headers, arm_disconnect, **kw):
            cancel = threading.Event()
            arm_disconnect(cancel.set)
            streams.append(body['stream'])
            cancel.wait(5)
            return SimpleNamespace(cancelled=headers[0][1] != survivor)
        ctx.chat.side_effect = chat
        with patch.object(operations, 'recover'), patch.object(operations, 'check_cancelled_steps') as steps:
            operations.live_phase(ctx, 'preempted', storm=True)
        ctx.empty.assert_called()
        return streams, steps.call_args.args[1]

    def test_streaming_and_non_streaming_requests_close_together(self):
        streams, judged = self.storm()
        self.assertEqual((len(streams), streams.count(False)), (36, 9))
        self.assertEqual(len(judged), 27)       # CAN-002#s1 names streaming requests only

    def test_request_that_ignores_the_close_fails(self):
        with self.assertRaises(operations.TestFailure):
            self.storm(survivor='phase-7b-5')
