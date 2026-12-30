"""Device accounting, cancellations and survivor verification for REQ-F2-PFX-004."""
from contextlib import nullcontext
import random
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from native_grader.context import Inconclusive, InfraError, TestFailure
from native_grader.f2 import clients, prefix, wire
from native_grader.f2.clients import SECOND
from native_grader.f2.context import InferenceContext


def stream(index):
    body = {'model': 'sim', 'max_tokens': 2, 'stream': True, 'messages': [0] * 1024 + [index + 1] * 8}
    events = []
    for delta, finish in [({'role': 'assistant'}, None), ({'content': ''}, None), ({'content': 'ok'}, None),
                          ({}, 'length')]:
        events.append({'model': 'sim', 'id': str(index), 'object': 'chat.completion.chunk', 'created': 2,
                       'choices': [{'index': 0, 'delta': delta, 'finish_reason': finish}]})
    return wire.Response(body=body, tag=str(index), status=200, sent_ns=SECOND - 1, sent_complete_ns=SECOND,
                         ended_ns=6 * SECOND + 100, events=[*events, '[DONE]'],
                         event_ns=[SECOND + 1, 6 * SECOND, 6 * SECOND + 10, 6 * SECOND + 20, 6 * SECOND + 30])


class PrefixTests(unittest.TestCase):
    def setUp(self):
        self.ctx = object.__new__(InferenceContext)
        self.ctx.note, self.ctx.validate, self.ctx.faults = Mock(), Mock(), []
        self.ctx.params = {'model': {'id': 'sim'}, 'device': {'block_tokens': 16, 'kv_capacity_tokens': 21504}}
        oracle = Mock()
        oracle.get.return_value.encode_chat.side_effect = lambda messages: messages
        oracle.expected.return_value = ({'tokens': [41, 42], 'completion_tokens': 2, 'prompt_tokens': 1032,
                                         'finish_reason': 'length', 'text': 'ok'}, ['', 'ok'])
        oracle.model_id.return_value = 1
        self.records = [stream(i) for i in range(8)]
        self.events = {r.tag: [{'position': 1031 + i, 'token': 41 + i, 'produced_ns': SECOND + (i + 1) * 300_000_000,
                                'model_release': 1, 'lora_release': 0} for i in range(2)] for r in self.records}
        # Four full prefills, three tails and 136 tokens split over two replicas hit the cap exactly.
        self.work = [[64, 1032, 0, 0, 1032, 8, 0, 0], [0, 0, 1032, 0, 0, 0, 8, 0], [72, 0, 0, 1032, 0, 0, 0, 8]]
        devices = [self.device(i) for i in range(3)]
        self.ctx._get_cluster = lambda: SimpleNamespace(devices=devices, oracle=oracle)

    def device(self, index):
        d = Mock(node=str(index), sealed_reads=nullcontext)
        d.token_events.side_effect = lambda tags: {tag: self.events[tag] for tag in tags if int(tag) % 3 == index}
        d.tag_stats.side_effect = lambda tags: [{'tag': tag, 'prefill_tokens': str(self.work[index][int(tag)])}
                                               for tag in tags]
        # Include NO_SAMPLE prefills as well as decodes. Only the former count towards this limit.
        d.completed_entries.side_effect = lambda tags: [
            (t, 1, (), (1, 1, pos, n, flags)) for t in tags
            for pos, n, flags in ((0, self.work[index][int(t)], 3), (1032, 1, 0)) if n]
        return d

    def judge(self, cancel=False):
        limit = prefix.budget(self.ctx, [r.body for r in self.records], cancel)
        self.assertEqual(limit, 4288)
        with patch.object(clients, 'wait_until'):
            prefix.judge(self.ctx, self.records, limit, cancel, '0' if cancel else None)

    def close_writer(self, peers=(5,)):
        for index in (0, *peers):
            record = self.records[index]
            record.cancelled = True
            record.ended_ns = SECOND + 200_000_000
            record.event_ns = []
            record.events = []
            self.events[record.tag] = []

    def test_unaligned_shared_length_uses_tokens_not_rounded_blocks(self):
        bodies = [{'messages': [7] * 1037 + [i] * (2 + i), 'max_tokens': 17} for i in range(6)]
        self.assertEqual(prefix.budget(self.ctx, bodies, False), 4 * 1037 + sum(range(2, 8)) + 16 * 6)

    def test_cohort_must_fit_one_device_and_meet_public_disconnect_limit(self):
        bodies = [{'messages': [0] * 4096 + [i + 1] * 256, 'max_tokens': 512} for i in range(24)]
        with self.assertRaises(InfraError):
            prefix.budget(self.ctx, bodies, False)
        for body in bodies:
            body.update(messages=[1] * 4865, max_tokens=16)
        with self.assertRaises(InfraError):
            prefix.budget(self.ctx, bodies, True)

    def test_exact_budget_and_exact_five_second_first_token_pass(self):
        self.judge()
        self.work[2][0] += 16
        with self.assertRaisesRegex(TestFailure, 'charged 4304'):
            self.judge()

    def test_cancelled_writer_is_charged_on_every_replica(self):
        self.close_writer()
        self.judge(cancel=True)
        self.work[2][0] += 1
        with self.assertRaisesRegex(TestFailure, 'charged 4289'):
            self.judge(cancel=True)

    def test_early_role_does_not_excuse_late_survivor(self):
        self.close_writer()
        self.records[-1].event_ns[1] += 1
        with self.assertRaisesRegex(TestFailure, 'first token'):
            self.judge(cancel=True)

    def test_corrupt_survivor_rejected_even_when_under_budget(self):
        self.close_writer()
        self.records[3].events[2]['choices'][0]['delta']['content'] = 'wrong'
        with self.assertRaisesRegex(TestFailure, 'token event'):
            self.judge(cancel=True)

    def test_missing_device_token_or_prefill_is_not_a_hit(self):
        self.events['3'].pop()
        with self.assertRaisesRegex(TestFailure, 'token count'):
            self.judge()
        self.events['3'] = self.events['6']
        self.work[2][7] = 0
        with self.assertRaisesRegex(TestFailure, 'no device prefill'):
            self.judge()

    def test_missing_step_evidence_cannot_reduce_the_charge(self):
        self.ctx.devices[2].completed_entries.side_effect = lambda tags: []
        with self.assertRaisesRegex(TestFailure, 'inconsistent prefill'):
            self.judge()

    def test_a_decode_flag_cannot_hide_a_prompt_write(self):
        device = self.ctx.devices[2]
        original = device.completed_entries.side_effect
        device.completed_entries.side_effect = lambda tags: original(tags) + [('7', 1, (), (2, 1, 1031, 1, 0))]
        with self.assertRaisesRegex(TestFailure, 'STEP_FLAG_PREFILL'):
            self.judge()

    def test_slow_client_reads_do_not_prove_concurrency(self):
        for n, event in enumerate(self.events['4']):
            event['produced_ns'] = SECOND + 10 + n
        with self.assertRaisesRegex(Inconclusive, 'overlap'):
            self.judge()

    def test_no_close_or_close_after_generation_is_not_a_cancellation_case(self):
        with self.assertRaisesRegex(Inconclusive, 'no confirmed cancellation'):
            self.judge(cancel=True)
        self.records[0].cancelled = True
        with self.assertRaisesRegex(Inconclusive, 'finished before'):
            self.judge(cancel=True)

    def test_missing_peer_cancellation_cannot_certify_the_disconnect_workload(self):
        self.close_writer(peers=())
        with self.assertRaisesRegex(Inconclusive, 'no other unfinished'):
            self.judge(cancel=True)

    def test_cancellation_targets_an_unfinished_writer_after_prefill(self):
        members = [clients.Member(str(i), SECOND, 8, lambda: 2 * SECOND) for i in range(8)]
        crowd = Mock(members={member.tag: member for member in members})
        crowd.busy.side_effect = [True, False]
        self.ctx.rng = random.Random(42)
        rows = [{'prefill_tokens': n, 'tokens_produced': 8 if i == 1 else 0, 'seqs_open': 1}
                for i, n in enumerate([0, 1024, 0, 768, 0, 0, 12, 0])]
        with patch.object(clients, 'wait_until'), patch.object(clients, 'accounting', return_value=[rows]):
            self.assertEqual(prefix.cancel_writers(self.ctx, crowd), '3')
        self.assertEqual(sum(bool(m.ended_ns) for m in members), 5)
