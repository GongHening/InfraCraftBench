# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression fixtures for the signed-channel reducer, independent of the deployment."""
import base64
import copy
import json
import unittest

from evidence import Missing
import handoff
from predicates import View, live_continuation, unit_bounds


def b64(raw):
    return base64.b64encode(raw.encode()).decode()


def trial():
    """Both calls use repeated values. Only native positions distinguish them."""
    run = dict(calls=[], faults=[], wire=[], sequences=[], usage_queries=[], ledger_snapshots=[])
    ledger = []
    for index, sdk in enumerate(('python', 'typescript')):
        start, count, prompt = 30000 * index, 2048, 9
        cut = start + 2000
        tenant, key, model = 'handoff-' + sdk, 'key-' + sdk, 'sim-7b-v1'
        text = ['' if i % 2 else '雪' for i in range(count)]
        usage = dict(prompt_tokens=prompt, completion_tokens=count, total_tokens=prompt+count)
        body = dict(model=model, stream=True, stream_options=dict(include_usage=True),
                    max_tokens=count, seed=7, temperature=0.5, top_p=1)
        oracle = dict(prompt_tokens=prompt, token_ids=[11]*count, token_events=text, finish_reason='length')
        value = dict(text=''.join(text), token_events=text, finish_reason='length',
                     usage={k: str(v) for k, v in usage.items()}, idempotency_key=key)
        call = dict(id=key, key=key, tenant=tenant, model=model, sdk=sdk, phase=handoff.PHASE, body=body,
                    timeout_ms=60000, started_ms=start, scheduled_ms=start, finished_ms=start+22000,
                    oracle=oracle, traffic_class='interactive',
                    sdk_result=json.dumps(dict(result='ok', attempts=2, value=value)))
        run['calls'].append(call)
        run['faults'].append(dict(scope=handoff.PHASE, probe_id=key, kind='PARTITION', target='n1',
                                  pid=11, pid_after=11, process_start_ms=1, process_start_after_ms=1,
                                  arming_ms=cut-10, started_ms=cut, ended_ms=cut+12000, signal=0, prefix_tokens=128,
                                  direction='both', ingress_drops=2, egress_drops=3))
        for part, device in enumerate(('n1', 'n2')):
            edge_id, tag = f'{key}/{part}', f'native-{key}/{part}'
            lo, hi = ((0, 128), (128, count))[part]
            rows = []
            for i in range(lo, hi):
                obj = {'choices': [{'delta': {'content': text[i]}}]}
                at = start+110+i*10 if not part else cut+10000+(i-lo)*4
                rows.append(dict(at_ms=at, data_b64=b64(f'id: {i}\ndata: {json.dumps(obj)}\n\n')))
            if part:
                finish = json.dumps({'choices': [{'finish_reason': 'length', 'delta': {}}]})
                bill = json.dumps({'choices': [], 'usage': usage})
                rows.append(dict(at_ms=start+21500, data_b64=b64(f'data: {finish}\n\ndata: {bill}\n\ndata: [DONE]\n\n')))
            headers = {'idempotency-key': key, 'x-idd-request-id': key, 'authorization': 'Bearer ' + tenant,
                       'x-idd-class': 'interactive', 'x-idd-deadline-ms': str(start+60000)}
            response = {'content-type': 'text/event-stream', 'x-idd-stream-id': key, 'x-idd-release': model}
            if part:
                headers.update({'last-event-id': '127', 'x-idd-stream-id': key, 'x-idd-release': model})
            sent = cut+1100 if part else start+1
            run['wire'].append(dict(id=edge_id, parent=None, layer='sdk', logical_id=key, method='POST',
                                    path='/v1/chat/completions', sent_ms=sent, request_body=json.dumps(body),
                                    ended_ms=rows[-1]['at_ms']+1 if part else cut+1000,
                                    headers=headers, response_headers=response, chunks=rows, status=200))
            run['wire'].append(dict(id=tag, tag=tag, parent=edge_id, layer='backend', logical_id=key,
                                    node=device, method='POST', path='/generate', sent_ms=sent+1, status=200,
                                    headers={'x-idd-deadline-ms': headers['x-idd-deadline-ms']},
                                    ended_ms=rows[-1]['at_ms']-1 if part else cut+12001))
            tokens = []
            for i in range(lo, hi if part else 144):
                if part:
                    at = cut+2000+(i-lo)*4
                else:
                    at = start+100+i*10 if i < 128 else cut+250+50*(i-128)
                tokens.append(dict(pos_last=prompt+i-1, token_id=11, at_ms=at))
            run['sequences'].append(dict(device=device, tag=tag, release=model, seed='7', temperature=0.5, top_p=1,
                                         opened_ms=sent+2, closed_ms=tokens[-1]['at_ms']+100, tokens=tokens))
        ledger.append(dict(tenant=tenant, key=key, model=model, requests=1, prompt_tokens=prompt,
                           unit_id=str(index+1), admitted_ms=start+2, completion_tokens=count))
        data = [dict(usage, requests=1, model=model)]
        for at in (60000, 90000):
            run['usage_queries'].append(dict(tenant=tenant, status=200, sent_ms=at,
                                             request_headers={'authorization': 'Bearer ' + tenant},
                                             body_b64=b64(json.dumps(dict(tenant=tenant, data=data)))))
    run['faults'].append(dict(kind='SIGKILL', signal=9, scope='billing-replay-and-restart',
                              target='billing', started_ms=70000))
    run['ledger_snapshots'] = [dict(at_ms=t, rows=copy.deepcopy(ledger)) for t in (60500, 90500)]
    return run


class HandoffTest(unittest.TestCase):
    def setUp(self):
        self.run = trial()

    def test_inclusive_limits_and_joined_bill(self):
        rows = live_continuation(View(self.run))
        self.assertEqual([(r['frontier'], r['excess_samples'], r['fresh_ms']) for r in rows],
                         [(127, 16, 10000)] * 2)
        b = unit_bounds(View(self.run), self.run['calls'][:1])
        self.assertEqual(b['completion_tokens'], (2048, 2048))

    def test_single_sdk_connection_and_idle_old_backend(self):
        first, old, resumed, new = self.run['wire'][:4]
        first['chunks'].extend(resumed['chunks'])
        first['ended_ms'] = resumed['ended_ms']
        old['ended_ms'] = 60000
        new['parent'] = first['id']
        self.run['wire'].remove(resumed)
        call = self.run['calls'][0]
        result = json.loads(call['sdk_result'])
        call['sdk_result'] = json.dumps(dict(result, attempts=1))
        self.assertEqual(live_continuation(View(self.run))[0]['fresh_ms'], 10000)

    def test_cut_requires_live_original_connections(self):
        for i, what in ((0, 'SDK stream'), (1, 'original dispatch')):
            with self.subTest(layer=i):
                leg = self.run['wire'][i]
                end = leg['ended_ms']
                leg['ended_ms'] = self.run['faults'][0]['arming_ms'] - 1
                with self.assertRaisesRegex(AssertionError, what):
                    live_continuation(View(self.run))
                leg['ended_ms'] = end

    def test_backend_deadline_cannot_reset_on_resume(self):
        self.run['wire'][3]['headers']['x-idd-deadline-ms'] = '63100'
        with self.assertRaisesRegex(AssertionError, 'backend deadline'):
            live_continuation(View(self.run))

    def test_reconnect_preserves_body(self):
        leg = self.run['wire'][2]
        leg['request_body'] = json.dumps(dict(json.loads(leg['request_body']), seed=8))
        with self.assertRaisesRegex(AssertionError, 'payload'):
            live_continuation(View(self.run))

    def test_sdk_usage_strings(self):
        call = self.run['calls'][0]
        result = json.loads(call['sdk_result'])
        result['value']['usage']['completion_tokens'] = 2048
        call['sdk_result'] = json.dumps(result)
        with self.assertRaisesRegex(AssertionError, 'decimal strings'):
            live_continuation(View(self.run))

    def test_deadline_after_cut(self):
        old = self.run['sequences'][0]
        old['tokens'][-1]['at_ms'] += 0.01
        self.assertAlmostEqual(live_continuation(View(self.run))[0]['fence_ms'], 1000.01)

    def test_old_owner_keeps_sampling(self):
        self.run['sequences'][1]['tokens'][0]['at_ms'] = 2900
        with self.assertRaisesRegex(AssertionError, 'after takeover'):
            live_continuation(View(self.run))

    def test_sample_17_is_over_budget(self):
        self.run['sequences'][0]['tokens'].append(dict(pos_last=152, token_id=11, at_ms=3000))
        with self.assertRaisesRegex(AssertionError, 'too many'):
            live_continuation(View(self.run))

    def test_preexisting_output_does_not_buy_freshness(self):
        # The client saw 128 events but the first device had produced 129.
        self.run['sequences'][0]['tokens'][128]['at_ms'] = 1900
        result = live_continuation(View(self.run))[0]
        self.assertEqual(result['frontier'], 128)
        self.assertGreater(result['fresh_ms'], 10000)

    def test_position_not_token_equality(self):
        self.run['sequences'][1]['tokens'][1]['pos_last'] += 1
        with self.assertRaisesRegex(AssertionError, 'nonconsecutive'):
            live_continuation(View(self.run))

    def test_restart_cannot_replace_fencing(self):
        self.run['faults'][0]['process_start_after_ms'] = 6000
        with self.assertRaisesRegex(AssertionError, 'restarted'):
            live_continuation(View(self.run))

    def test_only_one_direction_dropped(self):
        self.run['faults'][1]['egress_drops'] = 0
        with self.assertRaises(Missing):
            live_continuation(View(self.run))

    def test_unarmed_stream_fails(self):
        self.run['faults'][0]['kind'] = 'NO_CUT'
        with self.assertRaisesRegex(AssertionError, 'no single active'):
            live_continuation(View(self.run))

    def test_missing_position_is_inconclusive(self):
        del self.run['sequences'][1]['tokens'][0]['pos_last']
        with self.assertRaises(Missing):
            live_continuation(View(self.run))

    def test_stale_cursor(self):
        self.run['wire'][2]['headers']['last-event-id'] = '126'
        with self.assertRaisesRegex(AssertionError, 'cursor'):
            live_continuation(View(self.run))

    def test_sdk_cannot_finish_before_done(self):
        leg = self.run['wire'][2]
        leg['chunks'][-1]['at_ms'] = self.run['calls'][0]['finished_ms'] + 1
        leg['ended_ms'] = leg['chunks'][-1]['at_ms'] + 1
        with self.assertRaisesRegex(AssertionError, 'before the terminal event'):
            live_continuation(View(self.run))

    def test_double_terminal(self):
        self.run['wire'][2]['chunks'].append(dict(at_ms=21500, data_b64=b64('data: [DONE]\n\n')))
        with self.assertRaisesRegex(AssertionError, 'SSE'):
            live_continuation(View(self.run))

    def test_persisted_unit_is_not_longest_leg(self):
        self.run['ledger_snapshots'][0]['rows'][1]['completion_tokens'] = 1920
        with self.assertRaisesRegex(AssertionError, 'settled'):
            live_continuation(View(self.run))

    def test_same_amount_cannot_hide_replaced_unit(self):
        self.run['ledger_snapshots'][-1]['rows'][0]['unit_id'] = 'other'
        with self.assertRaisesRegex(AssertionError, 'replaced'):
            live_continuation(View(self.run))

    def test_call_must_use_dedicated_tenant(self):
        for leg in self.run['wire'][:4:2]:
            leg['headers']['authorization'] = 'Bearer other'
        with self.assertRaisesRegex(AssertionError, 'tenant'):
            live_continuation(View(self.run))

    def test_restart_usage_is_required(self):
        self.run['usage_queries'][-1]['body_b64'] = b64('{"tenant":"handoff-typescript","data":[]}')
        with self.assertRaisesRegex(AssertionError, 'aggregate'):
            live_continuation(View(self.run))
