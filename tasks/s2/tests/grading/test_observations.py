# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Device, retry and stream evidence for the deadlines and continuation probes."""
import base64
import json
import unittest

import predicates
from predicates import View
from synthetic import LENGTH, TIMEOUT, add_call, empty_run, encoded, request, resume


def row(name, phase, at=0, stream=True, model='sim-7b-v1', **extra):
    return dict(id=name, key=name, phase=phase, at_ms=at, tenant='bench', sdk='python', client='client',
                model=model, body=dict(stream=stream), timeout_ms=350, **extra)


class ContinuationTest(unittest.TestCase):
    def trial(self):
        run = empty_run()
        for target in ('gateway', 'engine', 'sole-v2'):
            phase = target + '-continuation'
            run['faults'].append(dict(scope=phase, kind='SIGKILL', signal=9, target=target,
                                      started_ms=60, ended_ms=90, loaded_v2_devices=1))
            for i in range(20):
                model = 'sim-7b-v2' if target == 'sole-v2' else 'sim-7b-v1'
                spec = row(f'{target}-{i}', phase, model=model)
                spec['sdk'] = 'python' if i % 2 else 'typescript'
                second = resume(100, (8, 16), 'n2')
                second.headers['x-idd-release'] = model
                add_call(run, spec, request(1, (0, 8), 'n1', done=False), second, length=16)
        return run

    def test_takeover_stops_the_old_sampler(self):
        run = self.trial()
        self.assertEqual(len(predicates.continuation(View(run))), 3)
        for lag in (0, 1):
            with self.subTest(lag=lag), self.assertRaisesRegex(AssertionError, 'two devices'):
                old, new = run['sequences'][:2]
                old['tokens'] = old['tokens'][:8] + [dict(at_ms=new['tokens'][0]['at_ms'] + lag, token_id=108)]
                old['closed_ms'] = 110
                predicates.continuation(View(run))

    def test_stream_identity_must_survive_reconnect(self):
        for index, headers in ((0, 'response_headers'), (2, 'headers'), (2, 'response_headers')):
            for field in ('x-idd-stream-id', 'x-idd-release'):
                run = self.trial()
                run['wire'][index][headers][field] = 'different'
                with self.subTest(index=index, headers=headers, field=field), self.assertRaisesRegex(AssertionError, 'identity'):
                    predicates.continuation(View(run))

    def test_one_ordered_terminal_across_responses(self):
        run = self.trial()
        # The interrupted event has no blank line and therefore no effect.
        finish = 'data: ' + json.dumps(dict(choices=[dict(delta={}, finish_reason='length')])) + '\n'
        last = dict(at_ms=42, data_b64=encoded(finish))
        run['wire'][0]['chunks'].append(last)
        self.assertEqual(len(predicates.continuation(View(run))), 3)
        last['data_b64'] = encoded(finish + '\n')
        with self.assertRaisesRegex(AssertionError, 'completion'):
            predicates.continuation(View(run))
        for terminal in (['usage', 'finish', 'done'], ['finish', 'done', 'usage'], ['usage', 'done']):
            with self.subTest(terminal=terminal), self.assertRaisesRegex(AssertionError, 'completion'):
                predicates.one_completion([dict(terminal=terminal)])

    def test_connection_can_break_during_a_single_completion(self):
        for split in (1, 2):
            run = empty_run()
            call = add_call(run, row('split', 'incident'), request(1, (0, LENGTH), 'n1', done=False),
                            resume(50, (LENGTH, LENGTH), None))
            end = run['wire'][2]['chunks'][0]
            events = base64.b64decode(end['data_b64']).decode().splitlines(keepends=True)
            run['wire'][0]['chunks'].append(dict(at_ms=40, data_b64=encoded(''.join(events[:2*split]))))
            end['data_b64'] = encoded(''.join(events[2*split:]))
            view = View(run)
            with self.subTest(split=split):
                self.assertEqual(len(view.joined_stream(call)), LENGTH)
                self.assertEqual(predicates.incident_successes(view, [call]), [call])


class IsolationRetryTest(unittest.TestCase):
    def trial(self, direction, stream, *parts):
        run = empty_run()
        add_call(run, row('ordinary', 'isolation-continuation', stream=stream, case=direction + '-call'), *parts)
        for i in range(20):
            add_call(run, row(f'overload-{i}', 'isolation-continuation', case=direction + '-call'),
                     request(1, status=503), result=TIMEOUT)
            run['wire'][-1]['response_headers'].update({'x-idd-definite': 'true', 'retry-after': '1'})
        return run

    def test_ambiguous_sends_and_dispatches(self):
        for direction in ('inbound', 'outbound'):
            for stream in (False, True):
                run = self.trial(direction, stream, request(1, status=0), request(50, (0, LENGTH), 'n1'))
                with self.subTest(direction=direction, stream=stream), self.assertRaisesRegex(AssertionError, 'ambiguous SDK'):
                    predicates.retries(View(run))
                run['wire'][0].update(status=503, response_headers={'x-idd-definite': 'true', 'retry-after': '1'})
                self.assertEqual(predicates.retries(View(run))['extra_attempts'], 1)
                run = self.trial(direction, stream, request(1, (0, LENGTH), 'n1', from_ms=50))
                run['wire'].append(dict(run['wire'][1], id='old', tag='old', status=0, ended_ms=5))
                run['wire'][1]['sent_ms'] = 10
                with self.subTest(direction=direction, stream=stream), self.assertRaisesRegex(AssertionError, 'ambiguous backend'):
                    predicates.retries(View(run))

    def test_only_a_real_continuation_is_free(self):
        run = self.trial('inbound', True, request(1, (0, 3), 'n1', done=False), resume(50, (3, LENGTH), 'n2'))
        self.assertEqual(predicates.retries(View(run))['extra_attempts'], 0)
        run['wire'][2]['headers']['last-event-id'] = '1'
        with self.assertRaisesRegex(AssertionError, 'cursor'):
            predicates.retries(View(run))

    def test_interrupted_before_first_content(self):
        run = self.trial('outbound', True, request(1, done=False), resume(50, (0, LENGTH), 'n2'))
        self.assertEqual(predicates.retries(View(run))['extra_attempts'], 0)
        del run['wire'][0]['response_headers']['x-idd-stream-id']
        with self.assertRaisesRegex(AssertionError, 'identity'):
            predicates.retries(View(run))


class DeadlineTest(unittest.TestCase):
    def trial(self, count=100, samples=12, last=345, result=TIMEOUT, closed=351):
        run = empty_run()
        for i in range(count):
            add_call(run, row(str(i), 'expired-backlog'),
                     request(1, (0, samples), 'n1', from_ms=last - 5 * (samples - 1), done=False, ended_ms=closed),
                     length=32, result=result)
            run['calls'][-1]['finished_ms'] = max(351, closed)
            run['sequences'][-1]['closed_ms'] = closed
        add_call(run, row('other', 'incident'), request(1, (0, 1000), 'n2'), length=1000)
        # This independent call has a longer deadline.
        run['calls'][-1]['timeout_ms'] = 10_000
        for edge in run['wire'][-2:]:
            edge['headers']['x-idd-deadline-ms'] = str(int(run['epoch_ms']) + 10_000)
        return run

    def test_expiry_or_stopping_before_one_more_step(self):
        for last, closed in ((345, 351), (346, 347), (343, 344)):
            with self.subTest(closed=closed):
                result = predicates.deadlines(View(self.trial(last=last, closed=closed)))
                self.assertEqual(result['expired_inflight'], 100)

    def test_coverage_needs_distinct_expired_calls_and_their_tokens(self):
        duplicate = self.trial(count=99)
        duplicate['sequences'].append(dict(duplicate['sequences'][0], id=999))
        for problem, run in (('duplicate', duplicate), ('too few samples', self.trial(samples=9)),
                             ('early', self.trial(last=95, closed=100)),
                             ('error', self.trial(result=dict(TIMEOUT, code='connection'))),
                             ('empty', self.trial(samples=0, closed=360))):
            with self.subTest(problem=problem), self.assertRaisesRegex(AssertionError, 'not admitted enough'):
                predicates.deadlines(View(run))


if __name__ == '__main__':
    unittest.main()
