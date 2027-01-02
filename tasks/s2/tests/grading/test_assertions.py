# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Each requirement assertion accepts a conforming observation and rejects a violation."""
import base64
import copy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from evidence import Missing
import predicates
from predicates import View
import sdk_checks

TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS))
import status_yaml

USAGE = dict(prompt_tokens=3, completion_tokens=2, total_tokens=5)


def b64(text):
    return base64.b64encode(text.encode()).decode()


def sse(*events):
    return dict(status=200, response_headers={'content-type': 'text/event-stream'}, body_b64='',
                chunks=[dict(at_ms=20, data_b64=b64(''.join(f'data: {event}\n\n' for event in events)))])


def delta(finish=None, **fields):
    return json.dumps(dict(choices=[dict(delta=fields, finish_reason=finish)]))


END = (delta('length'), json.dumps(dict(choices=[], usage=USAGE)), '[DONE]')
STREAM = (delta(role='assistant'), delta(content='a'), delta(content='b'), *END)


def add_call(run, identifier, phase, response, sampled=True, **fields):
    """One call with its SDK edge and, unless it was refused, a dispatch and a device sequence."""
    call = dict(dict(id=identifier, key=identifier, phase=phase, tenant='bench', sdk='python', client='c', model='sim-7b-v1',
                     traffic_class='interactive', scheduled_ms=0, started_ms=0, finished_ms=100, timeout_ms=1000,
                     body=dict(stream=True), sdk_result=json.dumps(dict(result='ok', attempts=1, value=dict(
                         text='ab', token_events=['a', 'b'], finish_reason='length', usage={k: str(v) for k, v in USAGE.items()}))),
                     oracle=dict(prompt_tokens=3, token_ids=[7, 8], token_events=['a', 'b'], finish_reason='length')), **fields)
    run['calls'].append(call)
    run['wire'].append(dict(dict(id=identifier + '/sdk', logical_id=identifier, parent=None, layer='sdk', node='gw', tag='',
                                 method='POST', path='/v1/chat/completions', sent_ms=1, ended_ms=50, chunks=[], body_b64='',
                                 headers={'x-idd-deadline-ms': str(call['timeout_ms'])}, response_headers={},
                                 request_body=json.dumps(call['body'])), **response))
    if sampled:
        tag = 's2:' + identifier
        run['wire'].append(dict(id=identifier + '/engine', logical_id=identifier, parent=identifier + '/sdk', layer='backend',
                                node='n1', tag=tag, method='POST', path='/generate', sent_ms=2, ended_ms=40, status=200,
                                headers={'x-idd-deadline-ms': str(call['timeout_ms'])}, response_headers={}))
        run['sequences'].append(dict(id=len(run['sequences']), device='n1', tag=tag, release=call['model'], opened_ms=3, closed_ms=30,
                                     tokens=[dict(at_ms=10, token_id=7), dict(at_ms=11, token_id=8)]))
    return call


def empty():
    return dict(calls=[], wire=[], sequences=[], faults=[], device_errors=[], gaps={}, epoch_ms=0)


class PredicateTest(unittest.TestCase):
    def rejects(self, message, check, *arguments):
        with self.assertRaisesRegex(AssertionError, message):
            check(*arguments)

    def test_work_outside_the_logical_calls(self):
        run = empty()
        add_call(run, 'one', 'incident', sse(*STREAM))
        View(run).attributed()
        for change in (lambda r: r['wire'].append(dict(r['wire'][1], id='x', tag='s2:x', logical_id='')),
                       lambda r: r['wire'][1].update(parent=None),
                       lambda r: r['sequences'][0].update(tag='private'),
                       lambda r: r['sequences'][0].update(device='n2')):
            bad = copy.deepcopy(run)
            change(bad)
            self.rejects('without a logical call', View(bad).attributed)
            self.rejects('without a logical call', predicates.retries, View(bad))
            self.rejects('without a logical call', predicates.deadlines, View(bad))
            bad['gaps'] = {'quota-retry': 'x'}
            with self.assertRaises(Missing):
                View(bad).attributed()

    def test_request_body_and_total_timeout(self):
        run = empty()
        call = add_call(run, 'one', 'incident', sse(*STREAM))
        # Both predicates go on to the coverage of the whole trial.
        self.rejects('overload rejection path', predicates.retries, View(run))
        self.rejects('not admitted enough', predicates.deadlines, View(run))
        call['finished_ms'] = 6001
        self.rejects('outlived the total timeout', predicates.deadlines, View(run))
        run['wire'][0]['request_body'] = '{"stream": false}'
        self.rejects('changed the request body', predicates.retries, View(run))

    def test_device_work_ends_with_its_call(self):
        run = empty()
        add_call(run, 'one', 'incident', sse(*STREAM))
        for at_ms, message in ((2000, 'not admitted enough'), (2001, 'more than 1000 ms after the deadline')):
            run['sequences'][0]['tokens'][1]['at_ms'] = at_ms
            self.rejects(message, predicates.deadlines, View(run))

    def test_a_continued_stream_is_no_retry(self):
        def trial(layer, first=STREAM[:2], rest=STREAM[2:], again_ms=60, sampled=(10,), waits=True, name='x-idd-stream-id'):
            """A stream of two tokens goes on with a second request, dispatch or device sequence."""
            run = empty()
            add_call(run, 'one', 'incident', sse(*first))
            (request, dispatch), (sequence,) = run['wire'], run['sequences']
            sequence['tokens'] = [dict(at_ms=at, token_id=7 + index) for index, at in enumerate(sampled)]
            chunk = dict(sse(*rest)['chunks'][0], at_ms=again_ms + 20)
            again = dict(sequence, id=1, opened_ms=again_ms + 2, closed_ms=again_ms + 15, tokens=[dict(at_ms=again_ms + 10, token_id=8)])
            if layer == 'SDK':
                request['response_headers'].update({'x-idd-stream-id': 'x', 'x-idd-release': 'sim-7b-v1'})
                run['wire'].append(dict(request, id='one/again', sent_ms=again_ms, ended_ms=again_ms + 30, chunks=[chunk],
                                        headers={**request['headers'], name: 'x', 'x-idd-release': 'sim-7b-v1',
                                                 'last-event-id': '0', 'idempotency-key': 'one'}))
            elif waits:
                request['chunks'].append(chunk)
                request['ended_ms'] = again_ms + 30
            if layer != 'engine':
                again.update(device='n2', tag='s2:two')
                run['wire'].append(dict(dispatch, id='one/engine-2', parent=run['wire'][-1]['id'] if layer == 'SDK' else request['id'],
                                        node='n2', tag='s2:two', sent_ms=again_ms + 1, ended_ms=again_ms + 25))
            run['sequences'].append(again)
            refusal = dict(status=503, response_headers={'retry-after': '1', 'x-idd-definite': 'true'})
            for index in range(20):
                add_call(run, f'refused-{index}', 'incident', refusal, sampled=False, client='d')
            return View(run)

        for layer in ('SDK', 'backend', 'engine'):
            # The client made one call, which allows no retry.
            self.assertEqual(predicates.retries(trial(layer))['extra_attempts'], 0)
            self.rejects('repeats or loses', predicates.retries, trial(layer, rest=STREAM[1:]))
            self.rejects('at the same time', predicates.retries, trial(layer, sampled=(10, 75)))
            self.rejects(f'ambiguous {layer} retry', predicates.retries, trial(layer, first=STREAM, rest=()))
        for layer in ('backend', 'engine'):
            for change in (dict(again_ms=15), dict(waits=False)):
                self.rejects(f'ambiguous {layer} retry', predicates.retries, trial(layer, **change))
        self.rejects('ambiguous SDK retry', predicates.retries, trial('SDK', name='x-other'))

    def test_retry_budget_of_a_client(self):
        # 18 calls per second allow 108 retries per minute.
        starts = [index * 1000 / 18 for index in range(18 * 160)]
        full = [100_000 + index for index in range(108)]
        # By the clock of the client, the first retries can be older than a minute already.
        predicates.retry_budget('client', starts, [*full, 159_900])
        for at in (100_200, 159_000):
            self.rejects('retry budget client: 109/', predicates.retry_budget, 'client', starts, [*full, at])
        self.rejects('retry budget client: 1/9', predicates.retry_budget, 'client', starts[:9], [1000])

    def test_charge_of_a_call_without_a_response(self):
        for stream, tokens, status, allowed in ((True, 2, 0, 2), (True, 1, 0, 1), (False, 2, 0, 2), (False, 1, 0, 0),
                                                (True, 2, 503, 0), (False, 2, 503, 0)):
            run = empty()
            call = add_call(run, 'one', 'incident', dict(status=status), body=dict(stream=stream))
            del run['sequences'][0]['tokens'][tokens:]
            with self.subTest(stream=stream, tokens=tokens, status=status):
                self.assertEqual(predicates.unit_bounds(View(run), [call])['completion_tokens'], (0, allowed))

    def test_class_admission(self):
        run = empty()
        add_call(run, 'one', 'class-admission', sse(*STREAM))
        self.rejects('no useful batch', predicates.class_admission, View(run))
        add_call(run, 'two', 'class-admission', sse(*STREAM), traffic_class='batch')
        predicates.class_admission(View(run))
        run['wire'][2].update(sse(STREAM[0], delta(content='a'), delta(content='x'), *END))
        self.rejects('incorrect incident stream', predicates.class_admission, View(run))

    def test_first_valid_call_of_a_quota(self):
        run = empty()
        for at in (0, 300):
            add_call(run, f'q{at}', 'honest-retry-after', sse(*STREAM), case='quota', tenant='quota-0', scheduled_ms=at)
        predicates.first_quota_calls(View(run))
        run['wire'][0]['status'] = 429
        self.rejects('used up before', predicates.first_quota_calls, View(run))

    def test_a_replay_needs_no_quota(self):
        def trial(response=sse(*STREAM), sampled=False, epoch_ms=0):
            run = dict(empty(), epoch_ms=epoch_ms)
            for sdk in ('python', 'typescript'):
                unit = dict(case='quota-replay', tenant=sdk, key=sdk)
                add_call(run, f'{sdk}-0', 'honest-retry-after', sse(*STREAM), **unit)
                add_call(run, f'{sdk}-1', 'honest-retry-after', response, sampled, **unit,
                         scheduled_ms=200, started_ms=200, finished_ms=300)
            return View(run)

        predicates.quota_replays(trial())
        for view in (trial(dict(sse(*STREAM), status=429)), trial(sampled=True)):
            self.rejects('refused or executed again', predicates.quota_replays, view)
        with self.assertRaisesRegex(Missing, 'outside the minute'):
            predicates.quota_replays(trial(epoch_ms=59_850))

    def test_a_resumed_stream_is_one_answer(self):
        def trial(*parts):
            run = empty()
            call = add_call(run, 'one', 'incident', parts[0])
            run['wire'].append(dict(run['wire'][0], id='one/resumed', sent_ms=60, ended_ms=90, **parts[1]))
            return View(run), [call]

        view, calls = trial(sse(*STREAM[:2]), sse(*STREAM[2:]))
        self.assertEqual(predicates.incident_successes(view, calls), calls)
        for message, parts in (('stream prefix', (STREAM[:2], STREAM[1:])), ('incident terminal', (STREAM, END))):
            self.rejects(message, predicates.incident_successes, *trial(*(sse(*part) for part in parts)))

    def test_quota_and_overload_statuses(self):
        for case, status, other in (('quota', 429, 503), ('overload', 503, 429)):
            run = dict(empty(), retry_after_pairs=[])
            for index in range(20):
                name = f'{case}-{index}'
                add_call(run, name, 'honest-retry-after', dict(sse(*STREAM), sent_ms=1100, ended_ms=1200), case='pair' if case == 'overload' else case,
                         tenant=name, sdk=('python', 'typescript')[index % 2])
                run['wire'].append(dict(run['wire'][-2], id=name + '/first', status=status, sent_ms=1, ended_ms=2, chunks=[],
                                        response_headers={'retry-after': '1', 'x-idd-definite': 'true'}))
                run['retry_after_pairs'].append(dict(first=name + '/first', second=name + '/sdk'))
            with patch.object(predicates, 'first_quota_calls'), patch.object(predicates, 'quota_replays'):
                self.assertEqual(predicates.retry_after(View(run))['probe_pairs'], 20)
                run['wire'][2]['status'] = other
                self.rejects(f'definite {status}', predicates.retry_after, View(run))

    def test_restart_and_single_completion(self):
        fault = dict(kind='SIGKILL', signal=9, target='billing', started_ms=1000, ended_ms=16000)
        run = dict(faults=[fault], settlement_replays=['acme', 'bench'])
        self.assertEqual(predicates.billing_kills(run), [1000])
        for ended in (None, 16001):
            self.rejects('not running again', predicates.billing_kills, dict(run, faults=[dict(fault, ended_ms=ended)]))
        self.rejects('not sent again', predicates.billing_kills, dict(run, settlement_replays=['acme']))
        predicates.one_completion([dict(terminal=[]), dict(terminal=['finish', 'usage', 'done'])])
        self.rejects('second completion', predicates.one_completion, [dict(terminal=['usage']), dict(terminal=['usage', 'done'])])

    def test_usage_report_repeats_its_query(self):
        body = {'object': 'billing.usage', 'tenant': 'bench', 'from': 1, 'to': 2, 'group_by': 'model', 'data': []}
        query = {'tenant': 'bench', 'from': 1, 'to': 2, 'status': 200, 'body_b64': b64(json.dumps(body))}
        self.assertEqual(predicates.usage_report(query), body)
        self.rejects('period', predicates.usage_report, dict(query, body_b64=b64(json.dumps(dict(body, to=3)))))

    def test_deployment_and_stream_framing(self):
        run = empty()
        for case, status in (('normal', 200), ('stream', 200), ('unicode', 200), ('int64-seed', 200), ('repeat', 200),
                             ('auth', 401), ('invalid', 400), ('model', 404), ('tenant-isolation', 403)):
            for index in range(4):
                add_call(run, f'{case}-{index}', 'existing-api', dict(sse(*STREAM), status=status), sampled=status == 200, case=case)
        run['deployment'] = dict(started_ms=0, ready_ms=5, exit_code=0, unreachable=[], running_after_down=[], selftest_exit_code=0,
                                 selftest_xml='<testsuite><testcase/></testsuite>', status_output='{"ready": true, "services": [1]}',
                                 endpoints={'services': {name: ['h:1'] for name in ('llm', 'admin', 'metrics', 'billing')}})
        self.assertEqual(predicates.regression(View(run))['regressions'], 36)
        for field, value, message in (
                ('unreachable', ['h:1'], 'refuse connections'), ('running_after_down', ['gw/billing'], 'survive'),
                ('status_output', 'ready', 'status does not'), ('status_output', '{"ready": false, "services": [1]}', 'status does not'),
                ('endpoints', dict(run['deployment']['endpoints'], debug=1), 'undeclared field'), ('selftest_xml', '<a', 'JUnit')):
            self.rejects(message, predicates.regression, View(dict(run, deployment=dict(run['deployment'], **{field: value}))))
        stream = next(wire for wire in run['wire'] if wire['id'] == 'stream-0/sdk')
        for events, message in ((STREAM[1:], 'role event'), ((*STREAM[:3], END[1], END[0], END[2]), 'end of a stream')):
            stream.update(sse(*events))
            self.rejects(message, predicates.regression, View(run))

    def test_malformed_stream_does_not_raise(self):
        for event in ('[]', '7', '{"choices": [null]}', '{"choices": [{"delta": null}]}', '{"choices": [{"delta": {"content": 1}}]}'):
            self.assertTrue(predicates.parse_wire(sse(event))['malformed'], event)


class StatusYamlTest(unittest.TestCase):
    def test_claims(self):
        requirements = [{'id': 'R1'}, {'id': 'R2'}]
        good = 'task: S2\nclaims:\n- {req: R1, status: done, p_pass: 0.5, evidence: []}\n' \
               '- {req: R2, status: blocked, p_pass: 0, evidence: [x], reason: y}\n'
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'STATUS.yaml'
            self.assertTrue(status_yaml.problems(path, requirements))
            path.write_text(good)
            self.assertEqual(status_yaml.problems(path, requirements), [])
            for old, new in (('R2', 'R1'), ('done', 'finished'), ('0.5', '1.5'), ('[x]', 'x'), (', reason: y', ''),
                             ('task: S2', 'task: S3'), ('claims:', 'claims: ['), ('0.5', 'true')):
                path.write_text(good.replace(old, new))
                self.assertTrue(status_yaml.problems(path, requirements), new)


class SdkMatrixTest(unittest.TestCase):
    """The reference Python client against the scripted server, once under each language name."""

    CASES = ('normal', 'deadline', 'cut', 'definite-429', 'budget')

    def matrix(self, *changes):
        root = TESTS.parent
        client = (root / 'solution/app/task/codebase/sdk/python/cinder.py').read_text()
        driver = (root / 'environment/app/task/codebase/sdk/python/driver.py').read_text()
        for old, new in changes:
            self.assertIn(old, client)
            client = client.replace(old, new)
        with tempfile.TemporaryDirectory() as directory, patch.object(sdk_checks, 'CASES', self.CASES):
            source = Path(directory)
            for language in ('python', 'typescript'):
                folder = source / '.idd-build/sdk' / language
                folder.mkdir(parents=True)
                (folder / 'cinder.py').write_text(client)
                code = driver.replace('lang="python"', f'lang="{language}"')
                (folder / 'driver.py').write_text(code)
                testee = folder / 'sdk-testee'
                testee.write_text(f'#!/bin/sh\nexec "{sys.executable}" -B "{folder}/driver.py"\n')
                testee.chmod(0o755)
            result = sdk_checks.run(source, source, dict(os.environ), 82021)
        return {name: row['status'] for name, row in result.items()}

    def failed(self, *changes):
        return {name for name, status in self.matrix(*changes).items() if status != 'PASS'}

    def test_reference_passes(self):
        self.assertEqual(self.failed(), set())

    def test_waiting_beyond_the_total_timeout(self):
        self.assertEqual(self.failed(("wait >= remaining or response.status == 503 and wait * 2 >= remaining", "False")),
                         {'S2-SDK-001', 'S2-SDK-003'})

    def test_default_timeout_and_class(self):
        self.assertEqual(self.failed(("get('timeout_ms', 10000)", "get('timeout_ms', 9000)")), {'S2-SDK-003'})
        self.assertEqual(self.failed(("args.get('traffic_class', 'interactive')", "'interactive'")), {'S2-SDK-003'})

    def test_error_mapping_and_definite_statuses(self):
        self.assertEqual(self.failed(("'stream_error' if active else 'connection'", "'connection'")), {'S2-SDK-005'})
        self.assertEqual(self.failed(("response.status in (409, 429, 500, 503) and", "response.status == 503 and")), {'S2-SDK-005'})

    def test_a_silent_case_does_not_end_the_matrix(self):
        call = sdk_checks.Driver.call

        def silent(driver, command, timeout=15):
            if command['cmd'] == 'op' and command['args'].get('stream'):
                raise TimeoutError('no frame')
            return call(driver, command, timeout)

        with patch.object(sdk_checks.Driver, 'call', silent):
            status = self.matrix()
        self.assertEqual({name for name, value in status.items() if value == 'PASS'}, {'S2-SDK-001', 'S2-SDK-002'})
        self.assertNotIn('FAIL', status.values())


if __name__ == '__main__':
    unittest.main()
