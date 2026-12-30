"""Offline regression for a model rejected before the v2 SIGKILL barrier."""
import base64
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from driver.rejections import PHASE

TESTS = Path(__file__).resolve().parents[1]


def write(path, data):
    path.write_text(json.dumps(data))


class RejectedStreamsTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.out = Path(temporary.name)
        self.seed = 82021
        self.plan = 'burst-slow-billing-restart'
        self.trial = self.out / 'trials' / f'{self.seed}-{self.plan}'
        self.root = self.trial / 'evidence'
        self.folder = self.root / 'subtrials' / PHASE
        self.folder.parent.mkdir(parents=True)
        for name in ('execution.log', 'remaining-containers', 'remaining-networks'):
            (self.out / name).touch()
        (self.trial / 'exit').write_text('0')

        # Run the real probe scheduler with only the deployment, SDK processes
        # and clock wait replaced. No native evaluator assets are required.
        with patch.dict(sys.modules, facility=SimpleNamespace(write=write, shell=Mock())), \
                patch.object(sys, 'path', [str(TESTS / 'grading/driver'), *sys.path]):
            import continuation
            self.continuation = continuation
        self.rows = self.schedule(self.folder, continuation.PrefixUnavailable('0/20'))
        self.edges = []
        for i, row in enumerate(self.rows):
            headers = {'authorization': 'Bearer test-' + row['tenant'],
                       'x-idd-class': 'interactive', 'x-idd-retry-remaining': '1',
                       'x-idd-deadline-ms': '61000',
                       'x-idd-request-id': row['id'], 'idempotency-key': row['key']}
            self.edges.append(dict(id=f'edge-{i}', layer='sdk', logical_id=row['id'], method='POST',
                                   sent_ms=100, ended_ms=200,
                                   path='/v1/chat/completions', headers=headers, request_body=json.dumps(row['body']),
                                   status=404, body_b64=base64.b64encode(json.dumps(
                                       # The API leaves the code to the platform.
                                       {'error': {'code': ('not_found', 'unknown_model')[i % 2]}}).encode()).decode()))
        (self.root / 'settlement-wire.jsonl').write_text('{}\n')
        self.facts = dict(seed=self.seed, plan=self.plan, source_sha256='a'*64, fault_samples=[{'slow_factor': 4}], gaps={PHASE: 'PrefixUnavailable: 0/20'},
                          epoch_ms=1000, clock_offset_error_ms=0.1,
                          wire_capture=dict(records=21, dropped=0, errors=[]))

    def schedule(self, folder, error):
        driver = self.continuation
        facility = SimpleNamespace(tenants=[dict(id=t, api_key='test-' + t) for t in driver.TENANTS],
                                   oracle=Mock(expected=Mock(return_value=({'completion_tokens': 512}, []))))
        capture = Mock()
        capture.wait_for_prefixes.side_effect = error
        calls = []

        def send(facility, capture, out, rows, *args):
            calls.extend(rows)
            return {r['id']: {} for r in rows}

        with patch.object(driver, 'wait_until'), patch.object(driver, 'run_sdk_probes', send), \
                self.assertRaises(type(error)):
            driver.execute_continuation(facility, capture, folder, self.seed, PHASE, 0, None, [], Mock())
        capture.unwatch.assert_called_once()
        return calls

    def normalize(self, mode='submission', code=2):
        write(self.root / 'incident-facts.json', self.facts)
        (self.root / 'incident-wire.jsonl').write_text(''.join(json.dumps(edge) + '\n' for edge in self.edges))
        command = [sys.executable, '-B', TESTS / 'normalize.py', TESTS / 'profile.json', self.out, mode]
        self.assertEqual(subprocess.run(command).returncode, code)
        return json.loads((self.out / 'result.json').read_text())

    def test_verified_rejections_preserve_raw_proof_and_partial_coverage(self):
        result = self.normalize()
        self.assertEqual(result['status'], 'INCONCLUSIVE')
        self.assertFalse(result['score_valid'])
        self.assertFalse(result['complete'])
        self.assertIsNone(result['success'])
        self.assertEqual(result['performance_metrics'], {})
        verified = result['verified_failure']
        self.assertIn(str((self.root / 'settlement-wire.jsonl').relative_to(self.out)), verified['evidence'])
        self.assertEqual(verified['check'], 'S2-RES-001')
        self.assertIn('20/20', verified['reason'])
        for row in result['checks']:
            self.assertEqual(row['status'], 'FAIL' if row['id'] == verified['check'] else 'INCONCLUSIVE')
        for path in verified['evidence']:
            self.assertIn(path, result['evidence'])
            self.assertTrue((self.out / path).stat().st_size)
        proof = json.loads((self.root / 'rejected-streams.json').read_text())
        self.assertEqual(proof['wire_sha256'], hashlib.sha256((self.root / 'incident-wire.jsonl').read_bytes()).hexdigest())
        self.assertEqual([edge['id'] for edge in proof['requests']], [row['id'] for row in self.rows])
        self.assertNotIn('Bearer', json.dumps(proof))
        self.assertEqual({edge['code'] for edge in proof['requests']}, {'not_found', 'unknown_model'})
        self.assertEqual(json.loads((self.out / 'acquired-cases.json').read_text())['cases'], [])

    def test_worker_failure_is_not_a_barrier_receipt(self):
        folder = self.root / 'worker-failure'
        self.schedule(folder, TimeoutError('no answer'))
        self.assertFalse((folder / 'prefix-unavailable.json').exists())

    def test_empty_settlement_journal_is_sealed_without_claiming_records(self):
        journal = self.root / 'settlement-wire.jsonl'
        journal.write_text('')
        self.facts['wire_capture']['records'] = len(self.edges)
        result = self.normalize()
        self.assertIn(str(journal.relative_to(self.out)), result['evidence'])
        self.assertNotIn(str(journal.relative_to(self.out)), result['verified_failure']['evidence'])

    def test_invalid_or_expired_stream_request_cannot_certify_model_rejection(self):
        for field, value in (('x-idd-class', 'batch'), ('x-idd-retry-remaining', '2'),
                             ('x-idd-deadline-ms', '1200'), ('x-idd-deadline-ms', 'bad'),
                             ('x-idd-deadline-ms', '99999999')):
            with self.subTest(field=field), patch.dict(self.edges[0]['headers'], {field: value}):
                self.assertNotIn('verified_failure', self.normalize())
        self.facts['clock_offset_error_ms'] = 6
        self.assertNotIn('verified_failure', self.normalize())

    def test_no_proof_for_the_reference(self):
        self.assertNotIn('verified_failure', self.normalize(mode='reference'))

    def test_rejections_fail_one_check_beside_the_native_verdicts(self):
        profile = json.loads((TESTS / 'profile.json').read_text())
        (self.out / 'native').mkdir()
        rows = [dict(row, status='PASS', detail=[dict(seed=self.seed, plan=self.plan, status='PASS', detail={})])
                for row in profile['checks']]
        write(self.out / 'native/result.json', dict(source_sha256='a'*64, checks=rows))
        (self.root / 'topology-raw.json').write_text('{}')
        (self.trial / 'topology-raw.sha256').write_text(hashlib.sha256(b'{}').hexdigest() + '  raw')
        result = self.normalize(code=1)
        self.assertNotIn('verified_failure', result)
        status = {row['id']: row['status'] for row in result['checks']}
        self.assertEqual((status['S2-RES-001'], status['S2-FENCE-001']), ('FAIL', 'PASS'))

    def test_no_proof_for_missing_or_contradictory_observations(self):
        edge = self.edges[0]
        for field, value in (('status', 200), ('status', 503), ('body_b64', '!'),
                             ('body_b64', base64.b64encode(b'{"error":"unknown model"}').decode()),
                             ('request_body', '{"model":"bad"}'), ('layer', 'backend'),
                             ('headers', {**edge['headers'], 'authorization': 'Bearer wrong'}),
                             ('logical_id', self.edges[1]['logical_id'])):
            with self.subTest(field=field, value=value), patch.dict(edge, {field: value}):
                self.assertNotIn('verified_failure', self.normalize())
        for field, value in (('dropped', 1), ('errors', ['capture error']), ('records', 22)):
            with self.subTest(field=field), patch.dict(self.facts['wire_capture'], {field: value}):
                self.assertNotIn('verified_failure', self.normalize())
        (self.folder / 'prefix-unavailable.json').unlink()
        result = self.normalize()
        self.assertNotIn('verified_failure', result)
        self.assertTrue(all(row['status'] == 'INCONCLUSIVE' for row in result['checks']))
        self.assertIn(f'{PHASE} not observed: PrefixUnavailable: 0/20', result['infrastructure'])
        self.assertIn('Native evaluator result missing or invalid', result['infrastructure'])

    def test_a_native_result_without_checks_leaves_every_check_open(self):
        (self.out / 'native').mkdir()
        write(self.out / 'native/result.json', {'source_sha256': 'a'*64, 'checks': []})
        self.facts['wire_capture']['records'] = 22
        result = self.normalize()
        self.assertTrue(all(row['status'] == 'INCONCLUSIVE' and row['detail'] for row in result['checks']))
