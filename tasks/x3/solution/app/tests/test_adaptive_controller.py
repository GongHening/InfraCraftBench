# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SQLite recovery and dispatch regressions for the reference controller."""
import io
import json
from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'codebase'))
sys.path.insert(0, str(ROOT / 'codebase/workload'))
sys.path.insert(0, str(ROOT / 'codebase/platform'))
sys.path.insert(0, str(ROOT / 'task/workload'))
from coordinator import Coordinator, ApiError, encode
from gen_jobs import jobs
from server import Handler


class AdaptiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'jobs.db'
        self.schema = json.loads((ROOT / 'task/interfaces/job.schema.json').read_text())
        self.inv = {'tenants': [{'name': 'orchid', 'bucket': 'bucket', 'reward_credential': 'test',
                                 'ostore_credential': 'test', 'quota': {'max_active_jobs': 2,
                                 'max_rollout_workers': 4, 'max_buffered_samples': 256, 'max_inflight_generate': 1}}],
                    'nodes': [{'name': 'slot%d' % i, 'role': 'rollout'} for i in range(4)],
                    'ostore_url': '', 'reward_url': '', 'otlp_traces_url': ''}
        self.c = self.open_controller()
        self.addCleanup(lambda: self.c.db.close())
        spec = jobs('adaptive_a', 13)[0]['spec']
        self.v = spec['initial_version']
        _, job = self.c.call(self.c.submit, 'orchid', 'submit', spec)
        self.job = job['job_id']
        self.set_boundary(5)
        self.c.call(self.c.register, 'slot0', 'session')
        with self.c.db:
            for pos in range(20, 26):
                version = self.v + (4 if pos < 22 else 5)
                self.c.db.execute('INSERT INTO groups_ VALUES (?,?,?,?,?)',
                                  (self.job, pos, version, str(pos), '{}'))

    def open_controller(self):
        return Coordinator(self.inv, self.path, self.schema, 32)

    def set_boundary(self, update):
        with self.c.db:
            j = self.c.get(self.job)
            j.update(updates_applied=update, latest_published_version=self.v + update, attempt='current')
            self.c.save(j)
            self.c.db.execute('INSERT INTO versions VALUES (?,?,?,NULL)',
                              (self.job, self.v + update, encode({'manifest_sha256': 'f' * 64})))

    def decide(self, bound, target=6, key='change', tenant='orchid'):
        return self.c.call(self.c.decide, tenant, self.job, key,
                           {'versions': bound, 'effective_update': target})

    def test_decision_checks_owner_and_key_before_parsing_json(self):
        handler = Handler.__new__(Handler)
        handler.server = SimpleNamespace(model=self.c, channel='api', tokens={
            'own': ('tenant', 'orchid'), 'other': ('tenant', 'basalt')})
        handler.path = f'/v1/jobs/{self.job}/staleness'
        handler.command = 'PUT'
        for token, key, field in [('other', None, None), ('own', None, 'Idempotency-Key'),
                                  ('own', 'invalid key', 'Idempotency-Key'), ('own', 'change', '')]:
            handler.headers = {'Authorization': 'Bearer ' + token, 'Content-Length': '1'}
            if key is not None:
                handler.headers['Idempotency-Key'] = key
            handler.rfile = io.BytesIO(b'{')
            with self.assertRaises(ApiError) as error:
                handler.dispatch()
            detail = error.exception.body['error']
            self.assertEqual(detail['code'], 'NOT_FOUND' if token == 'other' else 'INVALID_ARGUMENT')
            self.assertEqual(detail.get('field'), field)
        self.assertEqual(self.decide(1)['versions'], 1)

    def test_tighten_survives_reopen_and_preserves_replay(self):
        accepted = self.decide(0)
        self.assertIsNone(self.c.call(self.c.next_work, 'slot0', 'session'))
        self.c.db.close()
        self.c = self.open_controller()
        self.assertEqual(self.decide(0), accepted)
        self.assertEqual(self.c.get(self.job)['usage']['groups_dropped'], 2)
        old = self.c.call(self.c.rpc, {'op': 'batch', 'job_id': self.job, 'attempt_id': 'current', 'update': 5})
        self.assertEqual([r['record'] for r in old], ['20', '21', '22', '23'])
        self.set_boundary(6)
        new = self.c.call(self.c.next_work, 'slot0', 'session')['task']
        self.assertEqual((new['position'], new['version']), (24, self.v + 6))
        with self.assertRaises(ApiError) as error:
            self.decide(1)
        self.assertEqual(error.exception.body['error']['code'], 'CONFLICT')
        drops = [json.loads(r['data']) for r in self.c.items('SELECT data FROM events ORDER BY seq')]
        self.assertEqual([(e['position'], e['reason']) for e in drops if e['type'] == 'group_dropped'],
                         [(24, 'stale'), (25, 'stale')])

    def test_failures_do_not_reserve_key_or_consume_pair(self):
        for args, code in [({'tenant': 'basalt'}, 'NOT_FOUND'), ({'target': 4}, 'FAILED_PRECONDITION'),
                           ({'key': None}, 'INVALID_ARGUMENT')]:
            with self.assertRaises(ApiError) as error:
                self.decide(0, **args)
            self.assertEqual(error.exception.body['error']['code'], code)
        self.decide(1)
        # The prefetched pair still exists and this is still the allowed window.
        # Only the saved decision prevents a second key changing the policy.
        for bound in (1, 0):
            with self.assertRaises(ApiError) as error:
                self.decide(bound, key='second')
            self.assertEqual(error.exception.body['error']['code'], 'FAILED_PRECONDITION')
        self.set_boundary(6)
        task = self.c.call(self.c.next_work, 'slot0', 'session')['task']
        self.assertEqual((task['position'], task['version']), (26, self.v + 6))
        self.assertEqual(self.c.get(self.job)['usage']['groups_dropped'], 0)
        self.assertEqual(self.decide(1)['versions'], 1)
