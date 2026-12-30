# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The adaptive staleness decision: admission, dispatch and recovery."""
from controller_case import ControllerCase
from coordinator import ApiError, encode
from gen_jobs import jobs


class AdaptiveTests(ControllerCase):
    def setUp(self):
        super().setUp()
        spec = jobs('adaptive_a', 13)[0]['spec']
        self.v = spec['initial_version']
        self.job = self.submit(spec)
        self.set_boundary(5)
        self.call('worker_start', 'slot0', 'session')
        with self.c.db:
            for position in range(20, 26):
                version = self.v + (4 if position < 22 else 5)
                self.c.db.execute('INSERT INTO groups_ VALUES (?,?,?,?,?)',
                                  (self.job, position, version, str(position), '{}'))

    def set_boundary(self, update):
        with self.c.db:
            j = self.c.get(self.job)
            j.update(updates_applied=update, latest_published_version=self.v + update, attempt='current')
            self.c.save(j)
            self.c.db.execute('INSERT INTO versions VALUES (?,?,?,NULL)',
                              (self.job, self.v + update, encode({'manifest_sha256': 'f' * 64})))

    def decide(self, bound, target=6, key='change', tenant='orchid'):
        return self.call('decide', tenant, self.job, key, {'versions': bound, 'effective_update': target})

    def test_decision_checks_owner_and_key_before_parsing_json(self):
        for token, key, field in [('other', None, None), ('own', None, 'Idempotency-Key'),
                                  ('own', 'invalid key', 'Idempotency-Key'), ('own', 'change', '')]:
            headers = {'Authorization': 'Bearer ' + token}
            if key is not None:
                headers['Idempotency-Key'] = key
            handler = self.handler(b'{', **headers)
            handler.path, handler.command = f'/v1/jobs/{self.job}/staleness', 'PUT'
            with self.assertRaises(ApiError) as error:
                handler.dispatch()
            detail = error.exception.body['error']
            self.assertEqual(detail['code'], 'NOT_FOUND' if token == 'other' else 'INVALID_ARGUMENT')
            self.assertEqual(detail.get('field'), field)
        self.assertEqual(self.decide(1)['versions'], 1)

    def test_tighten_survives_reopen_and_preserves_replay(self):
        accepted = self.decide(0)
        self.assertIsNone(self.call('worker_next', 'slot0', 'session'))
        self.reopen()
        self.assertEqual(self.decide(0), accepted)
        self.assertEqual(self.c.get(self.job)['usage']['groups_dropped'], 2)
        old = self.call('rpc', {'op': 'batch', 'job_id': self.job, 'attempt_id': 'current', 'update': 5})
        self.assertEqual([row['record'] for row in old], ['20', '21', '22', '23'])
        self.set_boundary(6)
        new = self.call('worker_next', 'slot0', 'session')['task']
        self.assertEqual((new['position'], new['version']), (24, self.v + 6))
        with self.assertRaises(ApiError) as error:
            self.decide(1)
        self.assertEqual(error.exception.body['error']['code'], 'CONFLICT')
        drops = [event for event in self.events(self.job) if event['type'] == 'group_dropped']
        self.assertEqual([(event['position'], event['reason']) for event in drops], [(24, 'stale'), (25, 'stale')])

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
        task = self.call('worker_next', 'slot0', 'session')['task']
        self.assertEqual((task['position'], task['version']), (26, self.v + 6))
        self.assertEqual(self.c.get(self.job)['usage']['groups_dropped'], 0)
        self.assertEqual(self.decide(1)['versions'], 1)
