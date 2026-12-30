# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""How jobs end and continue: cancellation, failures, lost reports, checkpoints and restarts of the control Pod."""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import time
from unittest import mock

from controller_case import ControllerCase
from coordinator import ApiError, EXIT_GRACE_MS, now
from gen_jobs import jobs


class JobLifecycleTests(ControllerCase):
    def setUp(self):
        super().setUp()
        # Published every second update. All four slots, so that a second job of the same shape has to wait.
        self.spec = dict(jobs('tenancy', 13)[0]['spec'], rollout_workers=4)
        self.v = self.spec['initial_version']
        self.job = self.submit(self.spec)
        self.launch = 0
        self.assigned = self.empty_slot()

    def empty_slot(self):
        """Report trainer slot 0 as empty, like a supervisor whose process has exited."""
        self.launch += 1
        return self.call('allocate', 0, 'supervisor', self.launch)

    def busy_slot(self):
        return self.call('allocate', 0, 'supervisor', self.launch)

    def trainer(self, op, **payload):
        return self.call('rpc', {'op': op, 'job_id': self.job, 'attempt_id': self.assigned['attempt'], **payload})

    def item(self, update):
        return {'version': self.v + update, 'manifest_sha256': 'f' * 64, 'retained': True}

    def work(self):
        """Publish the initial version and hand slot0 its first group."""
        self.trainer('published', item=self.item(0), etag='etag-0', keys=[])
        self.call('worker_start', 'slot0', 'session')
        return self.call('worker_next', 'slot0', 'session')['task']

    def deliver(self, update):
        """Store the groups of an update that are not there yet."""
        rows = [(self.job, position, self.v + update, 'record', '{}') for position in range(4 * update, 4 * update + 4)]
        with self.c.db:
            self.c.db.executemany('INSERT OR IGNORE INTO groups_ VALUES (?,?,?,?,?)', rows)

    def checkpoint(self, updates):
        item = {'version': self.v + updates, 'updates_applied': updates, 'manifest_sha256': 'e' * 64}
        self.trainer('checkpointed', item=item, keys=[])

    def train(self, updates):
        """Go on to this number of updates, with a checkpoint after every second one."""
        for update in range(self.c.get(self.job)['updates_applied'], updates):
            self.deliver(update)
            self.assertEqual(len(self.trainer('batch', update=update)), 4)
            if update % 2:
                self.checkpoint(update + 1)
            self.trainer('committed', updates=update + 1)

    def kept_updates(self):
        return {row['pos'] // 4 for row in self.c.items('SELECT pos FROM groups_ WHERE job=?', self.job)}

    def state(self, job=None):
        return self.c.get(job or self.job)['state']

    def refusal(self, name, *args):
        with self.assertRaises(ApiError) as error:
            self.call(name, *args)
        return error.exception.body['error']['code']

    def test_a_cancelled_job_keeps_its_slots_until_its_processes_have_ended(self):
        waiting = self.submit(self.spec, 'second')
        self.work()
        self.call('cancel', 'orchid', self.job)
        self.assertIsNone(self.busy_slot())
        self.assertIsNone(self.empty_slot())
        self.assertEqual((self.state(), self.state(waiting)), ('RUNNING', 'PENDING'))
        self.assertFalse(self.call('task_wanted', 'slot0', 'session', self.job, {'retryable_error': 3}))
        self.assertEqual((self.state(), self.state(waiting)), ('CANCELLED', 'RUNNING'))
        self.assertEqual(self.c.get(self.job)['outcomes'], {'retryable_error': 3})
        self.assertEqual(self.empty_slot()['job'], waiting)

    def test_a_cancelled_group_that_completes_is_kept_for_the_resumed_job(self):
        task = self.work()
        self.call('cancel', 'orchid', self.job)
        self.empty_slot()
        self.call('worker_done', 'slot0', 'session', self.job, 0, task['version'], 'record', {}, {'ok': 8})
        self.assertEqual(self.state(), 'CANCELLED')
        self.call('resume', 'orchid', self.job)
        self.assertEqual(self.call('worker_next', 'slot0', 'session')['task']['position'], 1)

    def test_a_cancellation_survives_the_control_pod(self):
        self.call('cancel', 'orchid', self.job)
        self.reopen()
        self.assertIsNone(self.busy_slot())
        self.assertEqual(self.state(), 'RUNNING')
        self.empty_slot()
        self.assertEqual(self.state(), 'CANCELLED')
        self.call('resume', 'orchid', self.job)
        self.assertNotEqual(self.empty_slot()['attempt'], self.assigned['attempt'])

    def test_a_terminal_reward_error_fails_the_job_until_it_is_resumed(self):
        self.work()
        for _ in range(2):      # the first answer was lost
            self.call('worker_fatal', 'slot0', 'session', self.job, {'fatal_error': 1})
        self.assertEqual(self.state(), 'RUNNING')
        self.empty_slot()
        failed = self.c.get(self.job)
        self.assertEqual((failed['state'], failed['error']['code']), ('FAILED', 'REWARD_FAILED'))
        self.assertEqual(failed['outcomes'], {'fatal_error': 1})
        self.assertIsNone(self.call('resume', 'orchid', self.job)['error'])
        # The worker ended by agreement. It is not lost, and its successor starts with the same position.
        self.call('worker_start', 'slot0', 'next session')
        self.assertNotIn('worker_lost', [event['type'] for event in self.events(self.job)])
        self.assertEqual(self.call('worker_next', 'slot0', 'next session')['task']['position'], 0)

    def test_success_waits_for_the_trainer_and_a_cancel_can_still_replace_it(self):
        total = self.spec['total_updates']
        final = {'updates_applied': total, 'latest_published_version': self.v + total,
                 'latest_checkpoint_version': self.v + total}
        for cancelled, ending in ((False, 'SUCCEEDED'), (True, 'CANCELLED')):
            with self.subTest(ending=ending), self.c.db:
                self.c.db.execute('SAVEPOINT attempt')
                self.c.save(self.c.get(self.job) | final)
                for _ in range(2):      # the first answer was lost
                    self.c.rpc({'op': 'finished', 'job_id': self.job, 'attempt_id': self.assigned['attempt']})
                self.assertEqual(self.c.allocate(0, 'supervisor', self.launch), self.assigned)
                self.assertEqual(self.state(), 'RUNNING')
                if cancelled:
                    self.c.cancel('orchid', self.job)
                    self.assertIsNone(self.c.allocate(0, 'supervisor', self.launch))
                self.c.allocate(0, 'supervisor', self.launch + 1)
                self.assertEqual(self.state(), ending)
                self.c.db.execute('ROLLBACK TO attempt')
                self.c.launches.clear()

    def test_a_trainer_that_outlives_its_success_is_stopped(self):
        self.train(self.spec['total_updates'])
        with self.c.db:
            self.c.save(self.c.get(self.job) | {'latest_published_version': self.v + self.spec['total_updates']})
        self.trainer('finished')
        self.assertEqual(self.busy_slot(), self.assigned)
        with mock.patch('coordinator.now', return_value=now() + EXIT_GRACE_MS):
            self.assertIsNone(self.busy_slot())
        self.empty_slot()
        self.assertEqual(self.state(), 'SUCCEEDED')

    def generate(self, version):
        body = {'version': version, 'prompt_id': 1, 'sample_index': 0}
        return self.handler(json.dumps(body).encode()).generate('orchid', self.job)

    def test_latest_is_what_the_object_store_references(self):
        """The trainer died between the write of LATEST and its report."""
        self.trainer('published', item=self.item(0), etag='etag-0', keys=[])
        self.call('worker_start', 'slot0', 'session')
        with mock.patch('server.ObjectStore') as store, ThreadPoolExecutor(1) as client:
            store.return_value.latest.return_value = (self.item(2), 'etag-2', [])
            answer = client.submit(self.generate, 'latest')
            deadline = time.monotonic() + 10
            while not any(request.version for request in list(self.c.generates.values())):
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            task = self.call('worker_next', 'slot0', 'session')['task']
            self.assertEqual((task['kind'], task['version']), ('probe', self.v + 2))
            self.call('probe_done', 'slot0', 'session', self.job, task['request_id'], base64.b64encode(b'body').decode())
            self.assertEqual(answer.result(10), (200, b'body', {'X-Policy-Version': self.v + 2}))
        # The next attempt repeats the publication and finds it done.
        self.trainer('published', item=self.item(2), etag='etag-2', keys=[])
        published = [event['version'] for event in self.events(self.job) if event['type'] == 'version_published']
        self.assertEqual(published, [self.v, self.v + 2])

    def test_generates_of_a_dead_control_pod_free_the_quota(self):
        request = {'version': 'latest', 'prompt_id': 1, 'sample_index': 0}
        self.call('admit', 'orchid', self.job, request)
        self.assertEqual(self.refusal('admit', 'orchid', self.job, request), 'RATE_LIMITED')
        self.reopen()
        self.call('admit', 'orchid', self.job, request)

    def test_a_restore_adopts_a_checkpoint_that_was_never_reported(self):
        self.trainer('checkpoint_state', version=self.v + 4)
        self.assertEqual(self.trainer('checkpoints'), {'committed': [], 'unreported': self.v + 4})
        item = {'version': self.v + 4, 'updates_applied': 4, 'manifest_sha256': 'e' * 64}
        self.trainer('checkpointed', item=item, keys=[])
        self.assertEqual(self.trainer('checkpoints'), {'committed': [item], 'unreported': None})
        self.trainer('restored', updates=4)
        self.assertEqual(self.c.get(self.job)['updates_applied'], 4)

    def test_trained_groups_are_kept_since_the_oldest_retained_checkpoint(self):
        self.train(3)       # one checkpoint, at 2. The job may still have to start again from its first update.
        self.assertEqual(self.kept_updates(), {0, 1, 2})
        self.train(5)
        self.assertEqual(self.kept_updates(), {2, 3, 4})
        self.train(6)
        self.assertEqual(self.kept_updates(), {4, 5})

    def test_a_checkpoint_counts_the_groups_of_an_update_that_was_never_committed(self):
        with self.c.db:
            self.c.save(self.c.get(self.job) | {
                'spec': dict(self.spec, checkpoint={'interval_updates': 2, 'keep_last': 1})})
        self.train(3)
        self.deliver(3)
        self.checkpoint(4)
        self.assigned = self.empty_slot()       # the trainer died before it could commit update 3
        self.trainer('restored', updates=4)
        j = self.c.get(self.job)
        self.assertEqual((j['updates_applied'], j['usage']['samples_consumed'], j['histogram']), (4, 128, {'0': 16}))
        self.train(5)
        self.assertEqual(self.kept_updates(), {4})

    def test_each_restarted_attempt_is_reported_once(self):
        def restarts():
            return [event['attempt_id'] for event in self.events(self.job) if event['type'] == 'trainer_restarted']
        self.trainer('restored', updates=0)
        self.assertEqual(restarts(), [])        # the first attempt starts the job
        attempts = []
        for _ in range(2):
            self.assigned = self.empty_slot()
            attempts.append(self.assigned['attempt'])
            for _ in range(2):      # the first answer was lost
                self.trainer('restored', updates=0)
            self.assertEqual(restarts(), attempts)

    def test_a_delivery_is_repeated_after_its_group_was_pruned(self):
        task = self.work()
        delivery = ('slot0', 'session', self.job, 0, task['version'], 'record', {}, {'ok': 8})
        for updates in (0, 6):
            self.assertTrue(self.call('worker_done', *delivery))
            self.train(updates)
        self.assertNotIn(0, self.kept_updates())
        self.assertTrue(self.call('worker_done', *delivery))
        self.assertEqual(self.c.get(self.job)['usage']['samples_generated'], 8)

    def test_a_job_without_a_readable_checkpoint_fails(self):
        self.train(6)
        self.assigned = self.empty_slot()
        self.trainer('restored', updates=0)     # neither of the retained checkpoints could be read
        self.assertIsNone(self.trainer('batch', update=0))
        self.assertIsNone(self.busy_slot())
        self.empty_slot()
        failed = self.c.get(self.job)
        self.assertEqual((failed['state'], failed['error']['code']), ('FAILED', 'CHECKPOINT_FAILED'))
