# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The process side of the platform: trainer supervision, reward retries and trace export."""
from types import SimpleNamespace
import unittest
from unittest import mock

import controller_case  # sets the import paths
import rlrt
from rlrt import session
import supervisor


class SupervisorTests(unittest.TestCase):
    def test_a_launch_number_stands_for_one_process(self):
        first, second = ({'job': 'j-1', 'attempt': attempt} for attempt in ('a', 'b'))
        process = mock.Mock()
        process.poll.return_value = None
        with mock.patch('supervisor.rpc', side_effect=[None, first, first, None, second]) as rpc, \
                mock.patch('supervisor.start', return_value=process) as start:
            trainers = supervisor.Trainers()
            for _ in range(4):
                trainers.reconcile(0)
            process.terminate.assert_called_once()
            process.poll.return_value = -15
            trainers.reconcile(0)
        # Empty, started, running, no longer assigned, empty again.
        self.assertEqual([call.kwargs['launch'] for call in rpc.call_args_list], [1, 2, 2, 2, 3])
        self.assertEqual([call.kwargs['RLPOST_ATTEMPT'] for call in start.call_args_list], ['a', 'b'])


class RewardTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.wanted = [True, False]
        patches = {'_worker': {'worker': 'slot0', 'session': 's'}, '_task': {'kind': 'group', 'job_id': 'j-1'}, '_outcomes': {},
                   '_session': {'reward_url': 'http://reward', 'tenant': {'reward_credential': 'c'}},
                   '_group_span': session.Span('rlpost.rollout.group', {}), '_exporter': mock.Mock(), 'rpc': self.rpc}
        for name, value in patches.items():
            patch = mock.patch.object(rlrt, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        sleep = mock.patch('rlrt.time.sleep')
        sleep.start()
        self.addCleanup(sleep.stop)

    def rpc(self, op, **payload):
        self.calls.append((op, dict(payload.get('outcomes', {}))))
        return self.wanted.pop(0) if op == 'task_wanted' else True

    def reward(self, *answers):
        with mock.patch('rlrt.request', side_effect=answers) as request:
            try:
                return rlrt.reward(SimpleNamespace(job_id='j-1', prompt_id=3), 0, [5, 0], 'key')
            finally:
                self.requests = request.call_args_list

    def assert_group_span_exported(self):
        self.assertEqual(rlrt._exporter.add.call_args.args[0]['name'], 'rlpost.rollout.group')

    def test_retries_end_with_the_job(self):
        outage = (503, {}, b'{"error":{"code":"UNAVAILABLE","message":"x","retryable":true}}')
        with self.assertRaises(RuntimeError):
            self.reward(outage, OSError(), outage)
        self.assertEqual(self.calls, [('task_wanted', {'retryable_error': 1}),
                                      ('task_wanted', {'retryable_error': 1, 'transport_error': 1})])
        self.assertEqual(len({call.args[2] for call in self.requests}), 1)
        self.assert_group_span_exported()

    def test_a_terminal_error_is_reported_and_never_a_value(self):
        with self.assertRaises(RuntimeError):
            self.reward((500, {}, b'{"error":{"code":"INTERNAL","message":"x","retryable":false}}'))
        self.assertEqual(self.calls, [('worker_fatal', {'fatal_error': 1})])
        self.assert_group_span_exported()


class ExporterTests(unittest.TestCase):
    def test_spans_wait_for_the_collector_and_their_producer_does_not(self):
        with mock.patch('rlrt.session.request', side_effect=[OSError(), (503, {}, b''), (200, {}, b'')]) as request, \
                mock.patch('rlrt.session.time.sleep'):
            exporter = session.Exporter('http://collector')
            exporter.add({'name': 'span'})
            exporter.flush(10)
        self.assertEqual(request.call_count, 3)
        self.assertIn(b'"name":"span"', request.call_args.args[2])


if __name__ == '__main__':
    unittest.main()
