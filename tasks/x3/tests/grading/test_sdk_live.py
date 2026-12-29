"""Offline regression tests for the SDK build handoff and live Docker commands."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

TESTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(TESTS / 'driver'), str(TESTS / 'grading')]
import grader
import sdk_live
import sdk_matrix


@patch.dict(os.environ, CB_X3_SDK_IMAGE='builder')
class LiveSDK(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / 'source'
        self.source.mkdir()
        self.sdk = grader.SdkStage(self.source, self.root)
        self.output = self.root / 'sdk-work/sdk-build'

    def build(self, runner, source, output, environment, log):
        for name in ('python/sdk-testee', 'go/sdk-testee', 'javascript/sdk-testee', 'cli/rlpostctl'):
            path = output / name
            path.parent.mkdir(parents=True)
            path.touch(mode=0o755)
        return 0, b'', b''

    def test_share_one_build_and_mount_only_its_output(self):
        with patch.object(sdk_matrix.sdk_container, 'build', side_effect=self.build) as build, \
                patch.object(sdk_live, 'stage_node', return_value=self.root / 'node'), \
                patch.object(subprocess, 'run', return_value=Mock(returncode=0)) as run:
            self.sdk.build()
            self.sdk.build()
            build.assert_called_once()
            self.assertEqual(self.sdk.output, self.output)
            with sdk_live.offline_sdk(self.root, self.output, 'builder', Mock(), 'token', {}) as (_, name):
                cmd = run.call_args_list[0].args[0]
                self.assertIn(name, cmd)
                self.assertIn('--network=none', cmd)
                self.assertEqual([arg for arg in cmd if 'sdk-work' in arg],
                                 [f'type=bind,src={self.output},dst=/sdk,readonly'])
                self.assertFalse(any('dst=/app' in arg for arg in cmd))

    def test_matrix_build_failure_is_cached(self):
        with patch.object(sdk_matrix.sdk_container, 'build', return_value=(7, b'', b'')) as build:
            for _ in range(2):
                with self.assertRaisesRegex(grader.Violation, 'exit 7'):
                    self.sdk.run_seed(29)
            build.assert_called_once()

    def test_unsafe_mount_is_rejected(self):
        def redirect(*args):
            self.output.symlink_to(self.root)
            return 0, b'', b''
        with patch.object(sdk_matrix.sdk_container, 'build', side_effect=redirect):
            with self.assertRaisesRegex(grader.Violation, 'outside DIR'):
                self.sdk.run_seed(29)

    def matrix(self, run_case):
        """Run both SDK checks with a replaced run_case."""
        context = Mock(sdk=self.sdk)
        self.sdk.languages, self.sdk.run_case = ['python', 'go'], run_case
        states = []
        for check in (sdk_matrix.required_cases, sdk_matrix.consistency):
            try:
                check(context, 29)
                states.append('PASS')
            except (grader.Violation, grader.InfraError) as error:
                states.append(type(error).__name__)
        return states

    def test_consistency_needs_the_frames_of_every_case(self):
        def answer(language, case, **changes):
            return {'problem': None, 'stdout_has_token': False, 'stderr_has_token': False,
                    'frames': [{'lang': language}, {'result': case['id']}]} | changes
        self.assertEqual(self.matrix(answer)[1], 'PASS')
        self.sdk.results.clear()
        # Equal failures in every language are not equal results.
        self.assertEqual(self.matrix(lambda language, case: answer(language, case, problem='sdk-testee exit 1', frames=None)),
                         ['Violation', 'Violation'])

    def test_hanging_program_costs_one_timeout_per_language(self):
        calls = []

        def hang(language, case):
            calls.append(language)
            return {'problem': sdk_matrix.TIMEOUT, 'frames': None}
        self.assertEqual(self.matrix(hang), ['Violation', 'Violation'])
        self.assertEqual(calls, ['python', 'go'])

    def test_sandbox_start_is_retried_once_and_its_failure_is_cached(self):
        run_case = Mock(side_effect=RuntimeError('no relay'))
        self.assertEqual(self.matrix(run_case), ['InfraError', 'InfraError'])
        self.assertEqual(run_case.call_count, 2)

    def test_no_fallback_to_all_layout(self):
        lock = self.root / 'lock'
        lock.write_text('{}')
        self.build(None, None, self.root / 'app/sdk', None, None)
        with self.assertRaisesRegex(RuntimeError, 'no sdk-testee'):
            sdk_live.run_live(self.root, self.root / 'app', lock, None, None, {'sdk_live': {}}, '', 0)

    def test_real_frames_and_cli_support_files(self):
        self.build(None, None, self.output, None, None)
        # Stand in for Docker only. Execute the test fixtures from their mounted subdirectories.
        (self.output / 'python/sdk-testee').write_text('#!/bin/sh\ncat\n')
        (self.output / 'cli/rlpostctl').write_text('#!/bin/sh\ncat reply.json\n')
        (self.output / 'cli/reply.json').write_text('{"job_id":"cli-id"}')
        popen = subprocess.Popen

        def execute(cmd, **kwargs):
            self.assertEqual(cmd[:4], ['docker', 'exec', '-i', '-w'])
            self.assertEqual(cmd[5], 'live')
            self.assertIn(cmd[6], ['/sdk/python/sdk-testee', '/sdk/cli/rlpostctl'])
            cwd = self.output / Path(cmd[4]).relative_to('/sdk')
            return popen([self.output / Path(cmd[6]).relative_to('/sdk'), *cmd[7:]], cwd=cwd, **kwargs)

        proxy = Mock(ids=['http-1'])
        deadline = time.monotonic() + 10
        with patch.object(subprocess, 'Popen', side_effect=execute):
            _, run = sdk_live.drive_sdk('live', proxy, self.root, 'python', {'frames': [{'cmd': 'hello'}]}, '', deadline)
            self.assertEqual((self.root / run['frames_received']).read_bytes(), sdk_live.pack({'cmd': 'hello'}))
            self.assertEqual(run['http_ids'], [['http-1']])
            job, runs = sdk_live.drive_cli('live', proxy, self.root,
                                           [{'id': 'submit', 'argv': ['submit'], 'spec': {}}], None, deadline)
            self.assertEqual(job['job_id'], 'cli-id')
            self.assertEqual(runs[0]['argv'][0], '/sdk/cli/rlpostctl')
            self.assertEqual(json.loads((self.root / runs[0]['stdout']).read_bytes()), {'job_id': 'cli-id'})
