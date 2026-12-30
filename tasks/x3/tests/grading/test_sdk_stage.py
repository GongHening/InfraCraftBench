# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regression tests for the SDK build handoff and the two SDK checks."""
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

TESTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(TESTS / 'driver'), str(TESTS / 'grading')]
import grader
import sdk_matrix


@patch.dict(os.environ, CB_X3_SDK_IMAGE='builder')
class SdkStage(unittest.TestCase):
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

    def test_one_build_serves_every_language(self):
        node = self.root / 'node'
        with patch.object(sdk_matrix.sdk_container, 'build', side_effect=self.build) as build, \
                patch.object(sdk_matrix.sdk_container, 'stage_node', return_value=node):
            self.sdk.build()
            self.sdk.build()
            build.assert_called_once()
        self.assertEqual((self.sdk.output, self.sdk.node), (self.output, node))
        self.assertEqual(self.sdk.languages, ['python', 'go', 'javascript'])

    def test_build_failure_is_cached(self):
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


if __name__ == '__main__':
    unittest.main()
