# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""An isolated engine takes no more calls, never samples behind its replacement, and serves again after its return."""
from pathlib import Path
import sys
import unittest

from evidence import Missing
import failover
from predicates import View
from synthetic import LENGTH, ORACLE, TIMEOUT, add_call, empty_run, request, resume

TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS / 'grading/driver'))
import cutoff

CUT, HEALED = 800, 12_900  # after the start of a round


def interrupted(at, cut_ms, first=3):
    """A stream on the isolated engine. Its client resumes it after two seconds."""
    return [request(at + 1, (0, 3), 'n1', done=False, ended_ms=cut_ms + 2000),
            resume(cut_ms + 2050, (first, LENGTH), 'n2', from_ms=cut_ms + 2100)], None


def refused(at):
    return [request(at + 1, status=503, done=False)], TIMEOUT


class FailoverTest(unittest.TestCase):
    def trial(self, stream=interrupted, call=None):
        """Two rounds. `call(index, time after the start of the round)` replaces the requests of a call unless it returns None."""
        run = empty_run()
        for direction, first_ms in (('inbound', 10_000), ('outbound', 60_000)):
            cut_ms = first_ms + CUT
            run['faults'].append(dict(
                scope=cutoff.PHASE, direction=direction, kind='PARTITION', signal=0, target='n1', prefix_tokens=8, arming_ms=cut_ms - 20,
                started_ms=cut_ms, ended_ms=first_ms + HEALED, ingress_drops=7 * (direction == 'inbound'),
                egress_drops=7 * (direction == 'outbound'), pid=11, pid_after=11, process_start_ms=1, process_start_after_ms=1))
            for row in cutoff.round_rows(82021, b'key', ORACLE, direction, first_ms):
                index, at = int(row['id'].rsplit('-', 1)[1]), row['at_ms']
                if row['case'].endswith('stream'):
                    behaviour = stream(at, cut_ms) if index < 4 else ([request(at + 1, (0, LENGTH), 'n3')], None)
                else:
                    behaviour = (call and call(index, at, at - first_ms)) or self.serve(index, at, at - first_ms)
                add_call(run, row, *behaviour[0], result=behaviour[1])
        return run

    @staticmethod
    def serve(index, at, since_start):
        """The calls that the lost engine gets at first fail. Then the others serve, and later it takes its share again."""
        if CUT <= since_start < CUT + 1500 and index % 5 == 0:
            return refused(at)
        returned = since_start >= HEALED + 1000
        return [request(at + 1, (0, LENGTH), f'n{1 + index % 5}' if returned else f'n{2 + index % 4}')], None

    def rejects(self, message, run):
        with self.assertRaisesRegex(AssertionError, message):
            failover.check(View(run))

    def test_loss_and_return_of_an_engine(self):
        rounds = failover.check(View(self.trial()))
        self.assertEqual([(row['direction'], row['interrupted_streams'], row['calls_during']) for row in rounds],
                         [('inbound', 4, 91), ('outbound', 4, 91)])
        self.assertTrue(all(1000 <= row['return_ms'] <= 1600 for row in rounds))

    def test_calls_need_no_isolated_engine(self):
        def dispatched_to_it(index, at, since_start):
            return refused(at) if since_start == CUT + 7000 else None

        self.rejects('calls failed with four engines left', self.trial(call=dispatched_to_it))

    def test_a_returned_engine_serves_again(self):
        for returns in (HEALED + 9000, 10**6):
            def call(index, at, since_start):
                node = f'n{1 + index % 5}' if since_start >= returns else f'n{2 + index % 4}'
                return [request(at + 1, (0, LENGTH), node)], None

            self.rejects('not used again', self.trial(call=call))

    def test_streams(self):
        for stream in (lambda at, cut_ms: interrupted(at, cut_ms, first=2),
                       lambda at, cut_ms: ([interrupted(at, cut_ms)[0][0], request(cut_ms + 2050, status=429, done=False)], TIMEOUT)):
            self.rejects('not completed correctly', self.trial(stream))

    def test_the_lost_engine_must_not_go_on_with_its_streams(self):
        run = self.trial()
        old = next(seq for seq in run['sequences'] if len(seq['tokens']) == 3)
        old['tokens'].append(dict(at_ms=run['faults'][0]['ended_ms'] + 50, token_id=103))
        self.rejects('two devices sampled', run)

    def test_a_gateway_may_continue_a_stream_on_the_open_response(self):
        run = self.trial(lambda at, cut_ms: ([request(at + 1, (0, LENGTH), 'n1', ended_ms=cut_ms + 2200)], None))
        dispatches = {wire['id']: wire for wire in run['wire']}
        for old in [seq for seq in run['sequences'] if seq['device'] == 'n1' and '-stream-' in seq['tag']]:
            leg, tag = dispatches[old['tag']], old['tag'] + '-continued'
            later = [dict(token, at_ms=token['at_ms'] + CUT + 2100) for token in old['tokens'][3:]]
            del old['tokens'][3:]
            run['wire'].append(dict(leg, id=tag, tag=tag, node='n2', sent_ms=later[0]['at_ms'] - 1))
            run['sequences'].append(dict(old, id=len(run['sequences']), device='n2', tag=tag, opened_ms=later[0]['at_ms'] - .5,
                                         closed_ms=later[-1]['at_ms'] + .5, tokens=later))
        self.assertEqual([row['interrupted_streams'] for row in failover.check(View(run))], [4, 4])

    def test_a_nonstream_call_runs_once(self):
        def executed_again(index, at, since_start):
            if since_start == CUT + 100:
                return [request(at + 1, (0, 2), 'n1', done=False, status=503), request(at + 60, (0, LENGTH), 'n2')], None

        self.rejects('nonstream call .* was executed twice', self.trial(call=executed_again))

    def test_faults(self):
        for error, message, change in (
                (AssertionError, 'did not keep 10 streams', dict(kind='NO_CUT')),
                (AssertionError, 'exited or restarted', dict(process_start_after_ms=9)),
                (Missing, 'ineffective', dict(ingress_drops=0)), (Missing, 'ineffective', dict(egress_drops=1))):
            run = self.trial()
            run['faults'][0].update(change)
            with self.subTest(change=change), self.assertRaisesRegex(error, message):
                failover.check(View(run))


if __name__ == '__main__':
    unittest.main()
