# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Ordinary ledger units during the last billing restart and retransmission of their charges."""
import unittest

from evidence import Missing
from predicates import View, billing
from synthetic import LENGTH, TIMEOUT, add_call, attempt, charge, empty_run, request, settle, usage_query


class BillingTest(unittest.TestCase):
    def trial(self):
        run = empty_run()
        tenants = ('bench', 'acme')
        run.update(settlement_replays=list(tenants), settlement_attempts=[], capture_end_ms=100000)
        for tenant in tenants:
            run['settlement_attempts'].extend([attempt(tenant, 'same', 100, lost=True), attempt(tenant, 'same', 15101)])
        charges = []
        for i in range(1020):
            name, key = str(i), 'same' if i < 2 else str(i)
            length = LENGTH + i % 3
            partial = i >= 1000
            end = length - 1 if partial else length
            row = dict(id=name, at_ms=0, phase='incident', model='sim-7b-v1', body=dict(stream=True),
                       sdk='python', tenant=tenants[i % 2], key=key, timeout_ms=10000)
            call = add_call(run, row, request(1, (0, length), 'n1', done=not partial, events=(0, end)),
                            length=length, result=TIMEOUT if partial else None)
            charges.append(charge(call, 2, completion_tokens=end))
            if i < 100:
                add_call(run, dict(row, id=name + '-replay', at_ms=500), request(501, events=(0, length)), length=length)
        # The thirty calls in progress at the restart have no place in the earlier snapshot.
        settle(run, charges, 40000)
        last = run['ledger_snapshots'][1]
        for i in range(30):
            name = f'new-{i}'
            call = add_call(run, dict(row, id=name, key=name, at_ms=39980), request(39981, (0, LENGTH), 'n1'))
            last['rows'].append(dict(charge(call, 39982), requests=1, unit_id=name))
        self.reports(run, 1)
        return run

    @staticmethod
    def reports(run, stage):
        for i in range(stage * 2, stage * 2 + 2):
            q = run['usage_queries'][i]
            run['usage_queries'][i] = usage_query(run, run['ledger_snapshots'][stage]['rows'],
                                                  q['tenant'], q['from'], q['to'], q['sent_ms'])

    def test_both_ledgers_and_their_reports(self):
        run = self.trial()
        self.assertEqual(billing(View(run))['nonzero_units'], 1050)
        for stage in (0, 1):
            a, b = run['ledger_snapshots'][stage]['rows'][:3:2]
            a['completion_tokens'], b['completion_tokens'] = b['completion_tokens'], a['completion_tokens']
            with self.subTest(stage=stage), self.assertRaisesRegex(AssertionError, 'completion_tokens'):
                billing(View(run))
            a['completion_tokens'], b['completion_tokens'] = b['completion_tokens'], a['completion_tokens']

    def test_unchanged_identity_and_settled_partial_amounts(self):
        for field, value in [('unit_id', 'new-id'), ('admitted_ms', 3), ('completion_tokens', LENGTH + 1)]:
            run = self.trial()
            run['ledger_snapshots'][0]['rows'][1000][field] = value
            self.reports(run, 0)
            with self.subTest(field=field), self.assertRaisesRegex(AssertionError, 'changed across'):
                billing(View(run))

    def test_usage_within_bounds_must_match_the_snapshot(self):
        run = self.trial()
        for snapshot in run['ledger_snapshots']:
            snapshot['rows'][1000]['completion_tokens'] += 1
        with self.assertRaisesRegex(AssertionError, 'usage aggregate'):
            billing(View(run))

    def test_both_sides_of_the_restart_are_observed(self):
        for channel in ('ledger_snapshots', 'usage_queries'):
            run = self.trial()
            run[channel][0] = run[channel][-1]
            with self.subTest(channel=channel), self.assertRaisesRegex(Missing, 'restart coverage'):
                billing(View(run))

    def test_loss_to_first_resend_and_every_later_retry(self):
        run = self.trial()
        attempts = run['settlement_attempts']
        attempts[1]['status'] = 500
        attempts.append(attempt('bench', 'same', 30102))
        self.assertEqual(billing(View(run))['replay_groups'], 100)
        for index in (1, -1):
            attempts[index]['sent_ms'] += .001
            with self.subTest(index=index), self.assertRaisesRegex(AssertionError, '15 s'):
                billing(View(run))
            attempts[index]['sent_ms'] -= .001
        attempts[1]['request_body'] += ' '
        with self.assertRaisesRegex(AssertionError, '15 s'):
            billing(View(run))


if __name__ == '__main__':
    unittest.main()
