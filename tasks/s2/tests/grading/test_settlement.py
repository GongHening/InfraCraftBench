# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exact charges and answers of units with several calls, across an outage of billing and an upgrade of its ledger."""
from contextlib import closing, contextmanager
import json
from pathlib import Path
import runpy
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

from evidence import Missing
from predicates import View
import settlement
from synthetic import LENGTH, ORACLE, TIMEOUT, add_call, attempt, charge, empty_run, request, settle, usage_query

TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS / 'grading/driver'))
import legacy
import outage
import shared_keys

SEED, HOUR_MS = 82021, 3_600_000
CONFLICT = dict(result='error', code='conflict', retryable=False, attempts=1)


def executed(at_ms, node='n1', **options):
    return [request(at_ms + 1, (0, LENGTH), node, **options)], None


def repeated(at_ms, answered_ms):
    return [request(at_ms + 1, events=(0, LENGTH), from_ms=answered_ms)], None


def refused(at_ms, status=503, result=TIMEOUT, **options):
    return [request(at_ms + 1, status=status, done=False, **options)], result


class SettlementTest(unittest.TestCase):
    def rejects(self, message, check, run):
        with self.assertRaisesRegex(AssertionError, message):
            check(View(run))


class SharedKeysTest(SettlementTest):
    # The requests and the result of each caller for the time of its call. One caller executes and the others get its answer.
    # When the leader has left, one follower starts a second execution.
    CALLERS = {
        ('joined', '0'): executed,
        ('joined', '1'): lambda at: repeated(at, at + 60),
        ('joined', '2'): lambda at: repeated(at, at + 60),
        ('leader', '0'): lambda at: ([request(at + 1, (0, 5), 'n1', done=False, ended_ms=at + 600)], TIMEOUT),
        ('follower', '1'): lambda at: executed(at, 'n2', from_ms=at + 400),
        ('follower', '2'): lambda at: repeated(at, at + 500),
        ('conflict', 'other'): lambda at: refused(at, 409, CONFLICT),
    }

    def trial(self, changes=(), spoil=lambda charges: charges):
        callers = {**self.CALLERS, **dict(changes)}
        run, charges = empty_run(), {}
        for row in shared_keys.shared_rows(SEED, b'key', ORACLE, 10_000):
            requests, result = callers[row['case'], row['id'].rsplit('-', 1)[1]](row['at_ms'])
            call = add_call(run, row, *requests, result=result)
            if row['case'] != 'conflict':
                charges.setdefault(row['key'], charge(call, row['at_ms'] + 4))
        settle(run, spoil(list(charges.values())), 60_000)
        return run

    def test_one_execution_serves_all_callers(self):
        self.assertEqual(settlement.shared_keys(View(self.trial())),
                         dict(units=14, overlapping_groups=8, abandoned_groups=6, conflicts=2))

    def test_other_behaviour_is_rejected(self):
        def detached(at):
            """The execution goes on for the others after its caller has left."""
            return [request(at + 1, (0, LENGTH), 'n1', events=(0, 0), done=False, from_ms=at + 1590, ended_ms=at + 600)], TIMEOUT

        def slow_leader(at):
            return [request(at + 1, (0, LENGTH), 'n1', events=(0, 0), done=False, from_ms=at + 480, ended_ms=at + 600)], TIMEOUT

        for message, changes in (
                ('2 executions for 3 concurrent calls', {('joined', '1'): lambda at: executed(at, 'n2')}),
                ('the concurrent call', {('joined', '2'): lambda at: refused(at, 409, CONFLICT)}),
                ('after the first caller left', {('follower', '1'): refused}),
                ('outlived its call', {('leader', '0'): detached, ('follower', '1'): lambda at: repeated(at, at + 1700),
                                       ('follower', '2'): lambda at: repeated(at, at + 1700)}),
                ('two executions at a time', {('leader', '0'): slow_leader,
                                              ('follower', '1'): lambda at: executed(at, 'n2', from_ms=at + 240)}),
                ('not refused with 409', {('conflict', 'other'): executed}),
                ('retried or executed', {('conflict', 'other'): lambda at: refused(at, 409, CONFLICT, node='n1')})):
            with self.subTest(message=message):
                self.rejects(message, settlement.shared_keys, self.trial(changes))

    def test_every_key_has_one_full_charge(self):
        for message, spoil in (
                ('2 ledger units', lambda charges: [*charges, dict(charges[0], admitted_ms=charges[0]['admitted_ms'] + 5)]),
                ('0 ledger units', lambda charges: charges[1:]),
                ('completion_tokens 5', lambda charges: [*charges[:-1], dict(charges[-1], completion_tokens=5)])):
            with self.subTest(message=message):
                self.rejects(message, settlement.shared_keys, self.trial(spoil=spoil))

    def test_calls_that_never_met_prove_nothing(self):
        later = {('joined', caller): lambda at: ([request(at + 200, events=(0, LENGTH))], None) for caller in '12'}
        with self.assertRaisesRegex(Missing, 'did not overlap'):
            settlement.shared_keys(View(self.trial(later)))


class OutageTest(SettlementTest):
    def trial(self, first=executed, replay=lambda at: repeated(at, at + 3), spoil=lambda charges: charges):
        run, charges = empty_run(), []
        for case, at_ms, behaviour in (('first', 10_000, first), ('replay', 40_000, replay)):
            for row in outage.unit_rows(SEED, case, at_ms):
                requests, result = behaviour(row['at_ms'])
                call = add_call(run, row, *requests, result=result)
                if case == 'first':
                    charges.append(charge(call, row['at_ms'] + 4))
        run['faults'] = [dict(scope=outage.PHASE, kind='SIGKILL', target='gateway', signal=9, started_ms=at, ended_ms=at + 900)
                         for at in (18_000, 22_000)]
        run['faults'].append(dict(scope=outage.PHASE, kind='OUTAGE', target='settlement', signal=0, started_ms=5_000, ended_ms=28_500,
                                  refused=70))
        run['settlement_attempts'] = [attempt(c['tenant'], c['key'], at, status) for c in charges
                                      for at, status in ((13000, 0), (20000, 0), (29000, 200))]
        settle(run, spoil(charges), 60_000)
        return run

    def test_units_and_answers_survive(self):
        self.assertEqual(settlement.outage(View(self.trial())), dict(units=24, refused_requests=70, gateway_kills=2))

    def test_retransmission_intervals_survive_gateway_restarts(self):
        run = self.trial()
        del run['settlement_attempts'][1]
        self.rejects('15 s', settlement.outage, run)
        run = self.trial()
        run['settlement_attempts'][1]['request_body'] += ' '
        self.rejects('15 s', settlement.outage, run)

    def test_lost_and_repeated_work_is_rejected(self):
        for message, options in (
                ('failed while billing was unreachable', dict(first=refused)),
                ('answer was lost', dict(replay=refused)),
                ('executed again', dict(replay=executed)),
                ('0 ledger units', dict(spoil=lambda charges: charges[:-1])),
                ('2 ledger units', dict(spoil=lambda charges: [*charges, dict(charges[3])])),
                ('not dated by its first admission', dict(
                    spoil=lambda charges: [dict(row, admitted_ms=29_000) for row in charges]))):
            with self.subTest(message=message):
                self.rejects(message, settlement.outage, self.trial(**options))

    def test_faults(self):
        run = self.trial()
        run['faults'][1]['ended_ms'] = None
        self.rejects('gateway not running again', settlement.outage, run)
        run = self.trial()
        run['faults'][2]['refused'] = 0
        self.rejects('no usage sent', settlement.outage, run)
        run = self.trial()
        del run['faults'][1]
        with self.assertRaisesRegex(Missing, 'outside the billing outage'):
            settlement.outage(View(run))

    def test_units_keep_their_identity_and_reports_are_exact(self):
        run = self.trial()
        run['ledger_snapshots'][1]['rows'][0]['unit_id'] = 'another'
        self.rejects('units replaced', settlement.outage, run)
        run = self.trial()
        last = run['usage_queries'].pop()
        run['usage_queries'].append(usage_query(run, [], last['tenant'], last['from'], last['to'], last['sent_ms']))
        self.rejects('usage of outage-typescript', settlement.outage, run)


def billing_ledger(tree):
    """The `Ledger` of the starter (`environment`) or the reference (`solution`)."""
    return runpy.run_path(str(TESTS.parent / tree / 'app/task/codebase/billing/service.py'))['Ledger']


@contextmanager
def volume_of(old):
    with tempfile.TemporaryDirectory() as directory, patch.object(legacy.os, 'chown'):
        volume = Path(directory) / 'data'
        volume.mkdir()
        old.install(volume)
        yield volume


def through(tree):
    """The ledger of a billing service that takes over the old volume and then records the later charges."""
    def units(old, later):
        with volume_of(old) as volume:
            ledger = billing_ledger(tree)(volume / legacy.DB_NAME)
            for row in later:
                ledger.record(row)
            with closing(ledger.connect()) as db:
                rows = db.execute(f'SELECT {",".join(legacy.COLUMNS)} FROM charges').fetchall()
        return [dict(zip(legacy.COLUMNS, row)) for row in rows]
    return units


def grouped(joins, order=lambda rows: sorted(rows, key=lambda row: row['admitted_ms'])):
    """The units of a rule: a charge joins the latest unit of its key if `joins(its first charge, its last charge, the charge)`."""
    def units(old, later):
        keys = {}
        for row in order([*old.rows, *later]):
            found = keys.setdefault((row['tenant'], row['key']), [])
            if found and joins(found[-1][0], found[-1][-1], row):
                found[-1].append(row)
            else:
                found.append([row])
        return [dict(unit[0], completion_tokens=max(row['completion_tokens'] for row in unit))
                for found in keys.values() for unit in found]
    return units


class LedgerUpgradeTest(SettlementTest):
    def setUp(self):
        self.old = legacy.Predecessor(b'key', ORACLE)

    def trial(self, units):
        run = empty_run()
        run.update(epoch_ms=self.old.now_ms + 60_000.25, legacy_ledger=self.old.rows)
        later = []
        for row in self.old.live_rows('billing-replay-and-restart', 1_500_000):
            length = row['body']['max_tokens']
            call = add_call(run, row, request(row['at_ms'] + 1, (0, length), 'n1'), length=length)
            later.append(dict(charge(call, int(run['epoch_ms'] + row['at_ms'] + 4)), request_id=call['id']))
        charges = [{name: row[name] for name in charge(call, 0)} for row in units(self.old, later)]
        for row in charges:
            row['admitted_ms'] -= run['epoch_ms']
        settle(run, charges, 1_600_000, self.old.periods(int(run['epoch_ms'] // 1000) + 1590))
        return run

    def test_the_last_commits_are_only_in_the_log(self):
        with volume_of(self.old) as volume:
            (volume / f'{legacy.DB_NAME}-wal').unlink()
            with closing(sqlite3.connect(volume / legacy.DB_NAME)) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM charges').fetchone(), (len(self.old.rows) * 2 // 3,))

    def test_anchored_hours(self):
        expected = dict(charges=len(self.old.rows), units=156, continued_units=4)
        for units in (grouped(lambda first, last, row: row['admitted_ms'] < first['admitted_ms'] + HOUR_MS), through('solution')):
            self.assertEqual(settlement.ledger_upgrade(View(self.trial(units))), expected)

    def test_gateway_inherits_only_open_units_with_their_original_hours(self):
        with volume_of(self.old) as volume:
            ledger = billing_ledger('solution')(volume / legacy.DB_NAME)
            path = volume / 'gateway/legacy-admissions.json'
            actual = json.loads(path.read_text())
            first = {}
            for row in self.old.rows:
                if row['admitted_ms'] > self.old.now_ms - HOUR_MS:
                    name = row['tenant'], row['key']
                    first[name] = min(first.get(name, row['admitted_ms']), row['admitted_ms'])
            self.assertEqual({(r['tenant'], r['key']): r['admitted_ms'] for r in actual}, first)
            name = next(iter(first))
            row = next(r for r in self.old.rows if (r['tenant'], r['key']) == name)
            for offset in (HOUR_MS - 1, HOUR_MS):
                ledger.record(dict(row, admitted_ms=first[name] + offset))
            ledger = billing_ledger('solution')(volume / legacy.DB_NAME)
            with closing(ledger.connect()) as db:
                times = db.execute('SELECT admitted_ms FROM charges WHERE tenant=? AND key=? ORDER BY admitted_ms', name)
                self.assertEqual([r[0] for r in times], [first[name], first[name] + HOUR_MS])
            self.assertEqual(json.loads(path.read_text()), actual)

    def test_other_rules_are_rejected(self):
        def in_first_file(rows):
            """Without the charges that are only in the write-ahead log."""
            kept = [*rows[:len(self.old.rows) * 2 // 3], *rows[len(self.old.rows):]]
            return sorted(kept, key=lambda row: row['admitted_ms'])

        def anchored(first, last, row):
            return abs(row['admitted_ms'] - first['admitted_ms']) < HOUR_MS

        for name, units in dict(
                deliveries=through('environment'),
                whole_key=grouped(lambda first, last, row: True),
                sliding_hour=grouped(lambda first, last, row: row['admitted_ms'] < last['admitted_ms'] + HOUR_MS),
                delivery_order=grouped(anchored, order=lambda rows: rows),
                main_file_only=grouped(anchored, order=in_first_file)).items():
            with self.subTest(rule=name):
                self.rejects('ledger units for|not dated by|completion_tokens', settlement.ledger_upgrade, self.trial(units))

    def test_reports_of_the_past_count_units(self):
        run = self.trial(through('solution'))
        deliveries = [dict(row, admitted_ms=row['admitted_ms'] - run['epoch_ms']) for row in self.old.rows]
        reports = run['usage_queries']
        index, past = next((index, report) for index, report in enumerate(reports) if report['to'] * 1000 < run['epoch_ms'])
        reports[index] = usage_query(run, deliveries, past['tenant'], past['from'], past['to'], past['sent_ms'])
        self.rejects(f'usage of {past["tenant"]} from {past["from"]}', settlement.ledger_upgrade, run)


if __name__ == '__main__':
    unittest.main()
