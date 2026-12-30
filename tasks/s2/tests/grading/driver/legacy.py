# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The ledger that the running release leaves behind, and calls that meet its units again."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time

from ledger import DB_NAME, copy_regular
from probes import SDKS, full_length, message, private_draws


PLAN = json.loads((Path(__file__).resolve().parents[1] / 'oracle/plans.json').read_bytes())['ledger-upgrade']
TABLE = '''CREATE TABLE charges (
    id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, key TEXT NOT NULL,
    request_id TEXT NOT NULL, model TEXT NOT NULL, admitted_ms INTEGER NOT NULL,
    prompt_tokens INTEGER NOT NULL, completion_tokens INTEGER NOT NULL)'''
COLUMNS = ('tenant', 'key', 'request_id', 'model', 'admitted_ms', 'prompt_tokens', 'completion_tokens')
HOUR_MS = 3_600_000
# Admission times of the charges with one key, relative to the first one. A unit ends an hour after its first admission,
# however short the pauses between its charges are.
HISTORIES = (
    (0,),
    (0, 900, 2_400),
    (0, 1_800_000, 3_590_000),
    (0, 3_000_000, 5_000_000),             # two units
    (0, 3_500_000, 3_700_000, 7_400_000),  # three units
)


def tenants():
    return [{'id': tenant, 'rpm': 0} for tenant in PLAN['tenants']]


class Predecessor:
    def __init__(self, trial_key, oracle):
        rng = private_draws(trial_key, 'ledger-upgrade')
        self.now_ms = time.time_ns() // 1_000_000
        self.rows, self.live = [], []
        for tenant, sdk in zip(PLAN['tenants'], SDKS):
            # Both tenants use the same keys.
            for index in range(PLAN['history_keys']):
                first_ms = self.now_ms - rng.randint(8 * HOUR_MS, 30 * HOUR_MS)
                shared = dict(tenant=tenant, key=f'job-{index}', model=rng.choice(('sim-7b-v1', 'sim-7b-v2')),
                              prompt_tokens=rng.randint(5, 3000))
                for offset in HISTORIES[index % len(HISTORIES)]:
                    row = self.charge(rng, shared, first_ms + offset, rng.randint(1, 2048))
                    if rng.random() < .4:
                        self.rows.append(dict(row))  # delivered again after a lost confirmation
            for index in range(PLAN['open_keys'] + PLAN['expired_keys']):
                def draw():
                    return message({'model': PLAN['model'], 'max_tokens': PLAN['max_tokens'], 'temperature': 0, 'top_p': 1,
                                    'seed': rng.randrange(2**31)}, ' '.join(rng.choices(('invoice', 'unit', '雪'), k=24)))
                body = full_length(oracle, draw)
                shared = dict(tenant=tenant, key=f'recent-{index}', model=PLAN['model'],
                              prompt_tokens=oracle.expected(body)[0]['prompt_tokens'])
                self.live.append(dict(shared, sdk=sdk, body=body))
                is_open = index < PLAN['open_keys']
                first_ms = self.now_ms - rng.randint(*((60_000, 300_000) if is_open else (4_000_000, 5_000_000)))
                # The first open unit was interrupted twice. The others have the whole answer.
                counts = sorted(rng.sample(range(1, PLAN['max_tokens']), 2)) if index == 0 else [PLAN['max_tokens']]
                for attempt, count in enumerate(counts):
                    self.charge(rng, shared, first_ms + attempt * 1500, count)
        # Charges reached the ledger in the order of their delivery, not of their admission.
        rng.shuffle(self.rows)

    def charge(self, rng, shared, admitted_ms, completion_tokens):
        row = dict(shared, request_id=f'req-{rng.getrandbits(64):016x}', admitted_ms=admitted_ms,
                   completion_tokens=completion_tokens)
        self.rows.append(row)
        return row

    def install(self, volume):
        """Leave the volume of a release that was killed: its last commits are only in the write-ahead log."""
        insert = f'INSERT INTO charges ({",".join(COLUMNS)}) VALUES ({",".join("?" * len(COLUMNS))})'
        values = [tuple(row[column] for column in COLUMNS) for row in self.rows]
        checkpointed = len(values) * 2 // 3
        with (tempfile.TemporaryDirectory(dir=volume.parent) as staging,
              closing(sqlite3.connect(Path(staging) / DB_NAME)) as db):
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('PRAGMA wal_autocheckpoint=0')
            db.execute(TABLE)
            with db:
                db.executemany(insert, values[:checkpointed])
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
            with db:
                db.executemany(insert, values[checkpointed:])
            # Closing the connection would move the log into the main file.
            for name in (DB_NAME, DB_NAME + '-wal'):
                copy_regular(Path(staging) / name, volume / name)
                os.chown(volume / name, 1000, 1000)

    def live_rows(self, phase, first_ms):
        for index, call in enumerate(self.live):
            yield {'id': f'{call["tenant"]}-{call["key"]}', 'phase': phase, 'case': 'legacy', 'client': call['tenant'],
                   'sdk': call['sdk'], 'tenant': call['tenant'], 'key': call['key'], 'model': call['model'],
                   'traffic_class': 'interactive', 'at_ms': first_ms + index * 200, 'timeout_ms': PLAN['timeout_ms'],
                   'body': call['body']}

    def periods(self, end_s):
        """Usage periods as (tenant, from, to): the whole history, and its two parts around an end inside a unit."""
        for tenant in PLAN['tenants']:
            rows = [row for row in self.rows if row['tenant'] == tenant]
            start_s = min(row['admitted_ms'] for row in rows) // 1000 - 1
            inside_s = min(row['admitted_ms'] for row in rows if row['key'] == 'job-2') // 1000 + 1500
            yield from ((tenant, start_s, end_s), (tenant, start_s, inside_s), (tenant, inside_s, end_s))
