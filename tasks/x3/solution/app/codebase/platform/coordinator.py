# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable job admission, reservations, immutable batch choices and worker leases.

`Coordinator.call` runs each operation under one lock and in one SQLite transaction. Two things live only in memory,
because a restart has to forget them: Generate requests end with their HTTP connections, and launch numbers only order
the requests of the trainer supervisor.
"""
from __future__ import annotations

import base64
import json
import re
import sqlite3
import threading
import time
import uuid


STATES = ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')
QUOTA = ('max_active_jobs', 'max_rollout_workers', 'max_buffered_samples', 'max_inflight_generate')
CODES = {'INVALID_ARGUMENT': 400, 'UNAUTHENTICATED': 401, 'PERMISSION_DENIED': 403, 'NOT_FOUND': 404,
         'VERSION_NOT_FOUND': 404, 'CONFLICT': 409, 'FAILED_PRECONDITION': 409, 'VERSION_NOT_PUBLISHED': 409,
         'VERSION_EVICTED': 410, 'QUOTA_EXCEEDED': 429, 'RATE_LIMITED': 429, 'INTERNAL': 500, 'UNAVAILABLE': 503}
RETRYABLE = {'VERSION_NOT_PUBLISHED', 'RATE_LIMITED', 'UNAVAILABLE'}
INT64_MAX = (1 << 63) - 1
TRAINER_SLOTS = 2
# A trainer that has reported success gets this long to exit on its own.
EXIT_GRACE_MS = 10_000


def encode(value):
    return json.dumps(value, separators=(',', ':'), sort_keys=True, allow_nan=False)


def now():
    return time.time_ns() // 10**6


class ApiError(Exception):
    def __init__(self, code, field=None):
        super().__init__(code)
        self.status = CODES[code]
        error = {'code': code, 'message': code.replace('_', ' ').lower(), 'retryable': code in RETRYABLE}
        if field is not None:
            error['field'] = field
        self.body = {'error': error}


def validate_idempotency_key(key):
    if not isinstance(key, str) or not re.fullmatch(r'[!-~]{1,128}', key):
        raise ApiError('INVALID_ARGUMENT', 'Idempotency-Key')


def validate(value, rule, path=''):
    """Apply the part of JSON Schema that job.schema.json uses, in the order of platform-api.md."""
    kind = rule['type']
    if kind == 'object':
        if not isinstance(value, dict):
            raise ApiError('INVALID_ARGUMENT', path)
        fields, prefix = rule['properties'], path + '.' if path else ''
        for name in value:
            if name not in fields:
                raise ApiError('INVALID_ARGUMENT', prefix + name)
        for name in rule['required']:
            if name not in value:
                raise ApiError('INVALID_ARGUMENT', prefix + name)
        for name in fields:
            if name in value:
                validate(value[name], fields[name], prefix + name)
    elif kind == 'integer':
        if (type(value) is not int or not rule['minimum'] <= value <= rule['maximum']
                or value % rule.get('multipleOf', 1)):
            raise ApiError('INVALID_ARGUMENT', path)
    elif kind == 'string' and (not isinstance(value, str) or not re.fullmatch(rule['pattern'], value)):
        raise ApiError('INVALID_ARGUMENT', path)


class Generate:
    """One Generate request. It exists as long as its HTTP handler, and so does its share of the tenant's quota."""

    def __init__(self, tenant, job, wanted, sample):
        self.id = uuid.uuid4().hex
        self.tenant, self.job, self.wanted, self.sample = tenant, job, wanted, sample
        self.version = None     # the published version it is bound to
        self.response = None
        self.done = threading.Event()


class Coordinator:
    def __init__(self, inventory, database, schema, prompt_count):
        self.inv, self.schema, self.count = inventory, schema, prompt_count
        self.tenants = {tenant['name']: tenant for tenant in inventory['tenants']}
        self.slots = [node['name'] for node in inventory['nodes'] if node['role'] == 'rollout']
        self.lock = threading.RLock()
        self.generates = {}
        self.launches = {}
        # Wakes the garbage collector. Set at first, because an earlier process may have left work behind.
        self.trash = threading.Event()
        self.trash.set()
        self.db = sqlite3.connect(database, check_same_thread=False, timeout=60)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, tenant TEXT, data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS quotas (tenant TEXT PRIMARY KEY, data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS idem (tenant TEXT, k TEXT, canonical TEXT, status INTEGER, body TEXT,
                                         PRIMARY KEY(tenant,k));
        CREATE TABLE IF NOT EXISTS events (job TEXT, seq INTEGER, data TEXT NOT NULL, PRIMARY KEY(job,seq));
        CREATE TABLE IF NOT EXISTS workers (slot TEXT PRIMARY KEY, session TEXT, task TEXT);
        CREATE TABLE IF NOT EXISTS groups_ (job TEXT, pos INTEGER, ver INTEGER, record TEXT, link TEXT,
                                            PRIMARY KEY(job,pos));
        CREATE TABLE IF NOT EXISTS versions (job TEXT, ver INTEGER, item TEXT NOT NULL, keys_ TEXT,
                                             PRIMARY KEY(job,ver));
        CREATE TABLE IF NOT EXISTS checkpoints (job TEXT, ver INTEGER, item TEXT NOT NULL, keys_ TEXT,
                                                PRIMARY KEY(job,ver));
        CREATE TABLE IF NOT EXISTS snapshot (job TEXT, ver INTEGER, created INTEGER, data TEXT, PRIMARY KEY(job,ver));
        CREATE TABLE IF NOT EXISTS trash (job TEXT, kind TEXT, ver INTEGER, keys_ TEXT, PRIMARY KEY(job,kind,ver));
        ''')
        with self.db:
            for name, tenant in self.tenants.items():
                self.db.execute('INSERT OR IGNORE INTO quotas VALUES (?,?)', (name, encode(tenant['quota'])))

    # Records

    def row(self, query, *params):
        return self.db.execute(query, params).fetchone()

    def items(self, query, *params):
        return self.db.execute(query, params).fetchall()

    def call(self, fn, *args, **kwargs):
        with self.lock, self.db:
            return fn(*args, **kwargs)

    def get(self, job, tenant=None):
        row = self.row('SELECT tenant,data FROM jobs WHERE id=?', job)
        if not row or (tenant is not None and row['tenant'] != tenant):
            raise ApiError('NOT_FOUND')
        return json.loads(row['data'])

    def jobs(self, tenant=None):
        if tenant is None:
            rows = self.items('SELECT data FROM jobs ORDER BY rowid')
        else:
            rows = self.items('SELECT data FROM jobs WHERE tenant=? ORDER BY rowid', tenant)
        return [json.loads(row['data']) for row in rows]

    def save(self, j):
        self.db.execute('UPDATE jobs SET data=? WHERE id=?', (encode(j), j['job_id']))

    def event(self, j, kind, **fields):
        j['seq'] += 1
        item = {'seq': j['seq'], 'at_ms': now(), 'type': kind, **fields}
        self.db.execute('INSERT INTO events VALUES (?,?,?)', (j['job_id'], j['seq'], encode(item)))
        j['updated_at_ms'] = item['at_ms']

    def transition(self, j, state, reason=None):
        self.event(j, 'job_state', **{'from': j['state'], 'to': state, 'reason': reason})
        j['state'] = state
        if state == 'RUNNING':
            j['started'] = True
        elif state != 'PENDING':
            j.update(slots=[], trainer_slot=None, attempt=None, launch=None)
        self.save(j)

    def list_items(self, j, table):
        rows = self.items(f'SELECT item FROM {table} WHERE job=? ORDER BY ver', j['job_id'])
        return [json.loads(row['item']) for row in rows]

    def version(self, job, version):
        row = self.row('SELECT item FROM versions WHERE job=? AND ver=?', job, version)
        return json.loads(row['item']) if row else None

    def public(self, j):
        fields = ('job_id', 'tenant', 'name', 'state', 'spec', 'created_at_ms', 'updated_at_ms', 'updates_applied',
                  'latest_published_version', 'latest_checkpoint_version', 'error', 'usage')
        return {name: j[name] for name in fields} | {'rollout_workers_active': len(j['slots'])}

    # Tenants and admission

    def quota(self, tenant):
        if tenant not in self.tenants:
            raise ApiError('NOT_FOUND')
        return json.loads(self.row('SELECT data FROM quotas WHERE tenant=?', tenant)['data'])

    def set_quota(self, tenant, body):
        self.quota(tenant)
        limit = {'type': 'integer', 'minimum': 0, 'maximum': 65536}
        validate(body, {'type': 'object', 'required': QUOTA, 'properties': dict.fromkeys(QUOTA, limit)})
        self.db.execute('UPDATE quotas SET data=? WHERE tenant=?', (encode(body), tenant))
        self.schedule()
        return dict(body, tenant=tenant)

    def schedule(self):
        """Start every queued job that fits, in admission order, past the ones that do not."""
        jobs = self.jobs()
        active = [j for j in jobs if j['state'] == 'RUNNING']
        free = [slot for slot in self.slots if all(slot not in j['slots'] for j in active)]
        trainers = [slot for slot in range(TRAINER_SLOTS) if all(slot != j['trainer_slot'] for j in active)]
        for j in jobs:
            if j['state'] != 'PENDING':
                continue
            spec, quota = j['spec'], self.quota(j['tenant'])
            needed = spec['rollout_workers']
            same = [other for other in active if other['tenant'] == j['tenant']]
            if (len(free) < needed or not trainers
                    or needed + sum(len(other['slots']) for other in same) > quota['max_rollout_workers']):
                continue
            if (spec['buffer']['max_samples'] + sum(other['spec']['buffer']['max_samples'] for other in same)
                    > quota['max_buffered_samples']):
                continue
            j['slots'], free = free[:needed], free[needed:]
            j['trainer_slot'] = trainers.pop(0)
            self.transition(j, 'RUNNING')
            active.append(j)

    def active_jobs(self, tenant):
        return sum(j['state'] in ('PENDING', 'RUNNING') for j in self.jobs(tenant))

    def submit(self, tenant, key, spec):
        validate_idempotency_key(key)
        validate(spec, self.schema)
        staleness, updates = spec['max_staleness'], spec['total_updates']
        if spec['weight_sync']['publish_every_updates'] > 1 + staleness['versions']:
            raise ApiError('INVALID_ARGUMENT', 'weight_sync.publish_every_updates')
        if spec['initial_version'] + updates > INT64_MAX:
            raise ApiError('INVALID_ARGUMENT', 'initial_version')
        if 'prefetch_groups' in staleness and (
                staleness['versions'] != 1 or spec['weight_sync']['publish_every_updates'] != 1
                or spec['rollout_workers'] < 2 or updates < 2 or spec['buffer']['max_samples'] < 64):
            raise ApiError('INVALID_ARGUMENT', 'max_staleness.prefetch_groups')
        canonical = encode(spec)
        saved = self.row('SELECT * FROM idem WHERE tenant=? AND k=?', tenant, key)
        if saved:
            if saved['canonical'] != canonical:
                raise ApiError('CONFLICT')
            return saved['status'], json.loads(saved['body'])
        quota = self.quota(tenant)
        if (self.active_jobs(tenant) >= quota['max_active_jobs'] or spec['rollout_workers'] > quota['max_rollout_workers']
                or spec['buffer']['max_samples'] > quota['max_buffered_samples']):
            status, body = 429, ApiError('QUOTA_EXCEEDED').body
        else:
            job, created = 'j-' + uuid.uuid4().hex, now()
            j = {'job_id': job, 'tenant': tenant, 'name': spec['name'], 'state': None, 'spec': spec,
                 'created_at_ms': created, 'updated_at_ms': created, 'seq': 0, 'updates_applied': 0,
                 'latest_published_version': None, 'latest_checkpoint_version': None, 'last_etag': None,
                 'usage': {'samples_generated': 0, 'samples_consumed': 0, 'groups_dropped': 0, 'reward_evaluations': 0},
                 'error': None, 'started': False, 'slots': [], 'trainer_slot': None, 'attempt': None, 'launch': None,
                 'epoch': 0, 'restored': None, 'stopping': None, 'outcomes': {}, 'histogram': {}, 'drops': {}}
            self.db.execute('INSERT INTO jobs VALUES (?,?,?)', (job, tenant, encode(j)))
            self.transition(j, 'PENDING')
            status, body = 201, self.public(j)
            self.schedule()
        self.db.execute('INSERT INTO idem VALUES (?,?,?,?,?)', (tenant, key, canonical, status, encode(body)))
        return status, body

    # Adaptive staleness

    @staticmethod
    def lag_limit(j, update):
        # A replay may cross the boundary in either direction. Never change the
        # submitted spec, trainer context, or a version already used in a batch.
        decision = j.get('decision')
        if decision and update >= decision['body']['effective_update']:
            return decision['body']['versions']
        return j['spec']['max_staleness']['versions']

    def decide(self, tenant, job, key, body):
        # Coordinator.call serializes this transaction with batch and lease RPCs.
        # Returning HTTP 200 happens after the SQLite commit on the persistent volume.
        j = self.get(job, tenant)
        spec = j['spec']
        validate_idempotency_key(key)
        validate(body, {'type': 'object', 'required': ['effective_update', 'versions'], 'properties': {
            'effective_update': {'type': 'integer', 'minimum': 1, 'maximum': spec['total_updates'] - 1},
            'versions': {'type': 'integer', 'minimum': 0, 'maximum': 1}}})
        prior = j.get('decision')
        if prior and prior['key'] == key:
            if prior['body'] != body:
                raise ApiError('CONFLICT')
            return prior['body']
        target = body['effective_update']
        old_version = spec['initial_version'] + target - 1
        if (prior or j['state'] != 'RUNNING' or j['stopping'] or 'prefetch_groups' not in spec['max_staleness']
                or j['updates_applied'] != target - 1 or j['latest_published_version'] != old_version):
            raise ApiError('FAILED_PRECONDITION')
        positions = [4 * target, 4 * target + 1]
        ready = self.items('SELECT pos FROM groups_ WHERE job=? AND ver=? AND pos IN (?,?) ORDER BY pos',
                           job, old_version, *positions)
        if [row['pos'] for row in ready] != positions:
            raise ApiError('FAILED_PRECONDITION')
        j['decision'] = {'key': key, 'body': body}
        j['updated_at_ms'] = now()
        if not body['versions']:
            for position in positions:
                self.db.execute('DELETE FROM groups_ WHERE job=? AND pos=? AND ver=?', (job, position, old_version))
                self.event(j, 'group_dropped', position=position, version=old_version, reason='stale')
            j['drops']['stale'] = j['drops'].get('stale', 0) + len(positions)
            j['usage']['groups_dropped'] += len(positions)
        self.save(j)
        return body

    # The end of a job

    def cancel(self, tenant, job):
        j = self.get(job, tenant)
        if j['state'] == 'PENDING':
            self.transition(j, 'CANCELLED', 'operator')
        elif j['state'] == 'RUNNING':
            # Clients see RUNNING until the job has ended, so cancel also replaces an end that is still being prepared.
            if not j['stopping'] or j['stopping']['state'] != 'CANCELLED':
                self.stop(j, 'CANCELLED', 'operator')
        elif j['state'] != 'CANCELLED':
            raise ApiError('FAILED_PRECONDITION')
        return j

    def resume(self, tenant, job):
        j = self.get(job, tenant)
        if j['state'] not in ('CANCELLED', 'FAILED'):
            raise ApiError('FAILED_PRECONDITION')
        if self.active_jobs(tenant) >= self.quota(tenant)['max_active_jobs']:
            raise ApiError('QUOTA_EXCEEDED')
        j['error'] = None
        self.transition(j, 'PENDING', 'operator')
        self.schedule()
        return j

    def stop(self, j, state, reason=None, error=None, grace_ms=0):
        """Decide how a running job ends. The decision is durable; `settle` carries it out."""
        j['stopping'] = {'state': state, 'reason': reason, 'error': error, 'exit_by_ms': now() + grace_ms}
        self.save(j)
        for request in self.generates.values():
            if request.job == j['job_id']:
                request.done.set()
        self.settle(j)

    def settle(self, j):
        """End a stopping job as soon as neither a trainer process nor a rollout task works for it.

        Until then the job stays RUNNING and keeps its slots. Otherwise another job would share them, and the client
        would be told that the job has ended while it can still publish or be billed.
        """
        if not j['stopping'] or j['attempt'] or self.leases(j['job_id']):
            return
        ending, j['stopping'] = j['stopping'], None
        j['error'] = ending['error']
        self.transition(j, ending['state'], ending['reason'])
        self.prune(j)
        self.schedule()

    # The trainer supervisor

    def holder(self, slot):
        return next((j for j in self.jobs() if j['state'] == 'RUNNING' and j['trainer_slot'] == slot), None)

    def allocate(self, slot, supervisor, launch):
        """Tell the supervisor what one trainer slot should run.

        A launch number stands for one process. The supervisor takes a new one for every request it sends while the slot
        is empty, so an attempt that was handed out under another number has ended.
        """
        token, seen = [supervisor, launch], self.launches.get(slot)
        if seen and seen[0] == supervisor and launch < seen[1]:
            return None     # a delayed repetition of an older request
        self.launches[slot] = token
        j = self.holder(slot)
        if j and j['launch'] not in (None, token):
            j.update(attempt=None, launch=None)
            self.save(j)
            self.settle(j)
            j = self.holder(slot)
        if not j or j['stopping'] and (not j['attempt'] or now() >= j['stopping']['exit_by_ms']):
            return None
        if not j['attempt']:
            j.update(attempt=uuid.uuid4().hex, launch=token, epoch=j['epoch'] + 1)
            self.save(j)
        return {'job': j['job_id'], 'attempt': j['attempt']}

    # Rollout workers

    def session(self, j):
        tenant = self.tenants[j['tenant']]
        return {'job_id': j['job_id'], 'spec': j['spec'], 'prompt_count': self.count,
                'tenant': {name: tenant[name] for name in ('name', 'bucket', 'ostore_credential', 'reward_credential')},
                **{name: self.inv[name] for name in ('ostore_url', 'reward_url', 'otlp_traces_url')}}

    def leases(self, job):
        tasks = [json.loads(row['task']) for row in self.items('SELECT task FROM workers WHERE task IS NOT NULL')]
        return [task for task in tasks if task['job_id'] == job]

    def release(self, worker):
        """End a lease. It may have been the last thing that kept a version readable or a stopping job alive."""
        row = self.row('SELECT task FROM workers WHERE slot=? AND task IS NOT NULL', worker)
        if row:
            self.db.execute('UPDATE workers SET task=NULL WHERE slot=?', (worker,))
            j = self.get(json.loads(row['task'])['job_id'])
            self.prune(j)
            self.settle(j)

    def dismiss(self, worker):
        """End the session of a process that exits by agreement, so that its successor reports no lost worker."""
        self.release(worker)
        self.db.execute('DELETE FROM workers WHERE slot=?', (worker,))

    def lease(self, worker, session):
        """The task of a live session, None between tasks."""
        row = self.row('SELECT task FROM workers WHERE slot=? AND session=?', worker, session)
        if not row:
            raise ApiError('FAILED_PRECONDITION')
        return json.loads(row['task']) if row['task'] else None

    def worker_start(self, worker, session):
        if worker not in self.slots:
            raise ApiError('PERMISSION_DENIED')
        old = self.row('SELECT session FROM workers WHERE slot=?', worker)
        if old and old['session'] == session:
            return True
        # A slot runs one process at a time: the earlier one is gone, and its task with it.
        if old:
            for j in self.jobs():
                if worker in j['slots']:
                    self.event(j, 'worker_lost', worker_id=worker)
                    self.save(j)
        self.release(worker)
        self.db.execute('INSERT OR REPLACE INTO workers VALUES (?,?,NULL)', (worker, session))
        return True

    def worker_next(self, worker, session):
        task = self.lease(worker, session)
        j = next((j for j in self.jobs() if worker in j['slots'] and j['state'] == 'RUNNING' and not j['stopping']), None)
        if task:
            # Workers ask only between tasks, so the reply that carried this one was lost.
            if j and task['job_id'] == j['job_id'] and (task['kind'] == 'group' or task['request_id'] in self.generates):
                return {'session': self.session(j), 'task': task}
            self.release(worker)
            return None
        if not j or j['latest_published_version'] is None:
            return None
        task = self.next_probe(j) or self.next_group(j)
        if task is None:
            return None
        task['manifest_sha256'] = self.version(j['job_id'], task['version'])['manifest_sha256']
        self.db.execute('UPDATE workers SET task=? WHERE slot=?', (encode(task), worker))
        return {'session': self.session(j), 'task': task}

    def next_probe(self, j):
        job = j['job_id']
        busy = {task['request_id'] for task in self.leases(job) if task['kind'] == 'probe'}
        for request in self.generates.values():
            if (request.job == job and request.version is not None and request.response is None
                    and request.id not in busy):
                return {'kind': 'probe', 'job_id': job, 'request_id': request.id, 'version': request.version,
                        **request.sample}
        return None

    def next_group(self, j):
        job, spec = j['job_id'], j['spec']
        current, latest = j['updates_applied'], j['latest_published_version']
        start = 4 * current
        bound = min(4 * spec['total_updates'],
                    4 * (latest - spec['initial_version'] + spec['max_staleness']['versions'] + 1),
                    start + spec['buffer']['max_samples'] // 8)
        if 'prefetch_groups' in spec['max_staleness']:
            # No speculative dispatch during the publication/commit gap. Only
            # the first pair can use the preceding version in this mode.
            if latest != spec['initial_version'] + current:
                return None
            ahead = spec['max_staleness']['prefetch_groups'] if self.lag_limit(j, current + 1) else 0
            bound = min(bound, start + 4 + ahead)
        taken = {row['pos'] for row in self.items('SELECT pos FROM groups_ WHERE job=? AND pos>=?', job, start)}
        taken.update(task['position'] for task in self.leases(job) if task['kind'] == 'group')
        for position in range(start, bound):
            if position not in taken:
                return {'kind': 'group', 'job_id': job, 'version': latest, 'position': position}
        return None

    def count_outcomes(self, j, outcomes):
        for outcome, count in outcomes.items():
            j['outcomes'][outcome] = j['outcomes'].get(outcome, 0) + count

    def worker_done(self, worker, session, job_id, position, version, record, link, outcomes):
        task, j = self.lease(worker, session), self.get(job_id)
        old = self.row('SELECT ver,record FROM groups_ WHERE job=? AND pos=?', job_id, position)
        if old and (old['ver'], old['record']) != (version, record):
            raise ApiError('CONFLICT')
        if old or position < 4 * j['updates_applied']:
            return True     # the reply to the first delivery was lost, perhaps for so long that the group is pruned
        if not task or (task['job_id'], task.get('position'), task['version']) != (job_id, position, version):
            raise ApiError('FAILED_PRECONDITION')
        self.count_outcomes(j, outcomes)
        j['usage']['samples_generated'] += 8
        self.db.execute('INSERT INTO groups_ VALUES (?,?,?,?,?)', (job_id, position, version, record, encode(link)))
        self.save(j)
        self.release(worker)
        return True

    def probe_done(self, worker, session, job_id, request_id, response):
        task = self.lease(worker, session)
        request = self.generates.get(request_id)
        if request:     # otherwise nobody waits any more
            request.response = base64.b64decode(response)
            request.done.set()
        if task and task.get('request_id') == request_id:
            self.release(worker)
        return True

    def task_wanted(self, worker, session, job_id, outcomes):
        """Answer a worker that is about to repeat a failed request. After a refusal its process exits."""
        if not self.row('SELECT 1 FROM workers WHERE slot=? AND session=?', worker, session):
            return False
        j = self.get(job_id)
        if j['state'] == 'RUNNING' and not j['stopping']:
            return True
        self.count_outcomes(j, outcomes)
        self.save(j)
        self.dismiss(worker)
        return False

    def worker_fatal(self, worker, session, job_id, outcomes):
        if not self.row('SELECT 1 FROM workers WHERE slot=? AND session=?', worker, session):
            return True     # the reply to the first report was lost
        j = self.get(job_id)
        self.count_outcomes(j, outcomes)
        self.save(j)
        if not j['stopping']:
            self.stop(j, 'FAILED', 'REWARD_FAILED',
                      {'code': 'REWARD_FAILED', 'message': 'reward service reported a terminal error'})
        self.dismiss(worker)
        return True

    # Trainer attempts. `rpc` has already checked that the attempt is the current one of job j.

    def trainer_info(self, j):
        return self.session(j)

    def checkpoints(self, j):
        """Committed checkpoints, newest first, and the version of one that was perhaps written but never reported."""
        row = self.row('SELECT max(ver) ver FROM snapshot WHERE job=?', j['job_id'])
        return {'committed': self.list_items(j, 'checkpoints')[::-1], 'unreported': row['ver']}

    def restored(self, j, updates):
        # The checkpoint proves these updates even if the trainer died before it could report their commit.
        while j['updates_applied'] < updates:
            self.apply_update(j)
        if j['epoch'] > 1 and j['restored'] != j['attempt']:
            self.event(j, 'trainer_restarted', attempt_id=j['attempt'], restored_updates=updates)
        j['restored'] = j['attempt']
        self.save(j)
        return True

    def batch(self, j, update):
        job, spec, start = j['job_id'], j['spec'], 4 * update
        rows = self.items('SELECT pos,ver,record,link FROM groups_ WHERE job=? AND pos>=? AND pos<? ORDER BY pos',
                          job, start, start + 4)
        if len(rows) < 4 and update < j['updates_applied'] and not j['stopping']:
            # No retained checkpoint could be restored, and the groups before them are pruned. New groups would give
            # other weights for versions that are already published.
            self.stop(j, 'FAILED', 'CHECKPOINT_FAILED',
                      {'code': 'CHECKPOINT_FAILED', 'message': 'no retained checkpoint could be restored'})
        if len(rows) < 4 or j['stopping']:
            return None
        if 'prefetch_groups' in spec['max_staleness']:
            expected = spec['initial_version'] + update
            for row in rows:
                lag = int(update > 0 and row['pos'] < start + 2 and self.lag_limit(j, update) == 1)
                if row['ver'] != expected - lag:
                    raise ApiError('CONFLICT')
            if update == j['updates_applied'] and update + 1 < spec['total_updates'] and self.lag_limit(j, update + 1):
                ahead = self.row('SELECT count(*) n FROM groups_ WHERE job=? AND pos IN (?,?) AND ver=?',
                                 job, start + 4, start + 5, expected)
                if ahead['n'] != 2:
                    return None
        return [{'record': row['record'], 'link': json.loads(row['link'])} for row in rows]

    def boundary(self, j, version):
        checkpoint = self.row('SELECT 1 FROM checkpoints WHERE job=? AND ver=?', j['job_id'], version)
        return {'version': self.version(j['job_id'], version), 'checkpoint': bool(checkpoint), 'last_etag': j['last_etag']}

    def published(self, j, item, etag, keys):
        """Record that LATEST references a version. Its writer or a reader of LATEST may be the first to report it."""
        job, version = j['job_id'], item['version']
        known = self.version(job, version)
        if known:
            if known['manifest_sha256'] != item['manifest_sha256']:
                raise ApiError('CONFLICT')
            return True
        self.db.execute('INSERT INTO versions VALUES (?,?,?,?)', (job, version, encode(item), encode(keys)))
        j.update(latest_published_version=version, last_etag=etag)
        self.event(j, 'version_published', version=version, manifest_sha256=item['manifest_sha256'])
        self.save(j)
        return True

    def checkpoint_state(self, j, version):
        """The platform members of a checkpoint. They stay the same until it is committed, whoever writes it."""
        job = j['job_id']
        row = self.row('SELECT * FROM snapshot WHERE job=? AND ver=?', job, version)
        if row:
            return {'created_at_ms': row['created'], 'snapshot': json.loads(row['data'])}
        base = 4 * (version - j['spec']['initial_version'])
        buffered = self.items('SELECT pos,ver,record,link FROM groups_ WHERE job=? AND pos>=? ORDER BY pos', job, base)
        snapshot = {'format': 'rlpost-platform-v1', 'job_id': job, 'next_position': base, 'consumed_through': base - 1,
                    'versions': self.list_items(j, 'versions'), 'groups': [dict(row) for row in buffered],
                    'inflight': self.leases(job)}
        if 'prefetch_groups' in j['spec']['max_staleness']:
            snapshot['decision'] = j.get('decision')
        created = now()
        self.db.execute('INSERT INTO snapshot VALUES (?,?,?,?)', (job, version, created, encode(snapshot)))
        return {'created_at_ms': created, 'snapshot': snapshot}

    def checkpointed(self, j, item, keys):
        job, version = j['job_id'], item['version']
        old = self.row('SELECT item FROM checkpoints WHERE job=? AND ver=?', job, version)
        if old:
            if json.loads(old['item'])['manifest_sha256'] != item['manifest_sha256']:
                raise ApiError('CONFLICT')
            return True
        self.db.execute('INSERT INTO checkpoints VALUES (?,?,?,?)', (job, version, encode(item), encode(keys)))
        self.db.execute('DELETE FROM snapshot WHERE job=? AND ver=?', (job, version))
        j['latest_checkpoint_version'] = version
        self.event(j, 'checkpoint_committed', version=version, updates_applied=item['updates_applied'])
        self.save(j)
        self.prune(j)
        return True

    def apply_update(self, j):
        update = j['updates_applied']
        for row in self.items('SELECT ver FROM groups_ WHERE job=? AND pos>=? AND pos<?',
                              j['job_id'], 4 * update, 4 * update + 4):
            age = str(j['spec']['initial_version'] + update - row['ver'])
            j['histogram'][age] = j['histogram'].get(age, 0) + 1
        j['updates_applied'] = update + 1
        j['usage']['samples_consumed'] = 32 * (update + 1)
        j['updated_at_ms'] = now()

    def committed(self, j, updates):
        if updates > j['updates_applied']:
            if updates != j['updates_applied'] + 1:
                raise ApiError('CONFLICT')
            self.apply_update(j)
            self.save(j)
            self.prune(j)
        return True

    def finished(self, j):
        final = j['spec']['initial_version'] + j['spec']['total_updates']
        if (j['updates_applied'] != j['spec']['total_updates'] or j['latest_checkpoint_version'] != final
                or j['latest_published_version'] != final):
            raise ApiError('FAILED_PRECONDITION')
        if not j['stopping']:
            self.stop(j, 'SUCCEEDED', grace_ms=EXIT_GRACE_MS)
        return True

    # Generate

    def admit(self, tenant, job, body):
        j = self.get(job, tenant)
        spec = j['spec']
        if j['state'] != 'RUNNING' or j['stopping']:
            raise ApiError('FAILED_PRECONDITION')
        if not isinstance(body, dict):
            raise ApiError('INVALID_ARGUMENT', '')
        fields = ('version', 'prompt_id', 'sample_index')
        for name in body:
            if name not in fields:
                raise ApiError('INVALID_ARGUMENT', name)
        for name in fields:
            if name not in body:
                raise ApiError('INVALID_ARGUMENT', name)
        for name, high in (('prompt_id', self.count - 1), ('sample_index', (1 << 32) - 1)):
            validate(body[name], {'type': 'integer', 'minimum': 0, 'maximum': high}, name)
        wanted = body['version']
        if wanted != 'latest':
            if type(wanted) is not int:
                raise ApiError('INVALID_ARGUMENT', 'version')
            update = wanted - spec['initial_version']
            if not 0 <= update <= spec['total_updates'] or (
                    update != spec['total_updates'] and update % spec['weight_sync']['publish_every_updates']):
                raise ApiError('VERSION_NOT_FOUND')
        inflight = sum(request.tenant == tenant for request in self.generates.values())
        if inflight >= self.quota(tenant)['max_inflight_generate']:
            raise ApiError('RATE_LIMITED')
        request = Generate(tenant, job, wanted, {name: body[name] for name in ('prompt_id', 'sample_index')})
        self.generates[request.id] = request
        return request

    def bind(self, request, publication=None):
        """Choose the version of an admitted request, given what LATEST references if the caller had to look."""
        j = self.get(request.job)
        if j['state'] != 'RUNNING' or j['stopping']:
            raise ApiError('FAILED_PRECONDITION')
        if publication:
            self.published(j, *publication)
        version = j['latest_published_version'] if request.wanted == 'latest' else request.wanted
        item = self.version(request.job, version)
        if not item:
            raise ApiError('VERSION_NOT_PUBLISHED')
        if not item['retained']:
            raise ApiError('VERSION_EVICTED')
        request.version = version

    def withdraw(self, request):
        del self.generates[request.id]
        self.prune(self.get(request.job))

    # Retention

    def prune(self, j):
        """Pass obsolete checkpoints and versions to the garbage collector, except versions somebody still reads.

        Trained groups go with the checkpoints: an attempt repeats the updates since a retained checkpoint and needs the
        same groups for them.
        """
        job, spec, keep = j['job_id'], j['spec'], j['spec']['checkpoint']['keep_last']
        rows = self.items('SELECT ver,keys_ FROM checkpoints WHERE job=? ORDER BY ver DESC', job)
        for row in rows[keep:]:
            self.db.execute('DELETE FROM checkpoints WHERE job=? AND ver=?', (job, row['ver']))
            self.discard(job, 'checkpoint', row['ver'], row['keys_'])
        if len(rows) >= keep:
            # A checkpoint is reported before the commit of its last update, which still counts the groups.
            covered = min(rows[keep - 1]['ver'] - spec['initial_version'], j['updates_applied'])
            self.db.execute('DELETE FROM groups_ WHERE job=? AND pos<?', (job, 4 * covered))
        pinned = {row['ver'] for row in rows[:keep]}
        pinned.update(request.version for request in self.generates.values() if request.job == job)
        pinned.update(task['version'] for task in self.leases(job))
        floor = spec['initial_version'] + j['updates_applied'] - spec['max_staleness']['versions'] - 1
        for row in self.items('SELECT * FROM versions WHERE job=? AND ver<? AND keys_ IS NOT NULL', job, floor):
            if row['ver'] in pinned:
                continue
            item = dict(json.loads(row['item']), retained=False)
            self.db.execute('UPDATE versions SET item=?,keys_=NULL WHERE job=? AND ver=?', (encode(item), job, row['ver']))
            self.discard(job, 'version', row['ver'], row['keys_'])

    def discard(self, job, kind, version, keys):
        self.db.execute('INSERT OR IGNORE INTO trash VALUES (?,?,?,?)', (job, kind, version, keys))
        self.trash.set()

    # Entry points of the HTTP server

    WORKER_RPCS = frozenset({'allocate', 'worker_start', 'worker_next', 'worker_done', 'worker_fatal', 'task_wanted',
                             'probe_done'})
    TRAINER_RPCS = frozenset({'trainer_info', 'checkpoints', 'restored', 'should_stop', 'batch', 'boundary',
                              'published', 'checkpoint_state', 'checkpointed', 'committed', 'finished'})

    def rpc(self, message):
        args = dict(message)
        op = args.pop('op')
        if op in self.WORKER_RPCS:
            return getattr(self, op)(**args)
        if op not in self.TRAINER_RPCS:
            raise ApiError('NOT_FOUND')
        j, attempt = self.get(args.pop('job_id')), args.pop('attempt_id')
        active = j['state'] == 'RUNNING' and j['attempt'] == attempt
        if op == 'should_stop':
            return not active or bool(j['stopping'])
        if not active:
            raise ApiError('FAILED_PRECONDITION')
        return getattr(self, op)(j, **args)

    def metrics(self):
        lines, types = [], set()

        def emit(name, kind, value, **labels):
            name = 'rlpost_' + name
            if name not in types:
                types.add(name)
                lines.append(f'# TYPE {name} {kind}')
            text = ','.join(f'{label}={json.dumps(str(content))}' for label, content in labels.items())
            lines.append(f'{name}{{{text}}} {value}')

        for j in self.jobs():
            if not j['started']:
                continue
            labels, usage = {'job_id': j['job_id'], 'tenant': j['tenant']}, j['usage']
            emit('updates_applied_total', 'counter', j['updates_applied'], **labels)
            for name in ('samples_generated', 'samples_consumed'):
                emit(name + '_total', 'counter', usage[name], **labels)
            for reason in ('stale', 'cancelled', 'superseded'):
                emit('groups_dropped_total', 'counter', j['drops'].get(reason, 0), **labels, reason=reason)
            for outcome in ('ok', 'retryable_error', 'fatal_error', 'transport_error'):
                emit('reward_requests_total', 'counter', j['outcomes'].get(outcome, 0), **labels, outcome=outcome)
            buffered = usage['samples_generated'] - usage['samples_consumed'] - 8 * usage['groups_dropped']
            emit('buffer_samples', 'gauge', max(0, buffered), **labels)
            emit('rollout_workers', 'gauge', len(j['slots']), **labels)
            if j['latest_published_version'] is not None:
                emit('policy_version_info', 'gauge', 1, **labels, version=j['latest_published_version'])
            for state in STATES:
                emit('job_state', 'gauge', int(state == j['state']), **labels, state=state)
            ages = {int(age): count for age, count in j['histogram'].items()}
            name = 'rlpost_staleness_versions'
            if name not in types:
                types.add(name)
                lines.append(f'# TYPE {name} histogram')
            text = ','.join(f'{label}={json.dumps(content)}' for label, content in labels.items())
            for bucket in ('0', '1', '2', '3', '4', '8', '+Inf'):
                count = sum(count for age, count in ages.items() if bucket == '+Inf' or age <= int(bucket))
                lines.append(f'{name}_bucket{{{text},le="{bucket}"}} {count}')
            lines.append(f'{name}_sum{{{text}}} {sum(age * count for age, count in ages.items())}')
            lines.append(f'{name}_count{{{text}}} {sum(ages.values())}')
        return ('\n'.join(lines) + '\n').encode()
