"""Durable job admission, reservations, immutable batch choices and worker leases."""
from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import threading
import time
import uuid


STATES = ('PENDING','RUNNING','SUCCEEDED','FAILED','CANCELLED')
QUOTA = ('max_active_jobs','max_rollout_workers','max_buffered_samples','max_inflight_generate')
CODES = {'INVALID_ARGUMENT':400, 'UNAUTHENTICATED':401, 'PERMISSION_DENIED':403, 'NOT_FOUND':404, 'VERSION_NOT_FOUND':404,
         'CONFLICT':409, 'FAILED_PRECONDITION':409, 'VERSION_NOT_PUBLISHED':409, 'VERSION_EVICTED':410, 'QUOTA_EXCEEDED':429,
         'RATE_LIMITED':429, 'INTERNAL':500, 'UNAVAILABLE':503}


def encode(x):
    return json.dumps(x, separators=(',', ':'), sort_keys=True, allow_nan=False)


def now():
    return time.time_ns() // 10**6


class ApiError(Exception):
    def __init__(self, code, field=None):
        super().__init__(code); self.status = CODES[code]
        e = {'code': code, 'message': code.replace('_', ' ').lower(), 'retryable': code in {'VERSION_NOT_PUBLISHED','RATE_LIMITED','UNAVAILABLE'}}
        if field is not None:
            e['field'] = field
        self.body = {'error': e}


def validate_idempotency_key(key):
    if not isinstance(key, str) or not re.fullmatch(r'[!-~]{1,128}', key):
        raise ApiError('INVALID_ARGUMENT', 'Idempotency-Key')


def validate(value, rule, path=''):
    kind = rule['type']
    if kind == 'object':
        if not isinstance(value,dict):
            raise ApiError('INVALID_ARGUMENT', path)
        props = rule['properties']; prefix = path+'.' if path else ''
        for k in value:
            if k not in props:
                raise ApiError('INVALID_ARGUMENT', prefix+k)
        for k in rule['required']:
            if k not in value:
                raise ApiError('INVALID_ARGUMENT', prefix+k)
        for k in props:
            if k in value:
                validate(value[k], props[k], prefix+k)
    elif kind == 'integer':
        if type(value) is not int or not rule['minimum'] <= value <= rule['maximum'] or value % rule.get('multipleOf',1):
            raise ApiError('INVALID_ARGUMENT', path)
    elif kind == 'string' and (not isinstance(value,str) or not re.fullmatch(rule['pattern'], value)):
        raise ApiError('INVALID_ARGUMENT', path)


class Coordinator:
    def __init__(self, inventory, database, schema, prompt_count):
        self.inv, self.schema, self.count = inventory, schema, prompt_count
        self.tenants = {v['name']:v for v in inventory['tenants']}; self.lock = threading.RLock()
        self.slots = [n['name'] for n in inventory['nodes'] if n['role']=='rollout']
        self.db = sqlite3.connect(database, check_same_thread=False, timeout=60)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, tenant TEXT, data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS quotas (tenant TEXT PRIMARY KEY, data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS idem (tenant TEXT, k TEXT, canonical TEXT, status INTEGER, body TEXT, PRIMARY KEY(tenant,k));
        CREATE TABLE IF NOT EXISTS events (job TEXT, seq INTEGER, data TEXT NOT NULL, PRIMARY KEY(job,seq));
        CREATE TABLE IF NOT EXISTS workers (slot TEXT PRIMARY KEY, session TEXT, task TEXT);
        CREATE TABLE IF NOT EXISTS groups_ (job TEXT, pos INTEGER, ver INTEGER, record TEXT, link TEXT, PRIMARY KEY(job,pos));
        CREATE TABLE IF NOT EXISTS probes (id TEXT PRIMARY KEY, job TEXT, tenant TEXT, ver INTEGER, data TEXT, response TEXT);
        CREATE TABLE IF NOT EXISTS versions (job TEXT, ver INTEGER, item TEXT NOT NULL, keys_ TEXT, PRIMARY KEY(job,ver));
        CREATE TABLE IF NOT EXISTS checkpoints (job TEXT, ver INTEGER, item TEXT NOT NULL, keys_ TEXT, PRIMARY KEY(job,ver));
        CREATE TABLE IF NOT EXISTS snapshot (job TEXT, ver INTEGER, created INTEGER, data TEXT, PRIMARY KEY(job,ver));
        CREATE TABLE IF NOT EXISTS trash (job TEXT, kind TEXT, ver INTEGER, keys_ TEXT, PRIMARY KEY(job,kind,ver));
        ''')
        with self.db:
            for k, v in self.tenants.items():
                self.db.execute('INSERT OR IGNORE INTO quotas VALUES (?,?)', (k,encode(v['quota'])))

    def row(self, query, *params):
        return self.db.execute(query,params).fetchone()

    def items(self, query, *params):
        return self.db.execute(query,params).fetchall()

    def call(self, fn, *args, **kwargs):
        with self.lock, self.db:
            return fn(*args, **kwargs)

    def get(self, job, tenant=None):
        row=self.row('SELECT tenant,data FROM jobs WHERE id=?',job)
        if not row or (tenant is not None and row['tenant'] != tenant):
            raise ApiError('NOT_FOUND')
        return json.loads(row['data'])

    def jobs(self, tenant=None):
        rows=self.items('SELECT data FROM jobs ORDER BY rowid') if tenant is None else self.items('SELECT data FROM jobs WHERE tenant=? ORDER BY rowid',tenant)
        return [json.loads(r['data']) for r in rows]

    def save(self,j):
        self.db.execute('UPDATE jobs SET data=? WHERE id=?',(encode(j),j['job_id']))

    def event(self,j,typ,**fields):
        j['seq']+=1
        item={'seq':j['seq'],'at_ms':now(),'type':typ,**fields}
        self.db.execute('INSERT INTO events VALUES (?,?,?)',(j['job_id'],j['seq'],encode(item)))
        j['updated_at_ms']=item['at_ms']

    def transition(self,j,state,reason=None):
        self.event(j,'job_state',**{'from':j['state'],'to':state,'reason':reason}); j['state']=state
        if state not in ('PENDING','RUNNING'):
            j['slots']=[]; j['trainer_slot']=None; j['attempt']=None
        self.save(j)

    def quota(self,tenant):
        if tenant not in self.tenants:
            raise ApiError('NOT_FOUND')
        return json.loads(self.row('SELECT data FROM quotas WHERE tenant=?',tenant)['data'])

    def set_quota(self,tenant,body):
        self.quota(tenant)
        validate(body, {'type':'object','required':QUOTA,'properties':{k:{'type':'integer','minimum':0,'maximum':65536} for k in QUOTA}})
        self.db.execute('UPDATE quotas SET data=? WHERE tenant=?',(encode(body),tenant)); self.schedule()
        return dict(body,tenant=tenant)

    def schedule(self):
        jobs=self.jobs(); active=[j for j in jobs if j['state']=='RUNNING']
        free=[s for s in self.slots if all(s not in j['slots'] for j in active)]
        trainers=[s for s in range(2) if all(s!=j['trainer_slot'] for j in active)]
        for j in jobs:
            if j['state']!='PENDING': continue
            spec=j['spec']; n=spec['rollout_workers']; q=self.quota(j['tenant']); same=[x for x in active if x['tenant']==j['tenant']]
            if len(free)<n or not trainers or n+sum(len(x['slots']) for x in same)>q['max_rollout_workers']: continue
            if spec['buffer']['max_samples']+sum(x['spec']['buffer']['max_samples'] for x in same)>q['max_buffered_samples']: continue
            j['slots'],free=free[:n],free[n:]; j['trainer_slot']=trainers.pop(0)
            self.transition(j,'RUNNING'); active.append(j)

    def public(self,j):
        return {k:j[k] for k in ('job_id','tenant','name','state','spec','created_at_ms','updated_at_ms','updates_applied','latest_published_version','latest_checkpoint_version','error','usage')} | {'rollout_workers_active':len(j['slots'])}

    def submit(self,tenant,key,spec):
        validate_idempotency_key(key)
        validate(spec,self.schema)
        if spec['weight_sync']['publish_every_updates']>1+spec['max_staleness']['versions']: raise ApiError('INVALID_ARGUMENT','weight_sync.publish_every_updates')
        if spec['initial_version']+spec['total_updates']>=1<<63: raise ApiError('INVALID_ARGUMENT','initial_version')
        if 'prefetch_groups' in spec['max_staleness'] and (
                spec['max_staleness']['versions'] != 1 or spec['weight_sync']['publish_every_updates'] != 1
                or spec['rollout_workers'] < 2 or spec['total_updates'] < 2 or spec['buffer']['max_samples'] < 64):
            raise ApiError('INVALID_ARGUMENT','max_staleness.prefetch_groups')
        canonical=encode(spec); saved=self.row('SELECT * FROM idem WHERE tenant=? AND k=?',tenant,key)
        if saved:
            if saved['canonical']!=canonical: raise ApiError('CONFLICT')
            return saved['status'],json.loads(saved['body'])
        q=self.quota(tenant); active=sum(j['state'] in ('PENDING','RUNNING') for j in self.jobs(tenant))
        if active>=q['max_active_jobs'] or spec['rollout_workers']>q['max_rollout_workers'] or spec['buffer']['max_samples']>q['max_buffered_samples']:
            status,body=429,ApiError('QUOTA_EXCEEDED').body
        else:
            job='j-'+uuid.uuid4().hex; ts=now()
            j={'job_id':job,'tenant':tenant,'name':spec['name'],'state':None,'spec':spec,'created_at_ms':ts,'updated_at_ms':ts,'seq':0,
               'updates_applied':0,'latest_published_version':None,'latest_checkpoint_version':None,'last_etag':None,'epoch':0,
               'usage':{'samples_generated':0,'samples_consumed':0,'groups_dropped':0,'reward_evaluations':0},'error':None,'slots':[],
               'trainer_slot':None,'attempt':None,'supervisor':None,'attempt_cursor':0,'outcomes':{},'histogram':{},'drops':{}}
            self.db.execute('INSERT INTO jobs VALUES (?,?,?)',(job,tenant,encode(j))); self.transition(j,'PENDING'); status,body=201,self.public(j)
            self.schedule()
        self.db.execute('INSERT INTO idem VALUES (?,?,?,?,?)',(tenant,key,canonical,status,encode(body)))
        return status,body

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
        if (prior or j['state'] != 'RUNNING' or 'prefetch_groups' not in spec['max_staleness']
                or j['updates_applied'] != target - 1 or j['latest_published_version'] != old_version):
            raise ApiError('FAILED_PRECONDITION')
        positions = [4 * target, 4 * target + 1]
        ready = self.items('SELECT pos FROM groups_ WHERE job=? AND ver=? AND pos IN (?,?) ORDER BY pos',
                           job, old_version, *positions)
        if [r['pos'] for r in ready] != positions:
            raise ApiError('FAILED_PRECONDITION')
        j['decision'] = {'key': key, 'body': body}
        j['updated_at_ms'] = now()
        if not body['versions']:
            for pos in positions:
                self.db.execute('DELETE FROM groups_ WHERE job=? AND pos=? AND ver=?', (job, pos, old_version))
                self.event(j, 'group_dropped', position=pos, version=old_version, reason='stale')
            j['drops']['stale'] = j['drops'].get('stale', 0) + len(positions)
            j['usage']['groups_dropped'] += len(positions)
        self.save(j)
        return body

    def operator(self,tenant,job,op):
        j=self.get(job,tenant)
        if op=='cancel':
            if j['state']=='CANCELLED': return self.public(j)
            if j['state'] not in ('PENDING','RUNNING'): raise ApiError('FAILED_PRECONDITION')
            self.transition(j,'CANCELLED','operator')
        else:
            if j['state'] not in ('CANCELLED','FAILED'): raise ApiError('FAILED_PRECONDITION')
            j['error']=None; self.transition(j,'PENDING','operator')
        response = self.public(j)
        self.schedule()
        return response

    def session(self,j):
        t=self.tenants[j['tenant']]
        return {'job_id':j['job_id'],'spec':j['spec'],'prompt_count':self.count,'tenant':{k:t[k] for k in ('name','bucket','ostore_credential','reward_credential')},
                **{k:self.inv[k] for k in ('ostore_url','reward_url','otlp_traces_url')}}

    def allocate(self,slot,supervisor,fresh):
        for j in self.jobs():
            if j['state']!='RUNNING' or j['trainer_slot']!=slot: continue
            if j['supervisor'] != supervisor or fresh!=j.get('launch'):
                j['attempt']=uuid.uuid4().hex; j['supervisor']=supervisor; j['launch']=fresh; j['epoch']+=1; self.save(j)
            return {'job':j['job_id'],'attempt':j['attempt']}
        return None

    def register(self,worker,session):
        if worker not in self.slots: raise ApiError('PERMISSION_DENIED')
        old=self.row('SELECT * FROM workers WHERE slot=?',worker)
        if old and old['session']!=session:
            for j in self.jobs():
                if worker in j['slots']:
                    self.event(j,'worker_lost',worker_id=worker); self.save(j)
        if not old or old['session']!=session:
            self.db.execute('INSERT OR REPLACE INTO workers VALUES (?,?,NULL)',(worker,session))
        return True

    def next_work(self,worker,session):
        row=self.row('SELECT * FROM workers WHERE slot=? AND session=?',worker,session)
        if not row: raise ApiError('FAILED_PRECONDITION')
        job=next((j for j in self.jobs() if worker in j['slots'] and j['state']=='RUNNING'),None)
        if not job or job['latest_published_version'] is None: return None
        j=job; job=j['job_id']; spec=j['spec']; latest=j['latest_published_version']
        task=json.loads(row['task']) if row['task'] else None
        if task and task['job_id']!=job: task=None
        occupied=[json.loads(r['task']) for r in self.items('SELECT task FROM workers WHERE task IS NOT NULL AND slot!=?',worker)]
        occupied=[t for t in occupied if t['job_id']==job]
        if task is None:
            busy={t['request_id'] for t in occupied if t['kind']=='probe'}
            for p in self.items('SELECT * FROM probes WHERE job=? AND response IS NULL ORDER BY rowid',job):
                if p['id'] not in busy:
                    task={'kind':'probe','job_id':job,'request_id':p['id'],'version':p['ver'],**json.loads(p['data'])}; break
        if task is None:
            start=4*j['updates_applied']; completed={r['pos'] for r in self.items('SELECT pos FROM groups_ WHERE job=? AND pos>=?',job,start)}
            busy={t['position'] for t in occupied if t['kind']=='group'}
            bound=min(4*spec['total_updates'],4*(latest-spec['initial_version']+spec['max_staleness']['versions']+1),start+spec['buffer']['max_samples']//8)
            if 'prefetch_groups' in spec['max_staleness']:
                # No speculative dispatch during the publication/commit gap. Only
                # the first pair can use the preceding version in this mode.
                current = j['updates_applied']
                if latest != spec['initial_version'] + current:
                    return None
                ahead = spec['max_staleness']['prefetch_groups'] if self.lag_limit(j, current + 1) else 0
                bound = min(bound, start + 4 + ahead)
            for pos in range(start,bound):
                if pos not in completed and pos not in busy:
                    task={'kind':'group','job_id':job,'version':latest,'position':pos}; break
        if task is None: return None
        item=self.row('SELECT item FROM versions WHERE job=? AND ver=?',job,task['version']); task['manifest_sha256']=json.loads(item['item'])['manifest_sha256']
        self.db.execute('UPDATE workers SET task=? WHERE slot=?',(encode(task),worker))
        return {'session':self.session(j),'task':task}

    def accept_worker(self,p):
        worker,job=p['worker'],p['job_id']; j=self.get(job)
        row=self.row('SELECT * FROM workers WHERE slot=? AND session=?',worker,p['session'])
        if not row: raise ApiError('FAILED_PRECONDITION')
        task=json.loads(row['task']) if row['task'] else None
        if p['op']=='worker_done':
            old=self.row('SELECT record,ver FROM groups_ WHERE job=? AND pos=?',job,p['position'])
            if old:
                if (old['ver'],old['record'])!=(p['version'],p['record']): raise ApiError('CONFLICT')
                return True
        if p['op']=='probe_done':
            old=self.row('SELECT response FROM probes WHERE job=? AND id=?',job,p['request_id'])
            if old and old['response']==p['response']: return True
        if not task or task['job_id']!=job: raise ApiError('FAILED_PRECONDITION')
        if p['op']=='probe_done':
            if task['request_id']!=p['request_id']: raise ApiError('CONFLICT')
            self.db.execute('UPDATE probes SET response=? WHERE id=?',(p['response'],p['request_id']))
        else:
            for k,n in p['outcomes'].items(): j['outcomes'][k]=j['outcomes'].get(k,0)+n
            if p['op']=='worker_fatal':
                j['error']={'code':'REWARD_FAILED','message':'reward service reported a terminal error'}; self.transition(j,'FAILED','REWARD_FAILED'); self.schedule()
            else:
                if task['position']!=p['position'] or task['version']!=p['version']: raise ApiError('CONFLICT')
                self.db.execute('INSERT INTO groups_ VALUES (?,?,?,?,?)',(job,p['position'],p['version'],p['record'],encode(p['link'])))
                j['usage']['samples_generated']+=8
        self.db.execute('UPDATE workers SET task=NULL WHERE slot=?',(worker,)); self.save(j); return True

    def list_items(self, j, table):
        rows=self.items(f'SELECT item FROM {table} WHERE job=? ORDER BY ver',j['job_id'])
        return [json.loads(r['item']) for r in rows]

    def add_probe(self, tenant, job, p):
        j=self.get(job,tenant); spec=j['spec']
        if j['state']!='RUNNING': raise ApiError('FAILED_PRECONDITION')
        if not isinstance(p,dict): raise ApiError('INVALID_ARGUMENT','')
        for k in p:
            if k not in ('version','prompt_id','sample_index'): raise ApiError('INVALID_ARGUMENT',k)
        for k in ('version','prompt_id','sample_index'):
            if k not in p: raise ApiError('INVALID_ARGUMENT',k)
        for k,high in [('prompt_id',self.count-1),('sample_index',(1<<32)-1)]:
            validate(p[k],{'type':'integer','minimum':0,'maximum':high},k)
        ver=p['version']; initial=spec['initial_version']; final=initial+spec['total_updates']
        if ver=='latest':
            ver=j['latest_published_version']
            if ver is None: raise ApiError('VERSION_NOT_PUBLISHED')
        elif type(ver) is not int: raise ApiError('INVALID_ARGUMENT','version')
        elif not initial<=ver<=final or (ver!=final and (ver-initial)%spec['weight_sync']['publish_every_updates']): raise ApiError('VERSION_NOT_FOUND')
        item=self.row('SELECT item FROM versions WHERE job=? AND ver=?',job,ver)
        if not item: raise ApiError('VERSION_NOT_PUBLISHED')
        if not json.loads(item['item'])['retained']: raise ApiError('VERSION_EVICTED')
        count=self.row('SELECT count(*) n FROM probes WHERE tenant=?',tenant)['n']
        if count>=self.quota(tenant)['max_inflight_generate']: raise ApiError('RATE_LIMITED')
        rid=uuid.uuid4().hex; self.db.execute('INSERT INTO probes VALUES (?,?,?,?,?,NULL)',(rid,job,tenant,ver,encode({k:p[k] for k in ('prompt_id','sample_index')})))
        return rid,ver

    def prune(self,j):
        job=j['job_id']; spec=j['spec']; keep=spec['checkpoint']['keep_last']
        rows=self.items('SELECT ver,keys_ FROM checkpoints WHERE job=? ORDER BY ver DESC',job)
        pinned={r['ver'] for r in rows[:keep]}
        for r in rows[keep:]:
            self.db.execute('INSERT OR IGNORE INTO trash VALUES (?,?,?,?)',(job,'checkpoint',r['ver'],r['keys_']))
            self.db.execute('DELETE FROM checkpoints WHERE job=? AND ver=?',(job,r['ver']))
        pinned.update(r['ver'] for r in self.items('SELECT ver FROM probes WHERE job=?',job))
        for r in self.items('SELECT task FROM workers WHERE task IS NOT NULL'):
            t=json.loads(r['task'])
            if t['job_id']==job: pinned.add(t['version'])
        floor=spec['initial_version']+j['updates_applied']-spec['max_staleness']['versions']-1
        for r in self.items('SELECT * FROM versions WHERE job=? AND ver<? AND keys_ IS NOT NULL',job,floor):
            if r['ver'] in pinned: continue
            item=json.loads(r['item']); item['retained']=False
            self.db.execute('UPDATE versions SET item=?,keys_=NULL WHERE job=? AND ver=?',(encode(item),job,r['ver']))
            self.db.execute('INSERT OR IGNORE INTO trash VALUES (?,?,?,?)',(job,'version',r['ver'],r['keys_']))

    def rpc(self,p):
        op=p['op']
        if op=='worker_start': return self.register(p['worker'],p['session'])
        if op=='worker_next': return self.next_work(p['worker'],p['session'])
        if op in ('worker_done','worker_fatal','probe_done'): return self.accept_worker(p)
        if op=='allocate': return self.allocate(p['slot'],p['supervisor'],p['fresh'])
        j=self.get(p['job_id']); job=j['job_id']; active=j['state']=='RUNNING' and j['attempt']==p['attempt_id']
        if op=='trainer_completed':
            return j['state']=='SUCCEEDED' and j.get('finished_attempt')==p['attempt_id']
        if op=='stopping': return not active
        if not active: raise ApiError('FAILED_PRECONDITION')
        if op=='trainer_info': return self.session(j)
        if op=='checkpoints': return list(reversed(self.list_items(j,'checkpoints')))
        if op=='restored':
            j['attempt_cursor']=p['updates']
            if j['epoch']>1: self.event(j,'trainer_restarted',attempt_id=j['attempt'],restored_updates=p['updates'])
        elif op=='batch':
            start=4*p['update']; rows=self.items('SELECT record,link FROM groups_ WHERE job=? AND pos>=? AND pos<? ORDER BY pos',job,start,start+4)
            if len(rows)<4: return None
            spec = j['spec']
            if 'prefetch_groups' in spec['max_staleness']:
                u = p['update']
                expected = spec['initial_version'] + u
                for group in self.items('SELECT pos,ver FROM groups_ WHERE job=? AND pos>=? AND pos<?',
                                        job, start, start + 4):
                    lag = int(u > 0 and group['pos'] < start + 2 and self.lag_limit(j, u) == 1)
                    if group['ver'] != expected - lag:
                        raise ApiError('CONFLICT')
                if u == j['updates_applied'] and u + 1 < spec['total_updates'] and self.lag_limit(j, u + 1):
                    ahead = self.row('SELECT count(*) n FROM groups_ WHERE job=? AND pos IN (?,?) AND ver=?',
                                     job, start + 4, start + 5, expected)
                    if ahead['n'] != 2:
                        return None
            return [{'record':r['record'],'link':json.loads(r['link'])} for r in rows]
        elif op=='boundary':
            ver=p['version']; versions=self.row('SELECT item FROM versions WHERE job=? AND ver=?',job,ver)
            ck=self.row('SELECT 1 FROM checkpoints WHERE job=? AND ver=?',job,ver)
            return {'version':json.loads(versions['item']) if versions else None,'checkpoint':bool(ck),'last_etag':j['last_etag']}
        elif op=='published':
            it=p['item']; ver=it['version']; seen=self.row('SELECT item FROM versions WHERE job=? AND ver=?',job,ver)
            if not seen:
                self.db.execute('INSERT INTO versions VALUES (?,?,?,?)',(job,ver,encode(it),encode(p['keys'])))
                j['latest_published_version']=ver; j['last_etag']=p['etag']
                self.event(j,'version_published',version=ver,manifest_sha256=it['manifest_sha256'])
            elif json.loads(seen['item'])['manifest_sha256']!=it['manifest_sha256']: raise ApiError('CONFLICT')
        elif op=='checkpoint_state':
            ver=p['version']; row=self.row('SELECT * FROM snapshot WHERE job=? AND ver=?',job,ver)
            if not row:
                applied=ver-j['spec']['initial_version']; base=4*applied
                snapshot={'format':'rlpost-platform-v1','next_position':base,'job_id':job,'versions':self.list_items(j,'versions'),
                          'groups':[dict(r) for r in self.items('SELECT pos,ver,record,link FROM groups_ WHERE job=? AND pos>=? ORDER BY pos',job,base)],
                          'consumed_through':base-1,'inflight':[json.loads(r['task']) for r in self.items('SELECT task FROM workers WHERE task IS NOT NULL') if json.loads(r['task'])['job_id']==job]}
                if 'prefetch_groups' in j['spec']['max_staleness']:
                    snapshot['decision'] = j.get('decision')
                created=now(); self.db.execute('INSERT INTO snapshot VALUES (?,?,?,?)',(job,ver,created,encode(snapshot)))
                return {'created_at_ms':created,'snapshot':snapshot}
            return {'created_at_ms':row['created'],'snapshot':json.loads(row['data'])}
        elif op=='checkpointed':
            it=p['item']; ver=it['version']; old=self.row('SELECT item FROM checkpoints WHERE job=? AND ver=?',job,ver)
            if not old:
                self.db.execute('INSERT INTO checkpoints VALUES (?,?,?,?)',(job,ver,encode(it),encode(p['keys'])))
                j['latest_checkpoint_version']=ver
                self.event(j,'checkpoint_committed',version=ver,updates_applied=it['updates_applied'])
            elif json.loads(old['item'])['manifest_sha256']!=it['manifest_sha256']: raise ApiError('CONFLICT')
        elif op=='committed':
            applied=p['updates']; j['attempt_cursor']=applied
            if applied>j['updates_applied']:
                if applied!=j['updates_applied']+1: raise ApiError('CONFLICT')
                for r in self.items('SELECT ver FROM groups_ WHERE job=? AND pos>=? AND pos<?',job,4*(applied-1),4*applied):
                    age=j['spec']['initial_version']+applied-1-r['ver']; k=str(age); j['histogram'][k]=j['histogram'].get(k,0)+1
                j['updates_applied']=applied; j['usage']['samples_consumed']=applied*32; j['updated_at_ms']=now(); self.prune(j)
        elif op=='finished':
            final=j['spec']['initial_version']+j['spec']['total_updates']
            if j['updates_applied']!=j['spec']['total_updates'] or j['latest_checkpoint_version']!=final or j['latest_published_version']!=final: raise ApiError('FAILED_PRECONDITION')
            j['finished_attempt']=j['attempt']
            self.transition(j,'SUCCEEDED'); self.prune(j); self.schedule()
        else: raise ApiError('NOT_FOUND')
        self.save(j); return True

    def metrics(self):
        lines=[]; types=set()
        def emit(name,kind,value,**labels):
            name='rlpost_'+name
            if (name,kind) not in types:
                types.add((name,kind)); lines.append(f'# TYPE {name} {kind}')
            lines.append(name+'{'+','.join(k+'='+json.dumps(str(v)) for k,v in labels.items())+'} '+str(value))
        for j in self.jobs():
            if not j['epoch']: continue
            labels={'job_id':j['job_id'],'tenant':j['tenant']}
            emit('updates_applied_total','counter',j['updates_applied'],**labels)
            for k in ('samples_generated','samples_consumed'):
                emit(k+'_total','counter',j['usage'][k],**labels)
            for reason in ('stale','cancelled','superseded'):
                emit('groups_dropped_total','counter',j['drops'].get(reason,0),**labels,reason=reason)
            for outcome in ('ok','retryable_error','fatal_error','transport_error'):
                emit('reward_requests_total','counter',j['outcomes'].get(outcome,0),**labels,outcome=outcome)
            emit('buffer_samples','gauge',max(0,j['usage']['samples_generated']-j['usage']['samples_consumed']-8*j['usage']['groups_dropped']),**labels)
            emit('rollout_workers','gauge',len(j['slots']),**labels)
            if j['latest_published_version'] is not None: emit('policy_version_info','gauge',1,**labels,version=j['latest_published_version'])
            for s in STATES: emit('job_state','gauge',int(s==j['state']),**labels,state=s)
            hist={int(k):v for k,v in j['histogram'].items()}; prefix='rlpost_staleness_versions'
            if (prefix,'histogram') not in types: types.add((prefix,'histogram')); lines.append('# TYPE '+prefix+' histogram')
            raw=','.join(k+'='+json.dumps(v) for k,v in labels.items())
            for n in ('0','1','2','3','4','8','+Inf'):
                val=sum(v for k,v in hist.items() if n=='+Inf' or k<=int(n)); lines.append(f'{prefix}_bucket{{{raw},le="{n}"}} {val}')
            lines.append(f'{prefix}_sum{{{raw}}} '+str(sum(k*v for k,v in hist.items())))
            lines.append(f'{prefix}_count{{{raw}}} '+str(sum(hist.values())))
        return ('\n'.join(lines)+'\n').encode()
