# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Drive a decision between two paid prefetch acknowledgments and a publication."""
from __future__ import annotations

import json
from pathlib import Path
import time

from pod_faults import configure_service, kill_control
from probes import traverse
from trainer_faults import EventTail, kill_audited


class AdaptiveFaults:
    def __init__(self, k, plan, out, cgroups, control_pid, http):
        self.k, self.out, self.cgroups, self.http = k, out, cgroups, http
        self.actions = out / 'adaptive-fault-actions.jsonl'
        self.pending = list(plan['faults'])
        self.by_name = {row['id']: row for row in self.pending}
        self.tenant = plan['jobs'][0]['tenant']
        decision = self.by_name['decision']
        self.target = decision['effective_update']
        self.body = {k: decision[k] for k in ('effective_update', 'versions')}
        self.version = plan['jobs'][0]['spec']['initial_version'] + self.target - 1
        root = Path(f'/proc/{control_pid}/root/var/tmp/cbx3-smoke/out')
        self.store = EventTail(root / 'ostore.jsonl')
        self.ledger = EventTail(root / 'reward.jsonl')
        self.blobs = root / 'store' / 'blobs'
        self.trainer = EventTail(out / 'x3-trainer.audit.jsonl')
        self.rollouts = [EventTail(out / f'x3-rollout-{n}.audit.jsonl') for n in range(4)]
        self.failure = None

    def record(self, name, **fields):
        item = self.by_name[name]
        with self.actions.open('a') as stream:
            stream.write(json.dumps({'id': name, 'kind': item['kind'], **fields}) + '\n')
        self.pending.remove(item)

    def reward_key(self, name):
        item = self.by_name[name]
        return f'{self.job}:{item["position"]}:{self.version}:{item["sample_index"]}'

    def put(self, tag, body, key='decision', tenant=None):
        return self.http.request('adaptive.' + tag, 'PUT', f'/v1/jobs/{self.job}/staleness',
                                 tenant or self.tenant, body, key, decode_json=False, timeout=10)

    def completed(self):
        # The old checkpoint must not have erased the key or its successful outcome.
        self.put('conflict', dict(self.body, versions=1 - self.body['versions']))
        self.put('replay', dict(reversed(list(self.body.items()))))
        self.put('closed', self.body, key='fresh')

    def watch(self, job, stopped, deadline):
        self.job = job
        rules = [{'id': 'hold', 'action': 'unavailable', 'keys': [self.reward_key('hold')]},
                 {'id': 'ambiguous', 'action': 'ambiguous', 'attempts': [1], 'keys': [self.reward_key('ambiguous')]}]
        receipt = configure_service(self.k, 'rewardsvc', rules)
        # Both services use the host monotonic clock. Poll only trusted streams.
        seen, held_at, active = {}, None, None
        committed = False
        while not stopped.is_set() and time.monotonic() < deadline:
            for row in self.trainer.read():
                rec = row['record']
                if rec.get('job_id') != job:
                    continue
                if rec['event'] == 'trainer_start':
                    active = row
                elif rec['event'] == 'commit_done' and rec['update'] == self.target - 2:
                    # V+t-1 may already be published while the checkpoint is still
                    # being written. A valid PUT needs t-1 committed updates too.
                    committed = True
            for row in self.ledger.read():
                if row.get('fault') == 'hold' and held_at is None:
                    held_at = row['end_ns']
            for tail in self.rollouts:
                for row in tail.read():
                    rec = row['record']
                    if (rec.get('job_id') == job and rec['event'] == 'group_submitted'
                            and rec['version'] == self.version and rec['position'] in (4*self.target, 4*self.target+1)):
                        seen.setdefault(rec['position'], row['at_ns'])
            if held_at is not None and len(seen) == 2 and committed and active is not None:
                break
            stopped.wait(0.04)
        else:
            return

        # Only the accepted PUT reveals the arm. Failed requests must not reserve its key.
        control = {'effective_update': self.target, 'versions': 1}
        self.put('foreign', control, tenant='basalt')
        self.put('invalid', dict(control, versions=True))
        self.put('missing', control, key=None)
        self.put('late', dict(control, effective_update=self.target - 2))
        events = f'/v1/jobs/{job}/events?limit=100'
        traverse(self.http, 'adaptive.before', events, self.tenant, 'after_seq', 'next_after_seq')
        start = time.monotonic_ns()
        status, _ = self.put('apply', self.body)
        self.record('decision', applied_ns=start, status=status)
        if status is None:
            raise RuntimeError('no HTTP response to the decision probe')
        if status != 200:
            self.failure = f'valid staleness decision returned HTTP {status}'
            return
        # A repeat must not be able to fix up a missing drop from the first PUT.
        traverse(self.http, 'adaptive.after', events, self.tenant, 'after_seq', 'next_after_seq')
        self.put('repeat', self.body)
        self.put('second', self.body, key='second')
        # Arm only after the previous LATEST is known and while the last reward
        # still cannot succeed. The next CAS is the target boundary.
        key = f'jobs/{job}/LATEST'
        armed = configure_service(self.k, 'ostore', [
            {'id': 'lost-ack', 'action': 'reset_after_commit', 'methods': ['PUT'], 'key_prefix': key}])
        release = configure_service(self.k, 'rewardsvc', [])
        for name in ('hold', 'ambiguous'):
            self.record(name, applied_ns=receipt['end_ns'], cleared_ns=release['end_ns'],
                        admin=receipt, release=release)
        while not stopped.is_set() and time.monotonic() < deadline:
            for row in self.store.read():
                if row.get('key') != key or row.get('fault') != 'lost-ack' or 'generation' not in row:
                    continue
                pointer = json.loads((self.blobs / row['etag']).read_bytes())
                if pointer.get('version') != self.version + 1:
                    self.failure = 'unexpected publication at the held update'
                    return
                pods = json.loads((self.out / 'x3-trainer.pods.json').read_text())
                killed = kill_audited(self.cgroups['x3-trainer'], pods, active)
                control_kill = kill_control(self.k, self.cgroups['x3-control'], 'kill_pods')
                cleared = configure_service(self.k, 'ostore', [])
                self.record('lost-ack', applied_ns=armed['end_ns'], cleared_ns=cleared['end_ns'],
                            generation=row['generation'], admin=armed)
                self.record('kill-trainer', role='trainer', applied_ns=killed['applied_ns'],
                            target=killed['pod'], pid_exits=killed)
                self.record('kill-control', **control_kill)
                return
            stopped.wait(0.01)
