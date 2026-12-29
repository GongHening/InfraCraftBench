"""Inject the authored reward rules through the task-owned evaluator service."""
from __future__ import annotations

import json
import time


from pod_faults import configure_service

class RewardFaults:
    def __init__(self, k, case, out):
        self.k = k
        self.plan = case['faults']
        self.out = out
        self.configured = [fault['rule'] for fault in self.plan if fault['kind'] == 'reward_rule']
        self.fatal_spec = next(fault for fault in self.plan if fault['kind'] == 'reward_fatal')
        self.outage_spec = next(fault for fault in self.plan if fault['kind'] == 'reward_outage')
        self.fatal_rule = None
        self.outage_rule = None
        self.outage_ends = None
        self.outage_cleared = False
        self.resume_sent = False

    def apply(self, ids):
        rules = [rule for rule in (self.fatal_rule, self.outage_rule, *self.configured) if rule]
        receipt = configure_service(self.k, 'rewardsvc', rules)
        with (self.out / 'reward-fault-actions.jsonl').open('a') as log:
            log.write(json.dumps({'action': ids, **receipt}) + '\n')

    def before_submission(self):
        self.apply([rule['id'] for rule in self.configured])

    def after_submission(self, job):
        self.fatal_rule = {'id': self.fatal_spec['id'], 'action': 'internal_fatal',
                           'key_prefix': f'{job}:{self.fatal_spec["position"]}:', 'attempts': [1]}
        self.apply([self.fatal_spec['id']])

    def tick(self, job, observed_status, http, tenant):
        trigger = self.outage_spec['trigger']
        if self.outage_ends is None:
            rows = (self.out / 'x3-trainer.audit.jsonl').read_text().splitlines()
            for row in rows:
                try:
                    record = json.loads(row)['record']
                except json.JSONDecodeError:
                    continue
                if record.get('job_id') == job and record['event'] == trigger['event'] and record['update'] == trigger['update']:
                    self.outage_rule = {'id': self.outage_spec['id'], 'action': 'unavailable', 'key_prefix': f'{job}:'}
                    self.apply([self.outage_spec['id']])
                    self.outage_ends = time.monotonic() + self.outage_spec['duration_s']
                    break
        if self.outage_ends is not None and not self.outage_cleared and time.monotonic() >= self.outage_ends:
            self.outage_rule = None
            self.apply(['clear-' + self.outage_spec['id']])
            self.outage_cleared = True
        if not self.resume_sent and observed_status.get('state') == 'FAILED':
            if (observed_status.get('error') or {}).get('code') != 'REWARD_FAILED':
                raise RuntimeError('reward fault led to an unexpected terminal error')
            self.fatal_rule = None
            self.apply(['clear-' + self.fatal_spec['id']])
            status, _ = http.request('op.resume.reward', 'POST', f'/v1/jobs/{job}/resume', tenant, {})
            if status != 200:
                raise RuntimeError(f'resume after reward fatal failed with HTTP {status}')
            self.resume_sent = True
            return True
        return False

    def completed(self):
        if not self.outage_cleared or not self.resume_sent:
            raise RuntimeError('planned reward outage or fatal recovery was not observed')
