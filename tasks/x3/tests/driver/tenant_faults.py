# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Apply the planned reward rules and Pod kills between the probes of the tenancy case."""
from __future__ import annotations

import json
from pathlib import Path

from pod_faults import configure_service, find_targets, kill_targets
from trainer_faults import EventTail

ACTIONS = {'reward_unavailable': 'unavailable', 'reward_fatal': 'internal_fatal'}


class TenantFaults:
    def __init__(self, k, plan, out, cgroups, control_pid):
        self.k, self.cgroups = k, cgroups
        self.planned = {fault['id']: fault for fault in plan['faults']}
        self.actions = out / 'tenancy-fault-actions.jsonl'
        self.actions.touch()
        self.ledger = EventTail(Path(f'/proc/{control_pid}/root/var/tmp/cbx3-smoke/out/reward.jsonl'))
        self.trainer = EventTail(out / 'x3-trainer.audit.jsonl')
        self.rules = {}  # active reward rules by fault
        self.targets = {}  # Pods of the next kill by fault
        self.refused = set()  # rules that have refused a request
        self.committed = set()  # (job, update)

    def record(self, name, **fields):
        with self.actions.open('a') as stream:
            stream.write(json.dumps({'id': name, **fields}) + '\n')

    def due(self, moment, probe):
        return [fault for fault in self.planned.values() if fault.get(moment) == probe['id']]

    def configure(self, rules):
        """The service takes complete lists, and the first matching rule of a list decides."""
        receipt = configure_service(self.k, 'rewardsvc', [rules[name] for name in self.planned if name in rules])
        self.rules = rules
        return receipt

    def clear(self, names=None):
        """Remove these rules, or all of them."""
        ended = [name for name in self.rules if names is None or name in names]
        if ended:
            receipt = self.configure({name: rule for name, rule in self.rules.items() if name not in ended})
            for name in ended:
                self.record('clear-' + name, cleared_ns=receipt['end_ns'], admin=receipt)

    def reward_rule(self, fault, job):
        initial = job['spec']['initial_version']
        versions = range(initial, initial + job['spec']['total_updates'] + 1)
        return {'id': fault['id'], 'action': ACTIONS[fault['kind']],
                'keys': [f'{job["job_id"]}:{fault["position"]}:{version}:{fault["sample_index"]}' for version in versions]}

    def before(self, probe, probes):
        self.clear([fault['id'] for fault in self.due('until', probe)])
        for fault in self.due('after', probe):
            if fault['kind'] == 'kill_pods':
                # Found in advance, so that only the kill itself is left once this probe has its answer.
                nodes = self.cgroups if fault['role'] == 'all' else {'x3-control': self.cgroups['x3-control']}
                self.targets[fault['id']] = find_targets(self.k, nodes, fault['role'])

    def after(self, probe, probes):
        added = {}
        for fault in self.due('after', probe):
            name = fault['id']
            if fault['kind'] == 'kill_pods':
                receipt = kill_targets(self.targets.pop(name), fault['kind'], fault['role'])
                self.record(name, **receipt)
                probes.faults[name] = receipt['applied_ns'] / 1e9
            elif fault['job'] in probes.jobs:
                added[name] = self.reward_rule(fault, probes.jobs[fault['job']])
        if added:
            receipt = self.configure(self.rules | added)
            for name in added:
                self.record(name, kind=self.planned[name]['kind'], applied_ns=receipt['end_ns'], admin=receipt)

    def held(self, name, probes):
        """The rule has refused a request, and the trainer has finished every update before the held one."""
        self.refused.update(row['fault'] for row in self.ledger.read() if row.get('fault'))
        for row in self.trainer.read():
            record = row['record']
            if record['event'] == 'commit_done':
                self.committed.add((record['job_id'], record['update']))
        fault = self.planned[name]
        return name in self.refused and (probes.jobs[fault['job']]['job_id'], fault['update'] - 1) in self.committed
