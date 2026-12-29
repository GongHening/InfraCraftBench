"""Tie rollout fault actions to the live audited work and evaluator requests."""
from __future__ import annotations

import json
from pathlib import Path
import secrets
import subprocess
import time
from urllib.parse import unquote

from trainer_faults import EventTail, audited_scope, kill_audited


class Partition:
    def __init__(self, row, duration):
        self.net = open(f'/proc/{row["pid"]}/ns/net', 'rb')
        self.tag = 'cbx3-' + secrets.token_hex(8)
        self.targets = [('INPUT', '-i'), ('OUTPUT', '-o')]
        self.installed = []
        self.duration = duration

    def change(self, verb, chain, interface):
        position = ['1'] if verb == '-I' else []
        return self.iptables(verb, chain, *position, '!', interface, 'lo', '-p', 'tcp',
                             '-m', 'comment', '--comment', self.tag, '-j', 'DROP')

    def iptables(self, *args):
        fd = self.net.fileno()
        return subprocess.check_output(['nsenter', f'--net=/proc/self/fd/{fd}', 'iptables', '-w', '2', *args],
                                       pass_fds=(fd,), text=True, timeout=5)

    def apply(self):
        try:
            for rule in self.targets:
                self.change('-I', *rule)
                self.installed.append(rule)
            self.started = time.monotonic_ns()
            return self.started
        except BaseException:
            self.clear()
            raise

    def expired(self):
        return time.monotonic_ns() >= self.started + self.duration * 1_000_000_000

    def clear(self):
        counters = []
        try:
            for chain, interface in self.installed:
                counters.extend(line for line in self.iptables('-L', chain, '-n', '-v', '-x').splitlines()
                                if self.tag in line)
                self.change('-D', chain, interface)
        finally:
            self.net.close()
        return {'cleared_ns': time.monotonic_ns(), 'counters': counters, 'comment': self.tag}


class RolloutFaults:
    def __init__(self, case, out, cgroups, control_pid):
        self.pending = list(case['faults'])
        self.out, self.cgroups = out, cgroups
        self.audit = {node: EventTail(out / f'{node}.audit.jsonl') for node in cgroups if node.startswith('x3-rollout-')}
        self.trainer = EventTail(out / 'x3-trainer.audit.jsonl')
        self.pods = EventTail(out / 'pods.raw.jsonl')
        root = Path(f'/proc/{control_pid}/root/var/tmp/cbx3-smoke/out')
        self.finish_reward = EventTail(root / 'reward.jsonl')
        self.start_reward = EventTail(root / 'reward.start.jsonl')
        self.finish_store = EventTail(root / 'ostore.jsonl')
        self.start_store = EventTail(root / 'ostore.start.jsonl')
        self.groups, self.done, self.submitted, self.workers = {}, {}, set(), {}
        self.current = {}
        self.reward_done, self.store_done = {}, {}
        self.pod_ips = {}
        self.latest_update = -1
        self.updates = {}
        self.excised = set()
        self.partition = None
        self.partition_pod = None

    def retain(self, item):
        with (self.out / 'rollout-fault-actions.jsonl').open('a') as stream:
            stream.write(json.dumps(item) + '\n')

    def update(self, job):
        for sample in self.pods.read():
            self.pod_ips = {pod['metadata']['name']: pod['status'].get('podIP') for pod in sample['items']}
        for row in self.trainer.read():
            record = row['record']
            if record.get('job_id') == job and record['event'] == 'update_done':
                self.latest_update = max(self.latest_update, record['update'])
                self.updates[record['update']] = row
        for tail in self.audit.values():
            for row in tail.read():
                record = row['record']
                if record['event'] == 'rollout_start':
                    self.workers[row['pod']] = row
                if record.get('job_id') != job or 'position' not in record:
                    continue
                key = (record['position'], record['version'], row['pid'])
                if record['event'] == 'group_begin':
                    self.groups[key] = row
                    self.current[row['pid']] = key
                elif record['event'] == 'group_done':
                    self.done[key] = row
                elif record['event'] == 'group_submitted':
                    self.submitted.add(key)
        for row in self.finish_reward.read():
            if row.get('job_id') == job:
                self.reward_done[row['key']] = row
        for row in self.finish_store.read():
            if row.get('method') == 'GET' and row.get('key'):
                self.store_done[row['key'], row.get('peer', '').rsplit(':', 1)[0]] = row

    def candidates(self, fault, job, reward_starts, store_starts):
        trigger = fault['trigger']
        event = trigger['event']
        minimum = trigger.get('after_update', trigger.get('update'))
        if self.latest_update < minimum:
            return
        if event == 'update_done':
            if trigger['update'] in self.updates:
                for worker in self.workers.values():
                    yield worker, self.updates[trigger['update']]
        elif event == 'group_begin':
            for (position, version, pid), row in self.groups.items():
                if self.current[pid] != (position, version, pid) or (position, version, pid) in self.done:
                    continue
                sample = f'{job}:{position}:{version}:{trigger["after_samples"] - 1}'
                following = f'{job}:{position}:{version}:{trigger["after_samples"]}'
                complete = self.reward_done.get(sample)
                later = self.reward_done.get(following, {})
                if (complete and complete.get('delivered') and complete['end_ns'] >= row['at_ns']
                        and later.get('end_ns', 0) < row['at_ns']):
                    yield row, complete
        elif event == 'group_done':
            for key, row in self.done.items():
                if self.current[row['pid']] == key and key not in self.submitted:
                    yield row, row
        elif event == 'shard_get':
            marker = f'/o/jobs/{job}/versions/'
            for row in store_starts:
                path = unquote(row['target']).split('?', 1)[0]
                if marker not in path or '/shard-' not in path:
                    continue
                key = 'jobs/' + path.split('/o/jobs/', 1)[1]
                last = self.store_done.get((key, row['peer']), {})
                if last.get('end_ns', 0) < row['at_ns']:
                    for pod, worker in self.workers.items():
                        if self.pod_ips.get(pod) == row['peer']:
                            yield worker, row
        elif event == 'reward_inflight':
            for row in reward_starts:
                parts = (row.get('key') or '').split(':')
                if len(parts) != 4 or parts[0] != job:
                    continue
                last = self.reward_done.get(row['key'], {})
                if last.get('end_ns', 0) >= row['at_ns']:
                    continue
                for (position, version, pid), group in self.groups.items():
                    key = position, version, pid
                    if (str(position), str(version)) == tuple(parts[1:3]) and self.current[pid] == key and key not in self.done:
                        if self.pod_ips.get(group['pod']) == row['peer']:
                            yield group, row

    def watch(self, job, stopped, deadline):
        try:
            while not stopped.is_set() and time.monotonic() < deadline and (self.pending or self.partition):
                if self.partition and self.partition.expired():
                    self.clear_partition()
                self.update(job)
                reward_starts = list(self.start_reward.read())
                store_starts = list(self.start_store.read())
                for fault in list(self.pending):
                    for row, trigger in self.candidates(fault, job, reward_starts, store_starts):
                        if row['pid'] in self.excised:
                            continue
                        pods = json.loads((self.out / f'{row["node"]}.pods.json').read_text())
                        scope = self.cgroups[row['node']]
                        if fault['kind'] == 'partition':
                            audited_scope(scope, pods, row)
                            partition = Partition(row, fault['duration_s'])
                            action = {'applied_ns': partition.apply(), 'target': row['pod'],
                                      'detail': {'trigger': trigger, 'comment': partition.tag}}
                            self.partition = partition
                            self.partition_pod = row['pod']
                        else:
                            if self.partition and row['pod'] == self.partition_pod:
                                continue
                            try:
                                killed = kill_audited(scope, pods, row)
                            except FileNotFoundError:
                                continue
                            self.excised.update(killed['pids'])
                            action = {'applied_ns': killed['applied_ns'], 'target': killed['pod'],
                                      'detail': {'trigger': trigger, 'pid_exits': killed}}
                        self.retain({key: fault[key] for key in ('id', 'kind', 'role')} | action)
                        self.pending.remove(fault)
                        break
                stopped.wait(0.01)
        finally:
            if self.partition:
                self.clear_partition()

    def clear_partition(self):
        partition, self.partition = self.partition, None
        self.retain({'id': 'clear-partition', **partition.clear()})
