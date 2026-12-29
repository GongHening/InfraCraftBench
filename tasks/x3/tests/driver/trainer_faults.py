"""Use accepted workload and object-store events to target live trainer Pod faults."""
from __future__ import annotations

import json
from pathlib import Path
import time

from cgroups import CGROUPS
from pod_faults import kill_scope


class EventTail:
    def __init__(self, path):
        self.path = path
        self.offset = 0

    def read(self):
        if not self.path.is_file():
            return
        with self.path.open('rb') as stream:
            stream.seek(self.offset)
            for line in stream:
                if not line.endswith(b'\n'):
                    break
                self.offset += len(line)
                yield json.loads(line)


def audited_scope(scope, pods, row):
    root = Path(scope).resolve()
    pid, pod = row['pid'], row['pod']
    if pod not in pods:
        raise RuntimeError(f'audit did not bind PID {pid} to a participant Pod on {row["node"]}')
    membership = Path(f'/proc/{pid}/cgroup').read_text()
    relative = next((line[3:] for line in membership.splitlines() if line.startswith('0::')), None)
    if not relative:
        raise RuntimeError(f'audited PID {pid} has no cgroup v2 membership')
    group = (CGROUPS / relative.lstrip('/')).resolve()
    if not group.is_relative_to(root):
        raise RuntimeError('audited PID moved outside its assigned worker')
    matches = [path for path in (group, *group.parents) if path.name.endswith('pod' + pods[pod] + '.slice')]
    if len(matches) != 1 or not matches[0].is_relative_to(root):
        raise RuntimeError('cannot identify the audited trainer Pod cgroup')
    return matches[0]


def kill_audited(scope, pods, row):
    return kill_scope(row['pod'], audited_scope(scope, pods, row))


class TrainerFaults:
    def __init__(self, case, out, scope, control_pid, spec):
        self.pending = list(case['faults'])
        self.out, self.scope = out, scope
        self.initial = spec['initial_version']
        self.audit = EventTail(out / 'x3-trainer.audit.jsonl')
        self.store_root = Path(f'/proc/{control_pid}/root/var/tmp/cbx3-smoke/out')
        self.store = EventTail(self.store_root / 'ostore.jsonl')
        self.active = None
        self.attempt_floor = 0
        self.latest = None
        self.checkpointed = set()

    def store_triggers(self, job):
        prefix = f'jobs/{job}/'
        versions = prefix + 'versions/'
        checkpoints = prefix + 'checkpoints/'
        for row in self.store.read():
            key = row.get('key') or ''
            if row['method'] != 'PUT' or row['status'] != 200 or not key.startswith(prefix):
                continue
            if key == prefix + 'LATEST':
                blob = self.store_root / 'store' / 'blobs' / row['etag']
                version = json.loads(blob.read_bytes())['version']
                self.latest = row | {'version': version}
                yield 'latest_put_not_checkpoint', version, row
            elif key.startswith(versions) and '/shard-' in key:
                yield 'shard_put', int(key[len(versions):].split('/', 1)[0]), row
            elif key.startswith(checkpoints) and key.endswith('/manifest.json'):
                self.checkpointed.add(int(key[len(checkpoints):].split('/', 1)[0]))

    def watch(self, job, stopped, deadline):
        while self.pending and not stopped.is_set() and time.monotonic() < deadline:
            fault = self.pending[0]
            trigger = fault['trigger']
            candidates = []
            updated = set()
            for row in self.audit.read():
                record = row['record']
                if record.get('job_id') != job:
                    continue
                event = record['event']
                if event == 'trainer_start' and row['at_ns'] > self.attempt_floor:
                    self.active = row
                if event == 'batch_begin' and record['update'] == trigger.get('update'):
                    candidates.append(row)
                elif event == 'update_done' and record['update'] == trigger.get('update'):
                    updated.add(row['pid'])
            operations = list(self.store_triggers(job))
            if self.active is None or self.active['at_ns'] <= self.attempt_floor:
                stopped.wait(0.01)
                continue
            if trigger['event'] == 'batch_begin':
                trigger_row = next((row for row in candidates
                                    if row['pid'] == self.active['pid'] and row['pid'] not in updated), None)
            else:
                minimum = self.initial + trigger['after_update'] + 1
                trigger_row = next((row for event, version, row in operations
                                    if event == trigger['event'] and version >= minimum
                                    and row['start_ns'] >= self.active['at_ns']
                                    and (event != 'shard_put' or self.latest is None or self.latest['version'] < version)
                                    and (event != 'latest_put_not_checkpoint' or version not in self.checkpointed)), None)
            if trigger_row is None:
                stopped.wait(0.01)
                continue
            pods = json.loads((self.out / 'x3-trainer.pods.json').read_text())
            target = kill_audited(self.scope, pods, self.active)
            applied = target['applied_ns']
            with (self.out / 'trainer-fault-actions.jsonl').open('a') as log:
                item = {'id': fault['id'], 'kind': fault['kind'], 'role': 'trainer', 'applied_ns': applied,
                        'target': target['pod'], 'detail': {'pid_exits': target, 'trigger': trigger_row}}
                log.write(json.dumps(item) + '\n')
            self.pending.pop(0)
            self.attempt_floor = applied
