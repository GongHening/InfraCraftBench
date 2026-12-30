"""Follow the evaluator's event streams and kill the Pod of an audited trainer process."""
from __future__ import annotations

import json
from pathlib import Path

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
