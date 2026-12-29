"""Inject control Pod and object-store faults in the dedicated X3 guest."""
from __future__ import annotations

from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import subprocess
import time

from cgroups import CGROUPS, find_pod_slices, procs_files, read_pids


ADMIN = """
import json
import sys
from pathlib import Path
from urllib.request import Request, urlopen
token = Path('/eval/input/eval-admin.token').read_text().strip()
port = int(sys.argv[1])
body = sys.stdin.buffer.read()
request = Request(f'http://127.0.0.1:{port}/admin/v1/faults', data=body,
                  headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'}, method='POST')
with urlopen(request, timeout=5) as response:
    print(json.dumps({'status': response.status, 'body': json.load(response)}))
"""


def configure_service(k, service, rules):
    port = {'ostore': 9000, 'rewardsvc': 9100}[service]
    started = time.monotonic_ns()
    body = k('-n', 'rlpost-eval', 'exec', '-i', service, '--', 'python3', '-c', ADMIN, str(port),
             input=json.dumps({'rules': rules}, separators=(',', ':')))
    ended = time.monotonic_ns()
    response = json.loads(body)
    if response != {'status': 200, 'body': {'ok': True}}:
        raise RuntimeError(f'{service} admin rejected the rule update')
    return {'start_ns': started, 'end_ns': ended, 'rules': rules, 'response': response}


def kill_scope(pod, group):
    if not (group / 'cgroup.kill').is_file():
        raise RuntimeError('kernel cgroup.kill unavailable for the target Pod')
    with ExitStack() as stack:
        poll = select.poll()
        fds = {}
        pids = {pid for path in procs_files(group) for pid in read_pids(path)}
        for pid in sorted(pids):
            try:
                fd = os.pidfd_open(pid)
            except ProcessLookupError:
                continue
            stack.callback(os.close, fd)
            try:
                membership = Path(f'/proc/{pid}/cgroup').read_text()
            except FileNotFoundError:
                continue
            if str(group.relative_to(CGROUPS)) not in membership:
                raise RuntimeError('PID left the selected X3 Pod cgroup before injection')
            fds[fd] = pid
            poll.register(fd, select.POLLIN)
        if not fds:
            raise RuntimeError('no live process identities in the selected X3 Pod cgroup')
        started = time.monotonic_ns()
        (group / 'cgroup.kill').write_text('1')
        deadline = time.monotonic() + 60
        live = set(fds)
        while live and time.monotonic() < deadline:
            for fd, _ in poll.poll(100):
                poll.unregister(fd)
                live.remove(fd)
        if live:
            raise TimeoutError('did not observe all target Pod processes exit after cgroup.kill')
    return {'pod': pod, 'pids': sorted(fds.values()), 'applied_ns': started,
            'exit_observed_ns': time.monotonic_ns()}


def running_pods(k, cgroups, role, pod_name=None):
    """[(name, cgroup)] of the live participant Pods on these nodes."""
    pods = json.loads(k('-n', 'rlpost-sut', 'get', 'pods', '-o', 'json'))['items']
    selected = [pod for pod in pods if pod['spec'].get('nodeName') in cgroups and pod['status']['phase'] == 'Running'
                and (pod_name is None or pod['metadata']['name'] == pod_name)]
    if not selected:
        raise RuntimeError(f'no live participant Pod found for the X3 {role} fault')
    targets = []
    for pod in selected:
        cgroup = cgroups[pod['spec']['nodeName']]
        uid = pod['metadata']['uid'].replace('-', '_')
        paths = find_pod_slices(cgroup, uid)
        if len(paths) != 1 or not paths[0].resolve().is_relative_to(cgroup.resolve()):
            raise RuntimeError('could not identify the unique participant Pod cgroup')
        targets.append((pod['metadata']['name'], paths[0]))
    return targets


def kill_pods(k, cgroups, kind, role, pod_name=None):
    # A Pod between two containers, or one just replaced, has no single live cgroup yet.
    for attempt in range(10):
        try:
            targets = running_pods(k, cgroups, role, pod_name)
            break
        except (RuntimeError, subprocess.CalledProcessError):
            if attempt == 9:
                raise
            time.sleep(1)
    observations = [kill_scope(name, group) for name, group in targets]
    return {'kind': kind, 'role': role, 'applied_ns': min(row['applied_ns'] for row in observations),
            'target': observations}


def kill_control(k, cgroup, kind):
    return kill_pods(k, {'x3-control': cgroup}, kind, 'control')


def update_markers(path, job):
    updates = {}
    for line in path.read_text().splitlines():
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        record = entry['record']
        if record.get('job_id') == job and record['event'] == 'update_done':
            updates[record['update']] = entry['at_ns']
    return updates


class ControlFaults:
    def __init__(self, k, case, out, cgroups):
        self.k, self.case, self.out, self.cgroups = k, case, out, cgroups
        self.pending = list(case['faults'])
        self.rules = {}
        self.log = out / 'control-fault-actions.jsonl'

    def watch(self, job, stopped, deadline):
        while not stopped.is_set() and time.monotonic() < deadline:
            self.tick(job)
            stopped.wait(0.1)

    def tick(self, job):
        updates = update_markers(self.out / 'x3-trainer.audit.jsonl', job)
        now = time.monotonic()
        expired = [name for name, (_, end) in self.rules.items() if end <= now]
        for name in expired:
            del self.rules[name]
        changing = []
        for fault in list(self.pending):
            update = fault['trigger']['update']
            if update not in updates:
                continue
            if fault['kind'] == 'kill_pods':
                receipt = kill_control(self.k, self.cgroups['x3-control'], fault['kind'])
                self.write({'id': fault['id'], 'trigger_observed_ns': updates[update], **receipt})
            else:
                action = {'objstore_unavailable': 'unavailable', 'objstore_reset_after_commit': 'reset_after_commit',
                          'objstore_delay': 'delay'}[fault['kind']]
                seed = int.from_bytes(sha256(f'{self.case["seed"]}:{fault["id"]}'.encode()).digest()[:8], 'little')
                rule = {'id': fault['id'], 'action': action, 'methods': fault['methods'], 'seed': seed,
                        'key_prefix': f'jobs/{job}/'}
                for key in ('probability', 'delay_ms'):
                    if key in fault:
                        rule[key] = fault[key]
                self.rules[fault['id']] = (rule, now + fault['duration_s'])
                changing.append((fault, updates[update]))
            self.pending.remove(fault)
        if changing or expired:
            rules = [rule | {'until_ms': max(0, round(1000 * (ends - time.monotonic())))}
                     for rule, ends in self.rules.values()]
            receipt = configure_service(self.k, 'ostore', rules)
            for fault, observed in changing:
                self.write({'id': fault['id'], 'kind': fault['kind'], 'trigger_observed_ns': observed,
                            'applied_ns': receipt['end_ns'], 'admin': receipt})
            for name in expired:
                self.write({'id': 'clear-' + name, 'cleared_ns': receipt['end_ns'], 'admin': receipt})
    def write(self, entry):
        with self.log.open('a') as log:
            log.write(json.dumps(entry) + '\n')

    def completed(self):
        if self.pending:
            ids = [row['id'] for row in self.pending]
            raise RuntimeError(f'control fault triggers not observed: {ids}')
