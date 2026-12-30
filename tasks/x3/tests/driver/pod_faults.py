"""Set the fault rules of the evaluator services and kill participant Pods in the dedicated X3 guest."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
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


def running_pods(k, cgroups, role):
    """[(name, node, cgroup)] of the live participant Pods on these nodes."""
    pods = json.loads(k('-n', 'rlpost-sut', 'get', 'pods', '-o', 'json'))['items']
    selected = [pod for pod in pods if pod['spec'].get('nodeName') in cgroups and pod['status']['phase'] == 'Running']
    if not selected:
        raise RuntimeError(f'no live participant Pod found for the X3 {role} fault')
    targets = []
    for pod in selected:
        node = pod['spec']['nodeName']
        cgroup = cgroups[node]
        uid = pod['metadata']['uid'].replace('-', '_')
        paths = find_pod_slices(cgroup, uid)
        if len(paths) != 1 or not paths[0].resolve().is_relative_to(cgroup.resolve()):
            raise RuntimeError('could not identify the unique participant Pod cgroup')
        if not any(read_pids(path) for path in procs_files(paths[0])):
            raise RuntimeError('a participant Pod has no live process')
        targets.append((pod['metadata']['name'], node, paths[0]))
    return targets


def find_targets(k, cgroups, role):
    # A Pod between two containers, or one just replaced, has no single live cgroup yet.
    for attempt in range(10):
        try:
            return running_pods(k, cgroups, role)
        except (RuntimeError, subprocess.CalledProcessError):
            if attempt == 9:
                raise
            time.sleep(1)


def kill_targets(targets, kind, role):
    """Kill all of these Pods at the same moment and return once their processes are gone."""
    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        killed = pool.map(lambda target: kill_scope(target[0], target[2]) | {'node': target[1]}, targets)
        observations = list(killed)
    return {'kind': kind, 'role': role, 'applied_ns': min(row['applied_ns'] for row in observations),
            'target': observations}


def kill_control(k, cgroup, kind):
    return kill_targets(find_targets(k, {'x3-control': cgroup}, 'control'), kind, 'control')
