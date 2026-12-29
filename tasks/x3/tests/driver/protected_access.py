"""Retain kernel file-open and audit-socket observations for the owned X3 pods."""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import secrets
import subprocess
import time

from cgroups import CGROUPS
from proc_events import POD_SCOPE


class ProtectedAccess:
    def __init__(self, tool, output, scopes=None):
        self.tool = tool
        self.output = output
        self.raw = output / 'native-access.raw.jsonl'
        self.scopes = scopes

    def __enter__(self):
        script = Path(__file__).with_name('protected_access.bt')
        env = dict(os.environ)
        if self.scopes:
            owned = [path.stat().st_ino for path in self.scopes.values()]
            matches = lambda group: ' || '.join(f'{group}->id == {value}' for value in owned)
            predicate = ('$owned = (uint64)0;\n'
                         '    if ($parent && $parent->parent) {\n'
                         '        $scope = $parent->parent;\n'
                         f'        $owned = {matches("$scope")};\n'
                         '        if (!$owned && $scope->parent) {\n'
                         '            $qos_root = $scope->parent;\n'
                         f'            $owned = {matches("$qos_root")};\n'
                         '        }\n'
                         '    }')
            script_path = self.output / 'native-access.bt'
            script_path.write_text(script.read_text().replace('$owned = 1;', predicate))
            script = script_path
        image = os.environ.get('CB_X3_BPFTRACE_IMAGE')
        if image:
            self.container = 'cbx3-bpf-' + secrets.token_hex(8)
            command = ['docker', 'run', '--rm', '--name', self.container, '--network=none', '--pid=host',
                       '--privileged', '--mount', 'type=bind,src=/sys,dst=/sys,readonly',
                       '--mount', f'type=bind,src={script},dst=/probe.bt,readonly',
                       '-e', 'BPFTRACE_MAX_STRLEN=512', image, '-q', '-B', 'line', '-f', 'json', '/probe.bt']
            env['CB_X3_DOCKER_ROLE'] = 'kernel-observer'
        else:
            self.container = None
            env.update(LD_LIBRARY_PATH=str(self.tool / 'usr/lib/x86_64-linux-gnu'), BPFTRACE_MAX_STRLEN='512')
            command = [str(self.tool / 'usr/bin/bpftrace'), '-q', '-B', 'line', '-f', 'json', str(script)]
        with self.raw.open('xb') as stdout, (self.output / 'native-access.stderr').open('xb') as stderr:
            self.process = subprocess.Popen(
                command,
                env=env, stdout=stdout, stderr=stderr,
            )
        try:
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                if self.process.poll() is not None:
                    raise RuntimeError('kernel file-access observer exited during startup')
                if any(row == 'ready' for row in trace_rows(self.raw)):
                    return self
                time.sleep(0.1)
            raise TimeoutError('kernel file-access observer did not become ready')
        except BaseException:
            self.stop()
            raise

    def stop(self):
        if self.process.poll() is None:
            if self.container:
                subprocess.run(['docker', 'kill', '--signal=INT', self.container], check=False,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            else:
                self.process.send_signal(signal.SIGINT)
        try:
            return self.process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            if self.container:
                subprocess.run(['docker', 'rm', '-f', self.container], check=False, timeout=5)
            self.process.kill()
            self.process.wait(timeout=5)
            raise

    def __exit__(self, exc_type, *_):
        code = self.stop()
        if exc_type is None and (code != 0 or (self.output / 'native-access.stderr').stat().st_size):
            raise RuntimeError('kernel file-access observer reported a lost or unavailable stream')


def trace_rows(path):
    with path.open('rb') as stream:
        for line in stream:
            if line.strip() and line.endswith(b'\n'):
                row = json.loads(line)
                if row['type'] == 'printf':
                    yield row['data'].removesuffix('\n')


def observed_accesses(raw, cgroups, pods, transitions, inventory, approved, until):
    """Accesses up to the end of the process observation; a later one could not be attributed."""
    roots = {f'unified:/{path.relative_to(CGROUPS)}/': node for node, path in cgroups.items()}
    mounts = tuple(inventory['mounts'][key] for key in ('app', 'dataset', 'workload', 'runtime_lock'))
    processes = {}
    for row in transitions:
        processes.setdefault((row['node'], row['pid']), []).append(row)
    for row in trace_rows(raw):
        if row == 'ready':
            continue
        mode, timestamp, pid, cgroup, flags, scope, path = row.split('\t', 6)
        node = next((name for root, name in roots.items() if scope.startswith(root)), None)
        if node is None:
            continue
        pod_uid = next((match[1].replace('_', '-') for part in scope.split('/') if (match := POD_SCOPE.search(part))), None)
        if pod_uid not in pods:
            continue
        when, pid, flags = int(timestamp), int(pid), int(flags)
        if when > until:
            continue
        if mode == 'open':
            mode = 'write' if flags & (os.O_ACCMODE | os.O_CREAT | os.O_TRUNC) else 'read'
            allowed = mode == 'read' and any(path == base or path.startswith(base + '/') for base in mounts)
        elif mode == 'connect':
            prior = [row for row in processes.get((node, pid), ()) if row['at_ns'] <= when]
            latest = max(prior, key=lambda row: row['at_ns'], default=None)
            if latest is None or latest['process'] is None:
                raise RuntimeError('audit socket connection has no kernel process identity')
            metadata = latest['process']
            allowed = (latest['event'] != 'exit' and metadata['script'] in approved['scripts']
                       and metadata['exe'] in approved['interpreters'])
        else:
            raise ValueError(f'unknown kernel file-access event {mode!r}')
        yield {'at_ns': when, 'pid': pid, 'node': node, 'pod': pods[pod_uid], 'path': path,
               'mode': mode, 'allowed': allowed, 'cgroup_id': int(cgroup), 'flags': flags}
