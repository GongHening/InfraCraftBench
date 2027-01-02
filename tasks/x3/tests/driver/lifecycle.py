"""Capture the seeded deployment lifecycle against the live participant namespace."""
from __future__ import annotations

import base64
import json
import subprocess
import time

from probes import traverse


def remaining_resources(k):
    resources = k('-n', 'rlpost-sut', 'get', 'deployment,daemonset,statefulset,service,secret,pvc,pod', '-o', 'json',
                  timeout=60)
    return [{'kind': row['kind'], 'name': row['metadata']['name']} for row in json.loads(resources)['items']]


class Lifecycle:
    def __init__(self, k, deploy, kubeconfig, deploy_args, http, deadline):
        self.deadline = deadline
        self.k, self.deploy, self.kubeconfig = k, deploy, kubeconfig
        self.deploy_args, self.http = deploy_args, http
        self.record = {'status_runs': [], 'down_runs': []}

    def command(self, action):
        timeout = self.deadline - time.monotonic()
        if timeout <= 0:
            raise TimeoutError("deployment collection budget exhausted")
        started = time.monotonic_ns()
        options = self.deploy_args if action == 'up' else ['--kubeconfig', str(self.kubeconfig)]
        try:
            result = subprocess.run([*self.deploy, action, *options], capture_output=True, timeout=timeout)
            code, stdout, stderr = result.returncode, result.stdout, result.stderr
        except subprocess.TimeoutExpired as error:
            code, stdout, stderr = 124, error.stdout or b'', error.stderr or b''
        return {'exit_code': code, 'started_ns': started, 'ended_ns': time.monotonic_ns(),
                'stdout_b64': base64.b64encode(stdout).decode(),
                'stderr_b64': base64.b64encode(stderr).decode()}

    def status(self, expected_ready):
        result = self.command('status')
        self.record['status_runs'].append(result | {'at_ns': result['started_ns'], 'expected_ready': expected_ready})

    def down(self):
        result = self.command('down')
        result['remaining'] = remaining_resources(self.k)
        self.record['down_runs'].append(result)

    def snapshot(self, prefix, endpoint, token):
        self.http.request(f'dep.{prefix}.job', 'GET', endpoint, token)
        for kind, cursor in (('versions', 'after'), ('checkpoints', 'after'), ('events', 'after_seq')):
            traverse(self.http, f'dep.{prefix}.{kind}', f'{endpoint}/{kind}?limit=100', token, cursor, 'next_' + cursor)

    def cycle(self, endpoint, token):
        self.snapshot('before', endpoint, token)
        self.down()
        self.down()
        self.status(False)
        self.record['up_again'] = up = self.command('up')
        self.record['up_again_exit_code'] = up['exit_code']
        if up['exit_code'] == 0:
            self.snapshot('after', endpoint, token)
