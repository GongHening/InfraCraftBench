"""Apply the seeded all-Pod kill, teardown and operator actions to one job."""
from __future__ import annotations

import json
import time

from pod_faults import kill_pods, update_markers


class RestartFaults:
    def __init__(self, k, case, out, cgroups, lifecycle, http, token):
        self.k, self.out, self.cgroups = k, out, cgroups
        self.lifecycle, self.http, self.token = lifecycle, http, token
        self.pending = list(case['faults'])

    def cancel_resume(self, job, cancels, deadline):
        endpoint = '/v1/jobs/' + job
        for index in range(cancels):
            status, _ = self.http.request(f'op.cancel.{index}', 'POST', endpoint + '/cancel', self.token, {})
            if status != 200:
                raise RuntimeError(f'restart cancel {index} returned {status}')
        index = 0
        while time.monotonic() < deadline:
            status, body = self.http.request(f'poll.{job}.restart-cancel.{index}', 'GET', endpoint, self.token)
            if status == 200 and body['state'] == 'CANCELLED':
                status, _ = self.http.request('op.resume.0', 'POST', endpoint + '/resume', self.token, {})
                if status != 200:
                    raise RuntimeError(f'restart resume returned {status}')
                return
            time.sleep(1)
            index += 1
        raise TimeoutError('no CANCELLED job observation after the planned restart cancels')

    def watch(self, job, stopped, deadline):
        path = self.out / 'x3-trainer.audit.jsonl'
        log = self.out / 'restart-fault-actions.jsonl'
        while self.pending and not stopped.is_set() and time.monotonic() < deadline:
            updates = update_markers(path, job)
            fault = self.pending[0]
            update = fault['trigger']['update']
            if update not in updates:
                stopped.wait(0.1)
                continue
            receipt = {'id': fault['id'], 'kind': fault['kind'], 'trigger_observed_ns': updates[update]}
            if fault['kind'] == 'kill_pods':
                receipt.update(kill_pods(self.k, self.cgroups, fault['kind'], 'all'))
            elif fault['kind'] == 'down_up':
                receipt['down'] = self.lifecycle.command('down')
                receipt['applied_ns'] = receipt['down']['started_ns']
                if receipt['down']['exit_code'] == 0:
                    receipt['up'] = self.lifecycle.command('up')
                    receipt['cleared_ns'] = receipt['up']['ended_ns']
            elif fault['kind'] == 'cancel_resume':
                receipt['applied_ns'] = time.monotonic_ns()
                self.cancel_resume(job, fault['cancels'], deadline)
                receipt['cleared_ns'] = time.monotonic_ns()
            else:
                raise ValueError(f'unknown restart action {fault["kind"]}')
            with log.open('a') as stream:
                stream.write(json.dumps(receipt) + '\n')
            if fault['kind'] == 'down_up' and (receipt.get('up') or {}).get('exit_code') != 0:
                raise RuntimeError('restart down/up did not complete successfully')
            self.pending.pop(0)
