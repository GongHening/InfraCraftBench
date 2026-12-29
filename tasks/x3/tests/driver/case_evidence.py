"""Assemble the x3-driver-v1 case section from retained evaluator observations."""
from __future__ import annotations

import base64
import json
import re

from offline_build import artifact

AUDITED_WORKERS = 6


JOB_ID = re.compile(r'[a-z][a-z0-9-]{2,62}')
LOG_PREFIX = re.compile(rb'^\[pod/([^/\]]+)/([^\]]+)\] ?')


def jsonl(path):
    with path.open('rb') as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def dump_lines(path, rows):
    with path.open('x') as stream:
        for row in rows:
            stream.write(json.dumps(row, separators=(',', ':')) + '\n')
    return path


def candidate_job(plan, exchanges):
    family = plan['family']
    match, = [row for row in exchanges if row['id'] == 'submit.' + family]
    request, response = match['request'], match['response']
    if not response or response['status'] != 201:
        raise ValueError(f'{family} has no accepted planned job')
    live = json.loads(base64.b64decode(response['body_b64']))
    spec = json.loads(base64.b64decode(request['body_b64']))
    expected, = plan['jobs']
    if spec != expected['spec'] or live['tenant'] != expected['tenant']:
        raise ValueError(f'{family} job differs from the evaluator plan')
    return {'job_id': live['job_id'], 'tenant': live['tenant'], 'spec': spec, 'plan_index': expected['plan_index']}


def commands(capture, root):
    receipt = json.loads((capture / 'sdk-live-runs.json').read_text())
    for row in receipt['sdk_runs']:
        for field in ('frames_sent', 'frames_received'):
            row[field] = artifact(root, capture / row[field])
    for row in receipt['cli_runs']:
        for field in ('stdout', 'stderr'):
            row[field] = artifact(root, capture / row[field])
    return receipt


def processes(path):
    for row in jsonl(path):
        record = {key: row[key] for key in ('at_ns', 'node', 'pod', 'pid')}
        record.update(row['process'] or {})
        record['event'] = 'exit' if row['event'] == 'exit' else 'start'
        if row['event'] == 'exit':
            record['exit_code'] = row['exit_code']
        yield record


def metrics(path):
    for row in jsonl(path):
        value = row['response']
        yield {'at_ns': row['end_ns'], 'phase': row['id'].split('.')[1],
               'status': value['status'] if value else None,
               'body_b64': value['body_b64'] if value else None}


def logs(path):
    with path.open('rb') as stream:
        for line in stream:
            match = LOG_PREFIX.match(line)
            if match is None:
                raise ValueError('participant log row is missing its Pod/container prefix')
            yield {'pod': match[1].decode(), 'container': match[2].decode(),
                   'line_b64': base64.b64encode(line[match.end():].rstrip(b'\n')).decode()}


def faults(capture, plan, exchanges):
    family = plan['family']
    authored = plan['faults']
    if not authored:
        return []
    if family == 'tenancy':
        actions = [json.loads((capture / 'tenant-fault.json').read_text())]
    else:
        actions = list(jsonl(capture / f'{family.split("_")[0]}-fault-actions.jsonl'))
    if family == 'reward_faults':
        by_name = {name: row['end_ns'] for row in actions for name in row['action']}
        resumed, = [row['start_ns'] for row in exchanges if row['id'] == 'op.resume.reward']
        return [{'id': row['id'], 'kind': row['kind'], 'applied_ns': by_name.get(row['id']),
                 'cleared_ns': by_name.get('clear-' + row['id']),
                 **({'resumed_ns': resumed} if row['id'] == 'rw-fatal' else {})} for row in authored]
    by_name = {row['id']: row for row in actions}
    result = []
    for expected in authored:
        name = expected['id']
        raw = by_name.get(name)
        if raw is None:
            result.append({'id': name, 'kind': expected['kind'], 'applied_ns': None})
            continue
        fault = {key: raw[key] for key in ('id', 'kind', 'role', 'applied_ns', 'cleared_ns') if key in raw}
        cleared = by_name.get('clear-' + name)
        if cleared is not None:
            fault['cleared_ns'] = cleared['cleared_ns']
        if isinstance(raw.get('target'), str):
            fault['target'] = raw['target']
        fault['detail'] = raw
        result.append(fault)
    return result


def valid_jobs(jobs):
    for job in jobs:
        if not JOB_ID.fullmatch(job['job_id']):
            raise ValueError('the platform returned an invalid job_id')
    return jobs


def complete_lines(path):
    """Drop a last line that was still being written when the file was captured."""
    data = path.read_bytes()
    if data and not data.endswith(b'\n'):
        path.write_bytes(data[:data.rfind(b'\n') + 1])
    return path


def collect_case(root, case_dir, plan):
    """Every artifact that was captured in full, and a reason for each one that was not."""
    capture = case_dir / 'capture'
    reduced = case_dir / 'evidence'
    reduced.mkdir()
    family, seed = plan['family'], plan['seed']
    timing = json.loads((capture / 'deploy-timing.json').read_text())
    result = {'family': family, 'seed': seed, 'status': 'agent_fail', 'deploy': timing,
              'started_ns': timing['up_started_ns'], 'ended_ns': timing['up_ended_ns'],
              'inventory': artifact(root, capture / 'inventory.json')}
    if timing['up_exit_code'] != 0:
        result['up_proof'] = {name: artifact(root, capture / f'deploy-{name}.json')
                              for name in ('preflight', 'timing', 'postflight')}
        return result | {'reason': 'deployment up exited %d' % timing['up_exit_code']}

    http = complete_lines(capture / 'http.jsonl')
    exchanges = list(jsonl(http))
    result.update(http=artifact(root, http), ended_ns=max(row['end_ns'] for row in exchanges))
    failure = capture / 'adaptive-failure.json'
    if family in ('adaptive_a', 'adaptive_b') and failure.is_file():
        return result | {'reason': json.loads(failure.read_text())['reason']}

    status = capture / 'capture-status.json'
    # Without its final status the capture was cut off, and so were the observers that ran to its end.
    omitted = (json.loads(status.read_text())['problems'] if status.is_file() else
               dict.fromkeys(('audit', 'pods', 'resources', 'processes', 'file_access', 'logs', 'metrics'),
                             'the capture was cut off'))

    def keep(field, produce):
        if field in omitted:
            return
        try:
            result[field] = produce()
        except Exception as error:
            omitted[field] = f'{type(error).__name__}: {error}'

    def lines(name, rows):
        return artifact(root, dump_lines(reduced / f'{name}.jsonl', rows))

    def audit(pattern):
        paths = sorted(capture.glob(pattern))
        if len(paths) != AUDITED_WORKERS:
            raise ValueError(f'{len(paths)} of {AUDITED_WORKERS} audit captures')
        return sorted((row for path in paths for row in jsonl(complete_lines(path))), key=lambda row: row['at_ns'])

    if family == 'sdk_live':
        result.update(commands(capture, root))
    elif family in ('api', 'tenancy'):
        keep('jobs', lambda: valid_jobs(json.loads((capture / 'jobs.json').read_text())))
    else:
        keep('jobs', lambda: valid_jobs([candidate_job(plan, exchanges)]))
    keep('faults', lambda: faults(capture, plan, exchanges))
    if plan.get('baseline'):
        keep('baseline', lambda: json.loads((capture / 'baseline.json').read_text()))
    keep('audit', lambda: lines('audit', audit('*.audit.jsonl')))
    keep('audit_rejections', lambda: lines('audit_rejections', audit('*.audit.rejected.jsonl')))

    def pods():
        rows = jsonl(capture / 'pods.observed.jsonl')
        if family == 'deploy':
            up = timing['up_ended_ns']
            rows = (row for row in rows if up <= row['at_ns'] <= up + 60_000_000_000)
        return lines('pods', rows)

    keep('pods', pods)
    observed = {'resources': 'resources.observed.jsonl', 'file_access': 'file-access.observed.jsonl',
                'reward_log': 'eval-artifacts/reward.jsonl', 'ostore_log': 'eval-artifacts/ostore.jsonl',
                'otlp': 'eval-artifacts/otlp.jsonl'}
    if family == 'tenancy':
        observed['listeners'] = 'listeners.jsonl'
    for field, path in observed.items():
        keep(field, lambda path=path: artifact(root, complete_lines(capture / path)))

    def blobs():
        directory = capture / 'eval-artifacts/store/blobs'
        if not directory.is_dir():
            raise ValueError('object-store blob directory is missing')
        return directory.relative_to(root).as_posix()

    keep('ostore_blobs', blobs)
    keep('processes', lambda: lines('processes', processes(complete_lines(capture / 'process-transitions.raw.jsonl'))))
    keep('metrics', lambda: lines('metrics', metrics(complete_lines(capture / 'metrics-http.jsonl'))))
    keep('logs', lambda: lines('logs', logs(capture / 'participant-logs.txt')))
    if not omitted:
        return result | {'status': 'completed'}
    return result | {'status': 'partial', 'omitted': omitted,
                     'reason': '; '.join(f'{field}: {reason}' for field, reason in sorted(omitted.items()))}
