"""Verify incomplete runs against the trusted driver artifacts, never submission logs."""
import hashlib
import re

from matrix_config import DEPLOYMENT_CASE
from evidence import Evidence, validate_schema
from model import Incomplete, InfraError, strict_json


def proof(out, profile, native, checks):
    try:
        return _verify(out, profile, native, checks)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError, Incomplete, InfraError):
        return None


def _verify(out, profile, native, checks):
    if (out / 'reference-source.json').exists() or native.get('status') != 'FAIL':
        return None
    root = out / 'native'
    request = strict_json((root / 'driver-request.json').read_bytes())
    envelope = strict_json((root / 'evidence/evidence.json').read_bytes())
    validate_schema(envelope)
    bundle = Evidence(root / 'evidence', envelope, request)
    if (native['source_sha256'] != request['submission_sha256']
            or hashlib.sha256((root / 'plan.json').read_bytes()).hexdigest() != request['plan_sha256']
            or hashlib.sha256((out / 'runtime-lock.json').read_bytes()).hexdigest()
            != envelope['environment']['runtime_lock_sha256']):
        return None
    rows = {row['id']: row for row in checks}
    if (len(rows) != len(checks) or len(checks) != len(native['checks'])
            or set(rows) != {row['id'] for row in native['checks']}):
        return None

    def failed(check, seed):
        row = rows[check]
        return (row.get('gate') is True and row.get('status') == 'FAIL'
                and any(obs.get('seed') == seed and obs.get('status') == 'FAIL' for obs in row['seeds']))

    build = envelope['build']
    code = build['exit_code']
    base = ['native/evidence/evidence.json', 'native/plan.json', 'runtime-lock.json']
    if (native['stage']['driver'] == 'build_failed' and failed('X3-BLD-001', 0)
            and type(code) is int and 1 <= code < 125 and build['duration_s'] > 0):
        trace = 'native/evidence/build/build-network.strace'
        if build['trace']['path'] != 'build/build-network.strace':
            return None
        if not re.search(rb'^(?:[0-9]+\s+)?exit_group\(' + str(code).encode() + rb'\)',
                         bundle.bytes(build['trace']), re.MULTILINE):
            return None
        return {'check': 'X3-BLD-001', 'reason': f'Offline build.sh all exited {code}, confirmed by strace',
                'evidence': [*base, trace]}
    if code != 0 or native['stage']['driver'] != 'ok' or rows['X3-BLD-001']['status'] != 'PASS':
        return None
    for seed in profile['seeds']:
        if not failed('X3-DEP-001', seed):
            continue
        case = bundle.case(DEPLOYMENT_CASE, seed, completed=False)
        if case.get('case_id') != case.key or not case.deployment_failed():
            continue
        refs = case['up_proof']
        paths = ['native/evidence/' + refs[stage]['path'] for stage in ('preflight', 'timing', 'postflight')]
        code = case['deploy']['up_exit_code']
        return {'check': 'X3-DEP-001',
                'reason': f'{case.key} deploy.sh up exited {code} with healthy API, nodes and scoped RBAC before and after',
                'evidence': [*base, *paths]}
