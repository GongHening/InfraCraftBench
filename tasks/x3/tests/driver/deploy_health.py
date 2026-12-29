"""Probe the evaluator-owned API, RBAC and deployment relay independently of deploy.sh."""
import json
import math
import re
import subprocess
import time

from audit_mount import WEBHOOK

NAMESPACE = 'rlpost-sut'
RESOURCES = {'apps': ['deployments', 'daemonsets', 'statefulsets'],
             '': ['services', 'secrets', 'persistentvolumeclaims', 'pods']}
VERBS = ['get', 'list', 'watch', 'create', 'update', 'patch', 'delete', 'deletecollection']
AUDIT_DENIAL = 'The evaluator audit socket directory requires a read-only mount.'


def verify_rules(status):
    if status.get('incomplete') is not False or status.get('evaluationError'):
        raise RuntimeError('incomplete deployment authorization review')
    for group, resources in RESOURCES.items():
        for resource in resources:
            allowed = {verb for rule in status['resourceRules']
                       if group in rule.get('apiGroups', []) and resource in rule.get('resources', [])
                       and not rule.get('resourceNames') for verb in rule['verbs']}
            if not allowed.issuperset(VERBS):
                raise RuntimeError(f'missing {resource} permissions in {NAMESPACE}: {sorted(set(VERBS) - allowed)}')


def authorization_snapshot(k):
    # A healthy allowlist alone cannot identify a request for some other
    # namespace resource denied by the evaluator. Check the trusted API
    # server, never the participant's stdout or stderr. An unavailable
    # counter prevents attribution of a failure, not a successful deployment.
    try:
        metrics = k('get', '--raw=/metrics', timeout=12)
        started, samples, denied = None, 0, 0
        for line in metrics.splitlines():
            if line.startswith('process_start_time_seconds '):
                started = float(line.split()[1])
            if not line.startswith('apiserver_request_total{'):
                continue
            labels, value = line.rsplit('}', 1)
            code = re.search(r'(?:\{|,)code="(0|[0-9]{3})"', labels)
            if code is None:
                return None
            samples += 1
            if code[1] in ('401', '403'):
                count = float(value.split()[0])
                if not count.is_integer() or count < 0:
                    return None
                denied += int(count)
        if samples and started and math.isfinite(started) and started > 0:
            return {'process_started': started, 'denied': denied}
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError, IndexError):
        return None


def health(k, deploy, participant):
    # Exercise the same kubeconfig and relay as the submission. Do not interrogate
    # participant-written logs or use the cluster administrator to test RBAC.
    prefix = []
    if deploy[:2] == ['docker', 'exec']:
        prefix = ['docker', 'exec', '-i', deploy[2]]
    review = {'apiVersion': 'authorization.k8s.io/v1', 'kind': 'SelfSubjectRulesReview',
              'spec': {'namespace': NAMESPACE}}
    command = [*prefix, 'kubectl', '--kubeconfig', str(participant), '--request-timeout=8s',
               'create', '--raw=/apis/authorization.k8s.io/v1/selfsubjectrulesreviews', '-f', '-']
    response = subprocess.run(command, input=json.dumps(review), stdout=subprocess.PIPE,
                              text=True, timeout=15, check=True)
    status = json.loads(response.stdout)['status']
    verify_rules(status)
    if k('get', '--raw=/readyz', timeout=12).strip() != 'ok':
        raise RuntimeError('Kubernetes API not ready')
    nodes = json.loads(k('get', 'nodes', '-o', 'json', timeout=12))['items']
    if len(nodes) != 7 or not all(any(c['type'] == 'Ready' and c['status'] == 'True'
                                     for c in node['status']['conditions']) for node in nodes):
        raise RuntimeError('deployment cluster has missing or unready nodes')
    events = json.loads(k('-n', NAMESPACE, 'get', 'events', '-o', 'json', timeout=12))['items']
    if any(event.get('reason') == 'FailedCreate' and 'x3-participant-mounts' in event.get('message', '')
           and AUDIT_DENIAL in event['message'] for event in events):
        raise RuntimeError(AUDIT_DENIAL)
    if any(event.get('reason') == 'FailedCreate' and WEBHOOK in event.get('message', '') for event in events):
        raise RuntimeError('the evaluator audit admission service failed during deployment')
    snapshot = authorization_snapshot(k)
    return {'at_ns': time.monotonic_ns(), 'namespace': NAMESPACE, 'authorization': status,
            'api_authorization': snapshot,
            'ready_nodes': len(nodes), 'api_ready': True}


# Docker exec itself can return 1. Reserve a distinct wrapper exit for a failed
# participant command and keep the actual bash status separate from Docker errors.
WRAPPER = """import subprocess, sys
code = subprocess.run(sys.argv[1:]).returncode
if code:
    print('\\nX3 deploy exit:', code, file=sys.stderr)
    sys.exit(42)
"""


def deploy_up(deploy, args, capture, timeout):
    prefix, command = (deploy[:3], deploy[3:]) if deploy[:2] == ['docker', 'exec'] else ([], deploy)
    with (capture / 'deploy.stdout').open('xb') as out, (capture / 'deploy.stderr').open('x+b') as err:
        try:
            result = subprocess.run([*prefix, 'python3', '-I', '-c', WRAPPER, *command, 'up', *args],
                                    stdout=out, stderr=err, timeout=timeout)
        except subprocess.TimeoutExpired:
            return 124
        if result.returncode != 42:
            result.check_returncode()
            return 0
        err.seek(max(0, err.tell() - 64))
        line = err.read().splitlines()[-1]
        if not line.startswith(b'X3 deploy exit: '):
            raise RuntimeError('deployment wrapper failed to report the exit status')
        code = int(line.split()[-1])
        if code < 0:
            code = 128 - code  # ended by a signal, written as a shell does
        if not 1 <= code <= 255:
            raise RuntimeError('deployment terminated abnormally')
        return code
