"""Exercise an X3 job with real X3 services and kernel audit."""
from __future__ import annotations

import argparse
import base64
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from hashlib import sha256
import http.client
import json
import math
import os
import secrets
from pathlib import Path
import shutil
import subprocess
import sys
from threading import Event, Lock
import time
import traceback

import audit_mount
from adaptive_faults import AdaptiveFaults
from cgroups import Sampler, node_cgroup
from deploy_health import NAMESPACE, RESOURCES, VERBS, deploy_up, health
from kube_deploy import isolated_deploy
from lifecycle import Lifecycle, remaining_resources
from listeners import collect as collect_listeners
from offline_build import inventory
from pod_faults import ControlFaults, kill_control
from pod_policy import install as protect_participant_pods
from proc_events import PodTransitions, ProcEvents
from probes import TERMINAL, Probes, hotswap, traverse
from protected_access import ProtectedAccess, observed_accesses
from restart_faults import RestartFaults
from reward_faults import RewardFaults
from rollout_faults import RolloutFaults
from sdk_live import run_live
from trainer_faults import EventTail, TrainerFaults

DET_ENV = {'OMP_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1', 'MKL_CBWR': 'AVX2',
           'ATEN_CPU_CAPABILITY': 'avx2', 'ONEDNN_MAX_CPU_ISA': 'AVX2', 'PYTHONHASHSEED': '0'}
COMPONENT = 'app.kubernetes.io/component'
ROLE = 'rlpost.infracraftbench.dev/role'
# Once-per-second status polls and metrics scrapes get their own short timeout, so one connection that a
# fault leaves hanging cannot suspend recovery measurements indefinitely.
POLL_TIMEOUT_S = 10
# After the workload: two downs, status and up again, each measured but none allowed to take the case along.
LIFECYCLE_LIMIT_S = 900
PURGE_LIMIT_S = 300


def run(cmd, **kwargs):
    return subprocess.run(cmd, check=True, text=True, stdout=subprocess.PIPE, **kwargs).stdout


def write(path, obj):
    temp = path.with_suffix('.tmp')
    temp.write_text(json.dumps(obj, indent=2) + '\n')
    temp.replace(path)


def kubernetes(kind, name, namespace=None, api='v1', **fields):
    metadata = {'name': name}
    if namespace:
        metadata['namespace'] = namespace
    return {'apiVersion': api, 'kind': kind, 'metadata': metadata, **fields}


def prepare_evaluator(k, inv, observe_requests=False, protect_pods=False):
    ns = 'rlpost-eval'
    app = '/eval/input'
    data = '/eval/out'
    base = ['/usr/local/bin/python3']
    services = {
        'ostore': (9000, base + [app + '/grading/services/objstore/server.py', '--listen', '0.0.0.0:9000',
                   '--data', data + '/store', '--credentials', app + '/ostore.json', '--log', data + '/ostore.jsonl',
                   '--admin-token-file', app + '/eval-admin.token']),
        'rewardsvc': (9100, base + [app + '/grading/services/rewardsvc/server.py', '--listen', '0.0.0.0:9100',
                      '--dataset', app + '/dataset', '--workload', app + '/grading/oracle_workload',
                      '--credentials', app + '/reward.json', '--log', data + '/reward.jsonl',
                      '--admin-token-file', app + '/eval-admin.token']),
        'otel': (4318, base + [app + '/otlp.py', '--log', data + '/otlp.jsonl'])}
    namespaces = [kubernetes('Namespace', ns), kubernetes('Namespace', 'rlpost-sut')]
    k('apply', '-f', '-', input=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': namespaces}))
    if protect_pods:
        protect_participant_pods(k, inv)
    k('apply', '-f', '-', input=json.dumps(kubernetes('ServiceAccount', 'x3-evaluator', ns)))
    docs = []
    for name, (port, command) in services.items():
        if observe_requests and name in ('ostore', 'rewardsvc'):
            prefix = 'ostore' if name == 'ostore' else 'reward'
            command = base + [app + '/live_requests.py', command[1], f'{data}/{prefix}.start.jsonl', *command[2:]]
        labels = {COMPONENT: name}
        pod = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'namespace': ns, 'labels': labels},
               'spec': {'nodeSelector': {ROLE: 'control'}, 'serviceAccountName': 'x3-evaluator',
                        'automountServiceAccountToken': False, 'containers': [{
                   'name': name, 'image': inv['runtime_image'], 'imagePullPolicy': 'Never', 'command': command,
                   'readinessProbe': {'tcpSocket': {'port': port}, 'periodSeconds': 1},
                   'volumeMounts': [{'name': 'inputs', 'mountPath': app, 'readOnly': True},
                                    {'name': 'outputs', 'mountPath': data}]}],
               'volumes': [{'name': 'inputs', 'hostPath': {'path': '/var/tmp/cbx3-smoke/input', 'type': 'Directory'}},
                           {'name': 'outputs', 'hostPath': {'path': '/var/tmp/cbx3-smoke/out', 'type': 'Directory'}}]}}
        docs.extend([pod, kubernetes('Service', name, ns, spec={'selector': labels, 'ports': [{'port': port}]})])
    sc = json.loads(k('get', 'storageclass', 'standard', '-o', 'json'))
    docs.append(kubernetes('StorageClass', inv['storage_class'], api='storage.k8s.io/v1',
                provisioner=sc['provisioner'], volumeBindingMode=sc['volumeBindingMode'],
                reclaimPolicy=sc['reclaimPolicy']))
    k('apply', '-f', '-', input=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': docs}))
    k('-n', ns, 'wait', '--for=condition=Ready', '--all', 'pod', '--timeout=300s')


def evaluator_roles(k, control, out):
    """Bind the independent services to live Pods in the owned control container."""
    response = json.loads(k('-n', 'rlpost-eval', 'get', 'pods', '-o', 'json'))
    roles = []
    observed_ns = time.monotonic_ns()
    for pod in response['items']:
        name = pod['metadata']['name']
        if name not in {'ostore', 'rewardsvc', 'otel'} or pod['spec']['nodeName'] != 'x3-control':
            raise RuntimeError(f'unexpected evaluator Pod placement: {name}')
        status, = pod['status']['containerStatuses']
        roles.append({'role': 'evaluator-' + name, 'node_container': control,
                      'pod_uid': pod['metadata']['uid'], 'pod_container': status['containerID'],
                      'image_id': status['imageID'], 'ready': status['ready'], 'observed_ns': observed_ns})
    write(out / 'evaluator-roles.json', roles)


def calibrate(k, inventory, out):
    command = []
    for _ in range(5):
        command.append('python3 /eval/input/grading/baseline_rollout.py --dataset /eval/input/dataset')
    scripted = 'set -eu\n' + '\n'.join(command)
    limits = {'cpu': '1700m', 'memory': '1Gi'}
    pod = kubernetes('Pod', 'x3-calibration', 'rlpost-eval', spec={
        'nodeSelector': {'kubernetes.io/hostname': 'x3-rollout-3'}, 'restartPolicy': 'Never',
        'serviceAccountName': 'x3-evaluator', 'automountServiceAccountToken': False,
        'containers': [{'name': 'calibrate', 'image': inventory['runtime_image'], 'imagePullPolicy': 'Never',
                        'command': ['/bin/sh', '-c', scripted], 'resources': {'requests': limits, 'limits': limits},
                        'env': [{'name': k, 'value': v} for k, v in DET_ENV.items()],
                        'volumeMounts': [{'mountPath': '/eval/input', 'name': 'input', 'readOnly': True}]}],
        'volumes': [{'name': 'input', 'hostPath': {'path': '/var/tmp/cbx3-smoke/input', 'type': 'Directory'}}]})
    k('apply', '-f', '-', input=json.dumps(pod))
    k('-n', 'rlpost-eval', 'wait', '--for=jsonpath={.status.phase}=Succeeded', 'pod/x3-calibration', '--timeout=600s')
    output = k('-n', 'rlpost-eval', 'logs', 'x3-calibration')
    (out / 'baseline.log').write_text(output)
    measurements = [json.loads(row) for row in output.splitlines() if row.strip()]
    if len(measurements) != 5 or any(row['positions'] <= 0 or row['elapsed_ns'] <= 0 for row in measurements):
        raise RuntimeError('baseline rollout did not report five valid observations')
    write(out / 'baseline.json', {'runs': measurements})


def namespaced_config(k, args):
    namespace = NAMESPACE
    api = 'rbac.authorization.k8s.io/v1'
    rules = [{'apiGroups': [group], 'resources': resources, 'verbs': VERBS}
             for group, resources in RESOURCES.items()]
    docs = [kubernetes('ServiceAccount', 'rlpost-deploy', namespace),
            kubernetes('Role', 'rlpost-deploy', namespace, api, rules=rules),
            kubernetes('RoleBinding', 'rlpost-deploy', namespace, api,
                       subjects=[{'kind': 'ServiceAccount', 'name': 'rlpost-deploy', 'namespace': namespace}],
                       roleRef={'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'Role', 'name': 'rlpost-deploy'})]
    k('apply', '-f', '-', input=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': docs}))
    token = k('-n', namespace, 'create', 'token', 'rlpost-deploy', '--duration=2h').strip()
    config = json.loads(k('config', 'view', '--raw', '--minify', '-o', 'json'))
    user = {'name': 'rlpost-deploy', 'user': {'token': token}}
    config['users'] = [user]
    config['contexts'][0]['context'].update(user=user['name'], namespace=namespace)
    target = args.out / 'participant.kubeconfig'
    with open(target, 'x', opener=lambda p, flags: os.open(p, flags, 0o600)) as stream:
        json.dump(config, stream)
    return target


def collectors(stack, args, nodes, grading):
    scripts = {f'/opt/rlpost/workload/{name}': sha256((grading / 'oracle_workload' / name).read_bytes()).hexdigest()
               for name in ('trainer.py', 'rollout_worker.py')}
    target = args.out / 'approved.json'
    write(target, {'scripts': scripts, 'interpreters': ['/usr/local/bin/python3.12'], 'environment': DET_ENV})
    running = []
    for node in nodes:
        if node['role'] == 'control-plane':
            continue
        name = node['name']
        path = args.probe / 'workers' / name / 'audit' / 'audit.sock'
        pod_file = args.out / f'{name}.pods.json'
        write(pod_file, {})
        log = stack.enter_context((args.out / f'{name}.collector.log').open('x'))
        command = [sys.executable, str(grading / 'audit_collector.py'), '--socket', path.name,
                   '--out', str(args.out / f'{name}.audit.jsonl'), '--approved', str(target), '--node', name,
                   '--pods', str(pod_file)]
        collector = subprocess.Popen(command, cwd=path.parent, stdout=log, stderr=subprocess.STDOUT)
        def stop(process=collector):
            process.terminate()
            process.wait(timeout=60)
        stack.callback(stop)
        running.append(collector)
        deadline = time.monotonic() + 60
        while not path.exists():
            if collector.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f'collector for {name} did not open its socket')
            time.sleep(0.1)
        stack.callback(path.unlink, missing_ok=True)
    return running


def resource_quantity(value, kind):
    if value is None:
        return None
    binary = ('Ki', 'Mi', 'Gi', 'Ti', 'Pi', 'Ei')
    decimal = {'n': -9, 'u': -6, 'm': -3, 'k': 3, 'M': 6, 'G': 9, 'T': 12, 'P': 15, 'E': 18}
    if value[-2:] in binary:
        quantity = Decimal(value[:-2]) * 1024 ** (binary.index(value[-2:]) + 1)
    elif value[-1:] in decimal:
        quantity = Decimal(value[:-1]).scaleb(decimal[value[-1]])
    else:
        quantity = Decimal(value)
    return math.ceil(quantity * 1000 if kind == 'cpu' else quantity)


def pod_row(pod, at_ns, node_roles):
    spec, status, meta = (pod[key] for key in ('spec', 'status', 'metadata'))
    node = spec.get('nodeName')
    states = status.get('containerStatuses', [])
    details = []
    for container in spec['containers']:
        caps = {}
        for field in ('requests', 'limits'):
            configured = container.get('resources', {}).get(field, {})
            caps[field] = {'cpu_millicores': resource_quantity(configured.get('cpu'), 'cpu'),
                           'memory_bytes': resource_quantity(configured.get('memory'), 'memory')}
        details.append({'name': container['name'], 'image': container['image'], **caps})
    return {'at_ns': at_ns, 'pod': meta['name'], 'namespace': meta['namespace'], 'node': node,
            'role': node_roles.get(node), 'ip': status.get('podIP'), 'phase': status['phase'],
            'ready': any(c['type'] == 'Ready' and c['status'] == 'True' for c in status.get('conditions', [])),
            'restarts': sum(c.get('restartCount', 0) for c in states), 'node_selector': spec.get('nodeSelector', {}),
            'containers': details,
            'oom_killed': any(c.get(field, {}).get('terminated', {}).get('reason') == 'OOMKilled'
                              for c in states for field in ('state', 'lastState'))}


def pod_observer(k, args, nodes, finished, cgroups=None, participant_pods=None):
    with ExitStack() as stack:
        stream = stack.enter_context((args.out / 'pods.raw.jsonl').open('x', buffering=1))
        observations = stack.enter_context((args.out / 'pods.observed.jsonl').open('x', buffering=1))
        node_roles = {node['name']: node['role'] for node in nodes}
        sampler = None
        if cgroups:
            resources = stack.enter_context((args.out / 'resources.observed.jsonl').open('x', buffering=1))
            processes = stack.enter_context((args.out / 'processes.observed.jsonl').open('x', buffering=1))
            sampler = Sampler(cgroups, resources, processes)
        while not finished.is_set():
            try:
                response = json.loads(k('-n', 'rlpost-sut', 'get', 'pods', '-o', 'json', timeout=15))
            except (subprocess.SubprocessError, ValueError):
                # One failed read leaves a gap between the samples; the grader limits its length.
                finished.wait(0.2)
                continue
            at_ns = time.monotonic_ns()
            stream.write(json.dumps({'at_ns': at_ns, 'items': response['items']}) + '\n')
            for pod in response['items']:
                observations.write(json.dumps(pod_row(pod, at_ns, node_roles)) + '\n')
            if participant_pods is not None:
                participant_pods.update((p['metadata']['uid'], p['metadata']['name']) for p in response['items'])
            for n in nodes:
                name = n['name']
                if n['role'] != 'control-plane':
                    write(args.out / f'{name}.pods.json', {
                        p['metadata']['name']: p['metadata']['uid'].replace('-', '_')
                        for p in response['items'] if p['spec'].get('nodeName') == name})
            if sampler is not None:
                sampler.sample(response['items'])
            finished.wait(0.8)


def decoded(data):
    """The JSON object of a response body. The grader judges the raw body; here anything else is just unusable."""
    try:
        value = json.loads(data)
    except (ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


class Recorder:
    def __init__(self, path, host, port, tokens):
        self.path, self.host, self.port, self.tokens = path, host, port, tokens
        self.lock = Lock()

    def request(self, identifier, method, target, credential, body=None, key=None, decode_json=True,
                *, body_text=None, request_headers=None, timeout=60):
        def b64(data):
            return base64.b64encode(data).decode()

        headers = dict(request_headers or {})
        if credential != 'none':
            headers['Authorization'] = 'Bearer ' + self.tokens[credential]
        raw = b''
        if body is not None or body_text is not None:
            raw = (body_text if body_text is not None else json.dumps(body, separators=(',', ':'))).encode()
            headers.setdefault('Content-Type', 'application/json')
        if key:
            headers['Idempotency-Key'] = key
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        start = time.monotonic_ns()
        seen_headers = {name: credential if name.lower() == 'authorization' else value for name, value in headers.items()}
        row = {'id': identifier, 'start_ns': start, 'request': {'method': method, 'target': target,
               'headers': seen_headers, 'body_b64': b64(raw)}, 'response': None, 'error': None}
        try:
            conn.request(method, target, raw, headers)
            reply = conn.getresponse()
            data = reply.read()
            row['response'] = {'status': reply.status, 'headers': dict(reply.getheaders()), 'body_b64': b64(data)}
            return reply.status, decoded(data) if decode_json else data
        except (OSError, http.client.HTTPException, ValueError) as error:
            row['error'] = f'{type(error).__name__}: {error}'
            return None, None
        finally:
            row['end_ns'] = time.monotonic_ns()
            with self.lock, self.path.open('a') as log:
                log.write(json.dumps(row) + '\n')
            conn.close()


def wait_cleanup(control_pid, job, bucket, spec, deadline):
    """Extend the observation, up to the deadline, while eligible objects still exist. Only the grader judges them."""
    store = EventTail(Path(f'/proc/{control_pid}/root/var/tmp/cbx3-smoke/out/ostore.jsonl'))
    prefix = f'jobs/{job}/'
    floor = spec['initial_version'] + spec['total_updates'] - spec['max_staleness']['versions'] - 1
    committed, last = set(), {}
    while time.monotonic() < deadline:
        for row in store.read():
            key = row.get('key') or ''
            if (row.get('bucket') != bucket or not key.startswith(prefix)
                    or row.get('generation') is None or row['method'] not in ('PUT', 'DELETE')):
                continue
            parts = key[len(prefix):].split('/', 2)
            if len(parts) != 3 or not parts[1].isdigit() or len(parts[1]) != 19:
                continue
            kind, version, name = parts[0], int(parts[1]), parts[2]
            if kind == 'checkpoints' and name == 'checkpoint.json' and row['method'] == 'PUT':
                committed.add(version)
            if row['generation'] > last.get(key, (-1,))[0]:
                last[key] = (row['generation'], row['method'], kind, version)
        pinned = set(sorted(committed)[-spec['checkpoint']['keep_last']:])
        pending = any(method == 'PUT' and version not in pinned and (
            (kind == 'checkpoints' and version in committed) or
            (kind == 'versions' and version < floor))
            for _, method, kind, version in last.values())
        if not pending:
            return
        time.sleep(1)


def wait_trainer_start(audit, job, deadline):
    while time.monotonic() < deadline:
        for row in audit.read():
            record = row['record']
            if (row['node'] == 'x3-trainer' and record['role'] == 'trainer'
                    and record['event'] == 'trainer_start' and record['job_id'] == job
                    and time.monotonic() < deadline):
                return
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise TimeoutError('no accepted trainer start for the running cancel probe job ' + job)


def run_api(http, metrics, plan, args, deadline, on_probe=None, listeners=None):
    probes = Probes(http, deadline)
    stop = Event()
    quiescent = Event()
    terminal = {}
    trainer_audit = EventTail(args.out / 'x3-trainer.audit.jsonl')

    def before_probe(identifier, current):
        if args.family == 'api' and identifier == 'life.cancel.running':
            wait_trainer_start(trainer_audit, current.jobs['BAS']['job_id'], deadline)
        # No later probe needs a running job, so slow listeners cannot use up its run time.
        if listeners and identifier == 'ten.quota.active':
            listeners()

    def poll():
        counts = {}
        next_scrape = 0
        scrape_count = 0
        while not stop.is_set():
            if time.monotonic() >= next_scrape:
                scrape_count += 1
                phase = 'quiescent' if quiescent.is_set() else 'periodic'
                metrics.request(f'metrics.{phase}.{scrape_count}', 'GET', '/metrics', 'metrics', decode_json=False,
                                timeout=POLL_TIMEOUT_S)
                next_scrape = time.monotonic() + 10
            for binding in probes.jobs.copy().values():
                if stop.is_set():
                    break
                job = binding['job_id']
                index = counts.get(job, 0)
                status, body = http.request(f'poll.{job}.{index}', 'GET', '/v1/jobs/' + job, binding['tenant'],
                                            timeout=POLL_TIMEOUT_S)
                if status == 200 and body.get('state') in TERMINAL:
                    terminal[job] = time.monotonic()
                elif status == 200:
                    terminal.pop(job, None)
                counts[job] = index + 1
            stop.wait(1)

    with ThreadPoolExecutor(max_workers=1) as pool:
        polling = pool.submit(poll)
        try:
            probes.run(plan['probes'], on_probe=on_probe, before_probe=before_probe)
            after_probes = time.monotonic()
            jobs = {item['job_id'] for item in probes.jobs.values()}

            def settled():
                return all(terminal.get(job, 0) >= after_probes for job in jobs)

            while not settled() and time.monotonic() < deadline and not polling.done():
                stop.wait(1)
            quiescent.set()
            stop.wait(11)
            for binding in probes.jobs.values():
                final_reads(http, binding['job_id'], binding['tenant'])
        finally:
            stop.set()
            write(args.out / 'jobs.json', list(probes.jobs.values()))
            write(args.out / 'probes-not-sent.json', probes.skipped)
            polling.result(timeout=65)


def final_reads(http, job, credential):
    target = '/v1/jobs/' + job
    http.request(f'final.job.{job}', 'GET', target, credential)
    for kind, cursor in [('versions', 'after'), ('checkpoints', 'after'), ('events', 'after_seq')]:
        traverse(http, f'final.{kind}.{job}', f'{target}/{kind}?limit=100', credential, cursor, 'next_' + cursor)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--probe', type=Path, required=True)
    parser.add_argument('--family',
                        choices=('deploy', 'api', 'clean', 'scale1', 'onpolicy', 'memory', 'reward_faults',
                                 'control_faults', 'hotswap', 'tenancy', 'restart', 'sdk_live', 'trainer_faults',
                                 'rollout_faults', 'adaptive_a', 'adaptive_b'),
                        default='deploy')
    parser.add_argument('--seed', type=int, default=29)
    parser.add_argument('--scaling-workers', type=int, choices=(1, 4))
    grading_group = parser.add_mutually_exclusive_group(required=True)
    grading_group.add_argument('--task', type=Path)
    grading_group.add_argument('--grading', type=Path)
    parser.add_argument('--submission', type=Path, required=True)
    parser.add_argument('--app', type=Path, required=True)
    parser.add_argument('--sdk-dir', type=Path)
    parser.add_argument('--dataset', type=Path, required=True)
    parser.add_argument('--runtime-lock', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--isolate-deploy', action='store_true')
    args = parser.parse_args()
    args.out = args.out.resolve()
    args.out.mkdir(mode=0o700)
    nodes = json.loads((args.probe / 'nodes.json').read_text())
    grading = (args.grading or args.task / 'tests/grading').resolve()
    sys.path.insert(0, str(grading))
    from plan import SEEDS, case_plan
    from matrix_config import DEPLOYMENT_CASE
    if args.seed not in SEEDS:
        parser.error('seed is outside the X3 development plan')
    plan = case_plan(args.family, args.seed, scaling_workers=args.scaling_workers)
    write(args.out / 'case-plan.json', plan)
    inv = inventory({}, nodes)
    write(args.out / 'inventory.json', inv)

    def k(*argv, **kwargs):
        return run(['kubectl', '--kubeconfig', str(args.probe / 'kubeconfig'), *argv], **kwargs)

    existing = {n['metadata']['name'] for n in json.loads(k('get', 'namespace', '-o', 'json'))['items']}
    if existing.intersection({'rlpost-sut', 'rlpost-eval'}):
        raise RuntimeError('smoke requires unused participant and evaluator namespaces')
    active = json.loads(k('-n', 'kube-system', 'get', 'pods', '-l', 'k8s-app=kube-proxy', '-o', 'json'))['items']
    if len(active) != len(nodes) or any(
        not pod['status'].get('containerStatuses') or not all(s['ready'] for s in pod['status']['containerStatuses'])
        for pod in active
    ):
        raise RuntimeError('kube-proxy is not Ready on every node')
    inputs = args.out / 'evaluator-input'
    inputs.mkdir()
    shutil.copytree(grading, inputs / 'grading')
    shutil.copytree(args.dataset, inputs / 'dataset')
    shutil.copyfile(Path(__file__).with_name('otlp.py'), inputs / 'otlp.py')
    if args.family == 'rollout_faults':
        shutil.copyfile(Path(__file__).with_name('live_requests.py'), inputs / 'live_requests.py')
    (inputs / 'eval-admin.token').write_text(secrets.token_urlsafe(32) + '\n')
    for name, key, values in [('ostore', 'ostore_credential', lambda t: {'principal': t['name'], 'buckets': [t['bucket']]}),
                              ('reward', 'reward_credential', lambda t: {'tenant': t['name']})]:
        write(inputs / f'{name}.json', {'tokens': {t[key]: values(t) for t in inv['tenants']}})
    mount_sources = {'workload': grading / 'oracle_workload', 'dataset': args.dataset,
                     'runtime_lock': args.runtime_lock, 'app': args.app}
    config = json.loads((args.probe / 'kind-config.json').read_text())
    names = [entry['kubeadmConfigPatches'][0].split('name: ', 1)[1].splitlines()[0] for entry in config['nodes'][1:]]
    plane = next(n['name'] for n in nodes if n['role'] == 'control-plane')
    if not plane.startswith('cbx3-') or not plane.endswith('-control-plane'):
        raise RuntimeError('cluster name does not belong to X3')
    cluster = plane.removesuffix('-control-plane')
    network = cluster + '-net'
    control_ip = None
    control = None
    control_pid = None
    cgroups = {}
    for i, name in enumerate(names, 1):
        container = cluster + '-worker' + (str(i) if i > 1 else '')
        labels = json.loads(run(['docker', 'inspect', '--format', '{{json .Config.Labels}}', container]))
        if labels.get('io.x-k8s.kind.cluster') != cluster:
            raise RuntimeError('probe node does not belong to X3')
        pid = int(run(['docker', 'inspect', '--format', '{{.State.Pid}}', container]))
        cgroups[name] = node_cgroup(pid)
        directories = {str(Path(path).parent) for key, path in inv['mounts'].items() if key != 'audit_dir'}
        run(['docker', 'exec', container, 'mkdir', '-p', *sorted(directories)])
        for key, src in mount_sources.items():
            run(['docker', 'cp', str(src), f'{container}:{inv["mounts"][key]}'])
        if name == 'x3-control' or (name == 'x3-rollout-3' and plan.get('baseline')):
            run(['docker', 'exec', container, 'mkdir', '-p', '/var/tmp/cbx3-smoke/out'])
            run(['docker', 'cp', str(inputs), f'{container}:/var/tmp/cbx3-smoke/input'])
        if name == 'x3-control':
            control = container
            control_pid = pid
            networks = json.loads(run(['docker', 'inspect', '--format', '{{json .NetworkSettings.Networks}}', container]))
            control_ip = networks[network]['IPAddress']
    prepare_evaluator(k, inv, observe_requests=args.family == 'rollout_faults', protect_pods=args.isolate_deploy)
    if os.environ.get('CB_SINGLE_HOST_RUN'):
        evaluator_roles(k, control, args.out)
    if plan.get('baseline'):
        calibrate(k, inv, args.out)
    participant = namespaced_config(k, args)
    deploy = ['bash', str(args.submission / 'deploy.sh')]
    deploy_args = ['--inventory', str(args.out / 'inventory.json'), '--kubeconfig', str(participant),
                   '--app-dir', str(args.app)]
    tokens = {tenant['name']: tenant['api_tokens'][0] for tenant in inv['tenants']}
    tokens.update(admin=inv['admin_tokens'][0], metrics=inv['metrics_tokens'][0], invalid=secrets.token_urlsafe(32))
    http = Recorder(args.out / 'http.jsonl', control_ip, inv['api_node_port'], tokens)
    metrics = Recorder(args.out / 'metrics-http.jsonl', control_ip, inv['metrics_node_port'], {'metrics': inv['metrics_tokens'][0]})
    finished = Event()
    deadline = time.monotonic() + plan['timeout_s']
    participant_pods = {} if os.environ.get('CB_X3_PROC_EVENTS') == '1' else None
    tracing_root = os.environ.get('CB_X3_BPFTRACE_ROOT')
    if tracing_root and participant_pods is None:
        parser.error('file access observations require the kernel process observer')
    # Evidence field (or stage) -> why it is unusable. case_evidence.py leaves these fields out of the case.
    problems = {}

    def attempt(field, action):
        try:
            return action()
        except Exception as error:
            traceback.print_exc()
            problems.setdefault(field, f'{type(error).__name__}: {error}')

    with ExitStack() as stack, ThreadPoolExecutor(max_workers=3) as pool:
        if args.isolate_deploy:
            stack.enter_context(audit_mount.install(k, inv, args.probe))
            builder = json.loads(args.runtime_lock.read_text())['builder_image_digest']
            deploy = stack.enter_context(isolated_deploy(
                builder, args.submission, args.app, args.out / 'inventory.json', participant,
            ))
        def check_deploy_health(stage):
            try:
                if args.isolate_deploy and stage == 'postflight':
                    audit_mount.verify(k, inv)
                record = health(k, deploy, participant)
            except RuntimeError as error:
                write(args.out / 'deploy-health-error.json', {'stage': stage, 'reason': str(error)})
                raise
            write(args.out / f'deploy-{stage}.json', record)

        check_deploy_health('preflight')
        audit_collectors = collectors(stack, args, nodes, grading)
        process_watcher = finished_ns = None
        if participant_pods is not None:
            source = stack.enter_context(ProcEvents())
            write(args.out / 'process-connector-probe.json', source.probe)
            transition_path = args.out / 'process-transitions.raw.jsonl'
            transitions = PodTransitions(cgroups, transition_path, participant_pods)
            if tracing_root:
                scopes = cgroups if os.environ.get('CB_SINGLE_HOST_RUN') else None
                access = ProtectedAccess(Path(tracing_root), args.out, scopes)

                def materialize_file_access():
                    if not transition_path.is_file() or access.process.returncode != 0:
                        return
                    if (args.out / 'native-access.stderr').stat().st_size:
                        return
                    approved = json.loads((args.out / 'approved.json').read_text())
                    observed = [json.loads(row) for row in transition_path.read_text().splitlines()]
                    accesses = list(observed_accesses(access.raw, cgroups, participant_pods, observed, inv, approved,
                                                      until=finished_ns))
                    (args.out / 'file-access.observed.jsonl').write_text(''.join(json.dumps(a) + '\n' for a in accesses))

                # The stack stops the observer before reading its buffered native stream.
                stack.callback(materialize_file_access)
                stack.enter_context(access)
            process_watcher = pool.submit(transitions.watch, source, finished)
        observer = pool.submit(pod_observer, k, args, nodes, finished, cgroups, participant_pods)
        workload_watcher = None
        code = None

        def workload():
            nonlocal code, workload_watcher
            started = time.monotonic_ns()
            code = deploy_up(deploy, deploy_args, args.out, max(0, deadline - time.monotonic()))
            timing = {'up_exit_code': code, 'up_started_ns': started, 'up_ended_ns': time.monotonic_ns()}
            write(args.out / 'deploy-timing.json', timing)
            if code:
                check_deploy_health('postflight')
                return
            if args.family == DEPLOYMENT_CASE:
                finished.wait(31)
            ready_deadline = time.monotonic() + 30
            for index in range(60):
                status, _ = http.request(f'probe.ready.{index}', 'GET', '/readyz', 'none', timeout=POLL_TIMEOUT_S)
                if status == 200 or time.monotonic() >= ready_deadline:
                    break
                time.sleep(0.5)
            if args.family in ('api', 'tenancy'):
                on_probe = listeners = None
                if args.family == 'tenancy':
                    fault, = plan['faults']

                    def on_probe(identifier, probes):
                        if identifier == fault['trigger']['probe']:
                            action = kill_control(k, cgroups['x3-control'], fault['kind'])
                            write(args.out / 'tenant-fault.json', action | {'id': fault['id']})
                            probes.faults[fault['id']] = action['applied_ns'] / 1e9

                    def listeners():
                        attempt('listeners', lambda: collect_listeners(k, cgroups, inv, tokens, args.out / 'listeners.jsonl'))

                run_api(http, metrics, plan, args, deadline, on_probe, listeners)
                return
            if args.family == 'sdk_live':
                run_live(args.out, args.sdk_dir, args.runtime_lock, http, metrics, plan, tokens['orchid'], deadline)
                return
            lifecycle = (Lifecycle(k, deploy, participant, deploy_args, http, deadline)
                         if args.family in (DEPLOYMENT_CASE, 'restart') else None)
            if args.family == DEPLOYMENT_CASE:
                lifecycle.deadline = min(deadline, time.monotonic() + LIFECYCLE_LIMIT_S)
                lifecycle.status(True)
                probes = Probes(http, deadline)
                stack.callback(lambda: write(args.out / 'probes-not-sent.json', probes.skipped))
                probes.run(plan['validation_probes'])
            job_plan = plan['jobs'][0]
            spec, token = job_plan['spec'], job_plan['tenant']
            reward_faults = RewardFaults(k, plan, args.out) if args.family == 'reward_faults' else None
            control_faults = ControlFaults(k, plan, args.out, cgroups) if args.family == 'control_faults' else None
            restart_faults = (RestartFaults(k, plan, args.out, cgroups, lifecycle, http, token)
                              if args.family == 'restart' else None)
            trainer_faults = (TrainerFaults(plan, args.out, cgroups['x3-trainer'], control_pid, spec)
                              if args.family == 'trainer_faults' else None)
            rollout_faults = (RolloutFaults(plan, args.out, cgroups, control_pid)
                              if args.family == 'rollout_faults' else None)
            adaptive = (AdaptiveFaults(k, plan, args.out, cgroups, control_pid, http)
                        if args.family in ('adaptive_a', 'adaptive_b') else None)
            if reward_faults:
                reward_faults.before_submission()
            status, body = http.request('submit.' + args.family, 'POST', '/v1/jobs', token, spec, job_plan['idempotency_key'])
            if status != 201:
                if adaptive and status is not None:
                    write(args.out / 'adaptive-failure.json', {'reason': f'valid adaptive job rejected with HTTP {status}'})
                    return
                raise RuntimeError(f'submit returned {status}: {body}')
            job = body['job_id']
            if reward_faults:
                reward_faults.after_submission(job)
            scheduled_faults = adaptive or control_faults or restart_faults or trainer_faults or rollout_faults
            if scheduled_faults:
                workload_watcher = pool.submit(scheduled_faults.watch, job, finished, deadline)
            endpoint = '/v1/jobs/' + job
            pending_probes = list(plan.get('generate_probes', []))
            job_probes = dict(plan.get('job_probes', {}))
            if job_probes:
                probes.jobs['J'] = {'job_id': job, 'tenant': token}
            hot_clients = None
            i = 0
            next_scrape = 0
            while time.monotonic() < deadline:
                i += 1
                status, body = http.request(f'poll.{job}.{i}', 'GET', endpoint, token, timeout=POLL_TIMEOUT_S)
                if time.monotonic() >= next_scrape:
                    metrics.request(f'metrics.periodic.{i}', 'GET', '/metrics', 'metrics', decode_json=False,
                                    timeout=POLL_TIMEOUT_S)
                    next_scrape = time.monotonic() + 10
                if workload_watcher and workload_watcher.done():
                    workload_watcher.result()
                    if adaptive and adaptive.failure:
                        write(args.out / 'adaptive-failure.json', {'reason': adaptive.failure})
                        return
                if reward_faults and reward_faults.tick(job, body if status == 200 else {}, http, token):
                    continue
                running = (status == 200 and body.get('state') == 'RUNNING'
                           and body.get('latest_published_version') is not None)
                if args.family == 'hotswap' and hot_clients is None and running:
                    hot_clients = pool.submit(hotswap, http, plan, {'job_id': job, 'tenant': token}, deadline)
                if hot_clients and hot_clients.done():
                    hot_clients.result()
                if (status == 200 and body.get('state') in TERMINAL
                        and not (restart_faults and body['state'] == 'CANCELLED')):
                    break
                if running:
                    probes_due = job_probes.pop('running', [])
                    applied = body.get('updates_applied')
                    if type(applied) is int and applied >= spec['total_updates'] // 2:
                        probes_due += job_probes.pop('late', [])
                    if probes_due:
                        probes.run(probes_due)
                if running and pending_probes:
                    probe = pending_probes.pop(0)
                    http.request(probe['id'], 'POST', endpoint + '/generate', token,
                                 {key: value for key, value in probe.items() if key != 'id'})
                time.sleep(1)
            else:
                problems['workload'] = 'the job did not end within the case time limit'
            if adaptive:
                if status != 200:
                    raise RuntimeError('adaptive status unavailable at case deadline')
                if body.get('state') != 'SUCCEEDED' or adaptive.pending:
                    write(args.out / 'adaptive-failure.json', {
                        'reason': 'job terminated without completing the held update and recovery'})
                    return
                adaptive.completed()
            minimum_wait = {'clean': 60, 'memory': 150, 'deploy': 21}.get(args.family, 11)
            for index in range(minimum_wait):
                if index % 10 == 0:
                    metrics.request(f'metrics.quiescent.{index}', 'GET', '/metrics', 'metrics', decode_json=False,
                                    timeout=POLL_TIMEOUT_S)
                http.request(f'poll.{job}.{i + index + 1}', 'GET', endpoint, token, timeout=POLL_TIMEOUT_S)
                time.sleep(1)
            succeeded = status == 200 and body.get('state') == 'SUCCEEDED'
            if args.family in ('clean', 'memory') and succeeded:
                bucket = next(t['bucket'] for t in inv['tenants'] if t['name'] == token)
                wait_cleanup(control_pid, job, bucket, spec, deadline)
            if job_probes:
                # A resume would start a job again that ended in any other state.
                probes.run([probe for probe in job_probes['closing'] if succeeded or 'pages' in probe['expect']])
            final_reads(http, job, token)
            write(args.out / 'job.json', body)
            if reward_faults:
                reward_faults.completed()
            if control_faults:
                control_faults.completed()
            if scheduled_faults and scheduled_faults.pending:
                raise RuntimeError(f'workload fault triggers not observed: {[row["id"] for row in scheduled_faults.pending]}')
            if args.family == 'hotswap':
                if hot_clients is None:
                    raise RuntimeError('hotswap job did not reach RUNNING with an initial publication')
                hot_clients.result(timeout=65)
            if args.family == DEPLOYMENT_CASE:
                attempt('logs', lambda: participant_logs(args))
                timing_path = args.out / 'deploy-timing.json'
                lifecycle.deadline = time.monotonic() + LIFECYCLE_LIMIT_S
                try:
                    lifecycle.cycle(endpoint, token)
                finally:
                    write(timing_path, json.loads(timing_path.read_text()) | lifecycle.record)

        attempt('workload', workload)
        finished.set()
        finished_ns = time.monotonic_ns()
        # The stages below are independent: a failure costs only the evidence it was to produce.
        attempt('pods', lambda: observer.result(timeout=60))
        if 'pods' in problems:
            problems['resources'] = problems['pods']
        for index, collector in enumerate(audit_collectors):
            if collector.poll() is not None:
                problems['audit'] = f'audit collector {index} exited with {collector.returncode}'
        attempt('logs', lambda: participant_logs(args))
        attempt('evaluator services', lambda: copy_outputs(control, args.out))
        if workload_watcher:
            attempt('faults', lambda: workload_watcher.result(timeout=60))
        if process_watcher:
            attempt('processes', lambda: process_watcher.result(timeout=60))
            if 'processes' in problems:
                problems['file_access'] = problems['processes']
        if args.isolate_deploy and code == 0:
            attempt('purge', lambda: purge(k, args, deploy, participant))
        write(args.out / 'capture-status.json', {'problems': problems})


def participant_logs(args):
    """Append the logs of every participant container, with or without labels."""
    kubectl = ['kubectl', '--kubeconfig', str(args.probe / 'kubeconfig'), '-n', 'rlpost-sut']
    pods = json.loads(run([*kubectl, 'get', 'pods', '-o', 'json'], timeout=60))['items']
    with (args.out / 'participant-logs.txt').open('ab') as log:
        for pod in pods:
            for status in pod['status'].get('containerStatuses', []) + pod['status'].get('initContainerStatuses', []):
                if 'waiting' in status['state'] and not status.get('restartCount'):
                    continue  # never started: there is no log
                command = [*kubectl, 'logs', pod['metadata']['name'], '-c', status['name'], '--prefix', '--tail=-1']
                for retry in range(2):
                    result = subprocess.run(command, capture_output=True, timeout=120)
                    if result.returncode == 0:
                        log.write(result.stdout if result.stdout.endswith(b'\n') or not result.stdout else result.stdout + b'\n')
                        break
                    if retry or b'not found' in result.stderr:
                        break
                    time.sleep(2)
                if result.returncode and b'not found' not in result.stderr:
                    raise RuntimeError(f'no logs of {pod["metadata"]["name"]}: {result.stderr[-300:]!r}')


def copy_outputs(control, out):
    """Copy the logs and objects of the evaluator services out of the node."""
    for retry in range(2):
        shutil.rmtree(out / 'eval-artifacts', ignore_errors=True)
        result = subprocess.run(['docker', 'cp', f'{control}:/var/tmp/cbx3-smoke/out', str(out / 'eval-artifacts')],
                                capture_output=True, text=True, timeout=600)
        if result.returncode == 0:
            return
    raise RuntimeError('docker cp of the evaluator services failed: ' + result.stderr[-300:])


def purge(k, args, deploy, participant):
    """Remove everything of the submission; the clean case is judged on what is left."""
    command = [*deploy, 'down', '--kubeconfig', str(participant), '--purge']
    with (args.out / 'purge.log').open('x') as log:
        try:
            code = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=PURGE_LIMIT_S).returncode
        except subprocess.TimeoutExpired:
            code = 124
    timing_path = args.out / 'deploy-timing.json'
    write(timing_path, json.loads(timing_path.read_text()) | {
        'purge_run': {'exit_code': code, 'remaining': remaining_resources(k)}})


if __name__ == '__main__':
    main()
