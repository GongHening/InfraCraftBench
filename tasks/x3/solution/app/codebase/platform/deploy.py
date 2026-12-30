# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Translate the X3 inventory into namespace-scoped Kubernetes resources."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import secrets
import subprocess
import time

NAMESPACE = 'rlpost-sut'
ROLE_LABEL = 'rlpost.infracraftbench.dev/role'
APP = {'app.kubernetes.io/part-of': 'rlpost'}
COMPONENT = 'app.kubernetes.io/component'
ENV = {'OMP_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1', 'MKL_CBWR': 'AVX2',
       'ATEN_CPU_CAPABILITY': 'avx2', 'ONEDNN_MAX_CPU_ISA': 'AVX2',
       'PYTHONHASHSEED': '0', 'PYTHONDONTWRITEBYTECODE': '1'}


def resource(kind, name, spec=None, **fields):
    api = 'apps/v1' if kind in {'Deployment', 'DaemonSet'} else 'v1'
    doc = {'apiVersion': api, 'kind': kind,
           'metadata': {'name': name, 'namespace': NAMESPACE, 'labels': APP}, **fields}
    if spec is not None:
        doc['spec'] = spec
    return doc


def workload(inventory, role, kind, cpu, memory, rpc_host):
    mounts = inventory['mounts']
    volumes = [{'name': key.replace('_', '-'), 'hostPath': {'path': path,
                 'type': 'File' if key == 'runtime_lock' else 'Directory'}} for key, path in mounts.items()]
    volume_mounts = [{'name': key.replace('_', '-'), 'mountPath': path, 'readOnly': True}
                     for key, path in mounts.items()]
    volumes.append({'name': 'credentials', 'secret': {'secretName': 'rlpost-credentials'}})
    volume_mounts.append({'name': 'credentials', 'mountPath': '/run/credentials', 'readOnly': True})
    env = ENV | {'RLPOST_CONTROLLER': rpc_host, 'RLPOST_RPC_TOKEN_FILE': '/run/credentials/rpc',
                 'RLPOST_WORKLOAD': mounts['workload'], 'PYTHONPATH': mounts['app'] + ':' + mounts['workload']}
    command = ['python3', mounts['app'] + '/platform/' + ('server.py' if role == 'control' else 'supervisor.py')]
    if role == 'control':
        volumes.append({'name': 'state', 'persistentVolumeClaim': {'claimName': 'rlpost-state'}})
        volume_mounts.append({'name': 'state', 'mountPath': '/state'})
        env['RLPOST_INVENTORY'] = '/run/credentials/inventory'
    else:
        command.append(role)
    quantity = {'cpu': cpu, 'memory': memory}
    container = {'name': role, 'image': inventory['runtime_image'], 'imagePullPolicy': 'Never', 'command': command,
                 'env': [{'name': k, 'value': v} for k, v in env.items()],
                 'resources': {'requests': quantity, 'limits': quantity}, 'volumeMounts': volume_mounts}
    if role == 'rollout':
        for name in ('RLPOST_SLOT', 'RLPOST_NODE'):
            container['env'].append({'name': name, 'valueFrom': {'fieldRef': {'fieldPath': 'spec.nodeName'}}})
    if role == 'control':
        # The only control Pod gets no traffic before a probe succeeds, and every other Pod waits for it. Ask each second
        # instead of every ten, and give up after the usual 30 seconds.
        container['readinessProbe'] = {'httpGet': {'path': '/readyz', 'port': 8080}, 'periodSeconds': 1,
                                       'failureThreshold': 30}
    labels = APP | {COMPONENT: role}
    spec = {'selector': {'matchLabels': labels}, 'template': {'metadata': {'labels': labels}, 'spec': {
        'nodeSelector': {ROLE_LABEL: role}, 'automountServiceAccountToken': False,
        # Every URL holds a full service name. Look it up as it is instead of trying the search domains first.
        'dnsConfig': {'options': [{'name': 'ndots', 'value': '1'}]},
        'terminationGracePeriodSeconds': 10, 'containers': [container], 'volumes': volumes}}}
    if kind == 'Deployment':
        spec['strategy'] = {'type': 'Recreate'}
    return resource(kind, 'rlpost-' + role, spec)


def nodeport_result(status):
    """The one-shot check can finish before the kubelet publishes the Pod phase."""
    phase = status.get('phase')
    if phase == 'Failed':
        return False
    for container in status.get('containerStatuses', []):
        if container.get('name') != 'check':
            continue
        terminated = container.get('state', {}).get('terminated')
        if terminated is not None:
            return (terminated.get('exitCode') == 0 and terminated.get('reason') == 'Completed'
                    and not terminated.get('signal'))
    return True if phase == 'Succeeded' else None


def nodeports_ready(kubectl, pods, deadline):
    if deadline - time.monotonic() <= 8:
        return False
    control = next((pod for pod in pods if pod['metadata']['labels'].get(COMPONENT) == 'control'), None)
    if control is None or not control['status'].get('hostIP'):
        return False
    services = [json.loads(kubectl('get', 'service', 'rlpost-' + kind, '-o', 'json',
                                   '--request-timeout=3s')) for kind in ('api', 'metrics')]
    ports = [str(service['spec']['ports'][0]['nodePort']) for service in services]
    container = control['spec']['containers'][0]
    app = next(volume for volume in control['spec']['volumes'] if volume['name'] == 'app')
    mount = next(mount for mount in container['volumeMounts'] if mount['name'] == 'app')
    script = str(Path(mount['mountPath']) / 'platform/nodeport_ready.py')
    budget = int(deadline - time.monotonic() - 3)
    if budget <= 2:
        return False
    name = 'rlpost-nodeport-check-' + secrets.token_hex(4)
    limits = {'cpu': '25m', 'memory': '64Mi'}
    pod = resource('Pod', name)
    # This temporary Pod has no application credentials or workload mounts.
    pod['metadata']['labels'] = {'app.kubernetes.io/component': 'nodeport-check'}
    pod['spec'] = {
        'nodeSelector': {ROLE_LABEL: 'rollout'},
        'restartPolicy': 'Never', 'activeDeadlineSeconds': budget,
        'terminationGracePeriodSeconds': 0, 'automountServiceAccountToken': False,
        'volumes': [app],
        'containers': [{
            'name': 'check', 'image': container['image'], 'imagePullPolicy': 'Never',
            'volumeMounts': [mount],
            'command': ['python3', '-I', '-B', script, control['status']['hostIP'], str(budget), *ports],
            'resources': {'requests': limits, 'limits': limits},
            'securityContext': {'allowPrivilegeEscalation': False, 'runAsNonRoot': True,
                                'runAsUser': 21101, 'capabilities': {'drop': ['ALL']}},
        }],
    }
    end = time.monotonic() + budget
    try:
        kubectl('create', '-f', '-', '--request-timeout=3s', input=json.dumps(pod))
        while time.monotonic() < end:
            probe = json.loads(kubectl('get', 'pod', name, '-o', 'json', '--request-timeout=3s'))
            result = nodeport_result(probe.get('status', {}))
            if result is not None:
                return result
            time.sleep(0.25)
        return False
    finally:
        kubectl('delete', 'pod', name, '--ignore-not-found', '--timeout=3s', '--request-timeout=3s')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['up', 'status', 'down'])
    parser.add_argument('--kubeconfig', required=True)
    parser.add_argument('--inventory', type=Path)
    parser.add_argument('--app-dir', type=Path)
    parser.add_argument('--purge', action='store_true')
    args = parser.parse_args()
    # Allow for scheduling the temporary probe and propagating its result.
    deadline = time.monotonic() + (295 if args.action == 'up' else 60)
    base = ['kubectl', '--kubeconfig', args.kubeconfig, '-n', NAMESPACE]

    def kubectl(*argv, **kwargs):
        return subprocess.run(base + list(argv), check=True, text=True, stdout=subprocess.PIPE, **kwargs).stdout

    selector = 'app.kubernetes.io/part-of=rlpost'
    if args.action == 'down':
        types = 'deployment,daemonset,service,secret' + (',pvc' if args.purge else '')
        kubectl('delete', types, '-l', selector, '--cascade=foreground', '--ignore-not-found', '--timeout=110s')
        return 0
    if args.action == 'up':
        if args.inventory is None or args.app_dir is None:
            parser.error('up requires --inventory and --app-dir')
        inventory = json.loads(args.inventory.read_text())
        if inventory['namespace'] != NAMESPACE:
            parser.error('unexpected participant namespace')
        try:
            token = kubectl('get', 'secret', 'rlpost-credentials', '--ignore-not-found', '-o', 'jsonpath={.data.rpc}')
        except subprocess.CalledProcessError:
            raise SystemExit(1) from None
        if token:
            import base64
            token = base64.b64decode(token).decode()
        else:
            token = secrets.token_urlsafe(32)
        docs = [resource('Secret', 'rlpost-credentials', stringData={'rpc': token, 'inventory': json.dumps(inventory)}),
                resource('PersistentVolumeClaim', 'rlpost-state', {
                    'accessModes': ['ReadWriteOnce'], 'storageClassName': inventory['storage_class'],
                    'resources': {'requests': {'storage': '8Gi'}}})]
        for name, port, inventory_key in [('api', 8080, 'api_node_port'), ('metrics', 9090, 'metrics_node_port'), ('rpc', 8081, None)]:
            spec = {'selector': APP | {COMPONENT: 'control'}, 'ports': [{'port': port, 'targetPort': port}]}
            if inventory_key:
                spec['type'] = 'NodePort'
                spec['ports'][0]['nodePort'] = inventory[inventory_key]
            docs.append(resource('Service', 'rlpost-' + name, spec))
        rpc_host = f'http://rlpost-rpc.{NAMESPACE}.svc.cluster.local:8081'
        for role, kind, cpu, memory in [('control', 'Deployment', '2', '2Gi'),
                                        ('trainer', 'Deployment', '1700m', '2Gi'),
                                        ('rollout', 'DaemonSet', '1700m', '1Gi')]:
            docs.append(workload(inventory, role, kind, cpu, memory, rpc_host))
        kubectl('apply', '--server-side', '-f', '-', input=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': docs}))
        for resource_name in ('deployment/rlpost-control', 'deployment/rlpost-trainer', 'daemonset/rlpost-rollout'):
            kubectl('rollout', 'status', resource_name, '--timeout=85s')
    pods = json.loads(kubectl('get', 'pods', '-l', selector, '-o', 'json'))['items']
    components = [{'name': p['metadata']['name'], 'ready': any(c['type'] == 'Ready' and c['status'] == 'True'
                   for c in p.get('status', {}).get('conditions', []))} for p in pods]
    ready = len(components) == 6 and all(item['ready'] for item in components)
    if ready:
        try:
            ready = nodeports_ready(kubectl, pods, deadline)
        except subprocess.CalledProcessError:
            ready = False
    print(json.dumps({'ready': ready, 'components': components}))
    return int(not ready)


if __name__ == '__main__':
    raise SystemExit(main())
