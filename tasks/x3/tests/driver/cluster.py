"""Create and verify an X3 kind topology in a dedicated Docker network."""
from __future__ import annotations

import argparse
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import re
import subprocess
import time


ROLE = 'rlpost.infracraftbench.dev/role'

def run(cmd, **kw):
    p = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, text=True, **kw)
    return p.stdout.strip()



def capture_inotify(docker_names, work):
    sizes = {}
    for name in docker_names:
        rows = run(['docker', 'top', name, '-eo', 'pid,uid,comm']).splitlines()[1:]
        counts = {}
        for row in rows:
            pid, uid, command = row.split(maxsplit=2)
            descriptors = Path('/proc') / pid / 'fd'
            count = 0
            try:
                for descriptor in descriptors.iterdir():
                    try:
                        count += descriptor.readlink().as_posix() == 'anon_inode:inotify'
                    except FileNotFoundError:
                        continue
            except FileNotFoundError:
                continue
            if count:
                counts[uid + ':' + command] = counts.get(uid + ':' + command, 0) + count
        sizes[name] = counts
    (work / 'inotify-descriptors.json').write_text(json.dumps(sizes, indent=2) + '\n')



def restrict_egress(nodes, network, work):
    """Apply the private case network boundary inside each kind node namespace."""
    config = json.loads(run(['docker', 'network', 'inspect', network]))[0]
    if config['EnableIPv6'] or set(row['Name'] for row in config['Containers'].values()) != set(nodes):
        raise RuntimeError('unexpected member or address family in the private X3 bridge')
    approved = [str(IPv4Address(row['IPv4Address'].split('/')[0])) + '/32'
                for row in config['Containers'].values()]
    approved.extend(str(subnet) for subnet in nodes.values())
    plan = ['*mangle', ':CBX3-EGRESS - [0:0]', '-I POSTROUTING 1 -o eth0 -j CBX3-EGRESS',
            '-A CBX3-EGRESS -m conntrack --ctstate ESTABLISHED,RELATED -j RETURN']
    plan.extend(f'-A CBX3-EGRESS -d {cidr} -j RETURN' for cidr in sorted(approved))
    plan.extend(('-A CBX3-EGRESS -j DROP', 'COMMIT'))
    rules = '\n'.join(plan) + '\n'
    rules_by_node = {}
    for node in nodes:
        run(['docker', 'exec', '-i', node, 'iptables-restore', '--wait', '10', '--noflush'], input=rules)
        rules_by_node[node] = run(['docker', 'exec', node, 'iptables-save', '-t', 'mangle'])
    (work / 'egress-rules.json').write_text(json.dumps(rules_by_node, indent=2) + '\n')

def prepare(work, image, topo, mounts, name, cpus):
    if not re.fullmatch(r'cbx3-[a-z0-9-]{1,36}', name):
        raise ValueError('cluster name must start with cbx3-')
    work.mkdir(parents=True, exist_ok=True)
    kube = work / 'kubeconfig'
    network = name + '-net'
    env = dict(os.environ, KIND_EXPERIMENTAL_DOCKER_NETWORK=network, KIND_EXPERIMENTAL_PROVIDER='docker')
    if name in run(['kind', 'get', 'clusters'], env=env).splitlines() or kube.exists():
        raise FileExistsError('cluster already exists')
    roles = [('control-plane', 'control-plane', topo['control_plane'])] + [(n['name'], n['role'], n) for n in topo['workers']]
    nodes = []
    docker_names = []
    for i, (node, role, spec) in enumerate(roles):
        docker_name = name + ('-control-plane' if i == 0 else '-worker' + (str(i) if i > 1 else ''))
        docker_names.append(docker_name)
        opts = {'role': 'control-plane' if not i else 'worker', 'image': image}
        if i:
            audit = work / 'workers' / node / 'audit'; audit.mkdir(parents=True)
            opts['kubeadmConfigPatches'] = [f'kind: JoinConfiguration\nnodeRegistration:\n  name: {node}\n  kubeletExtraArgs:\n    hostname-override: {node}\n    node-labels: "{ROLE}={role}"\n']
            opts['extraMounts'] = [{'hostPath': str(path.resolve()), 'containerPath': target, 'readOnly': True} for target, path in mounts.items()]
            opts['extraMounts'].append({'hostPath': str(audit.resolve()), 'containerPath': '/run/rlpost', 'readOnly': True})
        nodes.append(opts)
    config = work / 'kind-config.json'
    config.write_text(json.dumps({'kind': 'Cluster', 'apiVersion': 'kind.x-k8s.io/v1alpha4', 'nodes': nodes}, indent=2))
    run(['docker', 'network', 'create', '--driver', 'bridge', '--label', 'infracraftbench.task=X3', network])
    try:
        log = (work / 'kind.log').open('w')
        create = subprocess.Popen(['kind', 'create', 'cluster', '--name', name, '--kubeconfig', str(kube), '--config', str(config), '--wait', '6m'], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 480
            pending = dict(zip(docker_names, roles))
            while time.monotonic() < deadline and create.poll() is None:
                current = set(run(['docker', 'ps', '-a', '--filter', 'label=io.x-k8s.kind.cluster=' + name, '--format', '{{.Names}}']).splitlines())
                for docker_name in sorted(set(pending) & current):
                    node, role, spec = pending[docker_name]
                    limits = ['--cpus', str(spec['vcpus']), '--memory', str(spec['memory_bytes']), '--memory-swap', str(spec['memory_bytes'])]
                    if cpus:
                        limits.extend(['--cpuset-cpus', cpus])
                    run(['docker', 'update', *limits, docker_name]); del pending[docker_name]
                time.sleep(0.35)
            if create.poll() is None:
                raise TimeoutError('kind create exceeded 480 seconds')
            if create.returncode != 0 or pending:
                raise RuntimeError(f'kind did not initialize all nodes; see {log.name}')
        finally:
            if create.poll() is None:
                create.terminate(); create.wait(timeout=20)
            log.close()
        kubectl = ['kubectl', '--kubeconfig', str(kube)]
        run([*kubectl, 'wait', '--for=condition=Ready', '--all', 'nodes', '--timeout=120s'])
        try:
            run([*kubectl, '-n', 'kube-system', 'rollout', 'status', 'daemonset/kube-proxy', '--timeout=120s'])
        except subprocess.CalledProcessError:
            if os.environ.get('CB_SINGLE_HOST_RUN'):
                capture_inotify(docker_names, work)
                (work / 'kube-proxy.log').write_text(run(
                    [*kubectl, '-n', 'kube-system', 'logs', '-l', 'k8s-app=kube-proxy',
                     '--prefix', '--all-containers', '--tail=15']))
            raise
        rows = json.loads(run([*kubectl, 'get', 'nodes', '-o', 'json']))['items']
        observed = {r['metadata']['name']: r['metadata']['labels'].get(ROLE, 'control-plane') for r in rows}
        expected = {docker_names[0] if not i else n: role for i, (n, role, _) in enumerate(roles)}
        if observed != expected:
            raise RuntimeError(f'kind node identities differ: {observed}')
        if os.environ.get('CB_SINGLE_HOST_RUN'):
            pod_cidrs = {row['metadata']['name']: IPv4Network(row['spec']['podCIDR']) for row in rows}
            restrict_egress({docker_name: pod_cidrs[docker_name if i == 0 else node]
                             for i, (docker_name, (node, _, _)) in enumerate(zip(docker_names, roles))},
                            network, work)
        containers = []
        for docker_name, (node, role, spec) in zip(docker_names, roles):
            inspected = json.loads(run(['docker', 'inspect', '--format', '{{json .}}', docker_name]))
            config_ = inspected['HostConfig']
            if config_['Memory'] != spec['memory_bytes'] or config_['NanoCpus'] != spec['vcpus'] * 10**9:
                raise RuntimeError('node cgroup configuration differs: ' + docker_name)
            labels = inspected['Config']['Labels']
            if os.environ.get('CB_SINGLE_HOST_RUN') and (
                labels.get('org.infracraftbench.run') != os.environ['CB_SINGLE_HOST_RUN']
                or labels.get('org.infracraftbench.role') != node
            ):
                raise RuntimeError('node run ownership differs: ' + docker_name)
            containers.append({'id': inspected['Id'], 'name': docker_name, 'node': node, 'role': role,
                               'pid': inspected['State']['Pid'], 'image': inspected['Image'],
                               'labels': labels, 'memory_bytes': config_['Memory'],
                               'cpu_quota': config_['NanoCpus'], 'cpuset': config_['CpusetCpus']})
        (work / 'containers.json').write_text(json.dumps(containers, indent=2) + '\n')
        (work / 'nodes.json').write_text(json.dumps([{'name': n, 'role': r} for n, r in sorted(observed.items())], indent=2) + '\n')
    except BaseException:
        destroy(name); raise
    return kube


def destroy(name):
    if not re.fullmatch(r'cbx3-[a-z0-9-]{1,36}', name):
        raise ValueError('invalid X3 cluster name')
    network = name + '-net'
    env = dict(os.environ, KIND_EXPERIMENTAL_DOCKER_NETWORK=network, KIND_EXPERIMENTAL_PROVIDER='docker')
    owned = json.loads(run(['docker', 'network', 'inspect', network]))[0]
    labels = owned.get('Labels', {})
    if labels.get('infracraftbench.task') != 'X3' or (
        os.environ.get('CB_SINGLE_HOST_RUN') and labels.get('org.infracraftbench.run') != os.environ['CB_SINGLE_HOST_RUN']
    ):
        raise RuntimeError('X3 network ownership check failed')
    for container in owned.get('Containers', {}).values():
        labels = json.loads(run(['docker', 'inspect', '--format', '{{json .Config.Labels}}', container['Name']]))
        if labels.get('io.x-k8s.kind.cluster') != name:
            raise RuntimeError('unexpected container on the X3 network: ' + container['Name'])
    run(['kind', 'delete', 'cluster', '--name', name], env=env)
    remaining = json.loads(run(['docker', 'network', 'inspect', network]))[0]
    if remaining.get('Containers'):
        raise RuntimeError('X3 network still has attached containers')
    run(['docker', 'network', 'rm', network])


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--name', required=True); p.add_argument('--destroy', action='store_true')
    p.add_argument('--directory', type=Path); p.add_argument('--topology', type=Path); p.add_argument('--image'); p.add_argument('--cpus')
    a = p.parse_args()
    if a.destroy:
        destroy(a.name)
    else:
        prepare(a.directory.resolve(), a.image, json.loads(a.topology.read_text()), {}, a.name, a.cpus)
