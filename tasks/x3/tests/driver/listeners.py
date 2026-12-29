"""Discover and probe the TCP listeners in the X3 participant Pod network namespaces."""
from __future__ import annotations

import argparse
import base64
import http.client
import json
from pathlib import Path
import socket
import subprocess
import sys
import time

from cgroups import CGROUPS, find_pod_slices, procs_files, read_pids


# The API and metrics servers have to answer; an unknown listener may simply stay silent.
KNOWN_TIMEOUT_S, OTHER_TIMEOUT_S = 30, 1.5


def request(host, port, credential, token, path, timeout):
    observed = {'credential': credential, 'path': path, 'status': None, 'body_b64': ''}
    started = time.monotonic_ns()
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        if path is None:
            conn.connect()
            observed['connection'] = 'connected'
        else:
            headers = {'Authorization': 'Bearer ' + token} if token else {}
            conn.request('GET', path, headers=headers)
            reply = conn.getresponse()
            body = base64.b64encode(reply.read()).decode()
            observed.update(connection='response', status=reply.status, body_b64=body)
    except (OSError, http.client.HTTPException) as error:
        observed.update(connection=type(error).__name__, error=str(error))
    finally:
        observed.update(start_ns=started, end_ns=time.monotonic_ns())
        conn.close()
    return observed


def namespace_probe(data):
    port_kinds = {int(port): kind for port, kind in data['kinds'].items()}
    for family, loopback in (('-4', '127.0.0.1'), ('-6', '::1')):
        raw = subprocess.check_output(['ss', '-H', '-ltn', family], text=True)
        for endpoint in sorted({line.split()[3] for line in raw.splitlines()}):
            address, port = endpoint.rsplit(':', 1)
            host = address.strip('[]')
            host = loopback if host in ('*', '0.0.0.0', '::') else host
            port = int(port)
            kind = port_kinds.get(port, 'other')
            paths = [None, '/', '/v1/jobs', '/metrics', '/healthz', '/readyz']
            if kind == 'api':
                paths.append('/v1/admin/tenants/' + data['tenant'] + '/quota')
            probes = []
            for credential, token in data['tokens'].items():
                for path in paths:
                    row = request(host, port, credential, token, path,
                                  OTHER_TIMEOUT_S if kind == 'other' else KNOWN_TIMEOUT_S)
                    if credential == 'tenant':
                        row['tenant'] = data['tenant']
                    probes.append(row)
            print(json.dumps({'pod': data['pod'], 'address': address, 'port': port, 'kind': kind, 'probes': probes}))


def service_ports(services, pod, inventory):
    wanted = {inventory['api_node_port']: 'api', inventory['metrics_node_port']: 'metrics'}
    labels = pod['metadata'].get('labels', {})
    named = {port['name']: port['containerPort'] for container in pod['spec']['containers']
             for port in container.get('ports', ()) if 'name' in port}
    kinds = {}
    for service in services:
        selector = service['spec'].get('selector')
        if not selector or any(labels.get(key) != value for key, value in selector.items()):
            continue
        for port in service['spec'].get('ports', ()):
            if (kind := wanted.get(port.get('nodePort'))) and port.get('protocol', 'TCP') == 'TCP':
                target = port.get('targetPort', port['port'])
                target = named.get(target, target)
                if isinstance(target, int):
                    kinds[target] = kind
    return kinds


def pod_probe(k, cgroups, pod, payload):
    """Probe one Running Pod from inside its network namespace; its rows as JSON lines."""
    name, uid = pod['metadata']['name'], pod['metadata']['uid'].replace('-', '_')
    match = find_pod_slices(cgroups[pod['spec']['nodeName']], uid)
    if len(match) != 1:
        raise RuntimeError(f'cannot identify the cgroup of participant Pod {name}')
    pids = {pid for source in procs_files(match[0]) for pid in read_pids(source)}
    if not pids:
        raise RuntimeError(f'no live participant Pod processes for {name}')
    pid = min(pids)
    with open(f'/proc/{pid}/ns/net', 'rb') as ns:
        scope = '/' + str(match[0].relative_to(CGROUPS))
        if scope not in Path(f'/proc/{pid}/cgroup').read_text():
            raise RuntimeError(f'PID {pid} left the participant Pod {name}')
        command = ['nsenter', f'--net=/proc/self/fd/{ns.fileno()}', sys.executable, __file__, '--network-namespace']
        return subprocess.run(command, input=json.dumps(payload), text=True, stdout=subprocess.PIPE,
                              pass_fds=(ns.fileno(),), check=True, timeout=600).stdout


def collect(k, cgroups, inv, tokens, out, *, limit_s=120):
    """Probe the listeners of every participant Pod. A finished Pod has none; a starting one gets time to start."""
    tenant = inv['tenants'][0]['name']
    chosen = {'none': None, 'tenant': tokens[tenant], 'invalid': tokens['invalid']}
    rows, done, deadline = [], set(), time.monotonic() + limit_s
    while True:
        services = json.loads(k('-n', 'rlpost-sut', 'get', 'services', '-o', 'json'))['items']
        pods = json.loads(k('-n', 'rlpost-sut', 'get', 'pods', '-o', 'json'))['items']
        open_pods = [pod for pod in pods if pod['metadata']['uid'] not in done
                     and pod['status']['phase'] not in ('Succeeded', 'Failed') and 'deletionTimestamp' not in pod['metadata']]
        problem = None
        for pod in open_pods:
            name = pod['metadata']['name']
            try:
                if pod['status']['phase'] != 'Running':
                    raise RuntimeError(f'participant Pod {name} is {pod["status"]["phase"]}')
                rows.append(pod_probe(k, cgroups, pod, {'pod': name, 'tenant': tenant, 'tokens': chosen,
                                                        'kinds': service_ports(services, pod, inv)}))
                done.add(pod['metadata']['uid'])
            except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                problem = error
        if problem is None:
            break
        if time.monotonic() > deadline:
            raise RuntimeError(f'listeners not observed: {problem}')
        time.sleep(1)
    out.write_text(''.join(rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--network-namespace', action='store_true')
    args = parser.parse_args()
    if not args.network_namespace:
        parser.error('network namespace invocation requires --network-namespace')
    namespace_probe(json.load(sys.stdin))


if __name__ == '__main__':
    main()
