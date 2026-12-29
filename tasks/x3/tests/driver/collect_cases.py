#!/usr/bin/env python3
"""Collect X3 evidence with fresh, separately named kind clusters for the entire requested plan."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback

from case_evidence import collect_case
from cluster import destroy, prepare
from offline_build import PROTOCOL, build, inspect_environment, inventory, json_file, save, sha


HERE = Path(__file__).resolve().parent
# Cluster-side setup before the case's own time limit starts, and final reads, down and up, and cleanup after it.
CASE_MARGIN_S = 2400
CAPABILITIES = ['fresh-kind', 'offline-build', 'audit-peercred', 'ostore-oplog', 'ostore-content', 'reward-ledger',
                'fault-control', 'http-recorder', 'cgroup-sampling', 'process-trace', 'file-access-trace', 'otlp-capture',
                'metrics-scrape', 'listener-probe', 'sampler-baseline']


def selected_cases(plan, scope):
    if not scope:
        return plan['cases']
    if scope == 'none':
        return []
    raise ValueError(f'unsupported CB_X3_CASES scope: {scope!r}')


def export_runtime_archive(root):
    """Reuse the verified runtime export while keeping each kind node's state fresh."""
    archive = root / 'runtime-image.tar'
    runtime = os.environ['CB_X3_RUNTIME_TAG']
    try:
        subprocess.run(['docker', 'save', '--output', str(archive), runtime], check=True, timeout=900)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        # Every case can also load the image from the engine.
        print(f'runtime export failed: {error}', file=sys.stderr, flush=True)
        archive.unlink(missing_ok=True)
        return None
    save(root, 'runtime-export.json', {'tag': runtime, 'bytes': archive.stat().st_size, 'sha256': sha(archive)})
    return archive


def wait_postload_api(kubeconfig, case_dir):
    """Wait for the owned control plane to recover after the runtime import."""
    command = ['kubectl', '--kubeconfig', str(kubeconfig), '--request-timeout=8s']
    deadline = time.monotonic() + 90
    with (case_dir / 'postload-api.jsonl').open('x') as log:
        while time.monotonic() < deadline:
            probes = {}
            endpoints = {'readyz': ['get', '--raw=/readyz'],
                         'kube_proxy_pods': ['-n', 'kube-system', 'get', 'pods', '-l', 'k8s-app=kube-proxy',
                                              '-o', 'name']}
            for key, args in endpoints.items():
                started = time.monotonic_ns()
                try:
                    result = subprocess.run([*command, *args], check=False, capture_output=True, text=True, timeout=12)
                    outcome = {'exit': result.returncode, 'stdout': result.stdout, 'stderr': result.stderr}
                except subprocess.TimeoutExpired as error:
                    outcome = {'exit': 124, 'stdout': '', 'stderr': str(error)}
                probes[key] = outcome | {'elapsed_ns': time.monotonic_ns() - started}
            log.write(json.dumps(probes) + '\n')
            log.flush()
            if all(probe['exit'] == 0 and probe['stdout'].strip() for probe in probes.values()):
                return
            time.sleep(1)
    raise RuntimeError(f'Kubernetes API did not recover after image import; see {log.name}')


def run_case(request, case_dir, app, name, plan, topology, node_tag, cpus, archive):
    """Run smoke.py on a fresh cluster."""
    family, seed = plan['family'], plan['seed']
    probe = case_dir / 'kind'
    sdk_args = []
    if family == 'sdk_live':
        if not request.get('sdk_dir'):
            raise RuntimeError(request.get('sdk_error', 'offline SDK build output unavailable'))
        sdk_args = ['--sdk-dir', request['sdk_dir']]
    kubeconfig = prepare(probe, node_tag, topology, {}, name, cpus)
    try:
        environment = dict(os.environ, KIND_EXPERIMENTAL_DOCKER_NETWORK=name + '-net')
        source = ['image-archive', str(archive)] if archive else ['docker-image', os.environ['CB_X3_RUNTIME_TAG']]
        preload = ['kind', 'load', *source, '--name', name]
        batches = [preload]
        if os.environ.get('CB_SINGLE_HOST_RUN'):
            # Both evaluator and participant workloads are scheduled on the six workers.
            workers = [name + '-worker' + (str(i) if i > 1 else '')
                       for i in range(1, len(topology['workers']) + 1)]
            batches = [preload + ['--nodes', ','.join(workers[i:i + 3])] for i in range(0, len(workers), 3)]
        with (case_dir / 'preload.log').open('xb') as log:
            for batch in batches:
                log.write((json.dumps({'started_ns': time.monotonic_ns(), 'command': batch}) + '\n').encode())
                log.flush()
                subprocess.run(batch, env=environment, check=True, stdout=log,
                               stderr=subprocess.STDOUT, timeout=900)
        if os.environ.get('CB_SINGLE_HOST_RUN'):
            try:
                wait_postload_api(kubeconfig, case_dir)
            except Exception:
                with (case_dir / 'kind-diagnostics.log').open('x') as log:
                    subprocess.run(['kind', 'export', 'logs', '--name', name, str(case_dir / 'kind-diagnostics')],
                                   env=environment, check=False, stdout=log, stderr=subprocess.STDOUT, timeout=120)
                raise
        command = [sys.executable, str(HERE / 'smoke.py'), '--family', family, '--seed', str(seed),
                   '--probe', str(probe), '--grading', request['evaluator_materials'],
                   '--submission', request['submission'], '--app', str(app), '--dataset', request['dataset'],
                   '--runtime-lock', request['runtime_lock'], '--out', str(case_dir / 'capture'), '--isolate-deploy', *sdk_args]
        if 'scaling_workers' in request:
            command.extend(['--scaling-workers', str(request['scaling_workers'])])
        with (case_dir / 'case.log').open('xb') as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True,
                           timeout=plan['timeout_s'] + CASE_MARGIN_S)
    finally:
        try:
            destroy(name)
        except Exception as error:
            print(f'could not remove cluster {name}: {error}', file=sys.stderr, flush=True)


def new_case(request, root, app, name, plan, topology, node_tag, cpus, archive=None):
    """Collect one case. Whatever goes wrong stays in this case and leaves its captured artifacts usable."""
    case_dir = root / 'cases' / f'{plan["family"]}-{plan["seed"]}'
    started = time.monotonic_ns()
    problem = None
    for cluster in (name, name + '-r'):
        case_dir.mkdir(parents=True)
        try:
            run_case(request, case_dir, app, cluster, plan, topology, node_tag, cpus, archive)
            problem = None
        except Exception as error:
            problem = f'{type(error).__name__}: {error}'
        # The evaluator's own setup gets a second cluster. A submission that was deployed does not.
        if problem is None or cluster != name or (case_dir / 'capture/deploy.stdout').exists():
            break
        print(f'{case_dir.name}: setup failed, trying a new cluster: {problem}', file=sys.stderr, flush=True)
        case_dir.rename(case_dir.with_name(case_dir.name + '-setup-failed'))
    try:
        result = collect_case(root, case_dir, plan)
    except Exception as error:
        return {'family': plan['family'], 'seed': plan['seed'], 'status': 'infra_error',
                'reason': problem or f'{type(error).__name__}: {error}',
                'started_ns': started, 'ended_ns': time.monotonic_ns()}
    if problem and result['status'] == 'completed':
        result.update(status='partial', reason=problem)
    return result


def collect(request):
    root = Path(request['evidence_out']).resolve()
    root.mkdir(mode=0o700)
    lock = json_file(Path(request['runtime_lock']))
    topology_base = HERE.parents[1] / 'environment/app' if os.environ.get('CB_SINGLE_HOST_RUN') else Path(request['submission'])
    topology = json_file(topology_base / 'task/topology.json')
    planned = Path(request['plan'])
    if sha(planned) != request['plan_sha256']:
        raise RuntimeError('request plan differs from its binding')
    sys.path.insert(0, request['evaluator_materials'])
    from plan import request_plan

    plan = json_file(planned)
    if plan != request_plan(scaling_workers=request.get('scaling_workers')):
        raise RuntimeError('request plan differs from the evaluator plan')
    cases = selected_cases(plan, os.environ.get('CB_X3_CASES'))
    cpus = os.environ.get('CB_X3_BUILD_CPUS')
    node_tag = os.environ.get('CB_X3_KIND_NODE_TAG', os.environ['CB_X3_KIND_IMAGE'])
    nodes = [{'name': 'control-plane', 'role': 'control-plane'},
             *({'name': worker['name'], 'role': worker['role']} for worker in topology['workers'])]
    environment = inspect_environment(request, root) | {'driver_version': 'x3-kind-v1', 'nodes': nodes}
    app = root / 'app'
    build_dir = root / 'build'
    build_dir.mkdir()
    built = build(request, build_dir, lock['builder_image_digest'], app)
    for field in ('log', 'tree', 'trace'):
        built[field]['path'] = 'build/' + built[field]['path']
    envelope = {key: request[key] for key in ('nonce', 'submission_sha256', 'plan_sha256', 'evaluator_materials_sha256')}
    envelope.update(format='x3-evidence-v1', environment=environment, build=built,
                    inventory=save(root, 'inventory.json', inventory(request, nodes)), cases={})
    # Saved after every step, so that a later failure or the time limit costs only what is missing.
    save(root, 'evidence.json', envelope)
    if built['exit_code'] != 0:
        return 1
    archive = export_runtime_archive(root) if cases and os.environ.get('CB_SINGLE_HOST_RUN') else None
    for case in cases:
        family, seed = case['family'], case['seed']
        name = f'cbx3-{family.replace("_", "-")}-{seed}-{request["nonce"][:10]}'
        result = new_case(request, root, app, name, case, topology, node_tag, cpus, archive)
        envelope['cases'][f'{family}:{seed}'] = result | {'case_id': f'{family}:{seed}'}
        print(json.dumps({key: result.get(key) for key in ('family', 'seed', 'status', 'reason', 'ended_ns')}), flush=True)
        save(root, 'evidence.json', envelope)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    operation = parser.add_mutually_exclusive_group(required=True)
    operation.add_argument('--capabilities', action='store_true')
    operation.add_argument('--collect', action='store_true')
    parser.add_argument('--request', type=Path)
    args = parser.parse_args()
    tool = os.environ.get('CB_X3_BPFTRACE_ROOT')
    configured = (os.environ.get('CB_X3_PROC_EVENTS') == '1' and tool
                  and (os.environ.get('CB_X3_BPFTRACE_IMAGE') or (Path(tool) / 'usr/bin/bpftrace').is_file()))
    if args.capabilities:
        print(json.dumps({'protocol': PROTOCOL, 'capabilities': CAPABILITIES if configured else []}))
        return 0
    if not args.request or not configured:
        parser.error('case collection requires a request and the guest process and file-access facilities')
    return collect(json_file(args.request))


if __name__ == '__main__':
    try:
        code = main()
    except Exception:
        traceback.print_exc()
        code = 2  # 1 is reserved for a failed build
    raise SystemExit(code)
