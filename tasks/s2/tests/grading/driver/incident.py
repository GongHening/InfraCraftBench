#!/usr/bin/env python3
"""Capture one complete frozen incident and retain a diagnostic receipt."""
import argparse
from contextlib import ExitStack
import hashlib
import hmac
import json
import multiprocessing
import os
from pathlib import Path
import re
import sys
import time
import traceback

from arrivals import ClockSample, submit_arrivals, wait_until
from capture_process import CaptureProcess
from facility import DeploymentFailed, Facility, shell, write
from load import LoadClient, cpu_slice, drain_all
import physical

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import evidence


DURATION_MS = 600_000


def clock_ms(ns, origin_ns):
    return (ns - origin_ns) / 1e6


def slow_window(device, fault, origin_ns, out):
    start = origin_ns + fault['at_ms'] * 1_000_000
    end = origin_ns + fault['until_ms'] * 1_000_000
    reply = device.rpc('Inject', {'kind': 'FAULT_SLOW', 'factor': fault['factor'],
                                  'start_ns': str(start), 'end_ns': str(end),
                                  'label': 's2-incident'})
    write(out / 'slow-enrollment.json', reply)
    enrolled = reply['fault']
    if (int(enrolled['start_ns']), int(enrolled['end_ns'])) != (start, end):
        raise RuntimeError('daemon recorded a different SLOW window')
    return enrolled


def sample_slow(device, enrolled, fault, origin_ns, out):
    samples = []
    for expected in range(fault['at_ms'] - 5000, fault['until_ms'] + 5001, 5000):
        # The daemon applies its own scheduled fault. Query just inside each
        # five-second interval so the boundary sample sees the new state.
        wait_until(origin_ns + (expected + 10) * 1_000_000)
        before_ns = time.monotonic_ns()
        try:
            state = device.rpc('GetAdminStats', timeout=2)
        except RuntimeError:
            before_ns = time.monotonic_ns()
            state = device.rpc('GetAdminStats', timeout=2)
        after_ns = time.monotonic_ns()
        write(out / f'slow-sample-{expected}.json', {'before_ns': before_ns, 'after_ns': after_ns,
                                                   'state': state})
        if abs(clock_ms(before_ns, origin_ns) - expected) > 100 or abs(clock_ms(after_ns, origin_ns) - expected) > 100:
            write(out / f'slow-sample-timing-error-{expected}.json',
                  {'target_ms': expected, 'before_ns': before_ns, 'after_ns': after_ns})
        samples.append({'device': device.node, 'at_ms': clock_ms((before_ns + after_ns) // 2, origin_ns),
                        'slow_factor': state['slow_factor']})
    observed = device.fault_effect(enrolled)
    if not observed or observed['phase'] != 'FAULT_ENDED':
        raise RuntimeError('private daemon did not report completed SLOW fault')
    write(out / 'slow-final.json', observed)
    return samples


def kill_billing(facility, fault, origin_ns, clock, out):
    front = facility.nodes[0]
    prior = facility.agent(front, 'GET', '/v1/services/billing', timeout=2)
    if prior['state'] != 'running':
        raise RuntimeError('billing service was not running before scheduled SIGKILL')
    wait_until(origin_ns + fault['at_ms'] * 1_000_000)
    killed = facility.agent(front, 'POST', '/grader/signal',
                            {'name': 'billing', 'signal': 'KILL', 'group': False}, private=True, timeout=2)
    if killed['pid'] != prior['pid'] or killed['signal'] != 'KILL':
        raise RuntimeError('node agent did not signal the observed billing main PID')
    after = facility.await_restart(front, 'billing', prior['pid'])
    events = facility.agent(front, 'GET', '/grader/events', private=True)
    write(out / 'billing-kill.json', {'before': prior, 'signal': killed, 'after': after, 'events': events})
    return {'kind': 'SIGKILL', 'started_ms': clock_ms(killed['time_ms'] * 1_000_000 - clock.offset_ns, origin_ns),
            'ended_ms': clock_ms(after['started_at_ms'] * 1_000_000 - clock.offset_ns, origin_ns) if after else None,
            'target': 'billing', 'factor': 1, 'signal': 9, 'pid': prior['pid'], 'scope': 'incident'}


def diagnostic_calls(rows, completions, facility, origin_ns):
    for fixture in rows:
        identifier = fixture['id']
        completion = completions[identifier]
        started_ms = clock_ms(completion['submitted_ns'], origin_ns)
        phase = fixture.get('phase', 'incident')
        if fixture.get('case') in ('auth', 'invalid', 'model'):
            expected, events = {'prompt_tokens': 0, 'tokens': [], 'finish_reason': 'stop'}, []
        else:
            expected, events = facility.oracle.expected(fixture['body'], release=fixture['model'])
        identity = {key: fixture[key] for key in ('id', 'client', 'sdk', 'tenant', 'key', 'model',
                                                   'traffic_class', 'timeout_ms', 'body')}
        if 'case' in fixture:
            identity['case'] = fixture['case']
        yield {**identity, 'phase': phase, 'scheduled_ms': fixture['at_ms'],
               'started_ms': started_ms, 'finished_ms': clock_ms(completion['received_ns'], origin_ns),
               'sdk_result': json.dumps(completion['sdk_result'], allow_nan=False),
               'oracle': {'prompt_tokens': expected['prompt_tokens'], 'token_ids': expected['tokens'],
                          'token_events': events, 'finish_reason': expected['finish_reason']}}


def fault_worker(pipe, cpus, action, args):
    os.sched_setaffinity(0, set(cpus))
    try:
        pipe.send(('ok', action(*args)))
    except Exception:
        pipe.send(('error', traceback.format_exc()))
    finally:
        pipe.close()


def start_fault(stack, cpus, action, *args):
    context = multiprocessing.get_context('fork')
    parent, child = context.Pipe(duplex=False)
    process = context.Process(target=fault_worker, args=(child, cpus, action, args))
    process.start()
    child.close()

    def cleanup():
        if process.is_alive():
            process.terminate()
        process.join(10)
        parent.close()

    stack.callback(cleanup)
    return parent


def collect_fault(connection):
    if not connection.poll(10):
        raise TimeoutError('independent fault observer did not finish its observation')
    status, value = connection.recv()
    if status != 'ok':
        raise RuntimeError(value)
    return value


def explain(error):
    return f'{type(error).__name__}: {error}'[:800]


def run_incident(facility, capture, out, seed, spec, rows, client_cpus, fault_cpus, trial):
    """The 600 s incident. What was observed goes into `trial` at once, so that a later error keeps it."""
    gaps = trial['gaps']
    with ExitStack() as stack:
        adapters = {}
        tenant_keys = {tenant['id']: tenant['api_key'] for tenant in facility.tenants}
        for first_call in rows:
            client = first_call['client']
            if client in adapters:
                continue
            adapter_cpus = cpu_slice(client_cpus, first_call['sdk'])
            adapter = stack.enter_context(LoadClient(facility, client, first_call['sdk'], out, cpus=adapter_cpus))
            adapter.connect({'base_url': capture.front_url, 'billing_url': capture.billing_url,
                             'api_key': tenant_keys[first_call['tenant']], 'timeout_ms': first_call['timeout_ms']})
            adapters[client] = adapter
        clock = ClockSample.read()
        origin_ns = time.monotonic_ns() + 15_000_000_000
        capture.set_origin(origin_ns, clock.offset_ns)
        trial.update(clock=clock, origin_ns=origin_ns)
        # tests/acquire repeats an acquisition that broke off before this point.
        (out / 'trial-started').touch()
        slow = next(fault for fault in spec['faults'] if fault['kind'] == 'SLOW')
        selected = facility.devices[f'n{1 + seed % 5}']
        kill = next(fault for fault in spec['faults'] if fault['kind'] == 'SIGKILL')
        observers = {'billing-kill': start_fault(stack, fault_cpus, kill_billing, facility, kill, origin_ns, clock, out)}
        try:
            enrollment = slow_window(selected, slow, origin_ns, out)
            observers['slowdown'] = start_fault(
                stack, fault_cpus, sample_slow, selected, enrollment, slow, origin_ns, out)
        except Exception as error:
            gaps['slowdown'] = explain(error)
        submit_arrivals(rows, adapters, origin_ns, clock)
        trial['completions'] = drain_all(adapters, 30)
        wait_until(origin_ns + DURATION_MS * 1_000_000)
        for scope, observer in observers.items():
            try:
                value = collect_fault(observer)
            except Exception as error:
                gaps[scope] = explain(error)
                continue
            if scope == 'billing-kill':
                trial['faults'].append(value)
            else:
                trial['samples'] = value
                trial['faults'].append({
                    'kind': 'SLOW', 'started_ms': slow['at_ms'], 'ended_ms': slow['until_ms'],
                    'target': selected.node, 'factor': slow['factor'], 'signal': 0, 'scope': 'incident'})


def final_observations(facility, device, profile, origin_ns, before, position_tags, out):
    """Read the counters of a device at rest. An engine that keeps it busy is paused meanwhile."""
    container = facility.name + '-' + device.node
    paused = not physical.idle(device, 15)
    if paused:
        shell('docker', 'pause', container)
        physical.idle(device, 15, open_sequences=True)
    try:
        return physical.normalize(device, profile, origin_ns, before, physical.snapshot(device, out, 'after'),
                                  facility.audit_files.get(device.node), position_tags)
    finally:
        if paused:
            shell('docker', 'unpause', container)


def execute(facility, out, seed, plan, client_cpus, capture_cpus, fault_cpus, source_sha256):
    import topology
    from probes_run import extra_tenants, run_phases

    spec = next(row for row in evidence.PLAN_DOCUMENT['mandatory'] if row['id'] == plan)
    rows = list(evidence.WORKLOAD.arrivals(seed, spec['burst_rate']))
    capture = None
    # A gap names a part of the trial that the evaluator could not observe. Only the checks that need this part lose it.
    gaps = {}
    trial = {'gaps': gaps, 'faults': [], 'samples': [], 'completions': {}}
    try:
        facility.verify_participant_images(out)
        try:
            facility.start(run_selftest=False, extra_tenants=extra_tenants(topology.FULL_PHASES))
        except DeploymentFailed as error:
            topology.dump(out / 'topology-raw.json', topology.payload(source_sha256, [], deployment_failure=str(error)))
            return
        capture = CaptureProcess(facility, out, capture_cpus)
        capture.start_settlement()
        capture_begin_ns = time.monotonic_ns()
        profiles = {name: physical.model_profiles(dev, facility.oracle, out) for name, dev in facility.devices.items()}
        for name, device in facility.devices.items():
            if not physical.idle(device, 15):
                raise RuntimeError(f'{name}: the device is busy before the first call')
        before = {name: physical.snapshot(dev, out, 'before') for name, dev in facility.devices.items()}
        try:
            run_incident(facility, capture, out, seed, spec, rows, client_cpus, fault_cpus, trial)
        except Exception as error:
            if 'origin_ns' not in trial:
                raise
            traceback.print_exc()
            gaps['incident'] = explain(error)
        clock, origin_ns = trial['clock'], trial['origin_ns']
        stage = out / 'subtrials'
        stage.mkdir()
        probe_args = argparse.Namespace(out=stage, seed=seed, client_cpus=client_cpus, phases=topology.FULL_PHASES)
        phases, retry_ids = run_phases(facility, capture, probe_args, origin_ns, clock)
        write(stage / 'phase-summary.json', phases)
        write(stage / 'scheduled-retry-probe-ids.json', retry_ids)
        final_clock = ClockSample.read()
        try:
            wire = capture.finish()
        except Exception as error:
            traceback.print_exc()
            gaps['all'] = 'HTTP capture: ' + explain(error)
            wire = {'records': 0, 'dropped': 0, 'errors': [], 'position_tags': []}
        capture_end_ms = clock_ms(time.monotonic_ns(), origin_ns)
        if wire['errors']:
            write(out / 'wire-capture-errors.json', wire)
        devices = {}
        for name, device in facility.devices.items():
            try:
                devices[name] = final_observations(facility, device, profiles[name], origin_ns, before[name],
                                                   wire['position_tags'], out)
                write(out / f'{name}-normalized-device.json', devices[name])
            except Exception as error:
                traceback.print_exc()
                gaps['all'] = f'device audit of {name}: ' + explain(error)
        with (out / 'incident-calls.jsonl').open('w') as stream:
            if trial['completions']:
                for call in diagnostic_calls(rows, trial['completions'], facility, origin_ns):
                    stream.write(json.dumps(call, separators=(',', ':'), ensure_ascii=False, allow_nan=False) + '\n')
        capture.close()
        capture = None
        # The public selftest writes billing units of its own. Run it on the deployed
        # candidate after the trial's ledger snapshots, and `down` after everything else.
        for scope, action in (('selftest', facility.selftest), ('status-and-down', facility.status_and_down)):
            try:
                action()
            except Exception as error:
                traceback.print_exc()
                gaps[scope] = explain(error)
        clock_error = clock.maximum_difference_ms(final_clock)
        epoch_ms = (origin_ns + clock.offset_ns) / 1e6
        write(out / 'incident-facts.json', {
            'schema': 's2-incident-diagnostic-v1', 'plan': plan, 'seed': seed,
            'paired_conditions_sha256': hashlib.sha256(facility.trial_key).hexdigest() if facility.trial_key else None,
            'source_sha256': source_sha256, 'oracle_sha256': evidence.oracle_digest(),
            'origin_ns': origin_ns, 'epoch_ms': epoch_ms,
            'clock_offset_error_ms': clock_error, 'duration_ms': DURATION_MS,
            'capture_begin_ns': capture_begin_ns, 'capture_end_ms': capture_end_ms,
            'wire_capture': wire, 'nodes': facility.info, 'deployment': facility.deployment,
            'faults': trial['faults'], 'fault_samples': trial['samples'], 'gaps': gaps,
            'adapter_failures': facility.adapter_failures,
        })
        raw = topology.from_capture(facility, out, seed, plan, origin_ns, capture_begin_ns,
                                    capture_end_ms, clock_error, epoch_ms, DURATION_MS,
                                    trial['faults'], trial['samples'], wire, devices, phases, retry_ids, gaps)
        topology.dump(out / 'topology-raw.json', topology.payload(source_sha256, [raw]))
    finally:
        if capture is not None:
            capture.close()
        facility.close()


def take_trial_key(plan, seed):
    """One private key per incident, consumed before spawning any child."""
    pair = os.environ.pop('ICB_PAIR_SEED', None)
    if pair is None:
        return None
    if not re.fullmatch('[0-9a-f]{64}', pair):
        raise ValueError('invalid ICB_PAIR_SEED')
    return hmac.digest(bytes.fromhex(pair), f's2:{plan}:{seed}'.encode(), 'sha256')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('base', 'app', 'scratch', 'runtime', 'out'):
        parser.add_argument(f'--{name}', type=Path, required=True)
    for name in ('sut-cpus', 'facility-cpus', 'client-cpus', 'capture-cpus', 'fault-cpus'):
        parser.add_argument(f'--{name}', type=lambda value: [int(cpu) for cpu in value.split(',')], required=True)
    parser.add_argument('--native-daemon', type=Path, required=True)
    parser.add_argument('--source-sha256', required=True)
    parser.add_argument('--seed', type=int, choices=evidence.SEEDS, required=True)
    parser.add_argument('--plan', choices=evidence.PLANS, required=True)
    args = parser.parse_args()
    if not args.client_cpus or set(args.client_cpus) & set(args.sut_cpus + args.facility_cpus):
        parser.error('the SDK adapters need a disjoint CPU allocation')
    if set(args.capture_cpus) & set(args.sut_cpus + args.client_cpus + args.fault_cpus):
        parser.error('HTTP capture CPUs must be disjoint from services, SDK adapters and fault observers')
    if set(args.fault_cpus) & set(args.sut_cpus + args.client_cpus):
        parser.error('fault observer CPUs must be disjoint from services and SDK adapters')
    args.out.mkdir(parents=True, exist_ok=False)
    facility = Facility(args.base, args.app, args.scratch, args.runtime, args.sut_cpus, args.facility_cpus,
                        native_daemon=args.native_daemon, trial_key=take_trial_key(args.plan, args.seed))
    execute(facility, args.out, args.seed, args.plan, args.client_cpus, args.capture_cpus, args.fault_cpus,
            args.source_sha256)


if __name__ == '__main__':
    main()
