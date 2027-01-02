"""Assemble a raw trial from the independently recorded S2 channels."""
import hashlib
import json
from pathlib import Path
import sys
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import evidence
from limiter import capture_pairs
from probes_run import PHASES


FULL_PHASES = PHASES


def settlement_attempts(path):
    """Keep the exact UTF-8 bodies and the proxy's times, including failed writes."""
    with path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row['method'] == 'POST' and row['path'] == '/internal/usage':
                yield dict(request_body=row['request_body'], status=row['status'],
                           sent_ms=row['sent_ms'], ended_ms=row['ended_ms'],
                           ack_suppressed=row.get('ack_suppressed', False), refused=row.get('refused', False))


def jsonl(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream]


def read(path):
    return json.loads(path.read_bytes())


def cpu_count(ranges):
    count = 0
    for part in ranges.split(','):
        low, _, high = part.partition('-')
        count += int(high or low) - int(low) + 1
    return count


def observed_topology(facility, out):
    result = []
    for node in facility.nodes:
        name = node['name']
        cpus, maximum = facility.info[name]['kernel_cgroup']
        row = {'name': name, 'cpus': cpu_count(cpus), 'mem_mb': int(maximum) // (1024 * 1024),
               'device_socket': None, 'simaccel_version': None, 'hbm_bytes': 0}
        if name in facility.devices:
            info = read(out / f'{name}-device-info.json')
            version = info['interface_version']
            if info['core_semantics'] != 'simaccel-core/v0':
                raise ValueError(f'{name}: unexpected daemon core semantics')
            row.update(device_socket=node['devices'][0]['socket'],
                       simaccel_version=f"{version['major']}.{version['minor']}",
                       hbm_bytes=int(info['hbm_bytes']))
        result.append(row)
    return result


def observed_slow_timing(out, origin_ns, fault):
    """Retain the daemon's own activation and first effect in the sealed fault."""
    enrolled = read(out / 'slow-enrollment.json')['fault']
    observed = read(out / 'slow-final.json')
    if (any(observed[key] != enrolled[key] for key in
            ('id', 'kind', 'factor', 'start_ns', 'end_ns', 'label'))
            or observed['kind'] != 'FAULT_SLOW' or observed['factor'] != fault['factor']
            or int(observed['start_ns']) != origin_ns + round(fault['started_ms'] * 1e6)
            or int(observed['end_ns']) != origin_ns + round(fault['ended_ms'] * 1e6)
            or observed['phase'] != 'FAULT_ENDED' or observed['ended_by'] != 'FAULT_END_WINDOW'
            or int(observed['effects']) <= 0):
        raise evidence.Missing('daemon SLOW record does not match the scheduled window')
    return {key: int(observed[key]) - origin_ns for key in ('applied_ns', 'first_effect_ns')}


def phase_at(at_ms, phase_summary):
    """The part of the trial that was running at this time."""
    started = [(row['started_ms'], phase) for phase, row in phase_summary.items() if row['started_ms'] <= at_ms]
    return max(started)[1] if started else 'incident'


def from_capture(facility, out, seed, plan, origin_ns, capture_begin_ns, capture_end_ms, clock_error,
                 epoch_ms, duration_ms, faults, samples, wire_receipt, devices, phase_summary, retry_ids, gaps):
    gaps = dict(gaps)
    for phase, row in phase_summary.items():
        if 'collection_error' in row:
            gaps[phase] = row['collection_error']
    for error in wire_receipt['errors']:
        gaps[phase_at(error['at_ms'], phase_summary)] = error['detail']
    for fault in faults:
        if fault['kind'] == 'SLOW':
            try:
                fault.update(observed_slow_timing(out, origin_ns, fault))
            except (evidence.Missing, OSError, ValueError, KeyError) as error:
                gaps['slowdown'] = f'{type(error).__name__}: {error}'
    calls = jsonl(out / 'incident-calls.jsonl')
    root = out / 'subtrials'
    for phase in FULL_PHASES:
        calls.extend(read(root / phase / 'logical-calls.json'))
        fault_path = root / phase / 'faults.json'
        if fault_path.is_file():
            faults.extend(read(fault_path))
    billing = {'usage_reports': [], 'ledger_snapshots': [], 'settlement_replays': []}
    observations = root / 'billing-replay-and-restart/billing-observations.json'
    if observations.is_file():
        billing = read(observations)
        faults.append(billing['fault'])
    wire_path = out / 'incident-wire.jsonl'
    wire = jsonl(wire_path)
    for row in wire:
        if row['tag'] is None:
            row['tag'] = ''
    pairs = []
    identifiers = [identifier for ids in retry_ids.values() for identifier in ids]
    for pair in capture_pairs(wire_path, identifiers):
        attempts = pair['attempts']
        # Retain actual paired attempts. A refusal with no retry remains in the raw
        # wire and logical call channels and cannot establish the pair predicate.
        if len(attempts) >= 2:
            pairs.append({'first': attempts[0]['id'], 'second': attempts[1]['id']})
    legacy_path = out / 'legacy-ledger.json'
    launch = facility.deployment
    run = {'plan': plan, 'seed': seed, 'duration_ms': duration_ms, 'epoch_ms': epoch_ms,
           'clock_offset_error_ms': clock_error, 'capture_begin_ms': (capture_begin_ns - origin_ns) / 1e6,
           'capture_end_ms': capture_end_ms, 'topology': observed_topology(facility, out),
           'deployment': {'started_ms': (launch['start_ns'] - origin_ns) / 1e6,
                          'ready_ms': (launch['ready_ns'] - origin_ns) / 1e6,
                          **{key: launch[key] for key in ('exit_code', 'endpoints', 'unreachable', 'selftest_exit_code',
                                                          'selftest_xml', 'status_output', 'running_after_down')
                             if key in launch}},
           'gaps': gaps,
           'calls': calls, 'wire': wire, 'faults': faults, 'fault_samples': samples,
           'sequences': [row for d in devices.values() for row in d['sequences']],
           'device_steps': [row for d in devices.values() for row in d['steps']],
           'device_errors': [row for d in devices.values() for row in d['native_errors']],
           'device_counters': [d['counters'] for d in devices.values()],
           'usage_queries': billing['usage_reports'], 'ledger_snapshots': billing['ledger_snapshots'],
           'legacy_ledger': read(legacy_path) if legacy_path.is_file() else [],
           'settlement_attempts': list(settlement_attempts(out / 'settlement-wire.jsonl')),
           'settlement_replays': billing['settlement_replays'], 'retry_after_pairs': pairs}
    run['channel_seals'] = {
        name: {'records': len(run[name]), 'sha256': hashlib.sha256(evidence.canonical(run[name])).hexdigest(),
               'dropped': wire_receipt['dropped'] if name == 'wire' else 0}
        for name in evidence.CHANNELS
    }
    return run


def payload(source_hash, runs, deployment_failure=None):
    trials = {(run['plan'], run['seed']) for run in runs}
    if len(trials) != len(runs):
        raise evidence.Missing('duplicate plan and seed')
    result = {'schema': 's2-raw-evidence-v1', 'source_sha256': source_hash,
              'oracle_sha256': evidence.oracle_digest(), 'collector': 's2-topology-driver-v1',
              'oracle_version': 'simaccel-core/v0+simtok/v0', 'run_id': str(uuid.uuid4()), 'runs': runs}
    if deployment_failure is not None:
        result['deployment_failure'] = deployment_failure
    return result


def dump(path: Path, value):
    with path.open('w') as stream:
        json.dump(value, stream, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
        stream.write('\n')
