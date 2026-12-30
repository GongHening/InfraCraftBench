#!/usr/bin/env python3
"""Exercise the developed S2 subtrials in a standalone diagnostic deployment."""
import argparse
import json
from pathlib import Path
import time
import traceback

from arrivals import ClockSample
import billing
from capture_process import CaptureProcess
from continuation import execute_continuation
import cutoff
from facility import Facility, write
from incident import diagnostic_calls, evidence, kill_billing
import legacy
import limiter
import outage
import partition
import physical
from probes import class_rows, expired_rows, isolate_tenants, regression_rows, run_sdk_probes
import shared_keys


# The ledger snapshots of the last phase cover the units of all others.
PHASES = ('expired-backlog', 'class-admission', 'existing-api', 'quota-retry', 'overload-retry', shared_keys.PHASE,
          partition.PHASE, cutoff.PHASE, 'engine-continuation', 'gateway-continuation', outage.PHASE,
          'sole-v2-continuation', billing.PHASE)
# Phases with their own tenants, a schedule that depends on the oracle, and possibly faults.
EXPERIMENTS = {module.PHASE: module for module in (shared_keys, partition, cutoff, outage)}


def extra_tenants(phases):
    tenants = limiter.quota_tenants() if 'quota-retry' in phases else []
    if 'overload-retry' in phases:
        tenants.append({'id': 'overload-fill', 'rpm': 0})
    for phase, module in EXPERIMENTS.items():
        if phase in phases:
            tenants.extend(module.tenants())
    return tenants + legacy.tenants()


def run_phases(facility, capture, args, origin_ns, clock):
    summary = {}
    retry_ids = {}
    for phase in args.phases:
        stage = args.out / phase
        calls = []
        # Every group of calls is kept as soon as it has ended, whatever happens to the phase later.
        def record(rows, frames):
            calls.extend(diagnostic_calls(rows, frames, facility, origin_ns))

        summary[phase] = {'started_ms': (time.monotonic_ns() - origin_ns) / 1e6}
        try:
            first_ms = (time.monotonic_ns() - origin_ns) / 1e6 + 8000
            if phase == billing.PHASE:
                observations = billing.execute_billing(
                    facility, capture, stage, args.seed, origin_ns, clock, args.client_cpus, kill_billing, record,
                    args.predecessor)
                write(stage / 'billing-observations.json', observations)
            elif phase == 'quota-retry':
                rows = limiter.execute_quota(
                    facility, capture, stage, args.seed, origin_ns, clock, args.client_cpus, record)
                # The second valid call of every one-slot tenant is refused until the next minute.
                retry_ids[phase] = [row['id'] for row in rows if row['case'] == 'quota'][-limiter.QUOTA_CLIENTS:]
            elif phase == 'overload-retry':
                stage.mkdir()
                rows = list(limiter.overload_rows(args.seed, first_ms))
                frames = run_sdk_probes(facility, capture, stage, rows, origin_ns, clock, args.client_cpus)
                record(rows, frames)
                retry_ids[phase] = [row['id'] for row in rows if row['case'] == 'overload']
            elif phase in EXPERIMENTS:
                faults = EXPERIMENTS[phase].execute(
                    facility, capture, stage, args.seed, origin_ns, clock, args.client_cpus, record)
                write(stage / 'faults.json', faults)
            elif phase.endswith('continuation'):
                fault = execute_continuation(
                    facility, capture, stage, args.seed, phase, origin_ns, clock, args.client_cpus, record)
                write(stage / 'faults.json', [fault])
            else:
                stage.mkdir()
                factory = {'expired-backlog': expired_rows, 'class-admission': class_rows, 'existing-api': regression_rows}[phase]
                rows = list(factory(args.seed, first_ms))
                frames = run_sdk_probes(facility, capture, stage, rows, origin_ns, clock, args.client_cpus)
                record(rows, frames)
                if phase == 'existing-api':
                    at_ms = (time.monotonic_ns() - origin_ns) / 1e6 + 1000
                    calls.extend(isolate_tenants(facility, capture, origin_ns, clock, args.seed, at_ms))
            capture.await_idle(15)
        except Exception as error:
            stage.mkdir(exist_ok=True)
            (stage / 'failure.txt').write_text(traceback.format_exc())
            summary[phase]['collection_error'] = f'{type(error).__name__}: {error}'[:800]
        summary[phase]['observed_calls'] = len(calls)
        write(stage / 'logical-calls.json', calls)
    return summary, retry_ids


def execute(facility, args):
    args.predecessor = legacy.Predecessor(facility.trial_key, facility.oracle)
    facility.start(run_selftest=False, extra_tenants=extra_tenants(args.phases),
                   prepare_volume=args.predecessor.install)
    capture = CaptureProcess(facility, args.out, args.capture_cpus)
    try:
        if {outage.PHASE, billing.PHASE} & set(args.phases):
            capture.start_settlement()
        clock = ClockSample.read()
        origin_ns = time.monotonic_ns()
        capture.set_origin(origin_ns, clock.offset_ns)
        if args.native_daemon:
            profiles = {name: physical.model_profiles(dev, facility.oracle, args.out) for name, dev in facility.devices.items()}
            before = {name: physical.snapshot(dev, args.out, 'before') for name, dev in facility.devices.items()}
        summary, retry_ids = run_phases(facility, capture, args, origin_ns, clock)
        receipt = {'scope': 'subtrial diagnostic', 'seed': args.seed, 'phases': summary,
                   'origin_ns': origin_ns, 'wire_capture': capture.finish()}
        if args.native_daemon:
            for name, device in facility.devices.items():
                observations = physical.normalize(device, profiles[name], origin_ns, before[name],
                                                  physical.snapshot(device, args.out, 'after'),
                                                  facility.audit_files[name], receipt['wire_capture']['position_tags'])
                write(args.out / f'{name}-normalized-device.json', observations)
        for phase, identifiers in retry_ids.items():
            pairs = limiter.capture_pairs(args.out / 'incident-wire.jsonl', identifiers)
            write(args.out / phase / 'observed-attempts.json', pairs)
        write(args.out / 'summary.json', receipt)
        print(json.dumps(receipt))
    finally:
        capture.close()
    if any('collection_error' in row for row in summary.values()):
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('base', 'app', 'scratch', 'runtime', 'out'):
        parser.add_argument(f'--{name}', type=Path, required=True)
    for name in ('sut-cpus', 'facility-cpus', 'client-cpus', 'capture-cpus'):
        parser.add_argument(f'--{name}', type=lambda value: [int(cpu) for cpu in value.split(',')], required=True)
    parser.add_argument('--pilot-shared-cpus', action='store_true')
    parser.add_argument('--native-daemon', type=Path)
    parser.add_argument('--verify-participant-toolchain', action='store_true')
    parser.add_argument('--seed', type=int, choices=evidence.SEEDS, required=True)
    parser.add_argument('--phases', nargs='+', choices=PHASES, default=PHASES)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    facility = Facility(args.base, args.app, args.scratch, args.runtime, args.sut_cpus, args.facility_cpus,
                        pilot=args.pilot_shared_cpus, native_daemon=args.native_daemon)
    try:
        if args.verify_participant_toolchain:
            facility.verify_participant_images(args.out)
        execute(facility, args)
    finally:
        facility.close()


if __name__ == '__main__':
    main()
