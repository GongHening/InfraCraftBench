# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Cut one engine off the network in one direction while streams and other calls are running."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path

from arrivals import since
import partition
from probes import SDKS, TENANTS, full_length, message, private_draws, run_sdk_probes


PHASE = 'isolation-continuation'
PLAN = json.loads((Path(__file__).resolve().parents[1] / 'oracle/plans.json').read_bytes())[PHASE]
WORDS = ('route', 'health', '雪', 'replica', 'stream')


def tenants():
    # The quota of a tenant covers its streams of one round. It is used up when one of them has to be resumed.
    return [{'id': f'cutoff-{direction}-{sdk}', 'rpm': PLAN['streams'] // len(SDKS)}
            for direction in PLAN['directions'] for sdk in SDKS]


def round_rows(seed, trial_key, oracle, direction, first_ms):
    rng = private_draws(trial_key, f'{PHASE}:{direction}')

    def draw(tokens, stream):
        body = message({'model': PLAN['model'], 'max_tokens': tokens, 'temperature': 0, 'top_p': 1,
                        'seed': rng.randrange(2**31)}, ' '.join(rng.choices(WORDS, k=48)))
        return {**body, 'stream': True, 'stream_options': {'include_usage': True}} if stream else body

    def row(role, index, tenant, body, at_ms, timeout_ms):
        identifier, sdk = f'cutoff-{seed}-{direction}-{role}-{index}', SDKS[index % 2]
        return {'id': identifier, 'phase': PHASE, 'case': f'{direction}-{role}', 'client': f'cutoff-{role}-{sdk}',
                'sdk': sdk, 'tenant': tenant, 'key': identifier, 'model': PLAN['model'],
                'traffic_class': 'interactive', 'at_ms': at_ms, 'timeout_ms': timeout_ms, 'body': body}

    rows = [row('stream', index, f'cutoff-{direction}-{SDKS[index % 2]}',
                full_length(oracle, lambda: draw(PLAN['stream_tokens'], True)), first_ms, PLAN['stream_timeout_ms'])
            for index in range(PLAN['streams'])]
    interval_ms = 1000 // PLAN['calls_per_s']
    arrivals = [first_ms + at for at in range(interval_ms, PLAN['calls_ms'] + 1, interval_ms)]
    arrivals += [first_ms + PLAN['burst_at_ms']] * PLAN['burst']
    rows += [row('call', index, TENANTS[index % 2], draw(PLAN['call_tokens'], index % 4 >= 2), at_ms,
                 PLAN['call_timeout_ms']) for index, at_ms in enumerate(sorted(arrivals))]
    return rows


def cut(facility, capture, directory, seed, origin_ns, row, direction, spared):
    base = dict(scope=PHASE, signal=0, factor=1, direction=direction, probe_id=f'{PHASE}-{seed}-{direction}',
                prefix_tokens=PLAN['prefix'])
    owners = partition.serving(capture, origin_ns, row)
    if not owners:
        return partition.no_cut(base, origin_ns)
    # The engine with most watched streams, preferably another one in each round.
    name = min(owners, key=lambda name: (name in spared, -owners[name], name))
    node = next(node for node in facility.nodes if node['name'] == name)
    return {**base, **partition.isolate(facility, node, directory, origin_ns, direction=direction,
                                        duration_ms=PLAN['partition_ms'])}


def execute(facility, capture, out, seed, origin_ns, clock, cpus, record):
    out.mkdir()
    faults = []
    for direction in PLAN['directions']:
        stage = out / direction
        stage.mkdir()
        rows = round_rows(seed, facility.trial_key, facility.oracle, direction, 0)
        watched = [row for row in rows if row['case'] == f'{direction}-stream']
        capture.watch([row['id'] for row in watched], PLAN['prefix'])
        try:
            first_ms = since(origin_ns) + 8000
            for row in rows:
                row['at_ms'] += first_ms
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(cut, facility, capture, stage, seed, origin_ns, watched[0], direction,
                                     {fault['target'] for fault in faults})
                record(rows, run_sdk_probes(facility, capture, stage, rows, origin_ns, clock, cpus))
                faults.append(future.result())
            # The relay holds the connections to the lost engine until the deadlines of their calls.
            remaining = max(row['at_ms'] + row['timeout_ms'] for row in rows) - since(origin_ns)
            capture.await_idle(max(20, remaining / 1000 + 5))
        finally:
            capture.unwatch()
    return faults
