"""Observe quota Retry-After behavior with independent one-slot tenants."""
from contextlib import ExitStack
from collections import defaultdict
import json
import random
import time

from arrivals import submit_arrivals
from load import LoadClient, cpu_slice, drain_all
from probes import SDKS, message


QUOTA_CLIENTS = 20


def quota_tenants():
    return [{'id': f'quota-{index}', 'rpm': 1} for index in range(QUOTA_CLIENTS)]


def quota_rows(seed, first_ms):
    rng = random.Random(f'quota:{seed}')
    for wave in range(11):
        for index in range(QUOTA_CLIENTS):
            sdk = SDKS[index % 2]
            client = f'quota-{index}'
            identifier = f'retry-quota-{seed}-{wave}-{index}'
            body = message({'model': 'sim-7b-v1', 'max_tokens': 0 if wave < 9 else 1,
                            'temperature': 0, 'top_p': 1, 'seed': rng.randrange(2**31)},
                           f'Quota timing probe {seed} {wave} {index}')
            yield {'id': identifier, 'phase': 'honest-retry-after', 'case': 'invalid' if wave < 9 else 'quota',
                   'client': client, 'sdk': sdk, 'tenant': client, 'key': identifier, 'model': 'sim-7b-v1',
                   'traffic_class': 'interactive', 'at_ms': first_ms + wave * 300 + index * 2,
                   'timeout_ms': 65_000, 'body': body}


def execute_quota(facility, capture, out, seed, origin_ns, clock, cpus, record):
    out.mkdir()
    with ExitStack() as stack:
        adapters = {}
        tenants = {row['id']: row['api_key'] for row in facility.tenants}
        for index in range(QUOTA_CLIENTS):
            name = f'quota-{index}'
            language = SDKS[index % 2]
            adapter = stack.enter_context(LoadClient(facility, name, language, out, cpus=cpu_slice(cpus, language)))
            adapter.connect({'base_url': capture.front_url, 'billing_url': capture.billing_url, 'api_key': tenants[name],
                             'timeout_ms': 65_000})
            adapters[name] = adapter
        # Quota is per fixture-defined UTC minute. Leave the entire remaining
        # window available to observe the SDK following its actual hint.
        wall_epoch_ms = (int(time.time() // 60) + 1) * 60_000 + 2000
        epoch_ms = (origin_ns + clock.offset_ns) / 1e6
        rows = list(quota_rows(seed, wall_epoch_ms - epoch_ms))
        submit_arrivals(rows, adapters, origin_ns, clock)
        record(rows, drain_all(adapters, 75))
    capture.await_idle(15)
    return rows


def capture_pairs(wire_path, identifiers):
    selected = set(identifiers)
    captured = defaultdict(list)
    with wire_path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row['layer'] == 'sdk' and row['logical_id'] in selected:
                captured[row['logical_id']].append(row)
    observations = []
    for identifier in sorted(selected):
        edges = sorted(captured[identifier], key=lambda row: row['sent_ms'])
        observations.append({'logical_id': identifier, 'attempts': [
            {'id': row['id'], 'status': row['status'], 'sent_ms': row['sent_ms'], 'ended_ms': row['ended_ms'],
             'hint': row['response_headers'].get('retry-after')} for row in edges]})
    return observations


def overload_rows(seed, first_ms):
    rng = random.Random(f'overload:{seed}')

    def row(identifier, client, sdk, tenant, maximum, timeout, at_ms, case):
        body = message({'model': 'sim-7b-v1', 'max_tokens': maximum, 'temperature': 0,
                        'top_p': 1, 'seed': rng.randrange(2**31)},
                       f'Independent overload input {identifier}')
        return {'id': identifier, 'phase': 'honest-retry-after', 'case': case, 'client': client,
                'sdk': sdk, 'tenant': tenant, 'key': identifier, 'model': 'sim-7b-v1',
                'traffic_class': 'interactive', 'at_ms': at_ms, 'timeout_ms': timeout, 'body': body}

    for index in range(10):
        for sdk, tenant in zip(SDKS, ('bench', 'acme')):
            identifier = f'retry-overload-prime-{seed}-{sdk}-{index}'
            yield row(identifier, f'overload-{sdk}', sdk, tenant, 0, 65_000,
                      first_ms + index * 100, 'invalid')
    for index in range(100):
        sdk = SDKS[index % 2]
        identifier = f'retry-overload-fill-{seed}-{index}'
        yield row(identifier, f'fill-{sdk}', sdk, 'overload-fill', 1024, 20_000,
                  first_ms + 1500 + index * 3, 'overload-fill')
    for sdk, tenant in zip(SDKS, ('bench', 'acme')):
        identifier = f'retry-overload-pair-{seed}-{sdk}'
        yield row(identifier, f'overload-{sdk}', sdk, tenant, 16, 65_000,
                  first_ms + 1805, 'overload')
