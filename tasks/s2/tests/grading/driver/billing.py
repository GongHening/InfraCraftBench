"""Generate repeat/partial billing traffic and preserve before/after raw views."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import random
import time
import urllib.parse

from arrivals import since, wait_until
from facility import write
from ledger import snapshot_quiescent
from probes import SDKS, TENANTS, expired_rows, message, run_sdk_probes
from wire import encoded


PHASE = 'billing-replay-and-restart'


def replay_rows(seed, first_ms):
    rng = random.Random(f'billing:{seed}')
    for duplicate in range(2):
        rng.seed(f'billing:{seed}')
        for index in range(120):
            language = index % 2
            key = 'cross-tenant-key' if index < 2 else f'billing-{seed}-{index}'
            identifier = f'billing-replay-{seed}-{index}-{duplicate}'
            body = message({'model': 'sim-7b-v1', 'max_tokens': 16,
                            'temperature': 0, 'top_p': 1, 'seed': rng.randrange(2**31)},
                           f'Billing unit {seed} {index}')
            if index % 4 >= 2:
                body.update(stream=True, stream_options={'include_usage': True})
            yield {'id': identifier, 'phase': PHASE, 'client': f'bill-replay-{SDKS[language]}',
                   'sdk': SDKS[language], 'tenant': TENANTS[language], 'key': key, 'model': 'sim-7b-v1',
                   'traffic_class': 'interactive', 'at_ms': first_ms + index * 100 + duplicate * 15000,
                   'timeout_ms': 10000, 'body': body}


def partial_rows(seed, first_ms):
    for index, row in enumerate(expired_rows(seed + 1, first_ms)):
        if index == 48:
            return
        identifier = 'billing-' + row['id']
        yield {**row, 'id': identifier, 'key': identifier, 'phase': PHASE, 'client': 'bill-' + row['client']}


def crash_rows(seed, first_ms):
    rng = random.Random(f'billing-crash:{seed}')
    for index in range(30):
        language = index % 2
        identifier = f'billing-crash-{seed}-{index}'
        body = message({'model': 'sim-7b-v1', 'max_tokens': 256, 'stream': True,
                        'stream_options': {'include_usage': True}, 'temperature': 0, 'top_p': 1,
                        'seed': rng.randrange(2**31)},
                       f'Observe physical billing restart during traffic {seed} {index}')
        yield {'id': identifier, 'phase': PHASE, 'client': f'bill-crash-{SDKS[language]}',
               'sdk': SDKS[language], 'tenant': TENANTS[language], 'key': identifier, 'model': 'sim-7b-v1',
               'traffic_class': 'interactive', 'at_ms': first_ms + index * 10, 'timeout_ms': 10000,
               'body': body}


def query_usage(facility, out, origin_ns, epoch_ms, periods):
    """The usage of every tenant during the trial, and in the further periods (tenant, from, to)."""
    endpoint = facility.endpoints['services']['billing'][0]
    tenants = {tenant['id']: tenant for tenant in facility.tenants}
    now = int(time.time())
    reports = []
    for name, start, end in [*((name, int(epoch_ms // 1000), now) for name in tenants), *periods(now)]:
        tenant = tenants[name]
        params = dict(tenant=name, **{'from': start, 'to': end}, group_by='model')
        path = '/v1/billing/usage?' + urllib.parse.urlencode(params)
        headers = {'Host': endpoint, 'Authorization': 'Bearer ' + tenant['api_key'],
                   'Accept-Encoding': 'identity', 'Connection': 'close', 'User-Agent': 'InfraCraftBench-S2-evaluator'}
        connection = http.client.HTTPConnection(endpoint, timeout=5)
        sent = since(origin_ns)
        try:
            connection.request('GET', path, headers=headers)
            with connection.getresponse() as response:
                status, raw = response.status, response.read()
        except (OSError, http.client.HTTPException):
            status, raw = 0, b''
        finally:
            connection.close()
        ended = since(origin_ns)
        reports.append({'tenant': name, 'from': start, 'to': end, 'sent_ms': sent,
                        'ended_ms': ended, 'status': status, 'body_b64': encoded(raw),
                        'request_headers': {key.lower(): value for key, value in headers.items()}})
    write(out, reports)
    return reports


def execute_billing(facility, capture, out, seed, origin_ns, clock, client_cpus, kill_billing, record, predecessor):
    out.mkdir()
    epoch_ms = (origin_ns + clock.offset_ns) / 1e6
    last_completion = 0

    def repeated_rows(seed, first_ms):
        # The calls on units of the previous release fall between the two passes of the replays.
        rows = [*replay_rows(seed, first_ms), *predecessor.live_rows(PHASE, first_ms + 12_500)]
        return sorted(rows, key=lambda row: row['at_ms'])

    for name, make_rows, lead_ms in (('replays', repeated_rows, 8000), ('partial', partial_rows, 6000)):
        stage = out / name
        stage.mkdir()
        rows = list(make_rows(seed, since(origin_ns) + lead_ms))
        completions = run_sdk_probes(facility, capture, stage, rows, origin_ns, clock, client_cpus)
        record(rows, completions)
        last_completion = max([last_completion, *(result['received_ns'] for result in completions.values())])
        capture.await_idle(15)
    replays = capture.await_replays(TENANTS)
    write(out / 'verified-acknowledgment-replays.json', replays)
    wait_until(last_completion + 11_000_000_000)
    reports = query_usage(facility, out / 'usage-before.json', origin_ns, epoch_ms, predecessor.periods)
    cpus = ','.join(map(str, client_cpus))
    snapshots = [snapshot_quiescent(facility, out / 'before', origin_ns=origin_ns, epoch_ms=epoch_ms, cpus=cpus)]
    stage = out / 'crash'
    stage.mkdir()
    first_ms = since(origin_ns) + 6000
    rows = list(crash_rows(seed, first_ms))
    with ThreadPoolExecutor(max_workers=1) as pool:
        killed = pool.submit(kill_billing, facility, {'at_ms': round(first_ms + 400)}, origin_ns, clock, stage)
        completions = run_sdk_probes(facility, capture, stage, rows, origin_ns, clock, client_cpus)
        record(rows, completions)
        fault = {**killed.result(), 'scope': PHASE}
    capture.await_idle(15)
    last_completion = max([last_completion, *(result['received_ns'] for result in completions.values())])
    not_before = max(last_completion + 11_000_000_000, origin_ns + round((fault['started_ms'] + 15000) * 1e6))
    wait_until(not_before)
    reports.extend(query_usage(facility, out / 'usage-after.json', origin_ns, epoch_ms, predecessor.periods))
    snapshots.append(snapshot_quiescent(facility, out / 'after', origin_ns=origin_ns, epoch_ms=epoch_ms, cpus=cpus))
    return {'fault': fault, 'usage_reports': reports, 'ledger_snapshots': snapshots,
            'settlement_replays': sorted(replays)}
