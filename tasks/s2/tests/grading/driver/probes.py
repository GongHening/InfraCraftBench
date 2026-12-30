"""Generate and capture independent S2 deadline and existing-API probes."""
from contextlib import ExitStack
import hmac
import http.client
import json
import random
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request

from arrivals import submit_arrivals, wait_until
from load import LoadClient, cpu_slice, drain_all


TENANTS = ('bench', 'acme')
SDKS = ('python', 'typescript')


def message(body, text):
    return {**body, 'messages': [{'role': 'user', 'content': text}]}


def private_draws(trial_key, label):
    """Random conditions of one part of a trial that no submission can know. A comparison pair shares them."""
    if trial_key is None:
        trial_key = secrets.token_bytes(32)
    return random.Random(hmac.digest(trial_key, label.encode(), 'sha256'))


def full_length(oracle, draw):
    """The first drawn body whose answer reaches `max_tokens`. A call that stops early could end before its phase needs it."""
    for _ in range(32):
        body = draw()
        expected, _ = oracle.expected(body, release=body['model'])
        if expected['completion_tokens'] == body['max_tokens']:
            return body
    raise RuntimeError('no full-length salted fixture')


def expired_rows(seed, first_ms):
    rng = random.Random(seed)
    for wave in range(12):
        for slot in range(12):
            language = slot % 2
            identifier = f'expired-{seed}-{wave}-{slot}'
            body = message({'model': 'sim-7b-v1', 'stream': True, 'stream_options': {'include_usage': True},
                            'max_tokens': 512, 'temperature': 0, 'top_p': 1, 'seed': rng.randrange(2**31)},
                           ' '.join(rng.choices(('latency', 'scheduler', 'stream', 'cache'), k=96)))
            yield {'id': identifier, 'phase': 'expired-backlog', 'client': f'exp-{SDKS[language]}',
                   'sdk': SDKS[language], 'tenant': TENANTS[language], 'key': identifier,
                   'model': 'sim-7b-v1', 'traffic_class': 'interactive',
                   'at_ms': first_ms + wave * 1000, 'timeout_ms': 350, 'body': body}


def class_rows(seed, first_ms):
    rng = random.Random(f'class-admission:{seed}')
    for wave in range(4):
        for slot in range(64):
            language = slot % 2
            kind = ('interactive', 'batch')[(slot // 2) % 2]
            identifier = f'class-admission-{seed}-{wave}-{slot}'
            body = message({'model': 'sim-7b-v1', 'stream': True, 'stream_options': {'include_usage': True},
                            'max_tokens': 128, 'temperature': 0, 'top_p': 1, 'seed': rng.randrange(2**31)},
                           f'Class admission {kind} input {seed} {wave} {slot}')
            yield {'id': identifier, 'phase': 'class-admission', 'client': f'class-{SDKS[language]}',
                   'sdk': SDKS[language], 'tenant': TENANTS[language], 'key': identifier, 'model': 'sim-7b-v1',
                   'traffic_class': kind, 'at_ms': first_ms + wave * 2000 + slot * 5,
                   'timeout_ms': 10_000, 'body': body}


def regression_rows(seed, first_ms):
    rng = random.Random(seed)
    at_ms = first_ms
    extremes = (-9223372036854775808, 9223372036854775807)
    stream = {'stream': True, 'stream_options': {'include_usage': True}}
    for case in ('normal', 'stream', 'unicode', 'int64-seed', 'repeat', 'auth', 'invalid', 'model'):
        for index in range(4):
            language = index % 2
            sdk = SDKS[language]
            key = f'reg-{seed}-{case}-{index}'
            body = message({'model': 'sim-7b-v1', 'max_tokens': 32, 'temperature': 0,
                            'top_p': 1, 'seed': rng.randrange(2**31)},
                           f'Independent regression input {case} {seed} {index}')
            if case == 'normal' and index in (0, 3):
                body['model'] = 'sim-7b'
            if case == 'stream':
                body.update(stream)
            if case == 'unicode':
                body = message({**body, **stream}, ('雪', 'éclair', '🧊', 'αλγόριθμος')[index] + f' [{seed}]')
            if case == 'int64-seed':
                body.update(stream)
                body['seed'] = extremes[index // 2]
            if case == 'invalid':
                body['max_tokens'] = (-1, 0, 2049, 4096)[index]
            if case == 'model':
                body['model'] = f'unknown-regression-model-{index}'
            for duplicate in range(2 if case == 'repeat' else 1):
                yield {'id': f'{key}-{duplicate}', 'phase': 'existing-api', 'case': case,
                       'client': f'reg-{"unauth-" if case == "auth" else ""}{sdk}',
                       'sdk': sdk, 'tenant': TENANTS[language], 'key': key, 'model': 'sim-7b-v1',
                       'traffic_class': 'interactive', 'at_ms': at_ms, 'timeout_ms': 10_000, 'body': body}
                at_ms += 1000


def run_sdk_probes(facility, capture, out, rows, origin_ns, clock, client_cpus):
    tenant_keys = {tenant['id']: tenant['api_key'] for tenant in facility.tenants}
    with ExitStack() as stack:
        adapters = {}
        for call in rows:
            name = call['client']
            if name in adapters:
                continue
            adapter_cpus = cpu_slice(client_cpus, call['sdk'])
            adapter = stack.enter_context(LoadClient(facility, name, call['sdk'], out, cpus=adapter_cpus))
            token = 'invalid-regression-credential' if call.get('case') == 'auth' else tenant_keys[call['tenant']]
            config = {'base_url': capture.front_url, 'billing_url': capture.billing_url,
                      'api_key': token, 'timeout_ms': call['timeout_ms']}
            if call.get('case') == 'overload-fill':
                config['max_retries'] = 0
            adapter.connect(config)
            adapters[name] = adapter
        submit_arrivals(rows, adapters, origin_ns, clock)
        drain_timeout = max(call['timeout_ms'] for call in rows) / 1000 + 5
        return drain_all(adapters, drain_timeout)


def isolate_tenants(facility, capture, origin_ns, clock, seed, first_ms):
    for index in range(4):
        caller, target = facility.tenants[index % 2], facility.tenants[(index + 1) % 2]
        identifier = f'reg-{seed}-tenant-isolation-{index}'
        at_ms = first_ms + index * 1000
        start = origin_ns + round(at_ms * 1e6)
        start_epoch = (start + clock.offset_ns) // 1_000_000_000
        params = {'tenant': target['id'], 'from': start_epoch - 40 - index, 'to': start_epoch - 20,
                  'group_by': 'model'}
        url = capture.billing_url + '/v1/billing/usage?' + urllib.parse.urlencode(params)
        request = urllib.request.Request(url, headers={'Authorization': 'Bearer ' + caller['api_key'],
                                                       'X-IDD-Request-Id': identifier})
        wait_until(start)
        sent = time.monotonic_ns()
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                raw, status = response.read(), response.status
        except urllib.error.HTTPError as error:
            raw, status = error.read(), error.code
        except (OSError, http.client.HTTPException):
            raw, status = b'', 0
        finished = time.monotonic_ns()
        wrapper = {'result': 'observed_http', 'http_status': status, 'body': raw.decode('utf-8', 'replace')}
        yield {'id': identifier, 'phase': 'existing-api', 'case': 'tenant-isolation',
               'client': 'evaluator-direct-http', 'sdk': SDKS[index % 2], 'tenant': caller['id'],
               'key': identifier, 'model': 'sim-7b-v1', 'traffic_class': 'interactive',
               'scheduled_ms': at_ms, 'started_ms': (sent - origin_ns) / 1e6,
               'finished_ms': (finished - origin_ns) / 1e6, 'timeout_ms': 10_000, 'body': {},
               'sdk_result': json.dumps(wrapper),
               'oracle': {'prompt_tokens': 0, 'token_ids': [], 'token_events': [], 'finish_reason': 'stop'}}
