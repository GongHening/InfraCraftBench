"""Trigger service faults on observed concurrent streaming prefixes."""
from collections import Counter
import hashlib
import json
import random
import threading
import time

from arrivals import wait_until
from capture_process import PrefixUnavailable
from facility import shell, write
from probes import SDKS, TENANTS, message, run_sdk_probes


class PrefixBarrier:
    def __init__(self, identifiers, minimum, parse_wire):
        self.ids = set(identifiers)
        self.minimum = minimum
        self.parse_wire = parse_wire
        self.changed = threading.Condition()
        self.edge_ready = {}
        self.backend_nodes = {}
        self.peak = 0

    def opened(self, row):
        if row['logical_id'] not in self.ids:
            return
        with self.changed:
            if row['layer'] == 'sdk':
                self.edge_ready[row['id']] = (row['logical_id'], False)
            elif row['layer'] == 'backend':
                self.backend_nodes[row['id']] = (row['logical_id'], row['node'])
            self.changed.notify_all()

    def forwarded(self, row):
        if row['layer'] != 'sdk' or row['logical_id'] not in self.ids:
            return
        with self.changed:
            if self.edge_ready[row['id']][1]:
                return
            probe = {**row, 'body_b64': ''}
            parsed = self.parse_wire(probe)
            ok = len(parsed['events']) >= self.minimum and not parsed['done']
            self.edge_ready[row['id']] = (row['logical_id'], ok)
            if ok:
                self.peak = max(self.peak, len({identifier for identifier, ready in self.edge_ready.values() if ready}))
                self.changed.notify_all()

    def closed(self, row):
        if row['logical_id'] not in self.ids:
            return
        with self.changed:
            self.edge_ready.pop(row['id'], None)
            self.backend_nodes.pop(row['id'], None)
            self.changed.notify_all()

    def ready(self):
        return {ident for ident, ready in self.edge_ready.values() if ready} == self.ids

    def wait(self, timeout):
        with self.changed:
            if not self.changed.wait_for(self.ready, timeout):
                raise RuntimeError(f'peak simultaneous stream prefix coverage was {self.peak}/{len(self.ids)}')
            return Counter(node for _, node in self.backend_nodes.values())


def continuation_rows(seed, phase, first_ms, oracle):
    rng = random.Random(f'{seed}:{phase}')
    model = 'sim-7b-v2' if phase == 'sole-v2-continuation' else 'sim-7b-v1'
    for index in range(20):
        language = index % 2
        identifier = f'{phase}-{seed}-{index}'
        for _ in range(32):
            body = message({'model': model, 'temperature': 0, 'top_p': 1, 'seed': rng.randrange(2**31),
                            'stream': True, 'stream_options': {'include_usage': True}, 'max_tokens': 512},
                           ' '.join(rng.choices(('graph', 'latency', 'scheduler', 'stream', 'cache'), k=64)))
            expected, _ = oracle.expected(body)
            # A stream that ends early could be over before the last one has its prefix.
            if expected['completion_tokens'] == body['max_tokens']:
                break
        else:
            raise RuntimeError('no full-length salted stream fixture')
        yield {'id': identifier, 'phase': phase, 'client': f'{phase}-{SDKS[language]}',
               'sdk': SDKS[language], 'tenant': TENANTS[language], 'key': identifier, 'model': model,
               'traffic_class': 'interactive', 'at_ms': first_ms, 'timeout_ms': 60_000, 'body': body}


def loaded_v2_devices(facility, out):
    facts = {}
    for name, device in facility.devices.items():
        result = shell(device.control, '--socket', device.public,
                       '--service', 'simaccel.v0.SimAccel', '--method', 'GetDeviceInfo')
        info = json.loads(result.stdout)
        if info['status']['code'] != 'OK':
            raise RuntimeError(f'{device.node}: GetDeviceInfo did not succeed')
        facts[name] = info['loaded']
    write(out / 'pre-kill-models.json', facts)
    return [name for name, models in facts.items()
            if any(row['model_id'] == 'sim-7b' and row['version'] == 'v2' for row in models)]


def cut(facility, target, phase, out, capture, origin_ns, clock, scheduled_ns, timeout_ms):
    # Wait through the fixture's own logical deadline, including a cold load.
    wait_until(scheduled_ns)
    limit_ns = scheduled_ns + timeout_ms * 1_000_000
    active_at_barrier = capture.wait_for_prefixes(max(0, limit_ns - time.monotonic_ns()) / 1e9)
    n_v2 = None
    if target == 'gateway':
        name = 'gateway'
        selected = facility.nodes[0]
    else:
        name = 'engine'
        if target == 'sole-v2':
            v2_nodes = loaded_v2_devices(facility, out)
            n_v2 = len(v2_nodes)
            if n_v2 != 1 or v2_nodes[0] not in active_at_barrier:
                raise RuntimeError('a sole loaded v2 device with observed active traffic is required')
            node = v2_nodes[0]
        else:
            if not active_at_barrier:
                raise RuntimeError('no active backend to receive the scheduled engine kill')
            node = active_at_barrier.most_common(1)[0][0]
        selected = next(row for row in facility.nodes if row['name'] == node)
    prior = facility.agent(selected, 'GET', f'/v1/services/{name}', timeout=2)
    if prior['state'] != 'running':
        raise RuntimeError('the actual fault target is not running')
    # Recheck after model and process observations, immediately before sending.
    capture.wait_for_prefixes(0)
    killed = facility.agent(selected, 'POST', '/grader/signal',
                            {'name': name, 'signal': 'KILL', 'group': False}, private=True, timeout=2)
    if killed['pid'] != prior['pid'] or killed['signal'] != 'KILL':
        raise RuntimeError('node agent signaled a different process')
    after = facility.await_restart(selected, name, prior['pid'])
    events = facility.agent(selected, 'GET', '/grader/events', private=True)
    write(out / 'service-kill.json', {'node': selected['name'], 'active_at_barrier': active_at_barrier,
                                    'before': prior, 'signal': killed, 'after': after, 'events': events})
    epoch_ms = (origin_ns + clock.offset_ns) / 1e6
    row = {'kind': 'SIGKILL', 'target': target, 'signal': 9, 'pid': prior['pid'], 'factor': 1,
           'started_ms': killed['time_ms'] - epoch_ms,
           'ended_ms': after['started_at_ms'] - epoch_ms if after else None,
           'scope': phase}
    if n_v2 is not None:
        row['loaded_v2_devices'] = n_v2
    return row


def execute_continuation(facility, capture, out, seed, phase, origin_ns, clock, client_cpus, record):
    from concurrent.futures import ThreadPoolExecutor

    target = {'engine-continuation': 'engine', 'gateway-continuation': 'gateway',
              'sole-v2-continuation': 'sole-v2'}[phase]
    out.mkdir()
    rows = list(continuation_rows(seed, phase, 0, facility.oracle))
    first_ms = (time.monotonic_ns() - origin_ns) / 1e6 + 8000
    for row in rows:
        row['at_ms'] = first_ms
    capture.watch([row['id'] for row in rows], 8)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            scheduled_ns = origin_ns + round(first_ms * 1e6)
            result = pool.submit(cut, facility, target, phase, out, capture, origin_ns, clock, scheduled_ns, rows[0]['timeout_ms'])
            completions = run_sdk_probes(facility, capture, out, rows, origin_ns, clock, client_cpus)
            record(rows, completions)
            try:
                fault = result.result()
            except PrefixUnavailable:
                # Preserve the actual scheduled requests even if no kill could be
                # injected. A barrier timeout alone is never a negative verdict.
                if phase == 'sole-v2-continuation' and set(completions) == {row['id'] for row in rows}:
                    capture.await_idle(15)
                    keys = {tenant['id']: tenant['api_key'] for tenant in facility.tenants}
                    auth = {row['tenant']: hashlib.sha256(
                        ('Bearer ' + keys[row['tenant']]).encode()).hexdigest() for row in rows}
                    write(out / 'prefix-unavailable.json', {'rows': rows, 'authorization_sha256': auth})
                raise
        capture.await_idle(15)
    finally:
        capture.unwatch()
    return fault
