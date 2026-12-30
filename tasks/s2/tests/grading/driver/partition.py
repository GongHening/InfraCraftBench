# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Isolate a running engine selected from a live streaming dispatch."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hmac
import json
from pathlib import Path
import random
import secrets
import socket
import sys
import time

from arrivals import since, wait_until
from capture_process import PrefixUnavailable
from facility import shell, write
from probes import full_length, message, run_sdk_probes


PHASE = 'live-continuation'
PLAN = json.loads((Path(__file__).resolve().parents[1] / 'oracle/plans.json').read_bytes())[PHASE]
RULES = {'inbound': ('INPUT', '!', '-i', 'lo', '-j', 'DROP'), 'outbound': ('OUTPUT', '!', '-o', 'lo', '-j', 'DROP')}


def tenants():
    # A dedicated single-call tenant makes the usage report unambiguous
    # even when unrelated partial streams have broad settlement bounds.
    return [{'id': 'handoff-' + sdk, 'rpm': 0} for sdk in PLAN['sdks']]


def prefix_length(trial_key, sdk):
    minimum, maximum = PLAN['prefix_min'], PLAN['prefix_max']
    if trial_key is None:
        return minimum + secrets.randbelow(maximum - minimum + 1)
    draw = hmac.digest(trial_key, f'{PHASE}:{sdk}'.encode(), 'sha256')
    return random.Random(draw).randint(minimum, maximum)


def fixture(seed, sdk, oracle):
    rng = random.Random(f'{PHASE}:{sdk}:{seed}')
    identifier = f'{PHASE}-{seed}-{sdk}'

    def draw():
        return message({'model': PLAN['model'], 'temperature': PLAN['temperature'], 'top_p': PLAN['top_p'],
                        'seed': rng.randrange(2**31), 'stream': True,
                        'stream_options': {'include_usage': True}, 'max_tokens': PLAN['max_tokens']},
                       ' '.join(rng.choices(('stream', 'checkpoint', '雪', 'decode', 'prefix'), k=64)))

    return dict(id=identifier, key=identifier, phase=PHASE, sdk=sdk, client='live-' + sdk,
                tenant='handoff-' + sdk, model=PLAN['model'], body=full_length(oracle, draw),
                traffic_class='interactive', timeout_ms=PLAN['timeout_ms'])


def drops(command, chain):
    # Numeric, exact counters. Our unconditional non-loopback rule is first.
    lines = shell(*command, '-n', '-v', '-x', '-L', chain, '--line-numbers').stdout.splitlines()
    fields = next(line.split() for line in lines if line.split()[:1] == [b'1'])
    if fields[3] != b'DROP':
        raise RuntimeError('unexpected filter at partition boundary')
    return int(fields[1])


def isolate(facility, node, directory, origin_ns, *, direction='both', duration_ms=PLAN['partition_ms']):
    """Drop the network traffic of a node in one or both directions, and report what the filters saw."""
    prior = facility.agent(node, 'GET', '/v1/services/engine', timeout=2)
    if prior['state'] != 'running':
        raise RuntimeError('engine not running before partition')
    container = facility.name + '-' + node['name']
    pid = shell('docker', 'inspect', '--format', '{{.State.Pid}}', container).stdout.decode().strip()
    if not pid.isdecimal() or int(pid) <= 1:
        raise RuntimeError('invalid namespace PID')
    namespace = ('nsenter', '-t', pid, '-n')
    command = (*namespace, 'iptables', '-w')
    rules = [rule for name, rule in RULES.items() if direction in (name, 'both')]
    arming = time.monotonic_ns()
    with ExitStack() as undo:
        for rule in rules:
            shell(*command, '-I', *rule)
            undo.callback(shell, *command, '-D', *rule)
        start = time.monotonic_ns()
        # Exercise the filters even if a well-fenced participant sends
        # nothing. The probes originate outside participant processes.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.sendto(b's2', (node['address'], 9))
        shell(*namespace, sys.executable, '-I', '-c',
              'import socket,sys\nwith socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:\n'
              '    try: s.sendto(b"s2",(sys.argv[1],9))\n'
              '    except PermissionError: pass', facility.gateway, timeout=3)
        wait_until(start + duration_ms * 1_000_000)
        for rule in rules:
            shell(*command, '-C', *rule)
        dropped = {rule[0]: drops(command, rule[0]) for rule in rules}
    # Include rule removal in the observed interval. ExitStack has now
    # verified every removal, even if one of the commands was slow.
    end = time.monotonic_ns()
    # The old transport is free to deliver delayed/retransmitted bytes now.
    after = facility.agent(node, 'GET', '/v1/services/engine', timeout=3)
    write(directory / 'engine-identity.json', {'before': prior, 'after': after})
    return dict(kind=PLAN['kind'], target=node['name'], direction=direction, arming_ms=(arming-origin_ns)/1e6,
                started_ms=(start-origin_ns)/1e6,
                ended_ms=(end-origin_ns)/1e6, pid=prior['pid'], process_start_ms=prior['started_at_ms'],
                pid_after=after['pid'] if after['state'] == 'running' else 0,
                process_start_after_ms=after['started_at_ms'] if after['state'] == 'running' else 0,
                ingress_drops=dropped.get('INPUT', 0), egress_drops=dropped.get('OUTPUT', 0))


def serving(capture, origin_ns, row):
    """The dispatches per engine once every watched stream has its prefix, or none if that does not happen."""
    # Keep observing until the original logical operation expires. The
    # authenticated timestamps quantify actual prefix delivery latency.
    remaining = row['at_ms'] + row['timeout_ms'] - since(origin_ns)
    try:
        return capture.wait_for_prefixes(max(0, remaining/1000) + 2)
    except PrefixUnavailable:
        return Counter()


def no_cut(base, origin_ns):
    """Preserve a behavioral failure (reject, short reply or parallel execution). Never invent a
    successful injection on an idle node."""
    now = since(origin_ns)
    return dict(base, kind='NO_CUT', target='', started_ms=now, ended_ms=now)


def cut(facility, capture, directory, origin_ns, row, threshold):
    base = dict(scope=PHASE, signal=0, factor=1, probe_id=row['id'], prefix_tokens=threshold)
    owners = serving(capture, origin_ns, row)
    if sum(owners.values()) != 1:
        return no_cut(base, origin_ns)
    node = next(n for n in facility.nodes if n['name'] in owners)
    return {**base, **isolate(facility, node, directory, origin_ns)}


def execute(facility, capture, out, seed, origin_ns, clock, cpus, record):
    out.mkdir()
    faults = []
    for sdk in PLAN['sdks']:
        stage = out / sdk
        stage.mkdir()
        row = fixture(seed, sdk, facility.oracle)
        threshold = prefix_length(facility.trial_key, sdk)
        capture.watch([row['id']], threshold, positions=True)
        try:
            row['at_ms'] = since(origin_ns) + 8000
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(cut, facility, capture, stage, origin_ns, row, threshold)
                frames = run_sdk_probes(facility, capture, stage, [row], origin_ns, clock, cpus)
                record([row], frames)
                faults.append(future.result())
            # A fenced sequence may leave an idle HTTP connection behind.
            # The relay reads it up to the original deadline and may see
            # TCP retransmissions long after the SDK finished successfully.
            remaining = row['at_ms'] + row['timeout_ms'] - since(origin_ns)
            capture.await_idle(max(20, remaining/1000 + 5))
        finally:
            capture.unwatch()
    return faults
