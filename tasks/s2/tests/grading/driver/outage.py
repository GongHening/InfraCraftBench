# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Complete units while billing is unreachable, and kill the gateway before their usage can be delivered."""
import json
from pathlib import Path
import random
import time

from arrivals import since, wait_until
from facility import accepts, write
from probes import SDKS, message, run_sdk_probes


PHASE = 'settlement-recovery'
PLAN = json.loads((Path(__file__).resolve().parents[1] / 'oracle/plans.json').read_bytes())[PHASE]


def tenants():
    return [{'id': tenant, 'rpm': 0} for tenant in PLAN['tenants']]


def unit_rows(seed, case, first_ms):
    """One call for each unit. The case `replay` repeats the calls of the case `first`."""
    rng = random.Random(f'{PHASE}:{seed}')
    for index in range(PLAN['units']):
        language = index % 2
        key = f'outage-{seed}-{index}'
        body = message({'model': PLAN['model'], 'max_tokens': PLAN['max_tokens'], 'temperature': 0, 'top_p': 1,
                        'seed': rng.randrange(2**31)}, f'Usage of unit {seed} {index} completed during an outage')
        if index % 4 >= 2:
            body.update(stream=True, stream_options={'include_usage': True})
        yield {'id': f'{key}-{case}', 'phase': PHASE, 'case': case, 'client': f'outage-{case}-{SDKS[language]}',
               'sdk': SDKS[language], 'tenant': PLAN['tenants'][language], 'key': key, 'model': PLAN['model'],
               'traffic_class': 'interactive', 'at_ms': first_ms + index * 100, 'timeout_ms': PLAN['timeout_ms'],
               'body': body}


def kill_gateway(facility, out, origin_ns, clock):
    front = facility.nodes[0]
    prior = facility.agent(front, 'GET', '/v1/services/gateway', timeout=2)
    if prior['state'] != 'running':
        raise RuntimeError('gateway not running before its SIGKILL')
    replies, fault = facility.sigkill(front, 'gateway', prior, target='gateway', scope=PHASE,
                                      epoch_ms=(origin_ns + clock.offset_ns) / 1e6)
    write(out, replies)
    deadline = time.monotonic() + 15
    while not accepts(facility.endpoints['services']['llm'][0]) and time.monotonic() < deadline:
        time.sleep(.05)
    return fault


def execute(facility, capture, out, seed, origin_ns, clock, cpus, record):
    out.mkdir()

    def send(case):
        stage = out / case
        stage.mkdir()
        rows = list(unit_rows(seed, case, since(origin_ns) + 8000))
        frames = run_sdk_probes(facility, capture, stage, rows, origin_ns, clock, cpus)
        record(rows, frames)
        return max(frame['received_ns'] for frame in frames.values())

    faults = []
    started_ms = since(origin_ns)
    capture.hold_settlement()
    try:
        completed_ns = send('first')
        wait_until(completed_ns + PLAN['settled_before_kill_ms'] * 1_000_000)
        for index in range(PLAN['gateway_kills']):
            faults.append(kill_gateway(facility, out / f'gateway-kill-{index}.json', origin_ns, clock))
            if faults[-1]['ended_ms'] is None:
                break  # a gateway that stays down is a verdict of its own
            # Let the new process work on what it found on its volume.
            wait_until(time.monotonic_ns() + 3_000_000_000)
        wait_until(completed_ns + PLAN['outage_after_last_completion_ms'] * 1_000_000)
    finally:
        refused = capture.release_settlement()
    faults.append({'kind': PLAN['kind'], 'target': PLAN['target'], 'signal': 0, 'factor': 1, 'scope': PHASE,
                   'started_ms': started_ms, 'ended_ms': since(origin_ns), 'refused': refused})
    send('replay')
    return faults
