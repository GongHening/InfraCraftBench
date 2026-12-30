# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Overlapping calls that share an idempotency key, and keys used again for another request."""
import json
from pathlib import Path

from arrivals import since
from probes import SDKS, full_length, message, private_draws, run_sdk_probes


PHASE = 'concurrent-keys'
PLAN = json.loads((Path(__file__).resolve().parents[1] / 'oracle/plans.json').read_bytes())[PHASE]
# The SDKs write non-ASCII text and round numbers differently: equal requests of a group differ in their bytes.
WORDS = ('latency', 'Schlüssel', '雪', 'scheduler', 'café')


def tenants():
    return [{'id': PLAN['tenant'], 'rpm': 0}]


def groups(kind, seed, rng, oracle):
    """The key and the body of every group of one kind. Half of them are streams."""
    for group in range(PLAN[f'{kind}_groups']):
        def draw():
            body = message({'model': PLAN['model'], 'temperature': PLAN['temperature'], 'top_p': PLAN['top_p'],
                            'seed': rng.randrange(2**31), 'max_tokens': PLAN[f'{kind}_tokens']},
                           ' '.join(rng.choices(WORDS, k=48)))
            return {**body, 'stream': True, 'stream_options': {'include_usage': True}} if group % 4 >= 2 else body

        yield f'keys-{seed}-{kind}-{group}', full_length(oracle, draw)


def shared_rows(seed, trial_key, oracle, first_ms):
    rng = private_draws(trial_key, PHASE)

    def row(case, caller, sdk, key, body, at_ms):
        leaves = case == 'leader'
        return {'id': f'{key}-{caller}', 'phase': PHASE, 'case': case, 'client': f'{"leaver" if leaves else "keys"}-{sdk}',
                'sdk': sdk, 'tenant': PLAN['tenant'], 'key': key, 'model': PLAN['model'], 'traffic_class': 'interactive',
                'at_ms': at_ms, 'timeout_ms': PLAN['leader_timeout_ms' if leaves else 'timeout_ms'], 'body': body}

    joined = list(groups('joined', seed, rng, oracle))
    for group, (key, body) in enumerate(joined):
        for caller in range(PLAN['callers']):
            yield row('joined', caller, SDKS[(group + caller) % 2], key, body,
                      first_ms + group * 500 + caller * PLAN['joined_spacing_ms'])
    start = first_ms + len(joined) * 500 + 1500
    abandoned = list(groups('abandoned', seed, rng, oracle))
    for group, (key, body) in enumerate(abandoned):
        at_ms = start + group * 1000
        yield row('leader', 0, SDKS[group % 2], key, body, at_ms)
        for caller in range(1, PLAN['callers']):
            yield row('follower', caller, SDKS[caller % 2], key, body, at_ms + PLAN['follower_delay_ms'])
    # The first groups have long finished by now.
    start += len(abandoned) * 1000
    for index, (key, body) in enumerate(joined[:PLAN['conflicts']]):
        yield row('conflict', 'other', SDKS[index % 2], key, {**body, 'seed': body['seed'] ^ 1}, start + index * 100)


def execute(facility, capture, out, seed, origin_ns, clock, cpus, record):
    out.mkdir()
    rows = list(shared_rows(seed, facility.trial_key, facility.oracle, 0))
    first_ms = since(origin_ns) + 8000
    for row in rows:
        row['at_ms'] += first_ms
    record(rows, run_sdk_probes(facility, capture, out, rows, origin_ns, clock, cpus))
    return []
