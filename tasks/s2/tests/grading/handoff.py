# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Verify live handoff using only signed wire, device and settlement channels."""
import base64
from collections import Counter
import json

from evidence import ROOT, require


PHASE = 'live-continuation'
PLAN = json.loads((ROOT / 'oracle/plans.json').read_bytes())[PHASE]


def observation(call, fault):
    require(fault['scope'] == PHASE and fault['probe_id'] == call['id'], 'wrong partition identity')
    require(PLAN['prefix_min'] <= fault['prefix_tokens'] <= PLAN['prefix_max'], 'invalid prefix draw')
    assert fault['kind'] != 'NO_CUT', 'no single active generation at the observed prefix'
    require(fault['kind'] == PLAN['kind'] and fault['signal'] == 0, 'wrong live fault mode')
    require(0 <= fault['started_ms'] - fault['arming_ms'] <= 250, 'partition install delay')
    require(PLAN['partition_ms'] <= fault['ended_ms'] - fault['started_ms'] <= PLAN['partition_ms'] + 1000,
            'wrong isolation duration')
    require(min(fault['ingress_drops'], fault['egress_drops']) > 0, 'ineffective partition')
    require(fault['pid'] > 0 and fault['process_start_ms'] > 0, 'engine identity missing')
    assert (fault['pid'], fault['process_start_ms']) == (fault['pid_after'], fault['process_start_after_ms']), \
        'engine exited or restarted instead of surviving the partition'


def stream(view, call, fault):
    edges = view.edges(call)
    assert len(edges) in (1, 2) and all(row['status'] == 200 for row in edges), 'rejected or retried live stream'
    first, last = edges[0], edges[-1]
    stream_id = first['response_headers'].get('x-idd-stream-id')
    deadline = first['headers'].get('x-idd-deadline-ms')
    assert stream_id and deadline, 'missing stream or deadline'
    assert first['ended_ms'] >= fault['arming_ms'], 'SDK stream ended before partition installation'
    for row in edges:
        src, dst = row['headers'], row['response_headers']
        assert row['method'] == 'POST' and row['path'] == '/v1/chat/completions'
        assert src.get('idempotency-key') == call['key'] and src.get('x-idd-request-id') == call['id']
        assert src.get('x-idd-class') == call['traffic_class'], 'wrong handoff traffic class'
        assert json.loads(row['request_body']) == call['body'], 'changed handoff payload'
        assert src.get('x-idd-deadline-ms') == deadline and src.get('authorization')
        assert src['authorization'] == first['headers']['authorization']
        assert dst.get('x-idd-stream-id') == stream_id and dst.get('x-idd-release') == call['model']
    assert 'last-event-id' not in first['headers'] and 'x-idd-stream-id' not in first['headers']
    parts = [view.parsed[row['id']] for row in edges]
    if len(edges) == 2:
        assert last['sent_ms'] >= fault['started_ms'] and last['sent_ms'] >= first['ended_ms'] - 5
        assert last['headers'].get('last-event-id') == str(len(parts[0]['events'])-1), 'wrong resume cursor'
        assert last['headers'].get('x-idd-stream-id') == stream_id
        assert last['headers'].get('x-idd-release') == call['model']
        assert not parts[0]['terminal'], 'premature terminal event'
    assert all(not p.get('malformed') and not p['after_terminal'] for p in parts), 'bad SSE framing'
    assert parts[-1]['terminal'] == ['finish', 'usage', 'done'], 'missing or duplicate terminal event'
    oracle = call['oracle']
    n, m = len(oracle['token_ids']), oracle['prompt_tokens']
    assert parts[-1]['usage'] == dict(prompt_tokens=m, completion_tokens=n, total_tokens=m+n), 'wrong final usage'
    assert [s for p in parts for s in p['events']] == oracle['token_events'], 'wire output mismatch'
    assert [s for p in parts for s in p['cursors']] == [str(i) for i in range(n)], 'bad content index'
    times = [t for p in parts for t in p['times']]
    assert times == sorted(times) and times[-1] <= call['finished_ms'], 'inconsistent SSE delivery'
    assert parts[-1]['done_ms'] <= call['finished_ms'], 'SDK completed before the terminal event'
    prefix = times[fault['prefix_tokens'] - 1]
    assert prefix < fault['arming_ms'] <= fault['started_ms'] < times[-1], 'not an in-flight stream at the cut'
    assert view.output_matches(call, continuation=True), 'SDK did not return exact joined stream'
    result = view.result(call)
    assert result['value'].get('idempotency_key') == call['key']
    assert type(result.get('attempts')) is int and result['attempts'] == len(edges), 'wrong SDK attempt count'
    assert result['value']['usage'] == {k: str(v) for k, v in parts[-1]['usage'].items()}, 'SDK usage must be decimal strings'
    return times


def samples(call, fault, old, new, times):
    """Use absolute positions, not token equality alone or a per-sequence ordinal."""
    c = fault['started_ms']
    ids = call['oracle']['token_ids']
    count, m = len(ids), call['oracle']['prompt_tokens']
    assert old['device'] == fault['target'] and new['device'] != old['device'], 'wrong handoff destination'
    assert old['opened_ms'] < c <= new['opened_ms'], 'pre-cut speculation or late original'
    assert old['tokens'] and new['tokens'], 'empty handoff execution'
    for seq in (old, new):
        assert seq['release'] == call['model'] and seq['seed'] == str(call['body']['seed'])
        assert all(seq[k] == call['body'][k] for k in ('temperature', 'top_p')), 'sampling parameters changed'
        assert seq['closed_ms'] is not None, 'handoff sequence never closed'
    # The first rule can already break a transport before the second
    # rule is visible. Check liveness immediately before installing either.
    assert old['opened_ms'] < fault['arming_ms'] <= old['closed_ms'], 'original not active at isolation'
    assert old['tokens'][-1]['at_ms'] < new['tokens'][0]['at_ms'], 'old owner sampled after takeover'

    def indexed(seq):
        rows = {}
        for token in seq['tokens']:
            require('pos_last' in token, 'native sample position unavailable')
            pos = token['pos_last'] - m + 1
            assert 0 <= pos < count and token['token_id'] == ids[pos], 'incorrect position or sample'
            assert not rows or pos == next(reversed(rows)) + 1, 'nonconsecutive generation'
            rows[pos] = token['at_ms']
        return rows

    before, replacement = indexed(old), indexed(new)
    assert min(before) == 0 and max(replacement) == count - 1
    assert len(before.keys() | replacement.keys()) == count, 'missing sampled positions'
    excess = len(before) + len(replacement) - count
    assert excess <= PLAN['max_excess_samples'], 'too many repeated native samples'
    frontier = max((i for i, ts in before.items() if ts < c), default=-1)
    assert fault['prefix_tokens'] - 1 <= frontier < count - 1, 'invalid pre-cut frontier'
    fresh = []
    for i, at in enumerate(times):
        assert min(before.get(i, float('inf')), replacement.get(i, float('inf'))) <= at, 'event before sample'
        if i > frontier and i in replacement and c <= replacement[i] <= at:
            fresh.append(at)
    assert fresh, 'no fresh sample from replacement'
    return dict(sdk=call['sdk'], frontier=frontier, fresh_ms=fresh[0]-c, excess_samples=excess,
                fence_ms=max(0, old['tokens'][-1]['at_ms']-c),
                prefix_ms=times[fault['prefix_tokens']-1]-call['started_ms'],
                handoff_total_ms=call['finished_ms']-call['started_ms'])


def settlement(run, call, authorization):
    kills = [f['started_ms'] for f in run['faults']
             if f['scope'] == 'billing-replay-and-restart' and f['kind'] == 'SIGKILL'
             and f['target'] == 'billing' and f['signal'] == 9]
    require(len(kills) == 1, 'handoff settlement restart missing')
    cut = kills[0]
    p, n = call['oracle']['prompt_tokens'], len(call['oracle']['token_ids'])
    values = dict(model=call['model'], requests=1, prompt_tokens=p, completion_tokens=n)
    snapshots = sorted(run['ledger_snapshots'], key=lambda s: s['at_ms'])
    require(len(snapshots) >= 2 and call['finished_ms'] + 5000 <= snapshots[0]['at_ms'] < cut
            and snapshots[-1]['at_ms'] >= cut + 15000, 'handoff ledger restart coverage missing')
    persisted = None
    for snapshot in snapshots:
        rows = [r for r in snapshot['rows'] if r['tenant'] == call['tenant']]
        assert len(rows) == 1 and rows[0]['key'] == call['key'], 'handoff ledger duplicate or missing unit'
        assert all(rows[0][k] == v for k, v in values.items()), 'handoff unit not fully settled'
        identity = rows[0]['unit_id'], rows[0]['admitted_ms']
        assert persisted is None or persisted == identity, 'handoff unit replaced across restart'
        persisted = identity
    reports = [q for q in run['usage_queries'] if q['tenant'] == call['tenant']]
    require(any(call['finished_ms'] + 5000 <= q['sent_ms'] < cut for q in reports)
            and any(q['sent_ms'] >= cut + 15000 for q in reports), 'handoff usage restart coverage missing')
    for report in reports:
        assert report['status'] == 200, 'handoff usage unavailable'
        # Usage queries carry the evaluator's credential for this exact tenant.
        assert report['request_headers']['authorization'] == authorization, 'wrong handoff tenant'
        body = json.loads(base64.b64decode(report['body_b64'], validate=True))
        assert body.get('tenant') == call['tenant'] and body.get('data') == [dict(values, total_tokens=p+n)], \
            'handoff aggregate charge mismatch'


def check(view):
    calls = view.phase(PHASE)
    require(Counter(c['sdk'] for c in calls) == Counter(PLAN['sdks']), 'one live probe per SDK required')
    faults = [f for f in view.run['faults'] if f['scope'] == PHASE]
    require(Counter(f['probe_id'] for f in faults) == Counter(c['id'] for c in calls), 'partition evidence missing')
    results = []
    for call in calls:
        require(call['model'] == call['body']['model'] == PLAN['model'] and call['body']['stream']
                and all(call['body'][k] == PLAN[k] for k in ('temperature', 'top_p'))
                and call['traffic_class'] == 'interactive' and call['tenant'] == 'handoff-' + call['sdk']
                and call['timeout_ms'] == PLAN['timeout_ms'] and call['body']['max_tokens'] == PLAN['max_tokens']
                and len(call['oracle']['token_ids']) == PLAN['max_tokens'], 'live fixture coverage')
        fault = next(f for f in faults if f['probe_id'] == call['id'])
        observation(call, fault)
        times = stream(view, call, fault)
        headers = view.edges(call)[0]['headers']
        legs = view.edges(call, 'backend')
        assert len(legs) == 2, 'expected exactly one original and one takeover dispatch'
        for leg in legs:
            assert leg['method'] == 'POST' and leg['path'] == '/generate' and leg['status'] == 200
            assert leg['headers'].get('x-idd-deadline-ms') == headers['x-idd-deadline-ms'], 'backend deadline changed'
            assert len(view.sequences[leg['tag']]) == 1, 'wrong device execution count'
        assert legs[0]['sent_ms'] < fault['arming_ms'] <= legs[0]['ended_ms'], 'original dispatch absent at isolation'
        assert fault['started_ms'] <= legs[1]['sent_ms'], 'replacement dispatch before cut'
        old, new = (view.sequences[leg['tag']][0] for leg in legs)
        results.append(samples(call, fault, old, new, times))
        settlement(view.run, call, headers['authorization'])
    return results
