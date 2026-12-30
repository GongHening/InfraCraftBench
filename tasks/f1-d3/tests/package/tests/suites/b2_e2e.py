# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Concurrent and pipelined black-box histories through the public checker."""
from collections import Counter
import json

from _b2_load import check_history, tool_result
from _b2_wire import Wire, assert_value


def mixed_history(ctx):
    _history(ctx, 'mixed', connections=12, depth=8, keys=48,
             mix='get=0.35,put=0.25,cas=0.2,del=0.1,cdel=0.1')


def deep_pipeline_history(ctx):
    _history(ctx, 'deep', connections=2, depth=ctx.schema.limits['maxInFlightPerConnection'], keys=64,
             mix='get=0.4,put=0.25,cas=0.15,del=0.1,cdel=0.1')


def contention_history(ctx):
    _history(ctx, 'contention', connections=24, depth=4, keys=4,
             mix='get=0.3,put=0.2,cas=0.3,del=0.1,cdel=0.1')


def _history(ctx, name, connections, depth, keys, mix):
    duration, rate = ctx.cal.get('fast_contention_history_s', 8 if ctx.quick else 30), 400
    path = ctx.out / (name + '.jsonl')
    prefix = ctx.key(name + '/').decode('ascii')
    args = ['idload', 'history', '--kvp', ctx.kvp_json(), '--endpoints', ctx.endpoints_file(),
            '--connections', str(connections), '--depth', str(depth), '--keys', str(keys),
            '--duration', '%ss' % duration, '--rate', str(rate), '--mix', mix,
            '--value-bytes', '64', '--seed', str(ctx.seed), '--key-prefix', prefix,
            '--zipf', '0', '--out', str(path), '--final-read']
    tool_result(ctx, args, name, duration + 100)
    events = [json.loads(line) for line in path.read_text().splitlines()]
    invokes = [e for e in events if e['type'] == 'invoke']
    completed = [e for e in events if e['type'] == 'ok']
    successful = Counter(e['f'] for e in completed if e.get('value', {}).get('status') == 'OK')
    ctx.note(name + '_counts', {'invocations': len(invokes), 'definite_completions': len(completed),
                               'successful': dict(successful)})
    ctx.check(len(invokes) >= duration * rate // 2, 'history did too little work')
    ctx.check(len(completed) >= len(invokes) * 0.8, 'fewer than 80% definite history completions')
    writes = sum(e['f'] in ('put', 'del') for e in invokes)
    completed_writes = sum(e['f'] in ('put', 'del') for e in completed)
    ctx.check(completed_writes >= writes * 0.8, 'fewer than 80% definite write completions')
    for op in ['get', 'put', 'del']:
        ctx.check(successful[op] >= 10, 'no meaningful successful ' + op + ' history')
    # Actual overlapping logical operations, not just a --depth argument.
    outstanding, peak = 0, 0
    for e in sorted(events, key=lambda e: (e['time'], e['index'])):
        outstanding += 1 if e['type'] == 'invoke' else -1
        peak = max(peak, outstanding)
    ctx.note(name + '_peak_in_flight', peak)
    ctx.check(peak >= 2, 'no concurrent invocations observed')
    check_history(ctx, path, name)
    # Unique 64-bit ids are checked by idcheck. Check full deterministic value
    # payload too, since the checker intentionally models only the leading id.
    with Wire(ctx) as c:
        for i in range(keys):
            key = ('%s%06d' % (prefix, i)).encode()
            r = c.exchange('GET', {'Key': key}, status=None)
            ctx.check(r.status in ('OK', 'NOT_FOUND'), 'invalid final read status')
            if r.status == 'OK':
                value = r['Value']
                ctx.check(len(value) == 64, 'history value truncated')
                ident = int.from_bytes(value[:8], 'big')
                expected = ident.to_bytes(8, 'big') + bytes((ident >> (8 * (j % 8))) & 255 for j in range(8, 64))
                assert_value(ctx, r, r['Version'], expected)
