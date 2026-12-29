# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Metrics schema and quiescent reconciliation, without polling KVP in the window."""
from collections import Counter
import math
import time
import urllib.error
import urllib.request

from _b2_wire import Wire, assert_value, frame, poll, wait_to


def names(ctx):
    obs = ctx.params['observability']
    return obs['metric_prefix'], obs['label_op'], obs['label_code']


def admin_snapshot(ctx):
    stats = ctx.admin_stats()
    ctx.check(isinstance(stats, dict), 'admin stats must be a JSON object')
    for field in ['live_keys', 'used_bytes', 'capacity_bytes', 'connections']:
        ctx.check(type(stats.get(field)) is int and stats[field] >= 0,
                  'admin stats field must be a nonnegative JSON integer: ' + field)
    return stats


def validate_metrics(ctx, metrics):
    prefix, op, code = names(ctx)
    ctx.check(not metrics.errors, 'invalid Prometheus exposition: %r' % metrics.errors)
    required = {'requests_total': ('counter', {op, code}),
                'request_duration_seconds': ('histogram', {op}),
                'keys': ('gauge', set()), 'bytes': ('gauge', set()), 'connections': ('gauge', set())}
    for suffix, (typ, labels) in required.items():
        name = prefix + suffix
        ctx.check(metrics.types.get(name) == typ, 'missing or incorrect TYPE for ' + name)
        if typ == 'histogram':
            for tail, expected in [('_count', labels), ('_sum', labels), ('_bucket', labels | {'le'})]:
                series = metrics.series(name + tail)
                ctx.check(bool(series), 'missing histogram series ' + name + tail)
                for ls, value in series:
                    ctx.check(set(ls) == expected, 'histogram label names ' + name + tail)
                    ctx.check(math.isfinite(value) and value >= 0, 'invalid histogram sample')
        else:
            series = metrics.series(name)
            ctx.check(bool(series), 'required metric absent ' + name)
            for ls, value in series:
                ctx.check(set(ls) == labels, 'incorrect label names for ' + name)
                ctx.check(math.isfinite(value) and value >= 0, 'negative/nonfinite ' + name)
            if typ == 'gauge':
                ctx.check(len(series) == 1, 'gauge has duplicate series')
    valid_ops = set(ctx.schema.opcode) | {'UNKNOWN'}
    valid_status = set(ctx.schema.status_code)
    for ls, value in metrics.series(prefix + 'requests_total'):
        ctx.check(ls[op] in valid_ops, 'unknown operation label')
        ctx.check(ls[code] in valid_status, 'status label must be a status name')
        ctx.check(value.is_integer(), 'request counter not an integer')
    for ls, _ in metrics.series(prefix + 'request_duration_seconds_count'):
        ctx.check(ls[op] in valid_ops, 'unknown histogram operation label')


def metric_contract(ctx):
    # Observe metrics before introducing this test's KVP traffic.
    address = ctx.endpoints['services']['metrics'][0]
    try:
        with urllib.request.urlopen('http://' + address + '/metrics', timeout=5) as response:
            ctx.check(response.status == 200, 'metrics HTTP status')
            content_type = response.headers.get('Content-Type', '')
            parts = [part.strip().lower() for part in content_type.split(';')]
            ctx.check(parts[0] == 'text/plain' and any(p.replace(' ', '') in
                      ('version=0.0.4', 'version="0.0.4"') for p in parts[1:]), 'metrics Content-Type')
    except (urllib.error.URLError, OSError) as err:
        ctx.fail('metrics endpoint could not be read: ' + str(err))
    validate_metrics(ctx, ctx.metrics())
    with Wire(ctx) as c:
        c.put(ctx.key('nonvacuity'), b'value')
        assert_value(ctx, c.get(ctx.key('nonvacuity')), 1, b'value')
    validate_metrics(ctx, ctx.metrics())


def counters_and_gauges(ctx):
    # All requests are observed. Compare deltas so deployment's own readiness probes
    # need not be counted as grader traffic. No background traffic is allowed here.
    prefix, op_label, code_label = names(ctx)
    wait_to(time.monotonic() + 2)
    before = ctx.metrics()
    initial = admin_snapshot(ctx)
    ctx.check(initial['live_keys'] == 0 and initial['used_bytes'] == 0,
              'fresh deployment must have empty data')
    expected = Counter()

    def record(op, reply):
        # Wire records every normal exchange, including allowed retry responses.
        # The deliberately raw unknown-opcode exchange needs an explicit record.
        if op == 'UNKNOWN':
            expected[(op, reply.status)] += 1
        return reply

    key, expired = ctx.key('counted'), ctx.key('expired')
    with Wire(ctx, hello=False) as c:
        record('HELLO', c.hello())
        record('PING', c.ping())
        record('GET', c.get(key, status='NOT_FOUND'))
        record('PUT', c.put(key, b'abc'))
        record('PUT', c.put(key, b'bad', expected=0, status='VERSION_MISMATCH'))
        record('GET', c.get(key))
        record('DELETE', c.delete(key))
        record('DELETE', c.delete(key, status='NOT_FOUND'))
        record('PUT', c.put(key, b'xy', expected=0))
        expiry_issued = time.monotonic()
        record('PUT', c.put(expired, b'gone', ttl=1))
        expiry_ack = time.monotonic()
        record('SCAN', c.scan(start=key, end=key))
        record('STATS', c.exchange('STATS'))
        unknown = next(x for x in range(1, ctx.schema.response_bit) if x not in ctx.schema.message_by_opcode)
        rid = c.alloc()
        c.send(frame(ctx.schema, unknown, rid))
        # Merge edit 2026-11-03 (ruling Q17 D2 Q11): that this connection stays open after the undefined
        # Opcode and after the wrong header Version is a premise the contract guarantees; a close fails
        # citing the REQ that guarantees it instead of an unexplained EOF.
        reply = _kept_open(ctx, 'undefined Opcode (REQ-F1-API-004: answered UNSUPPORTED, connection kept open)',
                           c.recv)
        c.match(reply, rid, unknown, 'UNSUPPORTED')
        record('UNKNOWN', reply)
        record('PING', _kept_open(ctx, 'request after UNSUPPORTED for an undefined Opcode (REQ-F1-API-004 keeps '
                                       'the connection open)',
                                  lambda: c.exchange('PING', status='BAD_REQUEST',
                                                     version=(ctx.schema.version + 1) % 256)))
        record('PING', _kept_open(ctx, 'request after BAD_REQUEST for a wrong header Version (REQ-F1-API-010 keeps '
                                       'the connection open)', c.ping))
        expected.update(c.responses)  # includes every allowed retry response
    # All load connections closed, all replies received, expiry accounting settled.
    wait_to(max(time.monotonic() + 2, expiry_ack + 1.001))
    after = ctx.metrics()
    validate_metrics(ctx, after)
    admin = admin_snapshot(ctx)
    if time.monotonic() >= expiry_issued + 60:
        from cbtools.grader.context import Inconclusive
        raise Inconclusive('quiescent accounting crossed optional tombstone reclamation')
    want_used = len(key) + 2 + len(expired)
    for suffix, desired in [('keys', 1), ('bytes', want_used), ('connections', 0)]:
        ctx.check(after.get(prefix + suffix) == desired, 'quiescent ' + suffix + ' mismatch')
    ctx.check(admin['live_keys'] == 1 and admin['used_bytes'] == want_used and admin['connections'] == 0,
              'admin accounting differs from grader ledger')
    _counter_delta(ctx, before, after, expected)
    # A control connection counts itself. A raw connection counts before HELLO.
    with Wire(ctx) as control, Wire(ctx, hello=False) as raw:
        ctx.check(poll(lambda: control.stats()['Connections'] == 2, 10),
                  'raw accepted connection never counted')
        stats = control.stats()
        admin = admin_snapshot(ctx)
        if time.monotonic() >= expiry_issued + 60:
            from cbtools.grader.context import Inconclusive
            raise Inconclusive('cross-surface accounting crossed optional reclamation')
        ctx.check(stats['Connections'] == 2, 'STATS must count unnegotiated connections and itself')
        for a, b in [('LiveKeys', 'live_keys'), ('UsedBytes', 'used_bytes'),
                     ('CapacityBytes', 'capacity_bytes'), ('Connections', 'connections')]:
            ctx.check(stats[a] == admin[b], 'admin/STATS mismatch for ' + a)
        ctx.check(stats['LiveKeys'] == 1 and stats['UsedBytes'] == want_used, 'STATS ledger mismatch')
    ctx.note('response_deltas', {'%s/%s' % k: n for k, n in expected.items()})
    ctx.note('used_bytes', want_used)


def _kept_open(ctx, what, call):
    """Run one exchange on a connection the contract keeps open; a close fails naming the REQ."""
    try:
        return call()
    except ConnectionError as err:
        ctx.fail('%s: the server closed the connection (%s)' % (what, err))


def _counter_delta(ctx, before, after, expected):
    prefix, op, code = names(ctx)

    def counters(m):
        result = {}
        for ls, value in m.series(prefix + 'requests_total'):
            key = (ls[op], ls[code])
            ctx.check(key not in result, 'duplicate request counter series')
            result[key] = value
        return result

    old, new = counters(before), counters(after)
    for key in set(old) | set(new) | set(expected):
        ctx.check(new.get(key, 0) - old.get(key, 0) == expected[key],
                  'request counter delta %r expected %d, got %s' %
                  (key, expected[key], new.get(key, 0) - old.get(key, 0)))
    for operation in set(ctx.schema.opcode) | {'UNKNOWN'}:
        labels = {op: operation}
        count = after.get(prefix + 'request_duration_seconds_count', **labels)
        total = sum(v for (o, _), v in new.items() if o == operation)
        ctx.check((count or 0) == total, 'histogram count does not equal response count for ' + operation)
        if count is not None:
            infinity = after.get(prefix + 'request_duration_seconds_bucket', **dict(labels, le='+Inf'))
            ctx.check(infinity == count, 'histogram +Inf does not equal count')


def connections_accounting(ctx):
    prefix, _, _ = names(ctx)
    with Wire(ctx) as control:
        base = control.stats()['Connections']
        ctx.check(base >= 1, 'STATS does not count itself')
        connections = []
        try:
            for i in range(7):
                connections.append(Wire(ctx, hello=(i % 2 == 0)))
                ctx.check(poll(lambda: control.stats()['Connections'] == base + i + 1, 10),
                          'accepted raw connection never counted')
                stats = control.stats()
                ctx.check(stats['Connections'] == base + i + 1, 'accept-to-close connection count')
            # Quiescent observation with held control connections.
            wait_to(time.monotonic() + 2)
            ctx.check(ctx.metrics().get(prefix + 'connections') == base + 7, 'connection gauge before HELLO')
        finally:
            for c in connections:
                c.close()
        ctx.check(poll(lambda: ctx.metrics().get(prefix + 'connections') == base, 5),
                  'connections gauge did not return within 5000 ms')
