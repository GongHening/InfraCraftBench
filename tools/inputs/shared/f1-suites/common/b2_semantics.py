# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Version, condition, TTL, tombstone and capacity state transitions."""
import random
import time

from cbtools.grader.context import Inconclusive
from _b2_wire import Wire, assert_value, version, wait_to


def versions_and_conditions(ctx):
    key = ctx.key('transitions')
    with Wire(ctx) as c:
        c.get(key, status='NOT_FOUND')
        c.delete(key, status='NOT_FOUND')
        c.delete(key, expected=0, status='NOT_FOUND')
        c.delete(key, expected=1, status='VERSION_MISMATCH')
        c.put(key, b'bad', expected=1, status='VERSION_MISMATCH')
        version(ctx, c.put(key, b'', expected=0), 1)
        assert_value(ctx, c.get(key), 1, b'')
        c.put(key, b'bad', expected=0, status='VERSION_MISMATCH')
        c.delete(key, expected=0, status='VERSION_MISMATCH')
        c.put(key, b'bad', expected=(1 << 64) - 1, status='VERSION_MISMATCH')
        version(ctx, c.put(key, b'v2', expected=1), 2)
        c.delete(key, expected=1, status='VERSION_MISMATCH')
        assert_value(ctx, c.get(key), 2, b'v2')
        deleted_at = time.monotonic()
        version(ctx, c.delete(key, expected=2), 3)
        c.get(key, status='NOT_FOUND')
        for expected in [None, 0, 3, 2]:
            c.delete(key, expected=expected,
                     status='NOT_FOUND' if expected in (None, 0) else 'VERSION_MISMATCH')
        c.put(key, b'bad', expected=3, status='VERSION_MISMATCH')
        recreated = c.put(key, b'recreated', expected=0)
        if time.monotonic() >= deleted_at + 60:
            raise Inconclusive('conditional trace crossed optional tombstone reclamation')
        version(ctx, recreated, 4)
        version(ctx, c.put(key, b'recreated'), 5)  # identical value is still a write
        assert_value(ctx, c.get(key), 5, b'recreated')


def ttl_bounds(ctx):
    rng = random.Random(ctx.seed)
    observations, lower_probes = [], 0
    with Wire(ctx) as c:
        for i, ttl in enumerate([1, 250, 1000 + rng.randrange(500), 2500]):
            key, value = ctx.key('ttl-%d' % i), rng.randbytes(31)
            sent = time.monotonic()
            version(ctx, c.put(key, value, ttl=ttl), 1)
            ack = time.monotonic()
            if ttl > 50:
                # Status is judged only when the normative completion bound holds.
                r = c.exchange('GET', {'Key': key}, status=None)
                done = time.monotonic()
                if done <= sent + (ttl - 50) / 1000:
                    assert_value(ctx, r, 1, value)
                    lower_probes += 1
                observations.append({'ttl_ms': ttl, 'put_ms': (ack - sent) * 1000,
                                     'early_get_ms': (done - sent) * 1000})
            wait_to(ack + (ttl + 100) / 1000)
            c.get(key, status='NOT_FOUND')
            c.delete(key, expected=1, status='VERSION_MISMATCH')
            c.delete(key, expected=0, status='NOT_FOUND')
            # Expiry itself and failed DELETEs must not increment the version.
            version(ctx, c.put(key, b'reborn', expected=0), 2)
        # TtlMs is uint64 with no smaller upper bound. These must not wrap into
        # immediate expiry through signed integers or nanosecond conversion.
        for i, ttl in enumerate([1 << 32, 1 << 63, (1 << 64) - 1]):
            key = ctx.key('wide-ttl-%d' % i)
            c.put(key, b'wide', ttl=ttl)
            assert_value(ctx, c.get(key), 1, b'wide')
    ctx.note('ttl_observations', observations)
    ctx.note('lower_bound_probes', lower_probes)
    if lower_probes == 0:
        raise Inconclusive('grader never completed a GET inside the TTL early-read interval')


def ttl_replacement(ctx):
    with Wire(ctx) as c:
        clear, reset, failed = [ctx.key(n) for n in ['clear', 'reset', 'failed-ttl']]
        c.put(clear, b'old', ttl=300)
        version(ctx, c.put(clear, b'immortal'), 2)
        c.put(reset, b'old', ttl=300)
        new_sent = time.monotonic()
        version(ctx, c.put(reset, b'new', ttl=2500), 2)
        new_ack = time.monotonic()
        c.put(failed, b'live')
        c.put(failed, b'wrong', expected=0, ttl=1, status='VERSION_MISMATCH')
        shortened = ctx.key('shortened')
        c.put(shortened, b'old', ttl=60000)
        c.put(shortened, b'short', expected=1, ttl=1)
        short_ack = time.monotonic()
        wait_to(new_ack + 0.5)
        assert_value(ctx, c.get(clear), 2, b'immortal')
        r = c.exchange('GET', {'Key': reset}, status=None)
        if time.monotonic() <= new_sent + 2.45:
            assert_value(ctx, r, 2, b'new')
        else:
            raise Inconclusive('no observation inside replacement TTL early-read interval')
        assert_value(ctx, c.get(failed), 1, b'live')
        wait_to(short_ack + 0.101)
        c.get(shortened, status='NOT_FOUND')
        version(ctx, c.put(shortened, b'reborn', expected=0), 3)
        wait_to(new_ack + 2.6)
        c.get(reset, status='NOT_FOUND')
        assert_value(ctx, c.get(clear), 2, b'immortal')
        assert_value(ctx, c.get(failed), 1, b'live')


def tombstone_retention(ctx):
    """Check old (55 s), not merely immediate, tombstones of both origins."""
    with Wire(ctx) as c:
        deleted, expired, old = [ctx.key(n) for n in ['deleted', 'expired', 'optional-reclaim']]
        c.put(deleted, b'x')
        c.put(old, b'x')
        earliest = time.monotonic()
        version(ctx, c.delete(deleted), 2)
        version(ctx, c.delete(old), 2)
        old_ack = time.monotonic()
        c.put(expired, b'x', ttl=100)
        expiry_ack = time.monotonic()
        wait_to(expiry_ack + 0.2)
        # Merge edit 2026-11-03 (ruling Q17 D2 Q11): the expiry that makes this tombstone is a premise the
        # contract guarantees (a GET issued >= TtlMs + 100 ms after the acknowledgment is NOT_FOUND).
        r = c.exchange('GET', {'Key': expired}, status=None)
        ctx.check(r.status == 'NOT_FOUND', 'expected NOT_FOUND, got %s (id %d): a GET issued 200 ms after the '
                  'acknowledgment of a PUT with TtlMs 100 (REQ-F1-SEM-005)' % (r.status, r.rid))
        wait_to(earliest + 55)
        for key, want in [(deleted, 3), (expired, 2)]:
            r = c.put(key, b'recreated', expected=0)
            if time.monotonic() >= earliest + 60:
                raise Inconclusive('grader missed the pre-60-second retention observation')
            version(ctx, r, want)
        wait_to(old_ack + 60.1)
        r = c.put(old, b'after-retention', expected=0)
        ctx.check(r['Version'] in (1, 3), 'after retention, version must be retained+1 or 1')
        ctx.note('post_retention_version', r['Version'])


def capacity_exact(ctx):
    capacity = 4096
    ctx.redeploy(capacity_bytes=capacity)
    with Wire(ctx) as c:
        a, b, z = b'a', b'bb', b'z'
        ctx.check(c.stats()['CapacityBytes'] == capacity, 'inventory capacity ignored')
        version(ctx, _fits(ctx, c, a, b'x' * (capacity - len(a))), 1)
        _stats(ctx, c, 1, capacity, capacity)
        c.put(b, b'', status='NO_SPACE')
        c.put(a, b'y' * capacity, status='NO_SPACE')
        assert_value(ctx, c.get(a), 1, b'x' * (capacity - 1))
        # Condition wins even when the replacement cannot fit.
        c.put(a, b'y' * capacity, expected=0, status='VERSION_MISMATCH')
        version(ctx, _fits(ctx, c, a, b'small'), 2)
        _stats(ctx, c, 1, 6, capacity)
        version(ctx, _fits(ctx, c, b, b'b' * (capacity - 8)), 1)
        _stats(ctx, c, 2, capacity, capacity)
        version(ctx, c.delete(a), 3)
        _stats(ctx, c, 1, capacity - 5, capacity)
        # Recreating a tombstone charges only value bytes, not key bytes again.
        version(ctx, _fits(ctx, c, a, b'12345', expected=0), 4)
        _stats(ctx, c, 2, capacity, capacity)
        c.put(z, b'', status='NO_SPACE')
        c.get(z, status='NOT_FOUND')
        version(ctx, c.delete(b), 2)
        version(ctx, _fits(ctx, c, z, b''), 1)
        _stats(ctx, c, 2, 9, capacity)


def minimum_capacity(ctx):
    ctx.redeploy(capacity_bytes=1)
    with Wire(ctx) as c:
        version(ctx, _fits(ctx, c, b'\xff', b''), 1)
        c.put(b'\x00', b'', status='NO_SPACE')
        version(ctx, c.delete(b'\xff'), 2)
        _stats(ctx, c, 0, 1, 1)
        c.put(b'\x00', b'', status='NO_SPACE')
        version(ctx, _fits(ctx, c, b'\xff', b'', expected=0), 3)
        c.put(b'\xff', b'x', status='NO_SPACE')
        assert_value(ctx, c.get(b'\xff'), 3, b'')


def expiry_capacity(ctx):
    capacity = 8192
    ctx.redeploy(capacity_bytes=capacity)
    with Wire(ctx) as c:
        issued = time.monotonic()
        _fits(ctx, c, b'a', b'x' * (capacity - 1), ttl=200)
        ack = time.monotonic()
        # No GET/SCAN to trigger lazy expiry; capacity itself must reclaim the value.
        wait_to(ack + 1.2)
        version(ctx, _fits(ctx, c, b'b', b'y' * (capacity - 2)), 1)
        _stats(ctx, c, 1, capacity, capacity)
        c.put(b'a', b'z', status='NO_SPACE')
        version(ctx, c.delete(b'b'), 2)
        recreated = _fits(ctx, c, b'a', b'z', expected=0)
        if time.monotonic() >= issued + 60.2:
            raise Inconclusive('expiry accounting trace crossed optional reclamation')
        version(ctx, recreated, 2)
        _stats(ctx, c, 1, 3, capacity)


def randomized_accounting(ctx):
    rng, capacity = random.Random(ctx.seed), 16384
    ctx.redeploy(capacity_bytes=capacity)
    keys = [bytes([i, 0, 255]) for i in range(20)]
    # state[key] = (version, value or None for tombstone); all < 60 seconds old.
    state = {}
    start = time.monotonic()
    with Wire(ctx) as c:
        for i in range(300):
            if time.monotonic() - start > 50:
                raise Inconclusive('accounting trace approached optional tombstone reclamation')
            key = rng.choice(keys)
            ver, value = state.get(key, (0, None))
            match = ver if value is not None else 0
            expected = rng.choice([None, match, match + 1, 0])
            used = sum(len(k) + (len(v) if v is not None else 0) for k, (_, v) in state.items())
            if rng.random() < 0.7:
                new = rng.randbytes(rng.choice([0, 1, 127, 4096, 8192]))
                projected = used + len(new) - (len(value) if value is not None else 0)
                if key not in state:
                    projected += len(key)
                status = ('VERSION_MISMATCH' if expected is not None and expected != match else
                          'NO_SPACE' if projected > capacity else 'OK')
                r = c.put(key, new, expected=expected, status=status)
                if time.monotonic() >= start + 60:
                    raise Inconclusive('accounting write crossed optional reclamation')
                if status == 'OK':
                    version(ctx, r, ver + 1)
                    state[key] = (ver + 1, new)
            else:
                status = ('VERSION_MISMATCH' if expected is not None and expected != match else
                          'NOT_FOUND' if value is None else 'OK')
                r = c.delete(key, expected=expected, status=status)
                if time.monotonic() >= start + 60:
                    raise Inconclusive('accounting delete crossed optional reclamation')
                if status == 'OK':
                    version(ctx, r, ver + 1)
                    state[key] = (ver + 1, None)
            used = sum(len(k) + (len(v) if v is not None else 0) for k, (_, v) in state.items())
            _stats(ctx, c, sum(v is not None for _, v in state.values()), used, capacity, retained_since=start)
        for key, (ver, value) in state.items():
            if value is None:
                c.get(key, status='NOT_FOUND')
            else:
                assert_value(ctx, c.get(key), ver, value)
    ctx.note('model_steps', 300)


def _fits(ctx, conn, key, value, expected=None, ttl=None):
    """A PUT the test expects to succeed in the capacity tests: by the test's own ledger it keeps the used
    bytes at or below the capacity. Merge edit 2026-11-03 (ruling Q17 D2 Q11): that is a premise the
    contract guarantees, so NO_SPACE fails citing REQ-F1-RES-001 s2; INTERNAL stays inconclusive (Wire)."""
    r = conn.put(key, value, expected=expected, ttl=ttl, status=None)
    ctx.check(r.status != 'NO_SPACE', 'expected OK, got NO_SPACE (id %d): this PUT keeps the used bytes at or '
              'below the capacity (REQ-F1-RES-001 s2)' % r.rid)
    ctx.check(r.status == 'OK', 'expected OK, got %s (id %d)' % (r.status, r.rid))
    return r


def _stats(ctx, conn, live, used, capacity, retained_since=None):
    stats = conn.stats()
    if retained_since is not None and time.monotonic() >= retained_since + 60:
        raise Inconclusive('accounting sample crossed optional reclamation')
    for field, expected in [('LiveKeys', live), ('UsedBytes', used), ('CapacityBytes', capacity)]:
        ctx.check(stats[field] == expected, '%s: expected %d, got %d' % (field, expected, stats[field]))
