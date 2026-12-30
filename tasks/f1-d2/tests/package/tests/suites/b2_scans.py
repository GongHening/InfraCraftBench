# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SCAN ordering, completeness, cursor portability, and frame-size pagination."""
import random
import time

from _b2_wire import Wire, wait_to


def collect(ctx, start=b'', end=b'', limit=7, cursor=b'', max_pages=1000):
    entries, last = [], None
    for page in range(max_pages):
        # Closing the original connection must not invalidate its cursor.
        with Wire(ctx) as c:
            r = c.scan(start, end, limit, cursor)
        chunk = r['Entries']
        ctx.check(len(chunk) <= limit, 'SCAN page exceeds Limit')
        ctx.check(len(r['NextCursor']) <= ctx.schema.limits['cursorMaxBytes'], 'oversized cursor')
        ctx.check(chunk or not r['NextCursor'], 'empty page has continuation')
        for entry in chunk:
            key = entry['Key']
            ctx.check(start <= key and (not end or key < end), 'SCAN key outside half-open range')
            ctx.check(last is None or last < key, 'SCAN duplicate or non-increasing unsigned byte order')
            last = key
            entries.append(entry)
        cursor = r['NextCursor']
        if not cursor:
            return entries
    ctx.fail('SCAN did not terminate despite finite stable key set')


def ordered_ranges(ctx):
    rng = random.Random(ctx.seed)
    # reset: redeploy permits whole-keyspace scans and raw non-text keys.
    keys = [b'\x00', b'\x00\x00', b'\x00\xff', b'A', b'A\x00', b'AA',
            b'a', b'a\x00', b'aa', b'a\x7f', b'a\x80', b'a\xff',
            b'\x7f', b'\x80', b'\xff', b'\xff\x00', b'\xff\xff']
    keys += [b'A' * ctx.schema.limits['keyMaxBytes'], b'\xff' * ctx.schema.limits['keyMaxBytes']]
    shuffled = list(keys)
    rng.shuffle(shuffled)
    model = {}
    with Wire(ctx) as c:
        for i, key in enumerate(shuffled):
            value = rng.randbytes(i)
            c.put(key, value)
            r = c.put(key, value)
            model[key] = {'Key': key, 'Version': r['Version'], 'Value': value}
        dead = b'a-deleted'
        c.put(dead, b'gone')
        c.delete(dead)
        c.put(b'a-expired', b'gone', ttl=1)
        ack = time.monotonic()
        wait_to(ack + 0.101)
    for start, end, limit in [(b'', b'', 1), (b'a', b'b', 3), (b'a', b'a', 2),
                              (b'b', b'a', 2), (b'', b'\x80', 1000),
                              (b'\xff', b'', 2), (b'\x00', b'\x00\xff', 4)]:
        got = collect(ctx, start, end, limit, max_pages=len(keys) + 2)
        expected = [model[k] for k in sorted(keys) if start <= k and (not end or k < end)]
        ctx.check(got == expected, 'SCAN incomplete or incorrect stable entries')
    ctx.note('binary_keys', len(keys))


def large_pages_and_replay(ctx):
    size = ctx.schema.limits['valueMaxBytes']
    rng = random.Random(ctx.seed)
    model = []
    with Wire(ctx) as c:
        for i in range(4):
            key = ctx.key('large-%d' % i)
            value = rng.randbytes(size)
            c.put(key, value)
            model.append({'Key': key, 'Version': 1, 'Value': value})
        first = c.scan(limit=ctx.schema.limits['scanLimitMax'])
    ctx.check(bool(first['Entries']) and bool(first['NextCursor']), 'large SCAN must paginate')
    ctx.check(first['Entries'] == model[:len(first['Entries'])], 'first page value/version mismatch')
    suffix = model[len(first['Entries']):]
    # Opaque cursor is reusable and remains valid after its source connection closes.
    for limit in [1, 2, ctx.schema.limits['scanLimitMax']]:
        got = collect(ctx, limit=limit, cursor=first['NextCursor'], max_pages=len(model) + 1)
        ctx.check(got == suffix, 'cursor portability/replay lost or repeated a key')
    ctx.note('first_page_entries', len(first['Entries']))


def mutations_between_pages(ctx):
    prefix = ctx.key('scan/')
    keys = [prefix + ('%03d' % i).encode() for i in range(40)]
    permanent_dead = prefix + b'010-dead'
    allowed = {k: {(1, b'initial')} for k in keys}
    stable = set(keys[::2])
    with Wire(ctx) as c:
        for key in keys:
            c.put(key, b'initial')
        c.put(permanent_dead, b'gone')
        c.delete(permanent_dead)
    cursor, seen, last = b'', {}, None
    for page in range(81):
        with Wire(ctx) as c:
            r = c.scan(prefix, prefix + b'\xff', 2, cursor)
        ctx.check(len(r['Entries']) <= 2, 'page exceeds limit during mutation')
        ctx.check(r['Entries'] or not r['NextCursor'], 'empty continuation during mutation')
        for e in r['Entries']:
            key = e['Key']
            ctx.check(key in allowed, 'initially non-live, never-written key appeared')
            ctx.check(last is None or last < key, 'mutation scan order or duplicate')
            ctx.check((e['Version'], e['Value']) in allowed[key], 'scan entry never existed during scan')
            last, seen[key] = key, e
        cursor = r['NextCursor']
        if not cursor:
            break
        if page == 0:
            # Change only odd keys; even keys must still appear exactly once.
            with Wire(ctx) as c:
                for i, key in enumerate(keys[1::2]):
                    if i % 2:
                        c.delete(key)
                    else:
                        r = c.put(key, b'changed')
                        allowed[key].add((r['Version'], b'changed'))
    else:
        ctx.fail('mutation SCAN failed to terminate')
    ctx.check(stable <= set(seen), 'SCAN omitted a live unmodified key')
    for key in stable:
        ctx.check((seen[key]['Version'], seen[key]['Value']) == (1, b'initial'), 'stable entry changed')
    ctx.note('returned_keys', len(seen))
