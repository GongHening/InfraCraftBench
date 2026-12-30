# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Framing, negotiation, validation precedence, and binary boundaries."""
import random
import struct

from _b2_wire import Wire, assert_value, blob, encode, frame, version


def negotiation(ctx):
    s = ctx.schema
    implemented = s.caps_mask()
    reserved = next(1 << bit for bit in range(64) if not implemented & (1 << bit))
    masks = [0, implemented, (1 << 64) - 1, reserved]
    masks += [1 << bit for bit in s.capability_bit.values()]
    for mask in masks:
        with Wire(ctx, hello=False) as c:
            c.hello(caps=mask, low=0, high=255, name=b'\x00\xff' * (s.limits['nameMaxBytes'] // 2))
            c.ping()
    with Wire(ctx, hello=False) as c:
        c.hello(name=b'')
        c.ping()
    ctx.note('requested_capability_masks', masks)


def handshake_rejection(ctx):
    s = ctx.schema
    for op, values in [('PING', {}), ('GET', {'Key': ctx.key('first')}), ('STATS', {})]:
        with Wire(ctx, hello=False) as c:
            c.exchange(op, values, status='BAD_REQUEST')
            ctx.check(c.closed(), 'first non-HELLO must close after BAD_REQUEST')
    for low, high in [(0, 0), (2, 255), (2, 1), (255, 0)]:
        with Wire(ctx, hello=False) as c:
            c.hello(low=low, high=high, status='UNSUPPORTED')
            ctx.check(c.closed(), 'no common version must close')
    with Wire(ctx, hello=False) as c:
        c.hello(name=b'x' * (s.limits['nameMaxBytes'] + 1), status='BAD_REQUEST')
        ctx.check(c.closed(), 'malformed initial HELLO must close')


def binary_vectors(ctx):
    s = ctx.schema
    with Wire(ctx) as c:
        # Integer values with distinct bytes catch truncated / native-endian RequestIds.
        for rid in [0, 0x0102030405060708, (1 << 64) - 1]:
            data = frame(s, s.opcode['PING'], rid)
            c.send(data)
            r = c.recv()
            expected = frame(s, s.opcode['PING'] | s.response_bit, rid,
                             struct.pack('>H', s.status_code['OK']))
            ctx.check(r.raw == expected, 'PING response differs from exact binary vector')
        key = ctx.key('binary') + b'\x00\x7f\x80\xff'
        value = bytes(range(256)) * 3
        version(ctx, c.put(key, b''), 1)
        version(ctx, c.put(key, b'old'), 2)
        rid = 0xFEDCBA9876543210
        mask = s.flag_mask('PUT', ('CONDITIONAL', 'TTL'))
        # Explicit field order, independent of schema field iteration.
        body = blob(key) + blob(value) + struct.pack('>QQ', 2, 60000)
        c.send(frame(s, s.opcode['PUT'], rid, body, mask))
        r = c.recv()
        expected = frame(s, s.opcode['PUT'] | s.response_bit, rid,
                         struct.pack('>HQ', s.status_code['OK'], 3))
        ctx.check(r.raw == expected, 'PUT conditional+TTL response binary vector')
        assert_value(ctx, c.get(key), 3, value)
        missing = c.get(ctx.key('unwritten'), status='NOT_FOUND')
        ctx.check(set(missing.fields) == {'Message'}, 'error body must contain only Message')


def fragmented_pipeline(ctx):
    s, rng = ctx.schema, random.Random(ctx.seed)
    count = s.limits['maxInFlightPerConnection']
    with Wire(ctx) as c:
        wanted, packets = {}, []
        for i in range(count):
            key = ctx.key('pipeline-%03d' % i)
            value = rng.randbytes(i % 129)
            c.put(key, value)
            rid, packet = c.request('GET', {'Key': key})
            wanted[rid] = (key, value)
            packets.append(packet)
        data = b''.join(packets)
        # TCP fragmentation deliberately crosses length/header/body boundaries.
        offset = 0
        while offset < len(data):
            size = rng.randint(1, 97)
            c.send(data[offset:offset + size])
            offset += size
        seen = set()
        for _ in wanted:
            r = c.recv()
            ctx.check(r.rid in wanted and r.rid not in seen, 'unknown or duplicate pipeline response')
            c.match(r, r.rid, s.opcode['GET'], 'OK')
            assert_value(ctx, r, 1, wanted[r.rid][1])
            seen.add(r.rid)
        # A further response boundary also detects trailing duplicate responses.
        c.ping()
        for key, value in wanted.values():
            assert_value(ctx, c.get(key), 1, value)
    ctx.note('in_flight', count)


def unknown_and_precedence(ctx):
    s = ctx.schema
    unknown = next(op for op in range(1, s.response_bit) if op not in s.message_by_opcode)
    with Wire(ctx) as c:
        cases = [
            (unknown, b'', 0, s.version, 'UNSUPPORTED'),
            # Undefined opcode wins over invalid version/flags/body.
            (unknown, b'\xff', 65535, (s.version + 1) % 256, 'UNSUPPORTED'),
            (unknown | s.response_bit, b'', 0, s.version, 'BAD_REQUEST'),
            (s.opcode['PING'] | s.response_bit, b'', 0, s.version, 'BAD_REQUEST'),
            (s.opcode['PING'], b'', 0, (s.version + 1) % 256, 'BAD_REQUEST'),
        ]
        for opcode, body, flags, ver, expected in cases:
            rid = c.alloc()
            c.send(frame(s, opcode, rid, body, flags, ver))
            c.match(c.recv(), rid, opcode, expected)
            c.ping()


def malformed_bodies(ctx):
    s = ctx.schema
    key = ctx.key('malformed')
    cases = []
    valid = {
        'GET': {'Key': key}, 'PUT': {'Key': key, 'Value': b'new'},
        'DELETE': {'Key': key}, 'SCAN': {'Start': b'', 'End': b'', 'Limit': 1, 'Cursor': b''},
        'PING': {}, 'STATS': {},
    }
    for op, fields in valid.items():
        body = encode(s.messages[op]['request']['fields'], fields)
        cases.append((op, body + b'\x00', 0))
        if body:
            cases.extend((op, body[:cut], 0) for cut in sorted({0, 1, 3, len(body) - 1}))
        flags = s.flag_mask(op, [f['name'] for f in s.messages[op]['request']['flags']])
        invalid = next(1 << bit for bit in range(16) if not flags & (1 << bit))
        cases.append((op, body, invalid))
    for op in ['GET', 'PUT', 'DELETE']:
        body = blob(b'') + (blob(b'value') if op == 'PUT' else b'')
        cases.append((op, body, 0))
    cases += [
        ('GET', struct.pack('>I', 0xffffffff), 0),
        ('PUT', blob(key) + blob(b'new'), s.flag_mask('PUT', ('CONDITIONAL',))),
        ('PUT', blob(key) + blob(b'new') + struct.pack('>Q', 0), s.flag_mask('PUT', ('TTL',))),
        ('DELETE', blob(key), s.flag_mask('DELETE', ('CONDITIONAL',))),
    ]
    for fields in [
        {'Limit': 0}, {'Limit': s.limits['scanLimitMax'] + 1}, {'Limit': 0xffffffff},
        {'Start': b'x' * (s.limits['keyMaxBytes'] + 1)},
        {'End': b'x' * (s.limits['keyMaxBytes'] + 1)},
        {'Cursor': b'x' * (s.limits['cursorMaxBytes'] + 1)},
    ]:
        values = dict(valid['SCAN'], **fields)
        cases.append(('SCAN', encode(s.messages['SCAN']['request']['fields'], values), 0))
    cases.append(('HELLO', encode(s.messages['HELLO']['request']['fields'], {
        'MinVersion': s.version, 'MaxVersion': s.version, 'Capabilities': s.caps_mask(), 'ClientName': b''}), 0))
    with Wire(ctx) as c:
        c.put(key, b'original')
        before = c.stats()
        for i, (op, body, flags) in enumerate(cases):
            rid = c.alloc()
            c.send(frame(s, s.opcode[op], rid, body, flags))
            c.match(c.recv(), rid, s.opcode[op], 'BAD_REQUEST')
            c.ping()
            assert_value(ctx, c.get(key), 1, b'original')
        after = c.stats()
        ctx.check((before['LiveKeys'], before['UsedBytes']) == (after['LiveKeys'], after['UsedBytes']),
                  'malformed requests changed accounting')
    ctx.note('malformed_cases', len(cases))


def capability_scope(ctx):
    s, key = ctx.schema, ctx.key('capability')
    with Wire(ctx) as full, Wire(ctx, caps=0) as none:
        full.put(key, b'original')
        none.put(key, b'bad', expected=1, status='UNSUPPORTED')
        none.put(key, b'bad', ttl=1000, status='UNSUPPORTED')
        none.delete(key, expected=1, status='UNSUPPORTED')
        none.scan(status='UNSUPPORTED')
        none.hello(caps=s.caps_mask(), status='BAD_REQUEST')
        none.put(key, b'bad', ttl=1000, status='UNSUPPORTED')
        # Capability validation precedes malformed body validation.
        for op, flags in [('PUT', s.flag_mask('PUT', ('TTL',))), ('SCAN', 0)]:
            rid = none.alloc()
            none.send(frame(s, s.opcode[op], rid, b'', flags))
            none.match(none.recv(), rid, s.opcode[op], 'UNSUPPORTED')
        none.ping()
        assert_value(ctx, none.get(key), 1, b'original')
        version(ctx, none.put(key, b'unconditional'), 2)
        version(ctx, full.put(key, b'conditional', expected=2), 3)
        assert_value(ctx, full.get(key), 3, b'conditional')
    # Test each capability in isolation, not only none/all.
    for cap in ['TTL', 'CONDITIONAL', 'SCAN']:
        with Wire(ctx, caps=1 << s.capability_bit[cap]) as c:
            if cap == 'SCAN':
                c.scan(start=key, end=key)
            elif cap == 'TTL':
                c.put(ctx.key('ttl-only'), b'x', ttl=60000)
            else:
                c.put(ctx.key('condition-only'), b'x', expected=0)


def field_size_boundaries(ctx):
    s = ctx.schema
    kmax, vmax = s.limits['keyMaxBytes'], s.limits['valueMaxBytes']
    key = ctx.key('max-key').ljust(kmax, b'\xff')
    value = random.Random(ctx.seed).randbytes(vmax)
    with Wire(ctx) as c:
        version(ctx, c.put(key, value), 1)
        assert_value(ctx, c.get(key), 1, value)
        c.put(key, value + b'x', status='VALUE_TOO_LARGE')
        assert_value(ctx, c.get(key), 1, value)
        for op in ['GET', 'PUT', 'DELETE']:
            fields = {'Key': key + b'x'}
            if op == 'PUT':
                fields['Value'] = b''
            c.exchange(op, fields, status='KEY_TOO_LARGE')
            c.ping()
        # Key-too-large takes precedence over value-too-large.
        c.put(key + b'x', value + b'x', status='KEY_TOO_LARGE')
        version(ctx, c.put(key, b'', expected=1), 2)
        assert_value(ctx, c.get(key), 2, b'')


def frame_limits(ctx):
    s = ctx.schema
    for size in [s.max_frame_bytes + 1, 0xfffffffb]:
        with Wire(ctx) as c:
            rid = c.alloc()
            # Only prefix and complete header: never supply the declared body.
            c.send(frame(s, s.opcode['PUT'], rid, payload_size=size))
            c.match(c.recv(), rid, s.opcode['PUT'], 'FRAME_TOO_LARGE')
            ctx.check(c.closed(), 'oversized header must be answered then closed')
    with Wire(ctx, hello=False) as c:
        rid = c.alloc()
        c.send(frame(s, s.opcode['HELLO'], rid, payload_size=s.max_frame_bytes + 1))
        c.match(c.recv(), rid, s.opcode['HELLO'], 'FRAME_TOO_LARGE')
        ctx.check(c.closed(), 'oversized initial HELLO must close')
    with Wire(ctx) as c:
        rid = c.alloc()
        # Exactly max: malformed PING body, so BAD_REQUEST, never FRAME_TOO_LARGE.
        c.send(frame(s, s.opcode['PING'], rid, b'\x00' * (s.max_frame_bytes - s.header_bytes)))
        c.match(c.recv(), rid, s.opcode['PING'], 'BAD_REQUEST')
        c.ping()


def invalid_header_close(ctx):
    s = ctx.schema
    for size in [0, 1, s.header_bytes - 1]:
        with Wire(ctx) as c:
            # Complete declared short frame, no later data that could provoke RST.
            n = size + (4 if s.length_includes_itself else 0)
            c.send(struct.pack('>I', n) + b'\x00' * size)
            # No response required; if one is sent, permit it before EOF.
            _close_allow_error(ctx, c)
    with Wire(ctx) as c:
        wrong_magic = s.magic ^ (1 << random.Random(ctx.seed).randrange(16))
        c.send(frame(s, s.opcode['PING'], c.alloc(), magic=wrong_magic))
        _close_allow_error(ctx, c)


def _close_allow_error(ctx, c):
    # A wrong-Magic peer MAY answer BAD_REQUEST. Do not demand an answer or its text.
    import socket
    import time
    end = time.monotonic() + 5
    total = 0
    while time.monotonic() < end:
        c.sock.settimeout(max(0.001, end - time.monotonic()))
        try:
            data = c.sock.recv(4096)
        except (ConnectionResetError, BrokenPipeError):
            return
        except socket.timeout:
            break
        if not data:
            return
        total += len(data)
        ctx.check(total <= c.s.max_frame_bytes + 4, 'unbounded responses to invalid header')
    ctx.fail('invalid header did not close the connection')
