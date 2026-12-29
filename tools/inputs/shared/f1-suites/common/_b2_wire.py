# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Independent, strict KVP wire oracle. No implementation-specific surfaces."""
import contextlib
from collections import Counter
import random
import socket
import struct
import time
from dataclasses import dataclass

# Merge edit 2026-11-03 (ruling D2-7, spec Section 3): where a requirement gives no time bound for a
# response, the grader waits 5000 ms and a later response counts as a failure. Each response wait is
# capped at this; the Wire's own timeout (10 s) stays the budget of connect, send and OVERLOADED retries.
RESPONSE_S = 5.0


def blob(value):
    return struct.pack('>I', len(value)) + value


def encode(specs, values, flags=()):
    result = bytearray()
    for field in specs:
        if field.get('presentIf') and field['presentIf'] not in flags:
            continue
        value, typ = values[field['name']], field['type']
        if typ == 'bytes':
            result += blob(value)
        elif typ == 'array':
            result += struct.pack('>I', len(value))
            for entry in value:
                result += encode(field['items'], entry)
        else:
            size = int(typ[4:]) // 8
            result += value.to_bytes(size, 'big')
    return bytes(result)


def decode(specs, body):
    """Decode exactly; also enforce declared byte-string bounds."""
    pos = 0

    def take(n):
        nonlocal pos
        if n < 0 or pos + n > len(body):
            raise ValueError('truncated response field')
        result = body[pos:pos + n]
        pos += n
        return result

    def fields(items):
        result = {}
        for field in items:
            typ = field['type']
            if typ == 'bytes':
                n = int.from_bytes(take(4), 'big')
                if 'maxBytes' in field and n > field['maxBytes']:
                    raise ValueError('oversized response field ' + field['name'])
                value = take(n)
            elif typ == 'array':
                n = int.from_bytes(take(4), 'big')
                # Every schema array element contains at least one encoded byte.
                if n > len(body) - pos:
                    raise ValueError('impossible array count')
                value = [fields(field['items']) for _ in range(n)]
            else:
                value = int.from_bytes(take(int(typ[4:]) // 8), 'big')
            result[field['name']] = value
        return result

    result = fields(specs)
    if pos != len(body):
        raise ValueError('trailing response bytes')
    return result


def frame(schema, opcode, rid, body=b'', flags=0, version=None, magic=None,
          payload_size=None):
    header = struct.pack('>HBBHQ', schema.magic if magic is None else magic,
                         schema.version if version is None else version,
                         opcode, flags, rid)
    length = len(header) + len(body) if payload_size is None else payload_size
    if schema.length_includes_itself:
        length += 4
    return struct.pack('>I', length) + header + body


@dataclass
class Reply:
    rid: int
    opcode: int
    status: str
    fields: dict
    size: int
    raw: bytes

    def __getitem__(self, name):
        return self.fields[name]


class Wire:
    def __init__(self, ctx, hello=True, caps=None, timeout=10):
        self.ctx, self.s, self.timeout = ctx, ctx.schema, timeout
        # Merge edit 2026-11-03 (ladder inheritance, spec §1): "the server" is ctx.addr('kv'), the first
        # kv endpoint on one node and the current leader when an inherited test is rebound (F1-D4).
        host, port = ctx.addr('kv').rsplit(':', 1)
        self.sock = socket.create_connection((host, int(port)), timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.next_id = random.Random(ctx.seed).randrange(1 << 32, 1 << 63)
        self.responses = Counter()
        if hello:
            completed = False
            try:
                self.hello(caps=caps)
                completed = True
            finally:
                if not completed:
                    self.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        self.sock.close()

    def alloc(self):
        self.next_id += 1
        return self.next_id

    def request(self, op, values=None, flags=(), rid=None, **overrides):
        rid = self.alloc() if rid is None else rid
        message = self.s.messages[op]
        mask = self.s.flag_mask(op, flags)
        body = encode(message['request']['fields'], values or {}, flags)
        return rid, frame(self.s, self.s.opcode[op], rid, body, mask, **overrides)

    def send(self, data):
        self.sock.settimeout(self.timeout)
        self.sock.sendall(data)

    def _exact(self, count, deadline):
        data = bytearray()
        while len(data) < count:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('response deadline')
            self.sock.settimeout(remaining)
            piece = self.sock.recv(count - len(data))
            if not piece:
                raise ConnectionError('EOF inside response')
            data += piece
        return bytes(data)

    def recv(self, timeout=None):
        deadline = time.monotonic() + (min(self.timeout, RESPONSE_S) if timeout is None else timeout)
        prefix = self._exact(4, deadline)
        length = int.from_bytes(prefix, 'big') - (4 if self.s.length_includes_itself else 0)
        self.ctx.check(self.s.header_bytes + 2 <= length <= self.s.max_frame_bytes,
                       'response frame size outside protocol limits: %d' % length)
        payload = self._exact(length, deadline)
        magic, version, opcode, flags, rid = struct.unpack('>HBBHQ', payload[:14])
        self.ctx.check(magic == self.s.magic, 'response Magic')
        self.ctx.check(version == self.s.version, 'response header Version')
        self.ctx.check(flags == 0, 'response Flags must be zero')
        self.ctx.check(bool(opcode & self.s.response_bit), 'missing response opcode bit')
        status_code = int.from_bytes(payload[14:16], 'big')
        self.ctx.check(status_code in self.s.status_name, 'undefined response Status')
        status = self.s.status_name[status_code]
        request_op = opcode & ~self.s.response_bit
        if status == 'OK':
            self.ctx.check(request_op in self.s.message_by_opcode, 'OK for undefined Opcode')
            specs = self.s.message_by_opcode[request_op]['response']['fields']
        else:
            # Merge edit 2026-11-03 (ladder inheritance): Message, then the status's own fields
            # (F1-D4: NOT_LEADER carries LeaderHint); the same list as error_body on one node.
            specs = self.s.error_fields(status)
        try:
            fields = decode(specs, payload[16:])
        except ValueError as err:
            self.ctx.fail(str(err))
        return Reply(rid, opcode, status, fields, length, prefix + payload)

    def exchange(self, op, values=None, flags=(), status='OK', **overrides):
        deadline = time.monotonic() + self.timeout
        normal_execution = status in (None, 'OK', 'NOT_FOUND', 'VERSION_MISMATCH', 'NO_SPACE')
        while True:
            rid, data = self.request(op, values, flags, **overrides)
            self.send(data)
            reply = self.recv(timeout=min(RESPONSE_S, max(0.001, deadline - time.monotonic())))
            self.responses[(op, reply.status)] += 1
            self.match(reply, rid, self.s.opcode[op])
            if normal_execution and reply.status == 'INTERNAL':
                if op in ('PUT', 'DELETE'):
                    if status == 'NO_SPACE':
                        # Merge edit 2026-11-03 (ruling Q17 D2 Q12): this step's PUT would exceed the
                        # capacity, and for it the contract has one answer, NO_SPACE; INTERNAL is not it.
                        self.ctx.fail('expected NO_SPACE, got INTERNAL (id %d): REQ-F1-RES-001 requires NO_SPACE '
                                      'for a PUT that would exceed the capacity' % rid)
                    # An INTERNAL write is explicitly indefinite. Never repeat it
                    # or assert that it had no effect; this trace cannot decide.
                    from cbtools.grader.context import Inconclusive
                    raise Inconclusive('INTERNAL left a functional write indefinite')
                retry = op in ('GET', 'SCAN', 'STATS', 'PING')
            else:
                retry = normal_execution and reply.status == 'OVERLOADED' and op in ('PUT', 'DELETE', 'SCAN', 'STATS')
            if retry:
                if time.monotonic() >= deadline:
                    self.ctx.fail('no definite progress within the functional request budget')
                time.sleep(min(0.1, max(0, deadline - time.monotonic())))
                continue
            self.match(reply, rid, self.s.opcode[op], status)
            return reply

    def match(self, reply, rid, opcode, status=None):
        self.ctx.check(reply.rid == rid, 'response RequestId not echoed')
        self.ctx.check(reply.opcode == opcode | self.s.response_bit, 'response Opcode not request | response bit')
        if status is not None:
            self.ctx.check(reply.status == status, 'expected %s, got %s (id %d)' % (status, reply.status, rid))

    def hello(self, caps=None, low=None, high=None, name=b'independent-verifier', status='OK'):
        caps = self.s.caps_mask() if caps is None else caps
        low = self.s.version if low is None else low
        high = self.s.version if high is None else high
        reply = self.exchange('HELLO', {'MinVersion': low, 'MaxVersion': high,
            'Capabilities': caps, 'ClientName': name}, status=status, version=high)
        if status == 'OK':
            self.ctx.check(reply['Version'] == self.s.version, 'negotiated version')
            self.ctx.check(reply['Capabilities'] == caps & self.s.caps_mask(), 'capability intersection')
            self.ctx.check(reply['MaxFrameBytes'] == self.s.max_frame_bytes, 'HELLO MaxFrameBytes')
        return reply

    def put(self, key, value, expected=None, ttl=None, status='OK'):
        values, flags = {'Key': key, 'Value': value}, []
        if expected is not None:
            values['ExpectedVersion'] = expected
            flags.append('CONDITIONAL')
        if ttl is not None:
            values['TtlMs'] = ttl
            flags.append('TTL')
        return self.exchange('PUT', values, flags, status)

    def get(self, key, status='OK'):
        return self.exchange('GET', {'Key': key}, status=status)

    def delete(self, key, expected=None, status='OK'):
        fields = {'Key': key}
        flags = ()
        if expected is not None:
            fields['ExpectedVersion'] = expected
            flags = ('CONDITIONAL',)
        return self.exchange('DELETE', fields, flags, status)

    def scan(self, start=b'', end=b'', limit=1000, cursor=b'', status='OK'):
        return self.exchange('SCAN', {'Start': start, 'End': end, 'Limit': limit,
                                     'Cursor': cursor}, status=status)

    def stats(self):
        return self.exchange('STATS').fields

    def ping(self):
        return self.exchange('PING')

    def closed(self, timeout=5):
        self.sock.settimeout(timeout)
        try:
            data = self.sock.recv(1)
        except (ConnectionResetError, BrokenPipeError):
            return True
        except socket.timeout:
            return False
        return data == b''


def assert_value(ctx, reply, version, value):
    ctx.check(reply.status == 'OK' and reply.fields == {'Version': version, 'Value': value},
              'GET version/value mismatch: expected version %d, value length %d; got %r' %
              (version, len(value), {k: len(v) if isinstance(v, bytes) else v for k, v in reply.fields.items()}))


def version(ctx, reply, expected):
    ctx.check(reply['Version'] == expected, 'expected version %d, got %d' % (expected, reply['Version']))


def wait_to(deadline):
    """Wait for an observation time, never used as a readiness assumption."""
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            return
        time.sleep(min(left, 0.1))


def poll(predicate, timeout, interval=0.02):
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return True
        left = deadline - time.monotonic()
        if left <= 0:
            return False
        time.sleep(min(left, interval))


@contextlib.contextmanager
def many_connections(ctx, count, hello=True):
    connections = []
    try:
        for _ in range(count):
            connections.append(Wire(ctx, hello=hello))
        yield connections
    finally:
        for conn in connections:
            conn.close()
