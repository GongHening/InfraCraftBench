#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Native Python KVP client and framed evaluator adapter."""
import argparse
import base64
import json
from pathlib import Path
import struct
import sys
import time
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'support'))
import kvp


BINARY = {'key': 'Key', 'value': 'Value', 'start': 'Start', 'end': 'End', 'cursor': 'Cursor'}
INTEGERS = {'expected_version': 'ExpectedVersion', 'ttl_ms': 'TtlMs',
            'client_id': 'ClientId', 'seq': 'Seq', 'route_epoch': 'RouteEpoch'}
PARAMETERS = {
    'GET': ({'key'}, {'route_epoch'}),
    'PUT': ({'key', 'value'}, set(INTEGERS)),
    'DELETE': ({'key'}, {'expected_version', 'client_id', 'seq', 'route_epoch'}),
    'SCAN': ({'start', 'end', 'limit', 'cursor'}, {'route_epoch'}),
    'PING': (set(), set()),
    'STATS': (set(), set()),
}
RETRIES = {'NOT_LEADER', 'WRONG_SHARD', 'OVERLOADED'}
INDEFINITE = {'TIMEOUT', 'UNAVAILABLE'}


def uint64(value):
    if not isinstance(value, str) or not value.isascii() or not value.isdecimal():
        raise ValueError('invalid decimal uint64')
    n = int(value)
    if n >= 1 << 64:
        raise ValueError('uint64 exceeds range')
    return n


def request_fields(operation, args):
    mandatory, optional = PARAMETERS[operation]
    if not mandatory <= args.keys() <= mandatory | optional:
        raise ValueError('missing or unknown operation arguments')
    if ('client_id' in args) != ('seq' in args):
        raise ValueError('a session requires client_id and seq')
    fields = {BINARY[k]: base64.b64decode(v, validate=True) for k, v in args.items() if k in BINARY}
    fields.update({INTEGERS[k]: uint64(v) for k, v in args.items() if k in INTEGERS})
    if 'limit' in args:
        if type(args['limit']) is not int or not 1 <= args['limit'] <= 1000:
            raise ValueError('invalid scan limit')
        fields['Limit'] = args['limit']
    flags = [name for key, name in [('ExpectedVersion', 'CONDITIONAL'), ('TtlMs', 'TTL'), ('ClientId', 'SESSION')]
             if key in fields]
    return fields, flags


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError('operation deadline expired')
    return seconds


class Client:
    def __init__(self, endpoints, timeout_ms=5000, max_retries=3):
        if type(timeout_ms) is not int or timeout_ms <= 0 or type(max_retries) is not int or max_retries < 0:
            raise ValueError('invalid timeout or retry budget')
        self.schema = kvp.Schema.load(ROOT / 'task/interfaces/kvp.json')
        self.address = endpoints['services']['kv'][0]
        self.controls = endpoints['services'].get('control', [])
        self.timeout, self.max_retries = timeout_ms / 1000, max_retries
        self.epoch = None
        self.conn = None
        self.connect(time.monotonic() + self.timeout)

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def connect(self, deadline):
        conn = kvp.Conn(self.schema, self.address, timeout=remaining(deadline))
        try:
            ident = conn.alloc_id()
            caps = self.schema.caps_mask()
            conn.sock.settimeout(remaining(deadline))
            conn.send(self.schema.request('HELLO', ident, {
                'MinVersion': 1, 'MaxVersion': 1, 'Capabilities': caps,
                'ClientName': b'infracraftbench',
            }))
            reply = conn.recv_response(remaining(deadline))
            if (not reply.ok or reply.version != 1 or reply.request_id != ident
                    or reply.message != 'HELLO' or reply.flags or reply['Version'] != 1
                    or reply['MaxFrameBytes'] != self.schema.max_frame_bytes
                    or reply['Capabilities'] & ~caps):
                raise kvp.DecodeError('invalid HELLO selection')
            conn.granted_caps = reply['Capabilities']
        except Exception:
            conn.close()
            raise
        self.conn = conn

    def redirect(self, address):
        if address and address != self.address:
            self.close()
            self.address = address

    def refresh(self, reply, deadline):
        for endpoint in self.controls:
            request = Request('http://' + endpoint + '/admin/v1/shards')
            try:
                with urlopen(request, timeout=remaining(deadline)) as stream:
                    size = self.schema.max_frame_bytes
                    raw = stream.read1(size + 1)
                    while len(raw) <= size:
                        if time.monotonic() >= deadline:
                            raise TimeoutError('route refresh expired')
                        more = stream.read1(size + 1 - len(raw))
                        if not more:
                            break
                        raw += more
                    if len(raw) > size:
                        raise ValueError('route table is too large')
                    fetched = uint64(json.loads(raw)['epoch'])
                self.epoch = max(self.epoch or 0, fetched, reply['Epoch'])
                self.redirect(reply['OwnerHint'].decode('ascii'))
                return
            except (OSError, ValueError, KeyError):
                continue
        raise OSError('could not refresh the shard table')

    def operation(self, ident, operation, args):
        fields, flags = request_fields(operation, args)
        deadline = time.monotonic() + self.timeout
        routed_deadline = None
        safe = operation not in ('PUT', 'DELETE') or 'ClientId' in fields
        attempts = 0
        for exchange in range(self.max_retries + 1):
            reply = None
            try:
                budget = routed_deadline or deadline
                if self.conn is None:
                    self.connect(budget)
                conn = self.conn
                wire_fields, wire_flags = dict(fields), list(flags)
                if self.epoch is not None and operation not in ('PING', 'STATS'):
                    wire_fields.setdefault('RouteEpoch', self.epoch)
                if 'RouteEpoch' in wire_fields:
                    if conn.granted_caps & self.schema.caps_mask(['ROUTE']):
                        wire_flags.append('ROUTE')
                    else:
                        del wire_fields['RouteEpoch']
                rid = conn.alloc_id()
                request = self.schema.request(operation, rid, wire_fields, wire_flags)
                conn.sock.settimeout(remaining(budget))
                conn.send(request)
                attempts += 1
                reply = conn.recv_response(remaining(budget))
                if (reply.request_id != rid or reply.message != operation or reply.flags or
                        reply.version != 1 or reply.status not in self.schema.statuses):
                    raise kvp.DecodeError('invalid response identity or status')
                status = reply.status
                if self.schema.statuses[status].get('closesConnection'):
                    self.close()
            except TimeoutError:
                self.close()
                status = 'TIMEOUT'
            except (OSError, EOFError):
                self.close()
                status = 'UNAVAILABLE'
            except kvp.DecodeError:
                self.close()
                status = 'INTERNAL'
            if status == 'OK':
                return {'id': ident, 'result': 'ok', 'attempts': attempts, 'value': normalize(operation, reply)}
            retryable = status in RETRIES or (safe and status in INDEFINITE)
            failure = {'id': ident, 'result': 'error', 'attempts': attempts, 'code': status, 'retryable': retryable}
            if not retryable or exchange >= self.max_retries or time.monotonic() >= (routed_deadline or deadline):
                return failure
            if status == 'WRONG_SHARD':
                routed_deadline = routed_deadline or min(deadline, time.monotonic() + 2)
                try:
                    self.refresh(reply, routed_deadline)
                except OSError:
                    return failure
            elif status == 'NOT_LEADER':
                self.redirect(reply['LeaderHint'].decode('ascii'))
            elif status == 'OVERLOADED' or reply is None:
                time.sleep(min(.012, max(0, (routed_deadline or deadline) - time.monotonic())))


def normalize(operation, reply):
    def item(fields, include_key=False):
        result = {'version': str(fields['Version'])}
        if 'Value' in fields:
            result['value'] = base64.b64encode(fields['Value']).decode()
        if include_key:
            result['key'] = base64.b64encode(fields['Key']).decode()
        return result

    if operation in ('GET', 'PUT', 'DELETE'):
        return item(reply.fields)
    if operation == 'SCAN':
        return {'entries': [item(entry, True) for entry in reply['Entries']],
                'cursor': base64.b64encode(reply['NextCursor']).decode()}
    if operation == 'STATS':
        return {key: str(reply[field]) for key, field in [('live_keys', 'LiveKeys'), ('used_bytes', 'UsedBytes'),
                                                       ('capacity_bytes', 'CapacityBytes'), ('connections', 'Connections')]}
    return {}


def read_command():
    prefix = sys.stdin.buffer.read(4)
    if not prefix:
        return None
    size, = struct.unpack('>I', prefix)
    if size > 2097152:
        raise ValueError('adapter frame too large')
    raw = sys.stdin.buffer.read(size)
    if len(raw) != size:
        raise EOFError('incomplete adapter frame')
    return json.loads(raw)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--endpoints', required=True, type=Path)
    endpoints = json.loads(parser.parse_args().endpoints.read_text())
    client = None
    try:
        while (command := read_command()) is not None:
            kind = command.get('cmd')
            try:
                if kind == 'hello':
                    reply = {'lang': 'python', 'sdk_version': '1.0.0', 'optional_features': []}
                elif kind == 'connect':
                    if client:
                        client.close()
                    options = dict(command.get('config', {}))
                    client = Client(options.pop('endpoints', endpoints), **options)
                    reply = {'result': 'ok'}
                elif kind in ('close', 'bye'):
                    if client:
                        client.close()
                        client = None
                    reply = {'result': 'ok'}
                elif kind == 'op':
                    if client is None:
                        raise ValueError('SDK is not connected')
                    reply = client.operation(command['id'], command['op'].upper(), command['args'])
                else:
                    raise ValueError('unknown adapter command')
            except (OSError, ValueError, KeyError, TypeError, EOFError):
                reply = {'id': command.get('id'), 'result': 'runtime_error', 'detail': 'invalid command or connection'}
            raw = json.dumps(reply, separators=(',', ':')).encode()
            sys.stdout.buffer.write(struct.pack('>I', len(raw)) + raw)
            sys.stdout.buffer.flush()
            if kind == 'bye':
                break
    finally:
        if client:
            client.close()


if __name__ == '__main__':
    main()
