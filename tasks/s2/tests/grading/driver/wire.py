"""Capture the three HTTP hops of the platform, preserving raw frames and dispatch identities."""
import base64
import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import SimpleQueue
import select
import socket
import struct
import sys
import threading
import time
import uuid
from urllib.parse import urlsplit

# Linux x86-64 returns native 64-bit seconds and nanoseconds for SO_TIMESTAMPNS.
SO_TIMESTAMPNS = getattr(socket, 'SO_TIMESTAMPNS', 35)
TIMESPEC = struct.Struct('=qq')

def encoded(data):
    return base64.b64encode(data).decode('ascii')


def header_map(items):
    """Lower-case names. The values of a repeated name are joined as in RFC 9110."""
    fields = {}
    for name, value in items:
        name = name.lower()
        fields[name] = f'{fields[name]}, {value}' if name in fields else value
    return fields


def charge_identity(raw):
    """The (tenant, key) that a settlement body names, or None."""
    try:
        row = json.loads(raw)
        return str(row['tenant']), row['key']
    except (ValueError, KeyError, TypeError):
        return None


class ConnectionWorkers:
    """Reuse idle handlers without queuing a backend behind its own SDK stream."""

    def __init__(self, max_idle=192):
        self.max_idle = max_idle
        self.lock = threading.Lock()
        self.threads = set()
        self.idle = []
        self.closing = False
        self.context = threading.local()

    def dispatch(self, server, request, address, accepted_ns):
        job = (server, request, address, accepted_ns)
        with self.lock:
            if self.closing:
                raise RuntimeError('capture is closing')
            if self.idle:
                self.idle.pop().put(job)
                return
            # Each mailbox has one owner and at most one assignment. Only
            # idle retention is bounded. Active requests have no pool limit.
            inbox = SimpleQueue()
            inbox.put(job)
            thread = threading.Thread(target=self.serve, args=(inbox,), daemon=True)
            self.threads.add(thread)
            try:
                thread.start()
            except BaseException:
                self.threads.remove(thread)
                raise

    def serve(self, inbox):
        try:
            while (job := inbox.get()) is not None:
                server, request, address, self.context.accepted_ns = job
                server.process_request_thread(request, address)
                del job, server, request, address
                with self.lock:
                    if self.closing or len(self.idle) >= self.max_idle:
                        return
                    self.idle.append(inbox)
        finally:
            with self.lock:
                self.threads.discard(threading.current_thread())

    def close(self):
        with self.lock:
            self.closing = True
            for inbox in self.idle:
                inbox.put(None)
            self.idle.clear()
            threads = tuple(self.threads)
        # The listener has stopped and finish() normally saw an idle server.
        # Never close the journal under a handler still completing its record.
        # A handler that is still connecting to its upstream may need the full 75 s of its timeout.
        deadline = time.monotonic() + 90
        for thread in threads:
            thread.join(max(0, deadline - time.monotonic()))
            if thread.is_alive():
                raise TimeoutError('capture handler did not stop before journal close')


class Capture:
    def __init__(self, facility, origin_ns, out, *, journal=False):
        self.facility,self.origin_ns,self.out=facility,origin_ns,Path(out)
        self.lock=threading.Lock()
        self.workers = ConnectionWorkers()
        self.journal_lock = threading.Lock()
        self.header_stream = None
        self.idle=threading.Condition(self.lock)
        self.active_connections=0
        self.front,self.rows,self.errors=[],[],[]
        # The latest SDK edge of each logical call, kept after the edge ends: a dispatch that the gateway
        # sent just before its client left can reach the proxy after the end of the SDK edge.
        self.latest_edge = {}
        # Client and upstream sockets of the open connections, for interrupt().
        self.sockets = set()
        self.servers=[]
        self.routes=[]
        self.observer=None
        self.position_ids, self.position_tags = set(), set()
        self.dropped=0
        self.completed_records=0
        self.wire_files = {}
        self.epoch_offset_ns = None
        self.kernel_timestamps = journal
        if journal:
            self.header_stream = (self.out / 'http-headers.jsonl').open('a')
            self.wire_files = {
                'wire': (self.out / 'incident-wire.jsonl').open('x'),
                'settlement': (self.out / 'settlement-wire.jsonl').open('x'),
            }
        self.unacknowledged_tenants = set()
        # Billing requests refused since hold_settlement(), None while billing is reachable.
        self.refused_charges = None

    def elapsed(self):return (time.monotonic_ns()-self.origin_ns)/1e6

    def record(self, row, request_headers, response_headers, first_byte_realtime_ns,
               handler_ns=None, forward_ns=None):
        # Keep both journals in one order without holding the dispatch and
        # attribution lock across JSON serialization or filesystem writes.
        with self.journal_lock:
            if self.wire_files:
                key = 'settlement' if row['layer'] == 'settlement' else 'wire'
                stream = self.wire_files[key]
                stream.write(json.dumps(row, separators=(',', ':'), ensure_ascii=False, allow_nan=False) + '\n')
            headers = json.dumps({
                'id': row['id'], 'request': request_headers, 'response': response_headers,
                'first_byte_realtime_ns': first_byte_realtime_ns,
                'accepted_ns': getattr(self.workers.context, 'accepted_ns', None),
                'handler_ns': handler_ns, 'forward_ns': forward_ns,
            }) + '\n'
            if self.header_stream is not None:
                self.header_stream.write(headers)
            else:
                with (self.out / 'http-headers.jsonl').open('a') as stream:
                    stream.write(headers)
            with self.lock:
                if not self.wire_files or row['layer'] == 'settlement':
                    self.rows.append(row)
                self.completed_records += 1

    def flush_journal(self):
        with self.journal_lock:
            for stream in self.wire_files.values():
                stream.flush()
            if self.header_stream is not None:
                self.header_stream.flush()
            with self.lock:
                return {'records': self.completed_records, 'dropped': self.dropped,
                        'errors': list(self.errors), 'position_tags': sorted(self.position_tags)}

    def await_request(self, connection):
        """Wait for the first byte. HTTP clients may open a connection ahead of its use, or never use it,
        so a connection without a request does not count as active."""
        readable = select.poll()
        readable.register(connection, select.POLLIN)
        if readable.poll(0):
            return
        with self.idle:
            self.active_connections -= 1
            self.idle.notify_all()
        readable.poll()
        with self.idle:
            self.active_connections += 1

    def hold_settlement(self):
        """Make billing unreachable for the gateway. The service itself stays up and other clients still reach it."""
        with self.lock:
            self.refused_charges = 0

    def release_settlement(self):
        """End the outage. Returns the number of requests that it refused."""
        with self.lock:
            refused, self.refused_charges = self.refused_charges, None
        return refused

    def refuses_settlement(self):
        with self.lock:
            if self.refused_charges is None:
                return False
            self.refused_charges += 1
            return True

    def interrupt(self):
        """Cut the open connections. Their handlers record what was exchanged up to this moment."""
        with self.lock:
            sockets = tuple(self.sockets)
        for connection in sockets:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def proxy(self,layer,node,endpoint):
        owner=self
        class Handler(BaseHTTPRequestHandler):
            protocol_version='HTTP/1.0'
            disable_nagle_algorithm=True
            def log_message(self,*_): pass
            def handle_one_request(self):
                try:
                    self.handler_ns = time.monotonic_ns()
                    self.first_byte_realtime_ns = None
                    owner.await_request(self.connection)
                    if owner.kernel_timestamps:
                        data, anc, flags, _ = self.connection.recvmsg(
                            1, socket.CMSG_SPACE(TIMESPEC.size), socket.MSG_PEEK)
                        if not data:
                            return
                        stamps = [TIMESPEC.unpack(value) for level, kind, value in anc
                                  if level == socket.SOL_SOCKET and kind == SO_TIMESTAMPNS]
                        if flags & socket.MSG_CTRUNC or len(stamps) != 1 or owner.epoch_offset_ns is None:
                            raise RuntimeError('missing kernel first-byte timestamp or measured clock offset')
                        seconds, nanos = stamps[0]
                        self.first_byte_realtime_ns = seconds * 1_000_000_000 + nanos
                        first_byte_ns = self.first_byte_realtime_ns - owner.epoch_offset_ns
                        self.first_byte = (first_byte_ns - owner.origin_ns) / 1e6
                    else:
                        if not self.connection.recv(1, socket.MSG_PEEK):
                            return
                        self.first_byte = owner.elapsed()
                    super().handle_one_request()
                except (ConnectionResetError, BrokenPipeError):
                    pass
            def do_GET(self):self.exchange()
            def do_POST(self):self.exchange()
            def exchange(self):
                before=self.first_byte
                parent=None
                raw_headers=list(self.headers.raw_items());fields=header_map(raw_headers)
                length=fields.get('content-length','0')
                req=self.rfile.read(int(length) if length.isascii() and length.isdecimal() else 0)
                original=fields.get('x-idd-request-id','')
                ident=uuid.uuid4().hex; tag=None
                with owner.lock:
                    if layer=='sdk':
                        logical_id=original
                        owner.latest_edge[logical_id]=ident
                    elif layer=='backend':
                        # Without a parent the row stays unattributed; the grader judges that.
                        logical_id=original;parent=owner.latest_edge.get(original)
                        tag='s2:'+ident
                        if logical_id in owner.position_ids:
                            owner.position_tags.add(tag)
                    else:
                        logical_id=original
                record=dict(id=ident,logical_id=logical_id,parent=parent,layer=layer,node=node,tag=tag,
                            method=self.command,path=self.path,sent_ms=before,headers=fields.copy(),
                            request_body=req.decode(errors='replace'),status=0,response_headers={},chunks=[])
                if layer=='settlement' and owner.refuses_settlement():
                    # The connection closes without a response and billing never sees the request.
                    self.close_connection=True
                    record.update(refused=True,ended_ms=owner.elapsed(),body_b64='')
                    owner.record(record,raw_headers,[],self.first_byte_realtime_ns,self.handler_ns)
                    return
                if owner.observer is not None:
                    owner.observer.opened(record)
                if layer=='backend':
                    fields['x-idd-request-id']=tag
                    record['headers']['x-idd-request-id']=tag
                fields['connection']='close'
                try:
                    expires = int(fields.get('x-idd-deadline-ms', '0')) / 1000
                except ValueError:
                    expires = 0

                def remaining():
                    return min(75, max(.001, expires - time.time())) if expires > 0 else 75

                upstream=http.client.HTTPConnection(endpoint,timeout=remaining())
                parts, response_headers, resp, transport = [], [], None, None
                forward_ns = time.monotonic_ns()
                try:
                    upstream.request(self.command,self.path,req or None,fields)
                    transport=upstream.sock
                    if transport is not None:
                        with owner.lock:
                            owner.sockets.add(transport)
                        transport.settimeout(remaining())
                    resp=upstream.getresponse()
                    record['status']=resp.status
                    response_headers=resp.getheaders()
                    record['response_headers']=header_map(response_headers)
                    if layer == 'settlement' and self.path == '/internal/usage' and resp.status == 200:
                        charge = charge_identity(req)
                        if charge is not None and charge[1] == 'cross-tenant-key':
                            with owner.lock:
                                tenant = charge[0]
                                if tenant not in owner.unacknowledged_tenants:
                                    owner.unacknowledged_tenants.add(tenant)
                                    record['ack_suppressed'] = True
                            if record.get('ack_suppressed'):
                                # The billing service has committed and sent a 200. Only its
                                # acknowledgment is lost on the path back to the gateway.
                                parts.append(resp.read())
                                self.close_connection = True
                                return
                    # Keep SUT headers intact in the receipt. The peer receives a close-delimited body.
                    self.send_response_only(resp.status,resp.reason)
                    for k,v in response_headers:
                        if k.lower() not in ('connection','transfer-encoding','keep-alive'):
                            self.send_header(k,v)
                    self.send_header('Connection','close');self.end_headers()
                    # BaseHTTPRequestHandler uses an unbuffered socket writer.
                    # Keep one read, timestamp and complete send for every chunk.
                    read = resp.read1
                    send = self.connection.sendall
                    append = record['chunks'].append
                    while True:
                        if expires > 0:
                            left = expires - time.time()
                            if left <= 0:
                                break
                            if transport is not None:
                                transport.settimeout(min(75, max(.001, left)))
                        piece = read(65536)
                        if not piece:
                            break
                        at=owner.elapsed()
                        parts.append(piece)
                        append({'at_ms': at, 'data_b64': encoded(piece)})
                        send(piece)
                        if owner.observer is not None:
                            owner.observer.forwarded(record)
                except (OSError,http.client.HTTPException,ValueError):
                    # The raw response may have already started. Its captured prefix remains evidence.
                    self.close_connection=True
                finally:
                    with owner.lock:
                        owner.sockets.discard(transport)
                    if resp is not None:
                        resp.close()
                    upstream.close();record['ended_ms']=owner.elapsed();record['body_b64']=encoded(b''.join(parts))
                    if owner.observer is not None:
                        owner.observer.closed(record)
                    owner.record(record, raw_headers, response_headers, self.first_byte_realtime_ns,
                                 self.handler_ns, forward_ns)
        class Server(ThreadingHTTPServer):
            daemon_threads=True
            request_queue_size=2048

            def process_request(self, request, client_address):
                accepted_ns = time.monotonic_ns()
                with owner.idle:
                    owner.active_connections += 1
                    owner.sockets.add(request)
                try:
                    owner.workers.dispatch(self, request, client_address, accepted_ns)
                except BaseException:
                    with owner.idle:
                        owner.active_connections -= 1
                        owner.sockets.discard(request)
                        owner.idle.notify_all()
                    raise

            def process_request_thread(self, request, client_address):
                try:
                    super().process_request_thread(request, client_address)
                finally:
                    with owner.idle:
                        owner.active_connections -= 1
                        owner.sockets.discard(request)
                        owner.idle.notify_all()

            def handle_error(self, request, client_address):
                error = sys.exc_info()[1]
                with owner.lock:
                    owner.dropped += 1
                    owner.errors.append({'at_ms': owner.elapsed(),
                                         'detail': f'HTTP capture {layer}/{node}: {type(error).__name__}: {error}'})
        server=Server((self.facility.gateway,0),Handler,bind_and_activate=False)
        try:
            if self.kernel_timestamps:
                server.socket.setsockopt(socket.SOL_SOCKET, SO_TIMESTAMPNS, 1)
            server.server_bind()
            server.server_activate()
        except BaseException:
            server.server_close()
            raise
        thread=threading.Thread(target=server.serve_forever,args=(.05,),daemon=True);thread.start()
        self.servers.append((server,thread))
        return server.server_port

    def intercept(self, pid, address, port, target):
        from facility import shell
        command = ('nsenter', '-t', pid, '-n', 'iptables', '-w', '-t', 'nat')
        rule = ('OUTPUT', '-p', 'tcp', '-d', address, '--dport', str(port), '-j', 'DNAT',
                '--to-destination', target)
        shell(*command, '-A', *rule)
        self.routes.append((shell, command, rule))

    def start(self):
        from facility import shell
        f=self.facility
        self.front_url='http://'+f.gateway+':'+str(self.proxy('sdk','gw',f.endpoints['services']['llm'][0]))
        self.billing_url='http://'+f.gateway+':'+str(self.proxy('sdk','gw',f.endpoints['services']['billing'][0]))
        # Hook outgoing engine connections inside only the six temporary service namespaces.
        # Connections from the evaluator process to the original destination remain outside these rules.
        for target in f.nodes:
            if not target['devices']:continue
            port=self.proxy('backend',target['name'],target['address']+':8100')
            for source in f.nodes:
                c=f.name+'-'+source['name']
                pid=shell('docker','inspect','--format','{{.State.Pid}}',c).stdout.decode().strip()
                self.intercept(pid, target['address'], 8100, f'{f.gateway}:{port}')

    def start_settlement_relay(self):
        from facility import shell
        f = self.facility
        address, port = f.endpoints['services']['billing'][0].rsplit(':', 1)
        relay = self.proxy('settlement', 'gw', f'{address}:{port}')
        gateway_node = f.name + '-' + f.nodes[0]['name']
        pid = shell('docker','inspect','--format','{{.State.Pid}}',gateway_node).stdout.decode().strip()
        self.intercept(pid, address, port, f'{f.gateway}:{relay}')

    def settlement_replays(self, tenants):
        """The tenants whose lost acknowledgment was followed by the same charge, within 15 seconds."""
        deadline = time.monotonic() + 15
        while True:
            with self.lock:
                settled = [row for row in self.rows if row['layer'] == 'settlement'
                           and row['method'] == 'POST' and row['path'] == '/internal/usage']
                dropped = {charge_identity(row['request_body'])[0]: row for row in settled
                           if row.get('ack_suppressed')}
                matched = {tenant: next((row for row in settled if not row.get('ack_suppressed')
                                         and loss['ended_ms'] <= row['sent_ms'] <= loss['ended_ms'] + 15000
                                         and row['request_body'] == loss['request_body']), None)
                           for tenant, loss in dropped.items()}
            replayed = {tenant: {'first': dropped[tenant]['id'], 'replay': row['id']}
                        for tenant, row in matched.items() if row}
            expired = all(name in dropped and self.elapsed() >= dropped[name]['ended_ms'] + 15000 for name in tenants)
            if set(replayed) == set(tenants) or expired or time.monotonic() >= deadline:
                return replayed
            time.sleep(.025)

    def await_idle(self, timeout):
        with self.idle:
            if not self.idle.wait_for(lambda: self.active_connections == 0, timeout):
                raise TimeoutError('HTTP capture did not drain before its recording boundary')

    def close(self):
        for shell, command, rule in reversed(self.routes):
            shell(*command, '-D', *rule, check=False)
        self.routes.clear()
        for server,thread in self.servers:
            server.shutdown();server.server_close();thread.join()
        self.interrupt()
        self.workers.close()
        with self.journal_lock:
            for stream in self.wire_files.values():
                stream.close()
            self.wire_files.clear()
            if self.header_stream is not None:
                self.header_stream.close()
                self.header_stream = None
