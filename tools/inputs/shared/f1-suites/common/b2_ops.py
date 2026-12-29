# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deployment surfaces, steady readiness, and evidence-based SIGTERM draining."""
import fcntl
import json
import random
import socket
import struct
import termios
import threading
import time

from _b2_wire import RESPONSE_S, Wire, assert_value, poll, wait_to


def _status(ctx, ready):
    started = time.monotonic()
    result = ctx.deploy_cli(['status'])
    elapsed = time.monotonic() - started
    ctx.check(elapsed <= 10, 'deploy.sh status exceeded 10 s')
    text = result.stdout.decode() if isinstance(result.stdout, bytes) else result.stdout
    lines = text.splitlines()
    ctx.check(len(lines) == 1, 'status stdout is not exactly one JSON line')
    try:
        value = json.loads(lines[0])
    except (ValueError, IndexError):
        ctx.fail('status stdout is not JSON')
    ctx.check(isinstance(value, dict) and type(value.get('ready')) is bool, 'status.ready must be boolean')
    ctx.check(value['ready'] == ready and (result.returncode == 0) == ready, 'status readiness/exit mismatch')
    if 'detail' in value:
        ctx.check(isinstance(value['detail'], str), 'status.detail must be a string')
    if 'services' in value:
        ctx.check(isinstance(value['services'], list), 'status.services must be an array')
        for service in value['services']:
            ctx.check(isinstance(service, dict) and isinstance(service.get('name'), str)
                      and type(service.get('ready')) is bool, 'invalid status service record')
            for field in ['node', 'detail']:
                if field in service:
                    ctx.check(isinstance(service[field], str), 'status service optional string field')
    return value


def deployment_and_health(ctx):
    services = ctx.endpoints.get('services', {})
    for service in ['kv', 'admin', 'metrics']:
        ctx.check(isinstance(services.get(service), list) and bool(services[service]), 'missing endpoint: ' + service)
        for address in services[service]:
            ctx.check(isinstance(address, str), 'non-string endpoint')
            host, port = address.rsplit(':', 1)
            ctx.check(host and port.isdecimal() and 1 <= int(port) <= 65535, 'invalid host:port')
            ctx.check(host in {node.address for node in ctx.cluster.nodes}, 'endpoint not on an inventory node')
    # The grader has already exercised build and up, and their readiness gate.
    status = _status(ctx, True)
    for _ in range(3):
        ctx.check(ctx.http('admin', '/healthz')[0] == 200, 'serving health endpoint')
        ctx.check(ctx.http('admin', '/readyz')[0] == 200, 'serving readiness endpoint')
        with Wire(ctx) as c:
            c.put(ctx.key('ready'), b'live')
            ctx.check(c.get(ctx.key('ready'))['Value'] == b'live', 'ready server does not serve KVP')
    ctx.note('deployment_status', status)


# Merge edit 2026-11-03 (rulings Q17 D2 Q3 and Q4, D2-11 R-app): B's PING barrier proves that the frames
# before it were read, but a FIFO server has answered them all by then, so the drain had nothing in
# flight. A second connection now has MiB-sized responses in flight at SIGTERM: a response that has
# begun to arrive proves that its request frame was read (and every frame before it), so it must arrive
# complete and the responses received must be the first requests sent. The client keeps a small
# receive buffer and reads nothing before SIGTERM, so most of the responses are still in the server
# process; SIGTERM goes out once the first response has begun and no more bytes arrive (the server is
# blocked inside a write, so a server that exits at once leaves a response cut short rather than a
# stream that ends on a frame boundary, which no client could tell from a correct drain of fewer
# frames). The value size varies with the seed, so the point where the server blocks varies too.
# After SIGTERM the client reads nothing until BULK_HOLD_S, which keeps a server that drains as
# required running (blocked on that connection) while /readyz is probed from 500 ms after SIGTERM
# until the exit (REQ-F1-OPS-001 s2).
BULK_GETS = 12       # 12 responses of 0.75-1 MiB: more than socket buffers hold, below REQ-F1-RES-003's 16 MiB
BULK_RCVBUF = 1 << 16
BULK_HOLD_S = 1.5
READY_FROM_S = 0.5


def _next_state(c, deadline):
    """Whether another response has begun to arrive on c by deadline: 'data', 'eof', 'reset' or 'timeout'."""
    c.sock.settimeout(max(0.001, deadline - time.monotonic()))
    try:
        return 'data' if c.sock.recv(1, socket.MSG_PEEK) else 'eof'
    except socket.timeout:
        return 'timeout'
    except (ConnectionResetError, BrokenPipeError):
        return 'reset'


def _flow_stopped(c, deadline, interval=0.02):
    """Wait until the bytes queued for reading on c stop growing (FIONREAD equal in two samples
    `interval` apart) or deadline passes; return the queued byte count."""
    last = -1
    while True:
        n = struct.unpack('i', fcntl.ioctl(c.sock.fileno(), termios.FIONREAD, b'\0\0\0\0'))[0]
        if n == last or time.monotonic() >= deadline:
            return n
        last = n
        time.sleep(interval)


def _without_data(ctx, reply):
    """Rebound to a replicated service's leader (ladder inheritance, F1-D4): a leader that loses its
    majority while it drains may answer a read NOT_LEADER, TIMEOUT or UNAVAILABLE (kvp.md Sections 1.3
    and 1.10); the request still got its response."""
    return bool(getattr(ctx, 'rebind', None)) and reply.status in ('NOT_LEADER', 'TIMEOUT', 'UNAVAILABLE')


def graceful_shutdown(ctx):
    # No unobservable "sendall means fully received" assumption: a PING
    # response proves receipt of all preceding complete frames in the stream.
    count = ctx.schema.limits['maxInFlightPerConnection']
    victim = Wire(ctx)
    bulk = None
    expected, packets = {}, []
    signalled, without_data = [], []
    try:
        key, value = ctx.key('drain'), b'fully-received' * 4096
        victim.put(key, value)
        rng = random.Random(ctx.seed)
        big_key = ctx.key('drain-mib')
        big_value = rng.randbytes(ctx.schema.limits['valueMaxBytes'] - rng.randrange(1 << 18))
        victim.put(big_key, big_value)
        for i in range(count - 1):
            rid, packet = victim.request('GET', {'Key': key})
            expected[rid] = 'GET'
            packets.append(packet)
        barrier, packet = victim.request('PING')
        expected[barrier] = 'PING'
        packets.append(packet)
        victim.send(b''.join(packets))
        seen = set()

        def receive(timeout=RESPONSE_S):
            r = victim.recv(timeout=timeout)
            ctx.check(r.rid in expected and r.rid not in seen, 'shutdown unknown/duplicate response')
            operation = expected[r.rid]
            if signalled and _without_data(ctx, r):
                victim.match(r, r.rid, ctx.schema.opcode[operation])
                without_data.append(r.rid)
            else:
                victim.match(r, r.rid, ctx.schema.opcode[operation], 'OK')
                if operation == 'GET':
                    assert_value(ctx, r, 1, value)
            seen.add(r.rid)

        while barrier not in seen:
            receive()
        ctx.note('pending_at_signal', count - len(seen))
        bulk = Wire(ctx)
        bulk.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, BULK_RCVBUF)   # also stops its autotuning
        bulk_ids, data = [], bytearray()
        for _ in range(BULK_GETS):
            rid, packet = bulk.request('GET', {'Key': big_key})
            bulk_ids.append(rid)
            data += packet
        bulk.send(bytes(data))
        begun = _next_state(bulk, time.monotonic() + RESPONSE_S)
        ctx.check(begun == 'data', 'none of %d pipelined GETs began to be answered within 5000 ms (%s; '
                  'REQ-F1-API-003)' % (BULK_GETS, begun))
        ctx.note('bulk_queued_at_signal', _flow_stopped(bulk, time.monotonic() + RESPONSE_S))
        running = [(node, service) for node, service in ctx.services() if service['state'] == 'running']
        ctx.check(bool(running), 'no running server to signal')
        deadlines, originals, signal_evidence = {}, {}, []
        for node, service in running:
            identity = (node.name, service['name'])
            start = time.monotonic()
            # Signal the registered server process itself. Its child shutdown
            # ordering belongs to the implementation, not to the fault plan.
            result = ctx.cluster.signal(service['name'], 'TERM', node=node, group=False)
            deadlines[identity] = start + 5
            originals[identity] = service
            signal_evidence.append({'node': node.name, 'service': service['name'], 'at_monotonic': start,
                                    'agent_result': result})
        signalled.append(time.monotonic())   # every process has received SIGTERM by now
        # Drain concurrently with exit polling: socket buffers can remain readable
        # after a successful process exit, so do not require peer EOF before exit.
        from concurrent.futures import ThreadPoolExecutor

        def drain():
            deadline = max(deadlines.values()) + 5
            while len(seen) < count:
                receive(timeout=max(0.001, deadline - time.monotonic()))

        def drain_bulk():
            wait_to(signalled[0] + BULK_HOLD_S)
            deadline = max(deadlines.values()) + 5
            replies = []
            while True:
                state = _next_state(bulk, deadline)
                if state != 'data':
                    return replies, state
                try:
                    replies.append(bulk.recv(timeout=max(0.001, deadline - time.monotonic())))
                except (ConnectionError, TimeoutError) as err:
                    return replies, 'partial (%s)' % err

        stop_probes = threading.Event()

        def probe_ready():
            probes, ready_ms = 0, []
            stop_probes.wait(max(0, signalled[0] + READY_FROM_S - time.monotonic()))
            while not stop_probes.is_set() and time.monotonic() < signalled[0] + 10:
                sent = time.monotonic()
                try:
                    status, _ = ctx.http('admin', '/readyz', timeout=0.5)
                except Exception:  # noqa: BLE001 - a broken answer is no answer, never a 200
                    status = 0
                probes += 1
                if status == 200:
                    ready_ms.append(round((sent - signalled[0]) * 1000))
                stop_probes.wait(0.05)
            return probes, ready_ms

        observed_exit = {}
        with ThreadPoolExecutor(max_workers=3) as pool:
            future = pool.submit(drain)
            bulk_future = pool.submit(drain_bulk)
            probe_future = pool.submit(probe_ready)
            try:
                pending = set(deadlines)
                while pending:
                    query_started = time.monotonic()
                    snapshot = {(n.name, s['name']): s for n, s in ctx.services()}
                    now = time.monotonic()
                    for identity in list(pending):
                        service = snapshot.get(identity)
                        if service is None:
                            from cbtools.grader.context import Inconclusive
                            raise Inconclusive('signalled service removed its registration before exit-code observation')
                        ctx.check(service['restarts'] == originals[identity]['restarts'], 'SIGTERM caused restart')
                        if service['state'] != 'running':
                            ctx.check(service['state'] == 'exited' and service['exit_code'] == 0,
                                      'SIGTERM did not produce clean exit code 0')
                            if now > deadlines[identity]:
                                from cbtools.grader.context import Inconclusive
                                raise Inconclusive('exit observation bracket straddled the 5000 ms deadline')
                            observed_exit[str(identity)] = now - (deadlines[identity] - 5)
                            pending.remove(identity)
                        else:
                            ctx.check(query_started < deadlines[identity], 'server still running 5000 ms after SIGTERM')
                    if pending:
                        time.sleep(0.01)
                future.result(timeout=10)
            finally:
                stop_probes.set()
            probes, ready_ms = probe_future.result(timeout=10)
            replies, ended = bulk_future.result(timeout=15)
        ctx.check(len(seen) == count, 'fully received requests were lost on shutdown')
        ctx.note('readiness_probes', probes)
        ctx.check(not ready_ms, '/readyz answered 200 %d ms after SIGTERM, before the server process exited '
                  '(REQ-F1-OPS-001 s2: not 200 from 500 ms after SIGTERM until the exit)' % (ready_ms or [0])[0])
        got = sorted(r.rid for r in replies)
        ctx.note('bulk_responses_complete', len(replies))
        ctx.note('bulk_ended_by', ended)
        ctx.check(not ended.startswith('partial'),
                  'a response that had begun to arrive never completed (%s; %d complete before it): a response to '
                  'a request frame the server process had read was lost (REQ-F1-OPS-001 s1)' % (ended, len(replies)))
        ctx.check(got == bulk_ids[:len(got)],
                  'the responses received are not the first requests: positions %s of %d; a frame is read only '
                  'after the frames before it, so every frame before an answered one was read and must be '
                  'answered (REQ-F1-OPS-001 s1)' % ([bulk_ids.index(i) if i in bulk_ids else i for i in got],
                                                    BULK_GETS))
        for r in replies:
            bulk.match(r, r.rid, ctx.schema.opcode['GET'])
            if _without_data(ctx, r):
                without_data.append(r.rid)
                continue
            ctx.check(r.status == 'OK' and r.fields == {'Version': 1, 'Value': big_value},
                      'response %d to a GET of a %d-byte value after SIGTERM: %s' %
                      (bulk_ids.index(r.rid), len(big_value), r.status))
        if getattr(ctx, 'rebind', None):
            ctx.note('answered_without_data', len(without_data))
        ctx.check(victim.closed(), 'drained connection not closed after process exit')
        ctx.check(ended in ('eof', 'reset') or bulk.closed(), 'connection with responses in flight not closed after '
                  'process exit')
        # Stable stopped state: avoids a readiness/listener race during transition.
        host, port = ctx.endpoints['services']['kv'][0].rsplit(':', 1)
        try:
            probe = socket.create_connection((host, int(port)), timeout=1)
        except OSError:
            pass
        else:
            probe.close()
            ctx.fail('KVP listener still accepting after clean shutdown')
        status, _ = ctx.http('admin', '/readyz', timeout=RESPONSE_S)
        ctx.check(status in (0, 503), 'stopped readiness endpoint must be absent or 503')
        ctx.note('signal_evidence', signal_evidence)
        ctx.note('exit_observed_s', observed_exit)
        ctx.note('fully_received_drained', count)
    finally:
        victim.close()
        if bulk is not None:
            bulk.close()


def deployment_down(ctx):
    _status(ctx, True)
    with Wire(ctx) as c:
        c.put(ctx.key('before-down'), b'value')
    # down is explicitly required to succeed when services are already stopped.
    for iteration in range(2):
        start = time.monotonic()
        result = ctx.deploy_cli(['down'])
        ctx.check(result.returncode == 0, 'deploy.sh down failed (iteration %d)' % iteration)
        ctx.check(time.monotonic() - start <= 300, 'deploy.sh down exceeded 5 min')
        ctx.check(all(s['state'] not in ('running', 'backoff') for _, s in ctx.services()), 'down left a service running')
        _status(ctx, False)
        # Merge edit 2026-11-03 (ruling D2-7): the grader waits 5000 ms for an answer (none is allowed here).
        ctx.check(ctx.http('admin', '/readyz', timeout=RESPONSE_S)[0] in (0, 503), 'ready after down')
    # Unknown command/options must fail. Names are deliberately invalid input,
    # not undocumented surfaces required of the SUT.
    ctx.check(ctx.deploy_cli(['verifier-unknown-subcommand']).returncode != 0, 'unknown command accepted')
    ctx.check(ctx.deploy_cli(['status', '--verifier-unknown-option']).returncode != 0, 'unknown option accepted')
