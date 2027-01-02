# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Malformed traffic, abrupt closes, client churn and slow-reader backpressure."""
from concurrent.futures import ThreadPoolExecutor
import random
import socket
import struct
import time

from native_grader.context import Inconclusive

from _b2_fault_helpers import open_many, sample_memory, service_snapshot, unchanged_services
from _b2_load import LoadJob, fill, judge_load, run_args
from _b2_wire import Wire, assert_value, frame, poll, wait_to


def malformed_isolation(ctx):
    fill(ctx)
    duration = 15 if ctx.quick else 40
    job = LoadJob(ctx, run_args(ctx, 'malformed-load', window=duration, warmup=0, no_load=True), 'malformed-load')
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    rng, s = random.Random(ctx.seed), ctx.schema
    try:
        job.wait_active()
        with Wire(ctx) as healthy:
            key, value = ctx.key('healthy'), rng.randbytes(67)
            healthy.put(key, value)
            for i in range(80):
                with Wire(ctx, hello=(i % 4 != 0)) as bad:
                    mode = i % 5
                    if mode == 0:
                        # Arbitrary bytes: no particular response required.
                        bad.send(rng.randbytes(rng.randrange(1, 64)))
                    elif mode == 1:
                        bad.send(frame(s, s.opcode['GET'], bad.alloc(), magic=s.magic ^ 1))
                    elif mode == 2:
                        rid = bad.alloc()
                        bad.send(frame(s, s.opcode['PUT'], rid, payload_size=s.max_frame_bytes + 1))
                        # REQ-F1-API-006 specifies the response for this input.
                        try:
                            r = bad.recv()
                        except ConnectionError as err:
                            ctx.fail('an oversized frame header was not answered FRAME_TOO_LARGE before the close '
                                     '(REQ-F1-API-006 s1): %s' % err)
                        bad.match(r, rid, s.opcode['PUT'])
                        ctx.check(r.status == 'FRAME_TOO_LARGE', 'an oversized frame header was answered %s '
                                  '(id %d); REQ-F1-API-006 s1 requires FRAME_TOO_LARGE' % (r.status, rid))
                    elif mode == 3:
                        bad.send(struct.pack('>I', s.header_bytes - 1 + (4 if s.length_includes_itself else 0)))
                    else:
                        # EOF in a declared frame, rather than a complete malformed body.
                        _, data = bad.request('PUT', {'Key': ctx.key('partial'), 'Value': rng.randbytes(256)})
                        bad.send(data[:rng.randrange(1, len(data))])
                    # Close promptly: these are abrupt-disconnect faults, not >10 slowlorises.
                assert_value(ctx, healthy.get(key), 1, value)
                healthy.ping()
        judge_load(ctx, job.finish(timeout=duration + 30), require_no_errors=False)
        unchanged_services(ctx, before, events)
    finally:
        job.stop()


def abrupt_disconnects(ctx):
    fill(ctx)
    duration = 15 if ctx.quick else 40
    job = LoadJob(ctx, run_args(ctx, 'disconnect-load', window=duration, warmup=0, no_load=True), 'disconnect-load')
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    rng = random.Random(ctx.seed)
    ledger = []
    try:
        job.wait_active()
        for i in range(40):
            key = ctx.key('uncertain-%d' % i)
            c = Wire(ctx)
            try:
                c.put(key, b'acknowledged')
                values = [rng.randbytes(64) for _ in range(8)]
                packets = [c.request('PUT', {'Key': key, 'Value': value})[1] for value in values]
                complete = rng.randrange(0, 9)
                data = b''.join(packets[:complete])
                if complete < len(packets):
                    data += packets[complete][:rng.randrange(1, len(packets[complete]))]
                c.send(data)
                # RST with unread replies is explicitly inside the client fault model.
                if i % 2:
                    c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                ledger.append((key, values[:complete]))
            finally:
                c.close()
        with Wire(ctx) as c:
            for key, attempted in ledger:
                r = c.get(key)
                if r['Version'] == 1:
                    ctx.check(r['Value'] == b'acknowledged', 'acknowledged base value corrupted')
                else:
                    ctx.check(2 <= r['Version'] <= len(attempted) + 1 and r['Value'] in attempted,
                              'disconnect produced an impossible version/value')
        judge_load(ctx, job.finish(timeout=duration + 30), require_no_errors=False)
        unchanged_services(ctx, before, events)
        ctx.note('ambiguous_write_keys', len(ledger))
    finally:
        job.stop()


def connection_cycles(ctx):
    # Explicitly quiescent: the 1000-connection/20-cycle leak experiment requires
    # a stable descriptor baseline and exactly timed RSS measurements.
    prefix = ctx.params['observability']['metric_prefix']
    with Wire(ctx) as c:
        c.put(ctx.key('cycles-canary'), b'persist')
        capacity = c.stats()['CapacityBytes']
    # The connection gauge must return to zero within 5000 ms of disconnect (REQ-F1-ROB-002 and
    # REQ-F1-OBS-003).
    ctx.check(poll(lambda: ctx.metrics().get(prefix + 'connections') == 0, 5),
              'initial connections not closed: the connections gauge did not return to 0 within 5000 ms after '
              'the grader closed its only connection (REQ-F1-ROB-002 s1, REQ-F1-OBS-003)')
    base_fds = ctx.sut_fds()
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    rss, timings, cleanup = [], [], []
    for cycle in range(20):
        clients = open_many(ctx, 1000)
        # Each successful HELLO proves acceptance. Do not demand an immediate
        # gauge update outside the observability card's quiescent window.
        for i, c in enumerate(clients):
            if (cycle + ctx.seed) % 3 == 0 and i % 2:
                c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
            c.close()
        closed_at = time.monotonic()
        wait_to(closed_at + 1)
        sample_at = time.monotonic()
        proc = ctx.procstat()
        rss.append(proc['total_rss_bytes'])
        timings.append((sample_at - closed_at) * 1000)

        while True:
            query_started = time.monotonic()
            # Read FDs before introducing the next transient metrics HTTP socket.
            fds = ctx.sut_fds()
            gauge = ctx.metrics().get(prefix + 'connections')
            done = time.monotonic()
            if gauge == 0 and fds <= base_fds:
                if done > closed_at + 5:
                    raise Inconclusive('cleanup observation bracket straddled 5000 ms')
                cleanup.append((done - closed_at) * 1000)
                break
            ctx.check(query_started < closed_at + 5,
                      'connections/FDs still above baseline after 5000 ms, cycle %d' % cycle)
            wait_to(min(closed_at + 5, done + 0.05))
        # Once all sockets are gone, no per-connection allowance is available.
        sample_memory(ctx, capacity, 0)
    ctx.note('rss_after_each_cycle', rss)
    ctx.note('rss_sample_delay_ms', timings)
    ctx.note('cleanup_ms', cleanup)
    ctx.note('baseline_fds', base_fds)
    ctx.check(min(rss[-5:]) <= max(rss[:5]) + (64 << 20), 'twenty-cycle RSS leak exceeds 64 MiB')
    with Wire(ctx) as c:
        assert_value(ctx, c.get(ctx.key('cycles-canary')), 1, b'persist')
    unchanged_services(ctx, before, events)


def slow_readers(ctx):
    # Explicit workload exception: eight unread pipelines, no WL-F1-A background.
    # This isolates the RSS ceiling and verifies resumption on every connection.
    capacity = 8 << 20
    ctx.redeploy(capacity_bytes=capacity)
    value = random.Random(ctx.seed).randbytes(ctx.schema.limits['valueMaxBytes'])
    key = ctx.key('large-reply')
    with Wire(ctx) as c:
        c.put(key, value)
    prefix = ctx.params['observability']['metric_prefix']
    # Apply the same disconnect deadline as connection_cycles.
    ctx.check(poll(lambda: ctx.metrics().get(prefix + 'connections') == 0, 5),
              'fixture connection not closed: the connections gauge did not return to 0 within 5000 ms after '
              'the grader closed its only connection (REQ-F1-ROB-002 s1, REQ-F1-OBS-003)')
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    clients, requests = [], []
    healthy = None
    samples = []
    try:
        healthy = Wire(ctx)
        for i in range(8):
            c = Wire(ctx)
            clients.append(c)
            c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
            wanted, data = set(), bytearray()
            for _ in range(ctx.schema.limits['maxInFlightPerConnection']):
                rid, packet = c.request('GET', {'Key': key})
                wanted.add(rid)
                data += packet
            c.send(data)
            requests.append(wanted)
        held_at = time.monotonic()
        # Never leave a reader stalled for the model's maximum 60 seconds.
        hold = (6 + 2 * random.Random(ctx.seed).random()) / (4 if ctx.quick else 1)
        while time.monotonic() < held_at + hold:
            samples.append(sample_memory(ctx, capacity, len(clients) + 1))
            healthy.ping()
            wait_to(min(held_at + hold, time.monotonic() + 0.2))

        def drain(item):
            c, wanted = item
            deadline = time.monotonic() + 120
            seen = set()
            while len(seen) < len(wanted):
                r = c.recv(timeout=max(0.001, deadline - time.monotonic()))
                ctx.check(r.rid in wanted and r.rid not in seen, 'slow reader duplicate/unknown response')
                c.match(r, r.rid, ctx.schema.opcode['GET'], 'OK')
                assert_value(ctx, r, 1, value)
                seen.add(r.rid)
            c.ping()  # resumed service and no trailing duplicate response
            return len(seen)

        with ThreadPoolExecutor(max_workers=len(clients)) as pool:
            counts = list(pool.map(drain, zip(clients, requests)))
        ctx.note('drained_responses', counts)
        ctx.note('memory_samples', samples)
        unchanged_services(ctx, before, events)
    finally:
        if healthy is not None:
            healthy.close()
        for c in clients:
            c.close()


def _memory_samples(ctx, pool, target):
    # endpoints_file() gives idload only the bound leader. Its 64 sockets
    # and the Wire control socket are the only KVP clients in this test.
    capacity = int(ctx.cal["capacity_bytes"])
    pending = {n.name: pool.submit(ctx.cluster.procstat, n) for n in ctx.cluster.nodes}
    samples = []
    for name, future in pending.items():
        stats = future.result()
        connections = 65 if name == target else 0
        samples.append(sample_memory(ctx, capacity, connections, node=name, stats=stats))
    return samples


def memory_under_load(ctx):
    fill(ctx)
    prefix = ctx.params['observability']['metric_prefix']
    # Apply the same disconnect deadline as connection_cycles.
    ctx.check(poll(lambda: ctx.metrics().get(prefix + 'connections') == 0, 5),
              'fill connections not closed: the connections gauge did not return to 0 within 5000 ms after '
              'the load phase closed its connections (REQ-F1-ROB-002 s1, REQ-F1-OBS-003)')
    duration = ctx.cal.get('fast_memory_window_s', 15 if ctx.quick else 60)
    before, events = service_snapshot(ctx), len(ctx.lifecycle())
    target = ctx.bound_node()
    job = LoadJob(ctx, run_args(ctx, 'memory-load', window=duration, warmup=0, no_load=True), 'memory-load')
    samples = []
    try:
        job.wait_active()
        with Wire(ctx) as c, ThreadPoolExecutor(max_workers=len(ctx.cluster.nodes)) as pool:
            while job.proc.poll() is None:
                c.stats()
                samples.append(_memory_samples(ctx, pool, target))
                wait_to(time.monotonic() + 0.5)
        judge_load(ctx, job.finish(timeout=30), require_no_errors=False)
        ctx.check(len(samples) >= 2, 'no sustained RSS sampling')
        ctx.note('memory_samples', samples)
        unchanged_services(ctx, before, events)
    finally:
        job.stop()
