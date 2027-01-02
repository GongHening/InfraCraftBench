# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Single-node client faults only; no cluster/network/storage fault primitives."""
from concurrent.futures import ThreadPoolExecutor
import resource
import select
import socket
import threading
import time

from _b2_wire import Wire, frame


def open_many(ctx, count, hello=True):
    """Bound simultaneous handshakes; clean up every successful open on failure."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    required = 2048  # tester-side descriptors; never a requirement on the SUT
    if soft != resource.RLIM_INFINITY and soft < required:
        if hard != resource.RLIM_INFINITY and hard < required:
            from native_grader.context import Inconclusive
            raise Inconclusive('grader descriptor limit cannot hold the required client faults')
        resource.setrlimit(resource.RLIMIT_NOFILE, (required, hard))
    connections, lock = [], threading.Lock()

    def open_one(_):
        c = Wire(ctx, hello=hello)
        with lock:
            connections.append(c)

    completed = False
    try:
        with ThreadPoolExecutor(max_workers=min(32, count)) as pool:
            list(pool.map(open_one, range(count)))
        completed = True
        return connections
    finally:
        if not completed:
            for c in connections:
                c.close()


class IdleSlowloris:
    def __init__(self, ctx, idle=1000, slow=10):
        self.ctx, self.idle_count, self.slow_count = ctx, idle, slow
        self.idle, self.slow = [], []
        self.stop_event = threading.Event()
        self.errors, self.sent_times = [], []
        self.thread = None

    def __enter__(self):
        completed = False
        try:
            self.idle = open_many(self.ctx, self.idle_count)
            self.slow = open_many(self.ctx, self.slow_count)
            self.packets = []
            for i, c in enumerate(self.slow):
                # A valid PUT, after HELLO, whose body cannot finish during the run.
                _, packet = c.request('PUT', {'Key': self.ctx.key('trickle-%d' % i),
                    'Value': b'x' * self.ctx.schema.limits['valueMaxBytes']})
                self.packets.append(packet)
            self.thread = threading.Thread(target=self._trickle, daemon=True)
            self.thread.start()
            completed = True
            return self
        finally:
            if not completed:
                self.__exit__(None, None, None)

    def _trickle(self):
        offset = 0
        while not self.stop_event.is_set():
            times = []
            for c, packet in zip(self.slow, self.packets):
                if self.stop_event.is_set():
                    return
                if offset >= len(packet) - 1:
                    self.errors.append('slowloris would complete a frame')
                    return
                try:
                    c.sock.settimeout(1)
                    c.sock.sendall(packet[offset:offset + 1])
                    times.append(time.monotonic())
                except OSError as err:
                    self.errors.append(repr(err))
                    return
            if times:
                self.sent_times.append(times)
            offset += 1
            # At least 1000 ms between successive bytes on every connection.
            self.stop_event.wait(1.05)

    def check(self):
        self.ctx.check(not self.errors, 'slowloris connection failed: ' + repr(self.errors))
        self.ctx.check(len(self.sent_times) >= 2, 'slowloris fault did not run')
        gaps = [b[i] - a[i] for a, b in zip(self.sent_times, self.sent_times[1:])
                for i in range(min(len(a), len(b)))]
        self.ctx.check(min(gaps) >= 1, 'verifier exceeded allowed trickle frequency')
        self.ctx.note('slowloris_bytes_per_connection', len(self.sent_times))
        self.ctx.note('minimum_trickle_gap_s', min(gaps))
        for c in self.slow:
            readable, _, _ = select.select([c.sock], [], [], 0)
            if readable:
                try:
                    data = c.sock.recv(1, socket.MSG_PEEK)
                except OSError:
                    data = b''
                self.ctx.fail('slowloris connection closed or answered an incomplete valid PUT: %r' % data)
        # A peer that closed an idle connection must not count as an open fault.
        # A liveness check here also verifies that idle clients resume service.
        for c in self.idle:
            c.ping()

    def __exit__(self, *exc):
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join(timeout=3)
        for c in self.idle + self.slow:
            c.close()


def service_snapshot(ctx):
    return {(node.name, service['name']): (service['pid'], service['restarts'])
            for node, service in ctx.services() if service['state'] == 'running'}


def unchanged_services(ctx, before, event_count):
    ctx.check(bool(before), 'no running server processes')
    after = service_snapshot(ctx)
    ctx.check(all(after.get(identity) == state for identity, state in before.items()),
              'server process exited or restarted')
    new_events = ctx.lifecycle()[event_count:]
    ctx.check(not any(e['kind'] in ('exit', 'restart') for e in new_events),
              'server lifecycle changed during client fault')


def sample_memory(ctx, capacity, connections, *, node=None, stats=None):
    if stats is None:
        stats = ctx.procstat()
    bound = capacity + (16 << 20) * connections + (512 << 20)
    rss = stats['total_rss_bytes']
    ctx.check(rss <= bound, f'{node or "server"} RSS {rss} exceeds capacity + 16 MiB/connection + 512 MiB = {bound}')
    return {'node': node, 'rss_bytes': rss, 'connections': connections, 'bound_bytes': bound,
            'sampled_monotonic': time.monotonic()}
