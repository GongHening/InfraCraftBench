# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The download of one release from local copies, peers and the origin."""
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
import heapq
import http.client
import itertools
import random
import statistics
import threading
import time
import traceback
import urllib.parse

from bramble_loader.manifest import validate

WORKERS = 2    # chunks in flight, which is what a crash can cost
STALL_S = 5    # a response that delivers nothing for so long has failed
WINDOW_S = 30  # age up to which a rate sample counts
BROKEN = 0     # status of a request without a complete response
NO_ANSWER = (BROKEN, 502, 504)  # the source itself has not answered, perhaps only a proxy in front of it


def backoff(failures):
    """Seconds until the next attempt after so many failures in a row."""
    return min(8, .25 * 2 ** min(failures - 1, 6)) * random.uniform(.75, 1.5)


class RetrySchedule:
    """Per-node failure streaks, shared by transfers and durable across daemon restarts."""

    def __init__(self, cache):
        self.cache = cache
        self.entries = cache.state.setdefault('retries', {})
        # A kill can interrupt the request or the recording of its result. In either
        # case wait a full backoff from recovery before trying that source again.
        for entry in self.entries.values():
            if entry['until'] is None:
                entry['until'] = time.time() + backoff(entry['failures'])
                cache.dirty = True
        cache.flush()

    def begin(self, digest, source):
        key = digest + ':' + source
        with self.cache.lock:
            # Another root can request the same digest between source selection
            # and this reservation, or finish a failed request in that interval.
            if key in self.entries:
                until = self.entries[key]['until']
                if until is None or until > time.time():
                    return False
            count = self.entries.get(key, {}).get('failures', 0)
            self.entries[key] = {'failures': count + 1, 'until': None}
            self.cache.save()
            return True

    def finish(self, digest, source, failed):
        key = digest + ':' + source
        with self.cache.lock:
            entry = self.entries[key]
            if failed:
                entry['until'] = time.time() + backoff(entry['failures'])
            else:
                del self.entries[key]
            self.cache.save()

    def deadline(self, digest, source):
        with self.cache.lock:
            entry = self.entries.get(digest + ':' + source)
            if entry is None:
                return 0
            # The queue uses monotonic time. Only the persisted deadline uses wall time.
            remaining = .1 if entry['until'] is None else entry['until'] - time.time()
            return time.monotonic() + remaining


class Rates:
    """How fast the peers have delivered verified chunks."""

    def __init__(self):
        self.lock = threading.Lock()
        self.samples = defaultdict(deque)  # peer -> (time, bytes per second), always with its last delivery

    def add(self, peer, rate, now):
        with self.lock:
            samples = self.samples[peer]
            samples.append((now, rate))
            while samples[0][0] < now - WINDOW_S:
                samples.popleft()

    def slow(self, now):
        """The peers far below the median, with their rates.

        The last delivery of every peer is compared as well as the window, because the response of a slow peer
        can take longer than the samples of the fast ones stay in it."""
        with self.lock:
            last = {peer: samples[-1][1] for peer, samples in self.samples.items()}
            recent = {peer: [rate for t, rate in samples if t >= now - WINDOW_S] for peer, samples in self.samples.items()}
        medians = {peer: statistics.median(rates) for peer, rates in recent.items() if rates}
        slow = set()
        for rates in (medians, last):
            if len(rates) > 1:
                threshold = statistics.median(rates.values()) / 4
                slow.update(peer for peer, rate in rates.items() if rate < threshold)
        return {peer: medians.get(peer, last[peer]) for peer in slow}


class Transfer:
    """One download per root, whatever number of rollouts authorizes it.

    `gate` guards what the workers share and the start of every request. Once `cancel` has returned, no request
    starts any more. A response that is still arriving is read to its end and dropped. A digest is in the hands
    of one worker at a time, so what is only about that digest needs no lock."""

    def __init__(self, node, root):
        self.node, self.cache, self.root = node, node.cache, root
        self.rollouts = []       # ids of the rollouts that authorize it, kept by the node
        self.rates = Rates()
        self.gate = threading.Condition()
        self.stopped = False
        self.places = {}         # digest -> every (file name, offset, length)
        self.missing = set()     # digests without a verified copy
        self.unchecked = set()   # digests that an earlier process may have stored
        self.queue = []          # heap of (time of the next attempt, order, digest)
        self.order = itertools.count()
        self.delays = {}         # peer that is down -> (failures in a row, end of the backoff)
        self.failed = set()      # digests whose last request failed
        self.misses = {}         # digest -> peer that did not have it
        self.at_origin = set()   # digests that are arriving from the origin

    # -- control -------------------------------------------------------------

    def cancel(self):
        with self.gate:
            self.stopped = True
            self.gate.notify_all()

    def pause(self, seconds):
        with self.gate:
            self.gate.wait_for(lambda: self.stopped, seconds)

    def claims(self):
        with self.gate:
            return list(self.at_origin)

    def run(self):
        for attempt in itertools.count(1):
            try:
                self.download()
                break
            except Exception as exc:
                if self.stopped:
                    break
                if not isinstance(exc, (OSError, ValueError)):
                    traceback.print_exc()
                print(f'download of {self.root} failed, trying again: {exc}', flush=True)
                self.pause(backoff(attempt))
        self.node.finished(self)

    # -- phases --------------------------------------------------------------

    def download(self):
        manifest = self.manifest()
        if manifest is None or not self.stage(manifest):
            return
        with ThreadPoolExecutor(WORKERS) as pool:
            for worker in [pool.submit(self.work) for _ in range(WORKERS)]:
                worker.result()
        if not self.stopped:
            self.cache.seal(self.root)
            self.node.publish(self)

    def manifest(self):
        """The valid manifest of the root, or None when the transfer was stopped."""
        try:
            return validate((self.cache.staging / self.root / 'MANIFEST.json').read_bytes(), self.root)
        except (OSError, ValueError):
            pass  # there is no interrupted download, or its manifest did not reach the disk
        for attempt in itertools.count(1):
            answer = self.fetch('origin', '/v1/manifests/' + self.root)
            if answer is None:
                return None
            status, raw = answer
            if status == 200:
                try:
                    return validate(raw, self.root)
                except ValueError as exc:
                    print(f'invalid manifest of {self.root}: {exc}', flush=True)
            self.pause(backoff(attempt))

    def stage(self, manifest):
        """Waits until the release fits into the cache. False when the transfer was stopped."""
        cache = self.cache
        with cache.lock:
            if self.stopped:
                return False
            resumed = (cache.staging / self.root).exists()
            release = cache.begin(self.root, manifest)
            while not cache.stage(self.root):
                release.state = 'blocked'
                self.node.changed.set()
                cache.space.wait(.5)
                if self.stopped:
                    return False
            release.state = 'downloading'
        with self.gate:
            self.places = release.places
            self.missing = set(release.places)
            self.unchecked = set(release.places) if resumed else set()
            # Nodes that take the chunks in different orders have more to offer to each other.
            digests = random.sample(sorted(release.places), len(release.places))
            self.queue = [(0, next(self.order), digest) for digest in digests]
        return True

    # -- chunks --------------------------------------------------------------

    def work(self):
        while (digest := self.take()) is not None:
            due = time.monotonic()
            try:
                due = self.attempt(digest)
            finally:
                with self.gate:
                    if due is None:
                        self.missing.discard(digest)
                    else:
                        heapq.heappush(self.queue, (due, next(self.order), digest))
                    self.gate.notify_all()

    def take(self):
        """The next digest that is due, or None when nothing is left to do."""
        with self.gate:
            while self.missing and not self.stopped:
                wait = self.queue[0][0] - time.monotonic() if self.queue else None
                if wait is not None and wait <= 0:
                    return heapq.heappop(self.queue)[2]
                self.gate.wait(wait)
            return None

    def attempt(self, digest):
        """Tries to get one chunk. Returns None once it is stored, else the time from which to try again."""
        if digest in self.unchecked:
            self.unchecked.discard(digest)
            if self.cache.is_staged(self.root, digest):
                self.verified(digest)
                return None
        data = self.cache.read(digest)
        if data is None:
            source = self.source(digest)
            if source is None:
                return time.monotonic()
            due = self.delayed_until(digest, source)
            if due > time.monotonic():
                return due
            data = self.request(digest, source)
            if data is None:
                return time.monotonic()
        self.cache.write(self.root, self.places[digest], data)
        self.verified(digest)
        return None

    def verified(self, digest):
        with self.cache.lock:
            if not self.stopped:
                self.cache.add(self.root, digest)
                self.node.announce(self.root, digest)

    def source(self, digest):
        """Asks the controller where to get the chunk. None when it does not answer or knows no source yet."""
        now = time.monotonic()
        defer = self.rates.slow(now)
        # A peer that has just failed comes last.
        defer.update({peer: 0 for peer in self.node.sources if self.delayed_until(digest, peer) > now})
        try:
            source = self.node.ask(self, {'digest': digest, 'defer': defer, 'missing': self.misses.get(digest)})
        except OSError:
            self.pause(random.uniform(.25, .5))
            return None
        self.misses.pop(digest, None)
        if source is None:  # another node is fetching the chunk from the origin
            self.pause(.1)
        return source

    def request(self, digest, source):
        """Fetches a chunk. Returns its verified bytes, or None once it is on record why there are none."""
        node, kind = self.node, 'origin' if source == 'origin' else 'peer'
        if kind == 'peer' and node.quarantined(source):
            return None
        if not node.retries.begin(digest, source):
            return None
        started = time.monotonic()
        answer = None
        try:
            answer = self.fetch(source, '/v1/chunks/' + digest, digest)
            now = time.monotonic()
        finally:
            node.retries.finish(digest, source, answer is None or answer[0] in (BROKEN, 429) or answer[0] >= 500)
        if answer is None:
            return None
        status, data = answer
        if digest in self.failed:
            node.metrics.add('bramble_daemon_retries_total', 1, node=node.id, target=kind)
        if status not in NO_ANSWER:
            with self.gate:
                self.delays.pop(source, None)
        if status == 200 and hashlib.sha256(data).hexdigest() == digest:
            if kind == 'peer':
                self.rates.add(source, len(data) / max(now - started, 1e-6), now)
            return data
        if status == 404 and kind == 'peer':
            self.misses[digest] = source
            self.failed.discard(digest)
            return None
        if status == 200:
            node.metrics.add('bramble_daemon_chunk_verify_failures_total', 1, node=node.id, source=kind)
            if kind == 'peer':
                node.quarantine(source, self.rollouts)
        self.failed.add(digest)
        if status in NO_ANSWER and kind == 'peer':
            self.delay(source)  # there is no point in asking a dead peer for every other chunk
        return None

    def delay(self, key):
        now = time.monotonic()
        with self.gate:
            failures, until = self.delays.get(key, (0, 0))
            if until <= now:  # else the other worker has just had the same experience
                self.delays[key] = failures + 1, now + backoff(failures + 1)

    def delayed_until(self, digest, source):
        """The time before which no request for the chunk may go to this source."""
        deadline = self.node.retries.deadline(digest, source)
        with self.gate:
            return max(deadline, self.delays.get(source, (0, 0))[1])

    def fetch(self, source, path, digest=None):
        """One GET. Returns (status, body), or None when the transfer was stopped before the request."""
        kind = 'origin' if source == 'origin' else 'peer'
        url = urllib.parse.urlsplit(self.node.sources[source] + path)
        connection = http.client.HTTPConnection(url.hostname, url.port, timeout=STALL_S)
        status, data = BROKEN, bytearray()
        try:
            connection.connect()
            with self.gate:
                if self.stopped:
                    return None
                if digest and kind == 'origin':
                    self.at_origin.add(digest)
                connection.request('GET', url.path, headers={
                    'X-Bramble-Node': self.node.id, 'X-Bramble-Root': self.root, 'Connection': 'close'})
            response = connection.getresponse()
            length = int(response.headers.get('Content-Length', -1))
            while len(data) < length and (block := response.read1(min(2**16, length - len(data)))):
                data += block
            if len(data) == length:
                status = response.status
        except (OSError, ValueError, http.client.HTTPException):
            pass
        finally:
            connection.close()
            with self.gate:
                self.at_origin.discard(digest)
            self.node.metrics.add('bramble_daemon_ingress_bytes_total', len(data), node=self.node.id, source=kind)
        return status, data
