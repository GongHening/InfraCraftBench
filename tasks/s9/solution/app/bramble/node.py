# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Node daemon: its local and peer APIs, and its side of the protocol with the controller."""
from collections import defaultdict
from pathlib import Path
import random
import threading
import time
import traceback
import uuid

from bramble_loader.manifest import DIGEST, MODEL, VERSION, valid
from cache import Cache, size_under
from common import HOLD_S, App, ApiError, Metrics, call, require
from transfer import RetrySchedule, Transfer

QUARANTINE_S = 301   # 300 s are required after the end of the corrupt response
REPORT_S = 1         # a report is sent at every change, and at least so often
NEWS = 8192          # digests per message, which keeps it far below the size limit


class Node(App):
    """The controller sends complete orders, one for every live rollout. `reconcile` makes the cache and the
    transfers follow them, whatever has happened in between."""

    def __init__(self, config):
        self.id = config['id']
        self.controller = config['controller_url'].rstrip('/') + '/internal/'
        self.sources = {peer: url.rstrip('/') for peer, url in {**config['peers'], 'origin': config['origin_url']}.items()}
        self.cache = Cache(Path(config['cache_dir']), config['capacity_bytes'])
        self.lock = self.cache.lock
        self.retries = RetrySchedule(self.cache)
        self.transfers = {}             # root -> Transfer
        self.orders = []
        self.epoch = None               # the controller process that sent the orders
        self.synced = False             # whether that process knows every chunk that this node holds
        self.announced = set()          # rollouts whose chunks have been announced to it
        self.news = defaultdict(set)    # root -> verified digests that the controller has not acknowledged
        self.changed = threading.Event()
        self.metrics = Metrics()
        for source in ('origin', 'peer'):
            self.metrics.add('bramble_daemon_ingress_bytes_total', 0, node=self.id, source=source)
            self.metrics.add('bramble_daemon_chunk_verify_failures_total', 0, node=self.id, source=source)
            self.metrics.add('bramble_daemon_retries_total', 0, node=self.id, target=source)
        self.metrics.add('bramble_daemon_peer_egress_bytes_total', 0, node=self.id)

    # -- orders --------------------------------------------------------------

    def follow(self):
        """Waits for orders and applies them. Orders that could not be applied are asked for again."""
        seen = ''
        while True:
            try:
                answer = call('GET', f'{self.controller}orders/{self.id}?after={seen}', timeout=2 * HOLD_S)
                self.apply(answer)
                seen = answer['cursor']
            except Exception as exc:
                if not isinstance(exc, OSError):
                    traceback.print_exc()
                time.sleep(random.uniform(.2, .4))

    def apply(self, answer):
        with self.lock:
            if answer['epoch'] != self.epoch:
                self.epoch, self.synced = answer['epoch'], False
                self.announced.clear()
            self.orders = answer['orders']
            self.reconcile()

    def reconcile(self):
        wanted = defaultdict(list)
        for order in self.orders:
            if order['action'] == 'abort':
                self.cache.withdraw(order)
            elif order['action'] == 'fetch':
                wanted[order['root']].append(order)
        for root, transfer in self.transfers.items():
            if root in wanted:
                transfer.rollouts = [order['rollout'] for order in wanted[root]]
            else:
                transfer.cancel()
        # Abandoned downloads give their space back before another one asks for it.
        self.cache.abandon(wanted)
        live = [order for order in self.orders if order['action'] != 'abort']
        for order in live:
            self.cache.bind(order)
        for root, orders in wanted.items():
            if self.cache.is_published(root):
                for order in orders:
                    self.cache.activate(order)
            elif root not in self.transfers:
                # A transfer that was cancelled ends before the next one of its root starts.
                transfer = self.transfers[root] = Transfer(self, root)
                transfer.rollouts = [order['rollout'] for order in orders]
                threading.Thread(target=transfer.run, daemon=True).start()
        self.cache.flush()
        for order in live:
            if order['rollout'] not in self.announced and order['root'] in self.cache.releases:
                self.news[order['root']] |= self.cache.releases[order['root']].verified
        self.announced = {order['rollout'] for order in live}
        self.changed.set()

    def publish(self, transfer):
        """Publishes a sealed download and activates it for every rollout that wants it."""
        with self.lock:
            if not transfer.stopped:
                self.cache.publish(transfer.root)
                self.reconcile()

    def finished(self, transfer):
        with self.lock:
            del self.transfers[transfer.root]
            self.reconcile()

    # -- messages to the controller ------------------------------------------

    def announce(self, root, digest):
        self.news[root].add(digest)

    def take_news(self):
        """Moves digests from the news into a message."""
        news, room = {}, NEWS
        for root in list(self.news):
            digests = self.news.pop(root)
            news[root] = [digests.pop() for _ in range(min(room, len(digests)))]
            room -= len(news[root])
            if digests:
                self.news[root] = digests
        return news

    def tell(self, message, body):
        """Sends a message. Its news stay news until the controller has answered."""
        try:
            return call('POST', self.controller + message, {'node': self.id, **body})
        except OSError:
            with self.lock:
                for root, digests in body['have'].items():
                    self.news[root].update(digests)
            raise

    def ask(self, transfer, question):
        """The tracker's source for a chunk: a peer, 'origin', or None while it knows of none."""
        with self.lock:
            now = time.time()
            body = {**question, 'rollouts': transfer.rollouts, 'have': self.take_news() if self.synced else {},
                    'avoid': [peer for peer, until in self.cache.state['quarantine'].items() if until > now]}
        return self.tell('source', body)['source']

    def report(self):
        while True:
            self.changed.wait(REPORT_S)
            self.changed.clear()
            try:
                self.send_report()
            except Exception as exc:
                if not isinstance(exc, OSError):
                    traceback.print_exc()
                time.sleep(random.uniform(.2, .4))
                self.changed.set()

    def send_report(self):
        with self.lock:
            state, releases = self.cache.state, self.cache.releases
            self.cache.flush()
            have, epoch = self.take_news(), self.epoch
            synced = epoch is not None and not self.news
            incidents = [{'id': ident, **incident} for ident, incident in state['incidents'].items()]
            active = {model: root for model, root in state['active'].items() if self.cache.is_published(root)}
            body = {'epoch': epoch, 'synced': synced, 'have': have, 'incidents': incidents,
                    'active': active,
                    'active_rollout': {model: a.get('rollout') for model, a in state['activation'].items() if model in active},
                    'states': {root: {'state': r.state, 'bytes': r.bytes} for root, r in releases.items()},
                    'releases': [root for root, r in releases.items() if r.state == 'published'],
                    'cancelled': [order['rollout'] for order in self.orders if order['action'] == 'abort'],
                    'fetching': {root: transfer.claims() for root, transfer in self.transfers.items()}}
        self.tell('report', body)
        with self.lock:
            if synced and epoch == self.epoch:
                self.synced = True
            for incident in incidents:
                del state['incidents'][incident['id']]
            if incidents:
                self.cache.save()

    # -- peers ---------------------------------------------------------------

    def quarantined(self, peer):
        with self.lock:
            return self.cache.state['quarantine'].get(peer, 0) > time.time()

    def quarantine(self, peer, rollouts):
        """Ends all requests to a peer that has sent corrupt bytes, also those of a later process."""
        with self.lock:
            fresh = not self.quarantined(peer)
            self.cache.state['quarantine'][peer] = time.time() + QUARANTINE_S
            if fresh:
                self.cache.state['incidents'][uuid.uuid4().hex] = {'peer': peer, 'rollouts': rollouts}
            self.cache.save()
        self.changed.set()

    # -- HTTP ----------------------------------------------------------------

    def handle(self, h, p, q):
        if h.server.peer:
            return self.serve(h, p)
        if p == ['healthz']:
            return h.reply(200, {'node': self.id, 'ready': True})
        body = h.json_body() if h.command in ('POST', 'PUT') else {}
        kind = 'application/json'
        with self.lock:
            self.cache.flush()
            self.cache.expire()
            if p == ['metrics']:
                status, answer, kind = 200, self.render(), 'text/plain; version=0.0.4'
            elif p[:2] in (['v1', 'leases'], ['v1', 'pins']):
                status, answer = self.protection(h.command, p[1], p[2:], body)
            else:
                require(h.command == 'GET', 404, 'NOT_FOUND')
                status, answer = 200, self.lookup(p)
        h.reply(status, answer, kind)

    def serve(self, h, p):
        """The peer API. Only bytes that match their digest leave the node."""
        require(h.command == 'GET' and len(p) == 3 and p[:2] == ['v1', 'chunks'], 404, 'NOT_FOUND')
        require(valid(DIGEST, p[2]))
        data = self.cache.read(p[2])
        require(data is not None, 404, 'NOT_FOUND')
        h.reply(200, data, 'application/octet-stream')
        self.metrics.add('bramble_daemon_peer_egress_bytes_total', len(data), node=self.id)

    def lookup(self, p):
        state, releases = self.cache.state, self.cache.releases
        if p == ['v1', 'releases']:
            return {'node': self.id, 'releases': [self.describe(root) for root in releases]}
        if len(p) == 3 and p[:2] == ['v1', 'releases']:
            require(valid(DIGEST, p[2]))
            require(p[2] in releases, 404, 'NOT_FOUND')
            return self.describe(p[2])
        if len(p) == 4 and p[:2] == ['v1', 'versions']:
            model, version = p[2:]
            require(valid(MODEL, model) and valid(VERSION, version))
            root = state['version'].get(model + '/' + version)
            require(root, 404, 'NOT_FOUND')
            ready = self.cache.is_published(root)
            return {'model': model, 'version': version, 'root': root, 'state': 'ready' if ready else 'downloading',
                    'path': str(self.cache.path(root)) if ready else None}
        if len(p) == 4 and p[:2] == ['v1', 'models'] and p[3] == 'active':
            model = p[2]
            root = state['active'].get(model)
            require(self.cache.is_published(root), 404, 'NOT_FOUND')
            # The manifest has the labels of the first seal. The activation has those of the rollout.
            version = state['activation'].get(model, {}).get('version') or releases[root].manifest['version']
            return {'model': model, 'version': version, 'root': root, 'path': str(self.cache.path(root)),
                    'previous_root': state['previous'].get(model)}
        raise ApiError(404, 'NOT_FOUND')

    def describe(self, root):
        release, manifest = self.cache.releases[root], self.cache.releases[root].manifest
        return {'root': root, 'model': manifest['model'], 'version': manifest['version'], 'state': release.state,
                'blocked_reason': 'NO_SPACE' if release.state == 'blocked' else None, 'bytes_on_disk': release.bytes,
                'total_chunks': sum(len(places) for places in release.places.values()),
                'verified_chunks': sum(len(release.places[digest]) for digest in release.verified),
                'path': str(self.cache.path(root)) if release.state == 'published' else None,
                'leases': sum(lease['root'] == root for lease in self.cache.state['leases'].values())}

    def protection(self, verb, kind, rest, body):
        """Leases, which expire, and legacy pins, which do not. Both protect a release."""
        leases, pin = self.cache.state['leases'], kind == 'pins'
        if verb == 'GET' and not rest and not pin:
            now = time.time()
            return 200, {'leases': [
                {'lease_id': ident, 'root': lease['root'], 'holder': lease['holder'],
                 'expires_in_ms': None if lease['expires'] is None else max(1, int((lease['expires'] - now) * 1000))}
                for ident, lease in leases.items()]}
        if verb == 'POST' and not rest:
            holder = body.get('holder')
            require(isinstance(holder, str) and holder)
            if pin:
                root, ttl = self.cache.state['version'].get(f"{body['model']}/{body['version']}"), None
            else:
                root, ttl = body.get('root'), body.get('ttl_ms')
                require(type(ttl) is int and 5000 <= ttl <= 600000 and valid(DIGEST, root))
            require(self.cache.is_published(root), 404, 'NOT_FOUND')
            ident = self.cache.grant(root, holder, ttl)
            if pin:
                return 201, {'model': body['model'], 'version': body['version'], 'holder': holder}
            return 201, {'root': root, 'lease_id': ident, 'expires_in_ms': ttl}
        if verb == 'PUT' and len(rest) == 1 and not pin:
            lease = leases.get(rest[0])
            require(lease and lease['ttl'] is not None, 404, 'NOT_FOUND')
            self.cache.renew(lease)
            return 200, {'root': lease['root'], 'lease_id': rest[0], 'expires_in_ms': lease['ttl']}
        if verb == 'DELETE' and len(rest) == 1:
            if pin:
                idents = [ident for ident, lease in leases.items() if lease['ttl'] is None and lease['holder'] == rest[0]]
            else:
                idents = [ident for ident in leases if ident == rest[0]]
            require(idents, 404, 'NOT_FOUND')
            self.cache.revoke(idents)
            return 204, None
        raise ApiError(404, 'NOT_FOUND')

    def render(self):
        """The counters, and gauges that show the state of this moment."""
        cache, gauges = self.cache, Metrics()

        def gauge(name, value, **labels):
            gauges.set('bramble_daemon_' + name, 'gauge', value, node=self.id, **labels)
        for name in ('peer_blacklisted', 'release_chunks'):
            gauges.declare('bramble_daemon_' + name, 'gauge')
        gauge('cache_capacity_bytes', cache.capacity)
        published = size_under(cache.published)
        gauge('cache_bytes', published, kind='published')
        gauge('cache_bytes', size_under(cache.dir) - published, kind='staging')
        gauge('leases', len(cache.state['leases']))
        for root in cache.releases:
            release = self.describe(root)
            gauge('release_chunks', release['total_chunks'], root=root, state='total')
            gauge('release_chunks', release['verified_chunks'], root=root, state='verified')
        now = time.time()
        for peer, until in cache.state['quarantine'].items():
            gauge('peer_blacklisted', int(until > now), peer=peer)
        return self.metrics.render() + gauges.render()
