# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Rollout controller. The nodes contact it: they wait for orders, report their state and ask for sources."""
from collections import Counter
import http.client
from pathlib import Path
import threading
import time
import uuid

from bramble_loader.manifest import MODEL, VERSION, canonical, valid, validate
from common import HOLD_S, App, ApiError, Metrics, request, require
from ledger import Ledger
from outbox import Outbox
from swarm import Swarm

TERMINAL = ('completed', 'rolled_back', 'failed')
NODE_STATES = ('pending', 'downloading', 'blocked', 'published', 'active', 'rolled_back', 'failed')
SYNC_S = 10    # wait at most so long after a start for every node to tell which chunks it holds
SILENT_S = 5   # a node without a report for so long is shown as down


class Rollout:
    def __init__(self, seq, status, healthy=()):
        self.seq = seq
        self.status = status          # the public status body
        self.healthy = set(healthy)   # canaries with an accepted healthy report
        self.soak_end = None

    @property
    def id(self):
        return self.status['id']

    @property
    def root(self):
        return self.status['root']

    @property
    def model(self):
        return self.status['model']

    @property
    def state(self):
        return self.status['state']

    @property
    def live(self):
        return self.state not in TERMINAL

    def row(self, node):
        return next(row for row in self.status['nodes'] if row['id'] == node)

    def authorizes(self, node):
        """Whether the node may fetch and activate the release."""
        return self.state == 'distributing' or (self.state in ('canary', 'soaking') and node in self.status['canary'])


class Controller(App):
    """All state that an answer shows is committed to the ledger before the lock is released.

    The rows of the nodes in a live rollout are the exception. They come from the reports of the nodes, and
    after a restart the nodes report again."""

    def __init__(self, inventory):
        config = inventory['controller']
        self.cluster = inventory['cluster_id']
        self.nodes = [n['id'] for n in inventory['nodes']]
        self.origin = config['origin_url'].rstrip('/')
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)   # new orders, or the first report of a node
        self.reports = {}       # node -> its last report to this process
        self.swarms = {}        # root -> Swarm, for the roots of live rollouts
        self.version = 0        # counts the changes of the orders
        self.epoch = uuid.uuid4().hex                   # a node that sees a new one tells again what it holds
        self.unsynced, self.started = set(self.nodes), time.monotonic()
        self.ledger = Ledger(Path(config['state_dir']))
        self.rollouts = {}      # id -> Rollout, in order of creation
        for seq, record in self.ledger.rollouts():
            r = Rollout(seq, record, record.pop('healthy'))
            self.rollouts[r.id] = r
            if r.live:
                self.swarms[r.root] = Swarm()
                for row in r.status['nodes']:
                    row.update(state='pending', active=False, bytes=0)
        webhook = config.get('event_webhook')
        self.outbox = Outbox(self.ledger, webhook) if webhook else None

    # -- transitions ---------------------------------------------------------

    def event(self, r, kind, node=None, detail=None, ident=None):
        """The event as (id, body), or nothing when the inventory has no webhook."""
        if self.outbox is None:
            return []
        ident = ident or uuid.uuid4().hex
        return [(ident, canonical({
            'schema': 'bramble-event-v1', 'event_id': ident, 'cluster_id': self.cluster, 'type': kind,
            'rollout': r.id, 'model': r.model, 'root': r.root, 'node': node,
            'time_ms': time.time_ns() // 1000000, 'detail': detail or {}}))]

    def send(self, events):
        if events:
            self.outbox.put(events)

    def commit(self, r, status, events=(), healthy=None):
        """Makes a new state of a rollout durable together with its events. Only then does anybody see it."""
        healthy = r.healthy if healthy is None else healthy
        self.ledger.commit(events, r.seq, dict(status, healthy=sorted(healthy)))
        r.status, r.healthy = status, healthy

    def move(self, r, state, kind=None):
        events = self.event(r, kind) if kind else []
        self.commit(r, dict(r.status, state=state), events)
        self.send(events)
        if not r.live and not any(o.live and o.root == r.root for o in self.rollouts.values()):
            del self.swarms[r.root]
        self.wake()

    def wake(self):
        self.version += 1
        self.changed.notify_all()

    def advance(self, r):
        """Takes every transition that the reports and the soak time allow."""
        rows = r.status['nodes']
        canary = set(r.status['canary'])
        canaries_active = all(row['state'] == 'active' for row in rows if row['id'] in canary)
        if r.state == 'aborting' and all(row['state'] == 'rolled_back' for row in rows):
            self.move(r, 'rolled_back', 'rollout.rolled_back')
        if r.state == 'canary' and canaries_active:
            self.move(r, 'soaking')
        if r.state == 'soaking':
            # The soak is not stored. After a restart it starts again, once every canary has reported.
            if not canaries_active or r.healthy != canary:
                r.soak_end = None
            elif r.soak_end is None:
                r.soak_end = time.monotonic() + r.status['soak_seconds']
                timer = threading.Timer(r.status['soak_seconds'], self.soaked, (r,))
                timer.daemon = True
                timer.start()
            if r.soak_end is not None and time.monotonic() >= r.soak_end:
                self.move(r, 'distributing', 'rollout.canary_passed')
        if r.state == 'distributing' and all(row['state'] == 'active' for row in rows):
            self.move(r, 'completed', 'rollout.completed')

    def soaked(self, r):
        with self.lock:
            self.advance(r)

    # -- public API ----------------------------------------------------------

    def create(self, h):
        body = h.json_body()
        model, version = body.get('model'), body.get('version')
        require(valid(MODEL, model) and valid(VERSION, version))
        strategy = body.get('strategy', 'canary')
        canary = body.get('canary', self.nodes[:2]) if strategy == 'canary' else []
        soak = body.get('soak_seconds', 30)
        require(strategy in ('canary', 'all') and isinstance(canary, list) and all(n in self.nodes for n in canary)
                and (strategy == 'all' or canary) and len(set(canary)) == len(canary)
                and type(soak) is int and 0 <= soak <= 3600)
        root = self.resolve(model, version)
        status, events = self.accept({'model': model, 'version': version, 'root': root, 'strategy': strategy,
                                      'canary': canary, 'soak_seconds': soak})
        try:
            h.reply(201, status)
        finally:
            self.send(events)  # the answer is the trigger of rollout.started

    def resolve(self, model, version):
        """The root that the origin serves under this name now."""
        try:
            status, raw = request('GET', f'{self.origin}/v1/models/{model}/versions/{version}/manifest?format=v2')
        except (OSError, http.client.HTTPException) as exc:
            raise ApiError(502, 'ORIGIN_UNAVAILABLE') from exc
        require(status != 404, 404, 'NOT_FOUND')
        require(status != 409, 409, 'NOT_SEALED')
        require(status == 200, 502, 'ORIGIN_UNAVAILABLE')
        try:
            return validate(raw)['merkle_root']
        except ValueError as exc:
            raise ApiError(502, 'ORIGIN_UNAVAILABLE') from exc

    def accept(self, policy):
        """Commits a new rollout. Returns its encoded status and the event to send after the answer."""
        with self.lock:
            require(not any(r.live and r.model == policy['model'] for r in self.rollouts.values()), 409, 'ROLLOUT_ACTIVE')
            seq = len(self.rollouts) + 1
            status = {**policy, 'id': f'r-{seq}', 'created_ms': time.time_ns() // 1000000,
                      'state': 'canary' if policy['strategy'] == 'canary' else 'distributing',
                      'previous_root': {n: self.active_root(n, policy['model']) for n in self.nodes},
                      'nodes': [{'id': n, 'state': 'pending', 'active': False, 'bytes': 0,
                                 'role': 'canary' if n in policy['canary'] else 'bulk'} for n in self.nodes]}
            r = Rollout(seq, status)
            events = self.event(r, 'rollout.started')
            self.commit(r, status, events)
            self.rollouts[r.id] = r
            self.swarms.setdefault(r.root, Swarm())
            self.wake()
            return canonical(status), events

    def active_root(self, node, model):
        """What the node reported to this process, else what the last rollout of the model left active there."""
        if node in self.reports:
            return self.reports[node]['active'].get(model)
        last = next((r for r in reversed(self.rollouts.values()) if r.model == model), None)
        if last is None:
            return None
        return last.root if last.state == 'completed' else last.status['previous_root'][node]

    def abort(self, r):
        require(r.state not in ('completed', 'failed'), 409, 'TERMINAL')
        if r.state not in ('aborting', 'rolled_back'):
            self.move(r, 'aborting', 'rollout.aborted')

    def canary_report(self, r, body):
        node, healthy = body.get('node'), body.get('healthy')
        require(node in r.status['canary'] and type(healthy) is bool)
        # Right after a restart the state of the canary is not known yet.
        self.changed.wait_for(lambda: node in self.reports or not r.live, SYNC_S)
        require(r.live, 409, 'TERMINAL')
        require(r.row(node)['state'] in ('published', 'active'), 409, 'NOT_PUBLISHED')
        if not healthy:
            self.abort(r)
        elif node not in r.healthy:
            self.commit(r, r.status, healthy=r.healthy | {node})
            self.advance(r)

    def node_list(self):
        now = time.monotonic()
        rows = []
        for node in self.nodes:
            report = self.reports.get(node)
            up = report is not None and now - report['arrived'] < SILENT_S
            rows.append({'id': node, 'state': 'up' if up else 'down', 'active': report['active'] if report else {},
                         'releases': report['releases'] if report else [], 'last_report_ms': report['time_ms'] if report else 0})
        return rows

    def metrics(self):
        metrics = Metrics()
        metrics.declare('bramble_rollout_nodes', 'gauge')
        results = Counter(r.state for r in self.rollouts.values())
        for result in TERMINAL:
            metrics.add('bramble_rollouts_total', results[result], result=result)
        for r in self.rollouts.values():
            counts = Counter(row['state'] for row in r.status['nodes'])
            for state in NODE_STATES:
                metrics.set('bramble_rollout_nodes', 'gauge', counts[state], rollout=r.id, state=state)
        return metrics.render()

    def handle(self, h, p, q):
        verb = h.command
        if p == ['healthz']:
            return h.reply(200, {'ready': True})
        if p == ['v1', 'rollouts'] and verb == 'POST':
            return self.create(h)
        if p[0] == 'internal':
            return h.reply(200, self.internal(h, p[1:], q))
        body = h.json_body() if verb == 'POST' else {}
        # The answer is encoded under the lock and written after it, so that a slow client blocks nobody.
        status, kind = 200, 'application/json'
        with self.lock:
            if p == ['metrics']:
                wire, kind = self.metrics(), 'text/plain; version=0.0.4'
            elif p == ['v1', 'nodes']:
                wire = canonical({'nodes': self.node_list()})
            elif p == ['v1', 'rollouts']:
                wire = canonical({'rollouts': [r.status for r in self.rollouts.values()]})
            else:
                require(len(p) in (3, 4) and p[:2] == ['v1', 'rollouts'] and p[2] in self.rollouts, 404, 'NOT_FOUND')
                r, action = self.rollouts[p[2]], (verb, *p[3:])
                if action == ('GET',):
                    wire = canonical(r.status)
                elif action == ('POST', 'abort'):
                    self.abort(r)
                    status, wire = 202, canonical(r.status)
                elif action == ('POST', 'canary-report'):
                    self.canary_report(r, body)
                    wire = canonical({'accepted': True})
                else:
                    raise ApiError(404, 'NOT_FOUND')
        h.reply(status, wire, kind)

    # -- protocol with the nodes ---------------------------------------------

    def internal(self, h, p, q):
        if h.command == 'GET' and len(p) == 2 and p[0] == 'orders':
            return self.orders(p[1], q.get('after', [''])[0])
        require(h.command == 'POST' and p in (['report'], ['source']), 404, 'NOT_FOUND')
        body = h.json_body()
        require(body['node'] in self.nodes)
        return self.report(body) if p == ['report'] else self.source(body)

    def orders(self, node, seen):
        """The part of the node in every live rollout, as soon as it may differ from what the node has seen."""
        require(node in self.nodes, 404, 'NOT_FOUND')

        def cursor():
            return f'{self.epoch}.{self.version}'
        with self.changed:
            self.changed.wait_for(lambda: cursor() != seen, HOLD_S)
            return {'cursor': cursor(), 'epoch': self.epoch,
                    'orders': [self.order(r, node) for r in self.rollouts.values() if r.live]}

    @staticmethod
    def order(r, node):
        action = 'abort' if r.state == 'aborting' else 'fetch' if r.authorizes(node) else 'announce'
        return {'rollout': r.id, 'model': r.model, 'version': r.status['version'], 'root': r.root,
                'previous': r.status['previous_root'][node], 'action': action}

    def report(self, body):
        node, now = body['node'], time.monotonic()
        with self.lock:
            for incident in body['incidents']:
                self.blacklisted(node, incident)
            self.learn(body)
            for root, digests in body['fetching'].items():
                if root in self.swarms:
                    self.swarms[root].fetching(node, digests, now)
            if body['synced'] and body['epoch'] == self.epoch:
                self.unsynced.discard(node)
            first = node not in self.reports
            self.reports[node] = {'active': body['active'], 'releases': body['releases'],
                                  'arrived': now, 'time_ms': time.time_ns() // 1000000}
            if first:
                self.changed.notify_all()
            for r in self.rollouts.values():
                if r.live:
                    self.observe(r, body)
                    self.advance(r)
        return {}

    def learn(self, body):
        """The chunks that a node has verified since its last message."""
        for root, digests in body['have'].items():
            if root in self.swarms:
                self.swarms[root].have(body['node'], digests)

    @staticmethod
    def observe(r, body):
        """Updates the row of the node. It shows only what the node itself has reported."""
        node, row = body['node'], r.row(body['node'])
        held = body['states'].get(r.root, {}) if r.authorizes(node) or r.state == 'aborting' else {}
        root = body['active'].get(r.model)
        row['bytes'] = held.get('bytes', 0)
        # Another rollout may have published or activated the same root on this node.
        row['active'] = body['active_rollout'].get(r.model) == r.id and root == r.root and held.get('state') == 'published'
        if r.state == 'aborting':
            if r.id in body['cancelled'] and root == r.status['previous_root'][node]:
                row['state'] = 'rolled_back'
        elif row['active']:
            row['state'] = 'active'
        elif held:
            row['state'] = held['state']

    def blacklisted(self, node, incident):
        """One event per incident, although the node repeats it until it sees an answer."""
        known = [self.rollouts[ident] for ident in incident['rollouts'] if ident in self.rollouts]
        r = next((r for r in known if r.authorizes(node)), known[0] if known else None)
        if r is not None:
            self.send(self.ledger.commit(
                self.event(r, 'node.peer_blacklisted', node, {'peer': incident['peer']}, incident['id'])))

    def source(self, body):
        node, now = body['node'], time.monotonic()
        with self.lock:
            self.learn(body)
            # One transfer serves every rollout of its root. Any of them may authorize the node.
            subscribed = (self.rollouts.get(ident) for ident in body['rollouts'])
            r = next((r for r in subscribed if r is not None and r.authorizes(node)), None)
            require(r is not None, 409, 'TERMINAL')
            # A process that has just started does not know yet what the nodes hold.
            informed = not self.unsynced or now > self.started + SYNC_S
            return {'source': self.swarms[r.root].source(
                node, body['digest'], now, body['avoid'], body['defer'], body['missing'], origin=informed)}
