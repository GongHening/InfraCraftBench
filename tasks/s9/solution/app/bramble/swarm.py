# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Source selection: which node gets a chunk from where. It handles digests, never weight bytes."""
from collections import Counter, defaultdict
import random

from bramble_loader.manifest import CHUNK

CLAIM_S = 5  # so long a node may stay silent about a chunk that it fetches from the origin


class Swarm:
    """The chunks of one release: who holds them, and who is fetching them from the origin."""

    def __init__(self):
        self.holders = defaultdict(set)    # digest -> nodes with a verified copy
        self.claims = {}                   # digest -> (node that fetches it from the origin, last sign of that)
        self.assigned = defaultdict(dict)  # node -> digest -> (peer, time) of its outstanding requests
        self.served = Counter()            # peer -> requests sent to it

    def have(self, node, digests):
        for digest in digests:
            self.holders[digest].add(node)
            self.assigned[node].pop(digest, None)
            if self.claims.get(digest, (None, 0))[0] == node:
                del self.claims[digest]

    def fetching(self, node, digests, now):
        """Keeps the claims of a node alive, since a transfer may take longer than a claim lasts.

        A tracker that has just started learns here which claims its predecessor has granted."""
        for digest in digests:
            if self.claims.get(digest, (node, 0))[0] == node:
                self.claims[digest] = node, now

    def source(self, node, digest, now, avoid=(), defer=None, missing=None, origin=True):
        """A peer that holds the chunk, else 'origin' for one node at a time. None means: ask again soon."""
        holders, assigned = self.holders[digest], self.assigned[node]
        holders.difference_update((node, missing))  # neither can deliver it
        assigned.pop(digest, None)                  # its last request for this chunk has ended
        candidates = holders.difference(avoid)
        if candidates:
            peer = self.choose(candidates, defer or {}, assigned, now)
            assigned[digest] = peer, now
            self.served[peer] += 1
            return peer
        owner, seen = self.claims.get(digest, (node, 0))
        if not origin or (owner != node and now < seen + CLAIM_S):
            return None
        self.claims[digest] = node, now
        return 'origin'

    def choose(self, candidates, defer, assigned, now):
        """Prefers a responsive peer and spreads simultaneous reads. `defer` maps slow peers to their rates.

        These are preferences only: a slow peer is still better than a second fetch from the origin."""
        busy = {peer for peer, _ in assigned.values()}
        pool = candidates - set(defer) - busy
        if not pool and candidates.intersection(defer):
            # No idle preferred peer. An outstanding request can have delivered at most one chunk in the
            # time since it was assigned. Compare that upper bound with the measured rates.
            rates = {peer: defer.get(peer, float('inf')) for peer in candidates}
            for peer, since in assigned.values():
                if peer in rates and now > since:
                    rates[peer] = min(rates[peer], CHUNK / (now - since))
            best = max(rates.values())
            pool = {peer for peer, rate in rates.items() if rate == best}
        return min(pool or candidates, key=lambda peer: (self.served[peer], random.random()))
