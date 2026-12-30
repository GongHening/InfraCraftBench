# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Load leases: what makes the acknowledgement of a deletion a fence.

An engine starts an adapter load only while it holds a lease. A lease ends LEASE_SECONDS after the engine sent the
poll that brought it, and it counts only once the engine has applied the catalog revision that came with it. Every
poll reports the revision that the engine has applied. A deletion can therefore be acknowledged as soon as each engine
has applied it, or can no longer hold a lease from before it. An engine that does not answer, because its process or
its node is down, delays the acknowledgement by at most FENCE_SECONDS.
"""
import threading
import time

LEASE_SECONDS = 3.0
# The registry counts from the arrival of a poll, which is never before its sending. The margin is for a load that
# reaches the device just after the engine has checked its lease.
FENCE_SECONDS = LEASE_SECONDS + 0.5
POLL_SECONDS = 0.5


class Leases:
    def __init__(self, nodes, revision, clock=time.monotonic):
        self.clock = clock
        self.changed = threading.Condition()
        self.revision = revision
        # An earlier registry process may have granted leases just before this one started.
        self.heard = dict.fromkeys(nodes, clock())
        self.applied = dict.fromkeys(nodes, 0)

    def renew(self, node, applied):
        """Record a poll and return the revision to apply. Without news the answer takes POLL_SECONDS."""
        with self.changed:
            self.heard[node], self.applied[node] = self.clock(), applied
            self.changed.notify_all()
            self.changed.wait_for(lambda: self.revision != applied, POLL_SECONDS)
            return self.revision

    def advance(self, revision):
        """Every poll from now on is answered with `revision` or a later one."""
        with self.changed:
            self.revision = max(self.revision, revision)
            self.changed.notify_all()

    def settle(self, revision):
        """Return when no engine can start a load that `revision` forbids. Call `advance` first."""
        with self.changed:
            expiry = {node: heard + FENCE_SECONDS for node, heard in self.heard.items()}
            while True:
                now = self.clock()
                wait = max((end - now for node, end in expiry.items() if self.applied[node] < revision), default=0)
                if wait <= 0:
                    return
                self.changed.wait(wait)

    def heard_within(self, seconds):
        """The nodes whose engine has polled in the last `seconds`."""
        with self.changed:
            now = self.clock()
            return [node for node, heard in sorted(self.heard.items()) if now - heard <= seconds]
