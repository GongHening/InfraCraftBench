# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Admission of retrieves and answers: a token bucket and a pool of device tokens per tenant."""
from collections import Counter, deque
from contextlib import contextmanager
import threading
import time

from quarry import Error, now_ms


class Quotas:
    """The query quotas of all tenants, kept by the leading coordinator alone."""

    def __init__(self, tenants, state):
        self.limits = {tenant: row["quota"] for tenant, row in tenants.items()}
        self.lock = threading.Lock()
        self.reserved = Counter()       # tokens of the answers under way
        self.buckets = {}               # settled prefix: tenant -> (time, credit at that time)
        self.pending = {tenant: deque() for tenant in tenants}
        for tenant in tenants:
            self.restore(tenant, sorted(receipt["at"] for receipt in state.ledger[tenant].values()
                                        if receipt["op"] in ("retrieve", "answer")))

    def restore(self, tenant, admitted):
        """Continue the bucket of an earlier leader. Its charged queries tell what they have taken."""
        moment, credit = 0, self.limits[tenant]["burst"]
        for at in admitted:
            moment, credit = at / 1000, max(0, self.refilled(tenant, moment, credit, at / 1000) - 1)
        self.buckets[tenant] = time.monotonic() - max(0, now_ms() / 1000 - moment), credit

    def refilled(self, tenant, since, credit, now):
        limit = self.limits[tenant]
        return min(limit["burst"], credit + (now - since) * limit["queries_per_second"])

    @contextmanager
    def admitted(self, tenant, tokens):
        """Take one query from the bucket and reserve device tokens for the time of the query."""
        limit = self.limits[tenant]
        with self.lock:
            now = time.monotonic()
            # Until a query finishes it can still be rejected. Recompute from the last
            # settled admission so that a late refusal cannot refund credit lost at capacity.
            pending = self.pending[tenant]
            since, credit = self.buckets[tenant]
            for at, admitted in pending:
                if admitted is not False:
                    since, credit = at, self.refilled(tenant, since, credit, at) - 1
            credit = self.refilled(tenant, since, credit, now)
            if credit < 1:
                raise Error("RATE_LIMITED", after=int((1 - credit) * 1000 / limit["queries_per_second"]) + 1)
            if self.reserved[tenant] + tokens > limit["max_inflight_tokens"]:
                raise Error("TOKEN_BUDGET_EXHAUSTED")
            entry = [now, None]
            pending.append(entry)
            self.reserved[tenant] += tokens
        accepted = True
        try:
            yield
        except Error as error:
            accepted = not error.definite
            raise
        finally:
            with self.lock:
                self.reserved[tenant] -= tokens
                entry[1] = accepted
                while pending and pending[0][1] is not None:
                    at, admitted = pending.popleft()
                    if admitted:
                        self.buckets[tenant] = at, self.refilled(tenant, *self.buckets[tenant], at) - 1
