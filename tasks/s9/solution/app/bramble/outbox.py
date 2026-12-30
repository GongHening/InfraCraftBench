# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Delivery of the stored events to the webhook."""
import heapq
import http.client
import itertools
import random
import sqlite3
import threading
import time

from common import request

WORKERS = 4         # a webhook that answers slowly must not hold up every other event
TIMEOUT_S = 5
MAX_DELAY_S = 30


class Outbox:
    """Sends every event until the webhook accepts it. The bytes on the wire are those of the ledger."""

    def __init__(self, ledger, url):
        self.ledger, self.url = ledger, url
        self.due = threading.Condition()
        self.queue = []     # heap of (time of the next attempt, order, failures, id, body)
        self.order = itertools.count()
        # After a restart nobody knows how long the last attempt is ago. Everything is due at once.
        self.put(ledger.undelivered())
        for _ in range(WORKERS):
            threading.Thread(target=self.deliver, daemon=True).start()

    def put(self, events):
        with self.due:
            for ident, body in events:
                heapq.heappush(self.queue, (0, next(self.order), 0, ident, body))
            self.due.notify_all()

    def take(self):
        with self.due:
            while not self.queue or self.queue[0][0] > time.monotonic():
                self.due.wait(self.queue[0][0] - time.monotonic() if self.queue else None)
            return heapq.heappop(self.queue)

    def deliver(self):
        while True:
            _, order, failures, ident, body = self.take()
            if self.accepted(body):
                try:
                    self.ledger.delivered(ident)
                except sqlite3.Error as exc:
                    # The next start sends the event once more, with the same id and body.
                    print(f'event {ident} is delivered but not recorded: {exc}', flush=True)
                continue
            delay = min(MAX_DELAY_S, .25 * 2 ** min(failures, 7)) * random.uniform(.5, 1)
            with self.due:
                heapq.heappush(self.queue, (time.monotonic() + delay, order, failures + 1, ident, body))
                self.due.notify()

    def accepted(self, body):
        try:
            status, _ = request('POST', self.url, body, timeout=TIMEOUT_S)
        except (OSError, ValueError, http.client.HTTPException):
            return False
        return 200 <= status < 300
