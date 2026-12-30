# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Hand the primary role over on request, driven by records in the replicated journal."""
from __future__ import annotations

import json
import logging
import threading
import time
import uuid

from journal import change, encoded
from lease import APIError

SCOPE = "__operator"
SPACE = "switchovers"
RANK = {"PENDING": -1, "DRAINING": 0, "TRANSFERRING": 1, "COMPLETED": 2, "ABORTED": 2}
FINAL = ("COMPLETED", "ABORTED")


class Switchovers:
    """Take one request at a time through DRAINING and TRANSFERRING to COMPLETED or ABORTED.

    Every state is a journal record, so a restart does not forget a request, and the target learns of it
    together with the data in front of it. TRANSFERRING is the last record of the old epoch, and the lease
    is offered only when the target holds that record. If the target then owns the next epoch, however the
    transfer call went, it has everything and the request is complete.
    """

    drain_s = 30
    silence_s = 6

    def __init__(self, journal, lease, replica, conflicts, jobs):
        self.journal = journal
        self.lease = lease
        self.replica = replica
        self.conflicts = conflicts
        self.jobs = jobs
        self.wake = threading.Event()
        self.deadline = time.monotonic() + self.drain_s
        self.replying = None
        self.interrupted = None
        row = self.latest()
        if (row is not None and row["state"] not in FINAL and row["old_epoch"] == str(lease.epoch)
                and lease.holder == lease.region):
            # Refuse mutations until the interrupted drain is durably aborted. In TRANSFERRING the
            # predecessor may already have called the witness, so keep that epoch closed to writes.
            lease.draining = True
            if row["state"] == "DRAINING":
                self.interrupted = row["id"]

    def latest(self):
        row = self.journal.db.execute("""
            SELECT value FROM changes WHERE tenant=? AND space=? ORDER BY pos DESC LIMIT 1
        """, (SCOPE, SPACE)).fetchone()
        return json.loads(row[0]) if row else None

    def _observed(self, identity):
        # A peer can report progress before the event arrives. This local view is for reads only.
        result = self.journal.db.execute("SELECT value FROM switchover_views WHERE id=?", (identity,)).fetchone()
        return json.loads(result[0]) if result else None

    def find(self, identity):
        with self.journal.lock:
            try:
                return self.journal.get(SCOPE, SPACE, identity)
            except APIError as error:
                if error.code != "NOT_FOUND":
                    raise
                return self._observed(identity)

    def write(self, row):
        """Append a new state. The old primary may still do so while it refuses the writes of tenants."""
        with self.journal.transaction():
            self.owned()
            event = self.journal.make_event(self.lease.epoch, SCOPE, None, None, 200, row,
                                            [change(SPACE, row["id"], row)], [], None)
            self.journal.append(event)
            self.owned()

    def owned(self):
        if self.lease.role not in ("primary", "draining"):
            raise APIError("REGION_FENCED")

    def request(self, kind, target, expected_epoch, max_lag_ms):
        """Accept a request and stop tenant writes before the caller is told."""
        with self.journal.lock:
            if str(self.lease.epoch) != expected_epoch:
                raise APIError("EPOCH_MISMATCH")
            if target == self.lease.holder:
                raise APIError("BAD_REQUEST")
            self.lease.guard()
            # On acquiring the next epoch the lease is writable before step() has recorded its
            # predecessor's outcome. A newer request would hide that predecessor from latest().
            pending = self.latest()
            if pending is not None and pending["state"] not in FINAL:
                self.wake.set()
                raise APIError("SWITCHOVER_IN_PROGRESS")
            if kind == "failback" and (self.conflicts.open_count() or not self.replica.aligned()
                                       or not self.replica.caught_up()):
                raise APIError("RESYNC_INCOMPLETE")
            reason = self.replica.unfit()
            if reason is None and max_lag_ms is not None and self.replica.lag_ms() > max_lag_ms:
                reason = f"the target region lags by {self.replica.lag_ms()} ms"
            if reason is not None:
                raise APIError("SWITCHOVER_PRECONDITION", reason=reason)
            row = {"id": uuid.uuid4().hex, "kind": kind, "state": "DRAINING", "from": self.lease.region, "to": target,
                   "old_epoch": expected_epoch, "new_epoch": None, "reason": None}
            self.write(row)
            self.lease.draining = True
            self.replying = row["id"]
            self.deadline = time.monotonic() + self.drain_s
        return row

    def responded(self, identity):
        """Let a drain advance only after sending the acceptance or losing its connection."""
        with self.journal.lock:
            if identity == self.replying:
                self.replying = None
                self.wake.set()

    def observe_acceptance(self, kind, reply):
        """Make a forwarded 202 queryable before replication, even when contact is lost."""
        row = {key: reply[key] for key in ("id", "state", "from", "to")}
        row.update(kind=kind, old_epoch=reply["expected_epoch"], new_epoch=None, reason=None)
        self.furthest(row["id"], row)

    def obstacle(self):
        now = time.monotonic()
        if now - self.replica.last_contact >= self.silence_s:
            return "the target region became unreachable"
        if now >= self.deadline:
            return f"training and replication did not come to rest within {self.drain_s} s"
        return None

    def step(self):
        """Move the newest request on if this region owns the lease."""
        with self.journal.lock:
            row = self.latest()
            if row is None or row["state"] in FINAL or self.lease.role not in ("primary", "draining"):
                return
            if row["old_epoch"] != str(self.lease.epoch):
                self.conclude(row)
                return
            if row["id"] == self.interrupted:
                self.write({**row, "state": "ABORTED", "reason": "the primary restarted while it was draining"})
                self.lease.draining = False
                self.interrupted = None
                return
            if row["id"] == self.replying and time.monotonic() < self.deadline:
                return
            obstacle = self.obstacle()
            delivered = self.replica.caught_up()
            if row["state"] == "DRAINING":
                if obstacle is not None:
                    self.write({**row, "state": "ABORTED", "reason": obstacle})
                    self.lease.draining = False
                elif delivered and self.jobs.drained():
                    self.write({**row, "state": "TRANSFERRING"})
                return
        if delivered:
            self.lease.hand_over(row["to"])
        elif obstacle is not None:
            # The target may hold the TRANSFERRING record already. Only a new epoch can tell it otherwise.
            self.lease.hand_over()

    def conclude(self, row):
        """Decide a request whose epoch is over. The next region that owns a lease does it."""
        successor = int(row["old_epoch"]) + 1
        if row["state"] == "TRANSFERRING" and self.journal.epoch_holder(successor) == row["to"]:
            self.write({**row, "state": "COMPLETED", "new_epoch": str(successor)})
        else:
            self.write({**row, "state": "ABORTED",
                        "reason": f"epoch {row['old_epoch']} ended before the lease was transferred"})

    def furthest(self, identity, *rows):
        """The most advanced state known of a request, so that no answer of this region goes back."""
        with self.journal.lock:
            prior = self._observed(identity)
            candidates = [row for row in (prior, *rows) if row is not None and row["id"] == identity]
            if not candidates:
                raise APIError("NOT_FOUND")
            best = max(candidates, key=lambda row: RANK[row["state"]])
            if best is not prior:
                self.journal.db.execute("INSERT OR REPLACE INTO switchover_views VALUES (?,?)",
                                        (identity, encoded(best)))
            return best

    def run(self):
        while not self.lease.stop.is_set():
            try:
                self.step()
            except APIError as error:
                logging.warning("switchover step failed, it will be repeated: %s", error)
            self.wake.wait(0.05)
            self.wake.clear()
