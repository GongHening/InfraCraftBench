# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Index rebuilds and compactions, which run under the leading coordinator."""
import threading
import time

from quarry import Error, internal, now_ms, TRANSPORT
from storage import serving


class Operations:
    """Each operation is an object in the bucket. After a restart the next leader finds it there and goes on with it."""

    LIMIT = 300_000             # milliseconds until an operation fails
    GRACE = 15                  # seconds for which an operation waits for a replica that does not answer
    MODEL_KEPT = 2_760_000      # milliseconds for which the previous model stays: longer than a view lives

    def __init__(self, state, replicas):
        self.state, self.replicas = state, replicas
        for row in state.operations.values():
            if row["state"] == "RUNNING":
                self.resume(row)

    def resume(self, row):
        threading.Thread(target=self.run, args=(row,), daemon=True).start()

    def start(self, kind, model, identity):
        """Start an operation. The identity is that of the request, so repeating the request starts nothing new."""
        state = self.state
        with state.changed:
            if identity in state.operations:
                return state.operations[identity]
            if any(row["state"] == "RUNNING" and row["kind"] == kind for row in state.operations.values()):
                raise Error("CONFLICT")
            row = dict(operation_id=identity, kind=kind, state="RUNNING", started_ms=now_ms(), finished_ms=None,
                       embedding_model=model or state.active[1])
            state.operations[identity] = row
        try:
            self.save(row)
        except (Error, *TRANSPORT) as error:
            with state.changed:
                del state.operations[identity]
            raise Error("UNAVAILABLE", isinstance(error, Error)) from error
        with state.changed:
            state.changed.notify_all()
        self.resume(row)
        return row

    def save(self, row):
        self.state.bucket.put("operations/" + row["operation_id"], row)

    def insist(self, action, *args):
        """Repeat an action until the bucket has answered. None when this coordinator stops leading before that."""
        while not self.replicas.closed:
            try:
                return action(*args)
            except (Error, *TRANSPORT):
                time.sleep(.2)

    def run(self, row):
        final = self.rebuild(row) if row["kind"] == "rebuild" else self.compact(row)
        if self.replicas.closed:
            return
        with self.state.changed:
            row.update(state=final, finished_ms=now_ms())
        self.insist(self.save, row)

    def rebuild(self, row):
        """Wait until the replicas hold the model, which they build because it is among State.models(), then switch."""
        state, model, generation = self.state, row["embedding_model"], "g" + row["operation_id"]
        with state.changed:
            if state.active[0] == generation:       # the leader stopped right after the switch
                return "SWITCHED"
            if not state.changed.wait_for(lambda: self.replicas.closed or self.replicas.hold(model, self.GRACE),
                                          max(0, row["started_ms"] + self.LIMIT - now_ms()) / 1000):
                return "FAILED"
            older = {name: until for name, until in state.older.items() if until > now_ms()}
            older[state.active[1]] = now_ms() + self.MODEL_KEPT
            older.pop(model, None)
            switch = dict(number=state.switches + 1, generation=generation, model=model, older=older)
        # The bucket decides which generation serves, so every later leader serves the same one.
        switch = self.insist(self.switch, switch)
        if switch:
            state.serve(switch)
        return "SWITCHED"

    def switch(self, switch):
        self.state.bucket.put(f"index/{switch['number']:08d}", switch, if_absent=True)
        return serving(self.state.bucket)

    def compact(self, row):
        remaining = set(self.replicas.everyone)

        def attempt(replica):
            try:
                internal(replica.host, "compact", self.replicas.token, {"shard": replica.shard})
            except (Error, *TRANSPORT):
                # A replica that comes back later loads an index without gaps.
                return time.monotonic() - replica.seen > self.GRACE
            return True

        while remaining and not self.replicas.closed:
            if now_ms() > row["started_ms"] + self.LIMIT:
                return "FAILED"
            order = list(remaining)
            for replica, done in zip(order, self.replicas.pool.map(attempt, order)):
                if done:
                    remaining.remove(replica)
            if remaining:
                time.sleep(.1)
        return "COMPLETED"
