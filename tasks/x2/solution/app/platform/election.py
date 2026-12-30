# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The ingest role: at most one of its instances leads, the others stand by."""
from contextlib import contextmanager, suppress
import threading
import time
import uuid

from leader import Leader
from quarry import connect, Error, NAMES, post, TRANSPORT
from state import State
from storage import Journal, serving


class Election:
    """Decides whether this instance leads.

    While an instance is replaced, two of them answer under the service name. The newcomer reads the state, then
    stands by and asks the other one all the time. It takes over as soon as the other one says that it has retired, or
    when it has not answered for a while. It starts by sealing the commit logs, after which nobody else can commit. So
    even a wrong decision does not split the state: the other instance notices that its next serial is taken.
    """

    POLL = .1       # seconds between two questions
    SILENCE = 2     # seconds without an answer after which another instance counts as gone

    def __init__(self, settings, bucket, library, telemetry, pod):
        # A name that resolves to every instance. In a cluster that of the service resolves to one balanced address.
        self.name, _, port = settings.get("peers", settings["writer"]).rpartition(":")
        self.port, self.token = int(port), settings["credentials"]["internal"]
        self.identity = uuid.uuid4().hex
        self.bucket, self.state, self.journal = bucket, State(settings, bucket), Journal(bucket, self.identity)
        self.lead_with = settings, self.state, self.journal, telemetry, library, pod, self.depose
        self.changed = threading.Condition()    # guards the rest
        self.leader = None
        self.following = False                  # another instance leads
        self.requests = 0                       # under way
        self.retiring = self.retired = False
        self.asked = 0                          # when another instance last asked for the status
        self.actions = {"status": self.status, "answer": self.answer, **{name: self.on_leader(name) for name in (
            "execute", "rebuild", "compact", "index_operation", "ledger", "topology", "alerts", "metrics")}}

    def start(self):
        self.state.refresh()
        threading.Thread(target=self.run, daemon=True).start()

    def ready(self):
        return self.leader is not None or self.following

    def status(self, body):
        with self.changed:
            if body.get("asked_by", self.identity) != self.identity:
                self.asked = time.monotonic()
                self.changed.notify_all()
            return {"instance": self.identity, "leads": self.leader is not None, "retired": self.retired}

    @contextmanager
    def term(self):
        """The leader, for the time of one request."""
        with self.changed:
            if self.leader is None or self.retiring:
                raise Error("NOT_LEADER")
            leader = self.leader
            self.requests += 1
        try:
            yield leader
        finally:
            with self.changed:
                self.requests -= 1
                self.changed.notify_all()

    def on_leader(self, action):
        def execute(body):
            with self.term() as leader:
                return getattr(leader, action)(body)

        return execute

    def answer(self, body):
        with self.term() as leader:
            yield from leader.answer(body)

    def run(self):
        heard = time.monotonic()        # when the others last were known to be there or not
        while True:
            with self.changed:
                if self.leader:
                    self.changed.wait_for(lambda: self.leader is None)
                    heard = time.monotonic()
                if self.retiring:
                    return
            others, silent = self.ask_others()
            self.following = any(row["leads"] for row in others)
            if self.following or not silent:
                heard = time.monotonic()
            candidates = [row["instance"] for row in others if not row["retired"]]
            if self.following or min([self.identity, *candidates]) != self.identity:
                time.sleep(self.POLL)
            elif silent and time.monotonic() - heard < self.SILENCE:
                time.sleep(self.POLL)
            else:
                try:
                    self.lead(silent)
                except (Error, *TRANSPORT):
                    time.sleep(self.POLL)

    def ask_others(self):
        """The status of the other instances, and whether some address did not answer or none is known."""
        others, addresses = [], NAMES.addresses(self.name)
        silent = not addresses
        for address in addresses:
            try:
                row = post(connect(address, self.port, .3), "status", self.token, {"asked_by": self.identity})
            except (Error, *TRANSPORT):
                silent = True
            else:
                if row["instance"] != self.identity:
                    others.append(row)
        return others, silent

    def lead(self, silent):
        if silent:
            serving(self.bucket)        # fails if it is this instance that is cut off
            if any(row["leads"] for row in self.ask_others()[0]):
                return
        self.state.refresh(seal=True)
        with self.changed:
            if not self.retiring:
                self.leader = Leader(*self.lead_with)

    def depose(self, leader):
        """Go back to asking who leads, because another instance has committed something."""
        with self.changed:
            if self.leader is leader:
                self.leader = None
                self.changed.notify_all()
        leader.close()

    def stop(self, drain):
        """Finish the requests under way, make their charges durable, and only then let another instance lead."""
        with self.changed:
            self.retiring = True
            self.changed.wait_for(lambda: self.requests == 0, 1.2)
            leader, self.leader = self.leader, None
            self.changed.notify_all()
        if leader:
            leader.close()
            with suppress(Error):
                self.journal.wait(timeout=.5)
        with self.changed:
            self.retired, now = True, time.monotonic()
            if now - self.asked < 1:
                self.changed.wait_for(lambda: self.asked > now, .3)     # it takes over as soon as it knows
        drain(.3)
