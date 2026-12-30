# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The cohort of an attempt: what the controller knows of its ranks, and what it does for them together.

The main thread of the controller asks the agents about the ranks, in rounds. The ranks themselves call at
any time, each call in a thread of its own. Once a cohort is closed no call has an effect any more.
"""
from __future__ import annotations

from concurrent.futures import Executor
import json
import signal
import threading
import time
from typing import Callable

from . import nodes, web
from .store import Fenced

GANG_SECONDS = 57.0          # for a cohort to form. One that cannot has to be FAILED 60 s after it began
SILENCE_SECONDS = 11.0       # a rank may stand still for 10 s, and it gives a sign of life twice a second
HOLD_SECONDS = 5.0           # for which the call of a rank that has to wait is held back
LOOK_SECONDS, LAUNCH_SECONDS, FENCE_SECONDS = 2.0, 1.0, 5.0          # for the answer of an agent


def rendezvous_port(job_id: str, attempt_number: int) -> int:
    """The port of an attempt's TCP store, below the ports that worker nodes give to clients (32768 and up).
    Consecutive attempts have different ones, so a late rank of the one before cannot join."""
    return 20000 + (int(job_id[-8:], 16) + attempt_number) % 12000


class Member:
    """A rank as its agent has described it last (agent.Slot.report)."""

    def __init__(self, rank: int, node: dict, seen: dict[str, int]):
        self.rank, self.node = rank, node
        self.seen = seen                                 # how much of each output stream is stored
        self.state, self.status = "absent", None
        self.silent = 0.0                                # seconds since its last sign of life
        self.complete = False                            # it has ended, and all of its output is stored

    def ask(self, path: str, message: dict, timeout: float) -> dict | None:
        """The answer of the agent, or None if there is none."""
        try:
            answer = web.post(self.node["address"], nodes.AGENT_PORT, path, message, timeout)
        except OSError as error:
            answer = {"error": repr(error)}
        if "error" in answer:
            print(f"{self.node['id']}{path}: {answer['error']}", flush=True)
            return None
        return answer

    def update(self, answer: dict | None, elapsed: float) -> None:
        if answer is not None:
            self.state, self.status, self.complete = answer["state"], answer["status"], answer["complete"]
            self.silent = answer["silent"] or 0.0
            self.seen.update({piece["stream"]: piece["stop"] for piece in answer["output"]})
        elif self.state == "running":
            self.silent += elapsed                       # as far as anybody can tell

    def lost(self) -> bool:
        """Whether this rank will never complete its work."""
        return (self.state in ("ended", "lost") or self.state == "exited" and self.status != 0
                or self.silent >= SILENCE_SECONDS)

    def killed(self) -> bool:
        """Whether somebody else has killed it. A process that aborts has found an error itself."""
        return self.state == "lost" or self.state == "exited" and self.status < 0 and self.status != -signal.SIGABRT


class Cohort:
    def __init__(self, job, slots: list[dict], printed: dict[tuple[int, str], int] | None = None):
        """The cohort of the job's current attempt. printed says how much of its output is stored, if an earlier
        controller has begun the attempt; such a cohort is not carried on."""
        self.job_id, self.attempt_id, self.number = job["job_id"], job["attempt_id"], job["number"]
        self.spec = json.loads(job["spec"])
        self.world_size = self.spec["world_size"]
        self.inherited = printed is not None
        # With fewer slots than ranks nothing is started, and the time to form runs out.
        self.members = [Member(rank, node, {stream: (printed or {}).get((rank, stream), 0)
                                            for stream in ("stdout", "stderr")})
                        for rank, node in enumerate(slots[:self.world_size]) if len(slots) >= self.world_size]
        self.heard_at = time.monotonic()                 # when the agents were last asked
        self.deadline = self.heard_at + GANG_SECONDS
        self.source: dict | None = None                  # the answer to every rank that asks where to go on
        self.reports: dict[int, dict[int, dict]] = {}    # of steps that not every rank has completed yet
        self.books = threading.Lock()                    # held while a call of a rank changes what is on record
        self.answers: dict[int, tuple[int, dict]] = {}   # to the last such call of each rank
        self.changed = threading.Condition()             # of what follows
        self.open = not self.inherited
        self.places: dict[str, set[int]] = {}            # which ranks have come to a place
        self.begun = self.confirmed = 0                  # the last round, and the last that found every rank at work

    # ------------------------------------------------- what the main thread does
    def ask_agents(self, pool: Executor, request: Callable[[Member], dict | None]) -> list[dict | None]:
        """Make a request for every rank at the same time; returns the answers in the order of the ranks."""
        with self.changed:
            self.begun += 1
        return list(pool.map(request, self.members))

    def look(self, member: Member) -> dict | None:
        """Ask about a rank, and launch it if that has not happened yet."""
        answer = member.ask("/look", {"number": self.number, "seen": member.seen}, LOOK_SECONDS)
        if answer is not None and answer["state"] == "absent":
            slot = self.members[0].node["address"]
            member.ask("/launch", {"number": self.number, "job_id": self.job_id, "attempt_id": self.attempt_id,
                                   "rank": member.rank, "spec": self.spec,
                                   "rendezvous": f"tcp://{slot}:{rendezvous_port(self.job_id, self.number)}"},
                       LAUNCH_SECONDS)
        return answer

    def fence(self, member: Member) -> dict | None:
        """End a rank, or make sure that it is never started."""
        return member.ask("/fence", {"number": self.number, "seen": member.seen}, FENCE_SECONDS)

    def confirm(self) -> None:
        """Every rank was found at work in this round."""
        with self.changed:
            self.confirmed = self.begun
            self.changed.notify_all()

    def close(self) -> None:
        """Let no call of a rank have any effect from now on; one that is being carried out is waited for."""
        with self.books:
            with self.changed:
                self.open = False
                self.changed.notify_all()

    def formed(self) -> bool:
        with self.changed:
            return len(self.places.get("joined", ())) == self.world_size

    def done(self) -> bool:
        """Whether every rank has ended by itself and without an error."""
        return bool(self.members) and all(member.state == "exited" and member.status == 0 for member in self.members)

    def reason(self) -> str:
        """Why this cohort has to be replaced, once all of its ranks have ended."""
        if self.inherited:
            return "runner_killed"
        return "worker_killed" if any(member.killed() for member in self.members) else "worker_unavailable"

    # ------------------------------------------------------- what the ranks call
    def meet(self, rank: int, place: str) -> bool:
        """Whether every rank has come to a place. The last one may take a while."""
        with self.changed:
            self.places.setdefault(place, set()).add(rank)
            self.changed.notify_all()
            return self.held_back(lambda: len(self.places[place]) == self.world_size)

    def permit(self, wake: threading.Event) -> bool:
        """Whether every rank is at work, by a round that has begun after this call."""
        with self.changed:
            wanted = self.begun + 1
            wake.set()
            return self.held_back(lambda: self.confirmed >= wanted)

    def held_back(self, condition: Callable[[], bool]) -> bool:
        self.changed.wait_for(lambda: condition() or not self.open, HOLD_SECONDS)
        if not self.open:
            raise Fenced(f"attempt {self.attempt_id} is over")
        return condition()

    def book(self, rank: int, serial: int, action: Callable[[], dict]) -> dict:
        """Carry out a call that changes what is on record: once, however often it arrives."""
        with self.books:
            if not self.open:
                raise Fenced(f"attempt {self.attempt_id} is over")
            last, answer = self.answers.get(rank, (0, {}))
            if serial > last:
                answer = action()
                self.answers[rank] = serial, answer
            return answer
