# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A rank's part in its attempt: it gives signs of life to its agent and talks to the controller.

The controller answers only the ranks of the current attempt. Any other rank ends as soon as it hears so;
an exception would leave it to the training script whether it goes on.
"""
from __future__ import annotations

import os
import socket
import threading
import time

from . import nodes, web

FENCED_EXIT = 76
BEAT_SECONDS = 0.5
CALL_SECONDS = 15.0          # for an answer. The controller holds a call back for 5 s at most


class Participant:
    def __init__(self):
        self.attempt_id = os.environ["IDTRAIN_ATTEMPT_ID"]
        self.rank, self.world_size = int(os.environ["IDTRAIN_RANK"]), int(os.environ["IDTRAIN_WORLD_SIZE"])
        self.controller = nodes.controller()["address"]
        self.serial = 0                                  # of the last call, so that a repeated one counts once
        threading.Thread(target=self.beat, args=(int(os.environ["IDTRAIN_HEARTBEAT"]),), daemon=True).start()

    def beat(self, pipe: int) -> None:
        """Give a sign of life twice a second. A process that has been stopped gives none."""
        try:
            while True:
                os.write(pipe, b".")
                time.sleep(BEAT_SECONDS)
        except OSError:
            pass                                         # the agent has gone, and the next one ends this process

    def call(self, action: str, **values) -> dict:
        """Ask the controller for something, again and again while there is none."""
        self.serial += 1
        message = {"attempt_id": self.attempt_id, "rank": self.rank, "serial": self.serial, "action": action, **values}
        while True:
            try:
                answer = web.post(self.controller, nodes.CONTROL_PORT, "/rank", message, CALL_SECONDS)
                break
            except OSError:
                time.sleep(0.2)
        if answer.get("fenced"):
            os._exit(FENCED_EXIT)
        if "error" in answer:
            raise RuntimeError(f"{action}: {answer['error']}")
        return answer

    def meet(self, place: str) -> None:
        """Return when every rank of the attempt has come to this place."""
        while not self.call("meet", place=place)["ready"]:
            pass

    def permit(self, step: int, renamed: bool) -> None:
        """Bracket the rename with two fresh observations of the cohort.

        Before the rename, leave a durable warning in case a rank dies between the observation and the rename.
        After the rename, remove the warning only if every rank was still alive. The directory flush comes last.
        """
        if not renamed:
            self.call("publication", step=step, pending=True)
        while not self.call("permit")["ready"]:
            pass
        if renamed:
            self.call("publication", step=step, pending=False)

    def reach_peers(self) -> None:
        """Return when the nodes of all other ranks can be reached from here."""
        for rank, node in enumerate(nodes.slots()[:self.world_size]):
            while rank != self.rank:
                try:
                    socket.create_connection((node["address"], nodes.AGENT_PORT), timeout=1.0).close()
                    break
                except OSError:
                    time.sleep(0.2)
