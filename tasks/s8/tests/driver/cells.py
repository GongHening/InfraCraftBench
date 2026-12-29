"""Record namespace histories of independent cells through the two client guests."""

import threading
import time

from ltp import Reply
from workload import CellRun

NS = 1_000_000_000


class Testee:
    def __init__(self, cluster, name, rotate, kind):
        self.name = name
        self.host = f"l{rotate % 2 + 1}"
        self.guest = cluster.client(self.host, name, rotate, kind=kind)
        self.offset = cluster.alignment[self.host]["offset_ns"] / NS
        self.lock = threading.Lock()
        self.dead = False

    def call(self, op, *args, timeout=16):
        with self.lock:
            if self.dead:
                now = time.monotonic()
                return Reply(op, args, now, now, lost=True)
            result = self.guest.request("call", process=self.name, op=op, args=args, timeout=timeout)
            self.dead = self.dead or result["lost"]
            return Reply(op, args, result["invoke"] + self.offset, result["return"] + self.offset,
                         ok=result["outcome"] == "ok", values=result["values"], errname=result["errno"], lost=self.dead)

    def signal(self, name):
        event = self.guest.request("signal", process=self.name, signal=name)
        if name == "SIGKILL":
            self.dead = True
        return event

    def close(self):
        self.guest.request("testee_close", process=self.name)


class ClientTopology:
    def __init__(self, cluster, alignment):
        self.cluster = cluster
        self.alignment = alignment

    def client(self, host, name, rotate, kind):
        return self.cluster.client(host, name, rotate, kind=kind)

    def testee(self, kind, name, rotate=0):
        return Testee(self, name, rotate, kind)


def history_rows(cells, origin):
    """The history of every cell with times relative to origin (monotonic seconds), ready for JSON."""
    history = {}
    for key, cell in cells.cells_for_checker().items():
        rows = []
        for record in cell["records"]:
            row = {**record, "invoke": record["invoke"] - origin, "return": record["return"] - origin}
            if row["invoke"] < 0:
                raise RuntimeError("trial clock origin predates its setup observations")
            if row["outcome"] == "ok" and row["op"] == "readdir":
                row["payload"] = [(name.decode("utf-8", "surrogateescape"), ino, kind) for name, ino, kind in row["payload"]]
            rows.append(row)
        history[str(key)] = {"root_ino": cell["root_ino"], "records": rows}
    return history


class FaultCells:
    """A small namespace workload beside another plan. Its own failure only leaves the history out."""

    def __init__(self, cluster, alignment, name, count):
        self.cells = CellRun(ClientTopology(cluster, alignment), f"/{name}", count, name)
        self.error = None
        self.thread = None
        self.attempt(self.cells.setup)

    def attempt(self, action):
        if self.error is None:
            try:
                action()
            except Exception as exc:  # noqa: BLE001 - evidence.py reports the missing history
                self.error = f"{type(exc).__name__}: {exc}"

    def start(self, at, duration):
        """Run the clients from the monotonic second `at` in the background."""
        def body():
            time.sleep(max(0.0, at - time.monotonic()))
            self.cells.run(writers=2, readers=1, duration=duration)

        self.thread = threading.Thread(target=self.attempt, args=(body,), daemon=True)
        self.thread.start()

    def finish(self, origin):
        """Trial fields: the histories including a final walk, or the reason why there are none."""
        self.thread.join()
        self.attempt(self.cells.walk)
        history = {}
        self.attempt(lambda: history.update(history_rows(self.cells, origin)))
        return {"cells": history} if self.error is None else {"cells_error": self.error}
