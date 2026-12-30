# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Judges every worker by how its responses reach this trainer.

Heartbeats and health endpoints say nothing about the path between a worker and a trainer. The probes here are fetches
like those of the loader, for a sample that no plan has. The expected 404 carries no samples, so probing neither fills
the prefetch budget nor costs a worker any work.
"""
import http.client
import threading
import time
from collections import deque
from urllib.parse import urlsplit

LATE_S = .5       # The loader gives up on a fetch after this time, so any slower answer is worthless to it.
INTERVAL_S = 2    # between probes of a worker that answers
RETRY_S = .5      # between probes of one that does not
EVIDENCE = 3      # late probes in a row that make a worker slow


def probe(url, plan_id, sid):
    """True for a timely answer, False for a late one, None when the worker is out of reach.

    The kernel measures the time. It hands over an answer that has arrived even if this process was too short of CPU
    to look for it in time, so a starved trainer does not find its workers late.
    """
    connection = http.client.HTTPConnection(urlsplit(url).netloc, timeout=LATE_S)
    try:
        connection.request("GET", f"/v1/fetch?plan={plan_id}&sids={sid}")
        response = connection.getresponse()
        response.read()
        return None if response.status in (502, 504) else True
    except TimeoutError:
        return False
    except (OSError, http.client.HTTPException):
        return None
    finally:
        connection.close()


class Health:
    def __init__(self, workers, plan_id, unknown_source, changed):
        self.plan_id, self.changed = plan_id, changed
        self.unknown = unknown_source << 48
        self.lock = threading.Lock()
        self.answered = {}  # worker -> time of its latest timely answer
        self.late_since = {worker: deque(maxlen=EVIDENCE) for worker in workers}  # starts of its late probes in a row
        self.failing = set()  # workers whose latest probe had no timely answer
        self.verdicts = dict.fromkeys(workers)  # worker -> late, timely (False) or undecided (None)
        self.stopped = threading.Event()
        self.threads = [threading.Thread(target=self._watch, args=item, daemon=True) for item in workers.items()]
        for thread in self.threads:
            thread.start()

    def _watch(self, worker, url):
        # A new id each time gives each probe its own path. A transport fault that belongs to one path hits one probe.
        for sid in range(self.unknown, self.unknown + (1 << 48)):
            started = time.monotonic()
            timely = probe(url, self.plan_id, sid)
            if self._record(worker, started, timely):
                self.changed()
            if self.stopped.wait(INTERVAL_S if timely else RETRY_S):
                return

    def _record(self, worker, started, timely):
        """Update the verdict and tell whether it changed."""
        with self.lock:
            late = self.late_since[worker]
            verdict = None
            if timely:
                self.answered[worker] = time.monotonic()
                self.failing.discard(worker)
                late.clear()
                verdict = False
            else:
                self.failing.add(worker)
                if timely is None:
                    late.clear()
                else:
                    late.append(started)
                    # Without a timely answer from anybody else meanwhile this can be an outage or our own network.
                    if len(late) == EVIDENCE and any(at > late[0] for at in self.answered.values()):
                        verdict = True
            changed = verdict != self.verdicts[worker]
            self.verdicts[worker] = verdict
            return changed

    def alive(self, worker):
        return worker not in self.failing

    def late(self, worker):
        return bool(self.verdicts.get(worker))

    def close(self):
        self.stopped.set()
        for thread in self.threads:
            thread.join()
