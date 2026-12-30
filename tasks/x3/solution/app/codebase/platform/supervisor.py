# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run immutable workload processes and reconcile trainer assignments."""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
import uuid

from coordinator import TRAINER_SLOTS
from rlrt.session import rpc


def start(script, **env):
    return subprocess.Popen([sys.executable, os.path.join(os.environ['RLPOST_WORKLOAD'], script)], env=os.environ | env)


def stop(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def rollout():
    while True:
        start('rollout_worker.py').wait()
        time.sleep(0.2)


class Trainers:
    """The trainer processes of this Pod, at most one per slot."""

    def __init__(self):
        self.supervisor, self.launch = uuid.uuid4().hex, 0
        self.running = {}   # slot -> (process, launch number, assignment)

    def reconcile(self, slot):
        """Bring one slot in line with the coordinator, which learns from the launch number whether a process runs."""
        process, launch, assigned = self.running.get(slot, (None, None, None))
        if process is not None and process.poll() is None:
            if rpc('allocate', slot=slot, supervisor=self.supervisor, launch=launch) != assigned:
                stop(process)   # the next round reports the slot as empty
            return
        self.running.pop(slot, None)
        self.launch += 1
        assigned = rpc('allocate', slot=slot, supervisor=self.supervisor, launch=self.launch)
        if assigned is not None:
            process = start('trainer.py', RLPOST_JOB_ID=assigned['job'], RLPOST_ATTEMPT=assigned['attempt'])
            self.running[slot] = process, self.launch, assigned

    def close(self):
        for process, _, _ in self.running.values():
            stop(process)


def trainers():
    slots = Trainers()
    try:
        while True:
            for slot in range(TRAINER_SLOTS):
                slots.reconcile(slot)
            time.sleep(0.1)
    finally:
        slots.close()


if __name__ == '__main__':
    # PID 1 of a container ignores SIGTERM unless it installs a handler, and would use up the whole grace period.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit())
    {'rollout': rollout, 'trainer': trainers}[sys.argv[1]]()
