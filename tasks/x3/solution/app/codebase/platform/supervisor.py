"""Run immutable workload processes and reconcile trainer assignments."""
from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid

from rlrt.session import rpc


def worker(script, env=None):
    return subprocess.Popen([sys.executable, os.path.join(os.environ['RLPOST_WORKLOAD'], script)], env=env)


def stop(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def retire(process, assignment):
    # The slot can be reassigned before the last finish RPC reply reaches
    # the trainer. Let that attempt finish its normal exit path.
    if rpc('trainer_completed', job_id=assignment['job'], attempt_id=assignment['attempt']):
        try:
            process.wait(timeout=2)
            return
        except subprocess.TimeoutExpired:
            pass
    stop(process)


def rollout():
    while True:
        worker('rollout_worker.py').wait()
        time.sleep(0.2)


def trainers():
    supervisor = uuid.uuid4().hex
    children = {}
    try:
        while True:
            for slot in range(2):
                assigned, child, launch = children.get(slot, (None, None, uuid.uuid4().hex))
                if child is not None and child.poll() is not None:
                    assigned, child, launch = None, None, uuid.uuid4().hex
                allocation = rpc('allocate', slot=slot, supervisor=supervisor, fresh=launch)
                if child is not None and allocation != assigned:
                    retire(child, assigned)
                    child = None
                if child is None and allocation is not None:
                    env = os.environ | {'RLPOST_JOB_ID': allocation['job'], 'RLPOST_ATTEMPT': allocation['attempt']}
                    child = worker('trainer.py', env)
                children[slot] = allocation, child, launch
            time.sleep(0.1)
    finally:
        for _, child, _ in children.values():
            if child is not None:
                stop(child)


if __name__ == '__main__':
    {'rollout': rollout, 'trainer': trainers}[sys.argv[1]]()
