# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A stand-in for the training program in the self-test.

    python3 -m trainplat.standin agent         an agent that runs this instead of train.py
    python3 -m trainplat.standin --job FILE    one of its ranks

A rank talks to agent and controller as idtrain.py does. Its training state is a single number, which comes out
right only if every step was made once and in order, so it needs neither PyTorch nor time. Before a step it waits
as long as there is a file hold-<step> in the checkpoint root.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import time

from . import agent, ckpt, files
from .participant import Participant


def advance(value: int) -> int:
    return value * 48271 % 2147483647


def rank() -> int:
    participant = Participant()
    job_id, spec = os.environ["IDTRAIN_JOB_ID"], json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    participant.reach_peers()
    participant.meet("start")
    participant.meet("joined")
    source = participant.call("source", step=None)["step"]
    value, first = spec["seed"], 0
    if source is not None:
        ckpt.verify(job_id, source, participant.world_size)
        value, first = json.loads((ckpt.directory(job_id, source) / "extra.json").read_text()), source + 1
    participant.meet("loaded")
    for step in range(first, spec["max_steps"]):
        while (files.ckpt_root() / f"hold-{step}").exists():
            time.sleep(0.02)
        value = advance(value)
        participant.call("report", step=step, seconds=0.01,
                         metrics={"loss_global": float(value), "loss_rank": float(value), "lr": 0.5})
        if (step + 1) % spec["checkpoint"]["interval_steps"] == 0 or step + 1 == spec["max_steps"]:
            if participant.rank == 0:
                payloads = {name: json.dumps(value).encode() for name in ckpt.SHARDS}
                digest = ckpt.publish(job_id, participant.attempt_id, step, participant.world_size, payloads,
                                      participant.permit)
                participant.call("commit", step=step, manifest_sha256=digest)
            participant.meet(f"checkpoint {step}")
        print(step, value, flush=True)
    if participant.rank == 0:
        files.replace(ckpt.job_dir(job_id) / "final.safetensors", json.dumps(value).encode())
        participant.call("final")
    participant.meet("finished")
    return 0


if __name__ == "__main__":
    sys.exit(agent.main((sys.executable, "-B", "-m", "trainplat.standin")) if sys.argv[1] == "agent" else rank())
