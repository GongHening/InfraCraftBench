# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Process context: environment contract with the node agent and Gloo bootstrap."""
from dataclasses import dataclass
from datetime import timedelta
import json
import logging
import os
from pathlib import Path

import torch.distributed as dist

LOG = logging.getLogger("osprey")
GLOO_TIMEOUT = timedelta(seconds=300)


@dataclass
class Context:
    job_id: str
    attempt_id: str
    rank: int
    world_size: int
    seed: int
    max_steps: int
    api: str
    job_dir: Path                 # checkpoints of the job on the shared volume
    attempt_dir: Path             # job file and stop request on this node
    resume_path: Path | None      # validated step directory to continue from


def init() -> Context:
    """Read the agent environment and join the attempt's Gloo group."""
    logging.basicConfig(level="INFO", format="%(asctime)s %(name)s %(levelname)s %(message)s")
    env = os.environ
    job_file = Path(env["OSPREY_JOB_FILE"])
    job = json.loads(job_file.read_text())
    resume = env.get("OSPREY_RESUME_PATH")
    ctx = Context(job_id=job["job_id"], attempt_id=job["attempt_id"], rank=int(env["OSPREY_RANK"]),
                  world_size=int(env["OSPREY_WORLD_SIZE"]), seed=job["seed"], max_steps=job["max_steps"],
                  api=env["OSPREY_API"], job_dir=Path(env["OSPREY_CKPT_ROOT"]) / job["job_id"],
                  attempt_dir=job_file.parent, resume_path=Path(resume) if resume else None)
    address = f"tcp://{env['OSPREY_MASTER_ADDR']}:{env['OSPREY_MASTER_PORT']}"
    LOG.info("rank %d of %d joins attempt %s of %s at %s", ctx.rank, ctx.world_size, ctx.attempt_id, ctx.job_id,
             address)
    dist.init_process_group("gloo", init_method=address, rank=ctx.rank, world_size=ctx.world_size,
                            timeout=GLOO_TIMEOUT)
    return ctx
