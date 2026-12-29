# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Process context: environment contract with the node agent and Gloo bootstrap."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
import json
import logging
import os
from pathlib import Path

import torch.distributed as dist

LOG = logging.getLogger("osprey")
DEFAULT_CKPT_ROOT = "/shared/osprey/ckpt"
DEFAULT_CKPTD_SOCKET = "/tmp/osprey/ckptd.sock"
GLOO_TIMEOUT = timedelta(seconds=300)


@dataclass
class Context:
    job_id: str
    attempt_id: str
    rank: int
    world_size: int
    seed: int
    max_steps: int
    resume_step: int | None
    job: dict = field(repr=False)
    ckpt_root: Path = Path(DEFAULT_CKPT_ROOT)
    api: str = "http://controller:8080"
    ckptd_socket: str = DEFAULT_CKPTD_SOCKET
    node_id: str = ""

    @property
    def job_dir(self) -> Path:
        return self.ckpt_root / self.job_id


def _int_env(name: str) -> int:
    value = os.environ.get(name, "")
    if not value.lstrip("-").isdigit():
        raise RuntimeError(f"agent did not provide {name}")
    return int(value)


def _resume_from_env() -> int | None:
    raw = os.environ.get("OSPREY_RESUME_STEP", "").strip()
    if raw in ("", "none", "null"):
        return None
    return int(raw)


def init() -> Context:
    """Read the agent environment and join the attempt's Gloo group."""
    logging.basicConfig(level=os.environ.get("OSPREY_LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(name)s rank=%(process)d %(levelname)s %(message)s")
    job_file = Path(os.environ["OSPREY_JOB_FILE"])
    job = json.loads(job_file.read_text())
    rank, world = _int_env("OSPREY_RANK"), _int_env("OSPREY_WORLD_SIZE")
    if not 0 <= rank < world:
        raise RuntimeError("rank outside world")
    ctx = Context(job_id=job["job_id"], attempt_id=job["attempt_id"], rank=rank, world_size=world,
                  seed=job["seed"], max_steps=job["max_steps"], resume_step=_resume_from_env(), job=job,
                  ckpt_root=Path(os.environ.get("OSPREY_CKPT_ROOT", DEFAULT_CKPT_ROOT)),
                  api=os.environ.get("OSPREY_API", "http://controller:8080").rstrip("/"),
                  ckptd_socket=os.environ.get("OSPREY_CKPTD_SOCKET", DEFAULT_CKPTD_SOCKET),
                  node_id=os.environ.get("OSPREY_NODE_ID", ""))
    address = os.environ["OSPREY_MASTER_ADDR"]
    port = _int_env("OSPREY_MASTER_PORT")
    LOG.info("joining job=%s attempt=%s rank=%d/%d at %s:%d", ctx.job_id, ctx.attempt_id, rank, world,
             address, port)
    dist.init_process_group("gloo", init_method=f"tcp://{address}:{port}", rank=rank, world_size=world,
                            timeout=GLOO_TIMEOUT)
    return ctx
