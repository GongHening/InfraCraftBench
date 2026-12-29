# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evaluator audit client (heron-audit-v1). Platform code calls it; never patch it."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import socket

from . import runtime
from .numerics import f32hex, f64hex
from .sampling import sample_digest
from .state import SHARD_FILES, parameter_digest

PROTOCOL = "heron-audit-v1"
DEFAULT_SOCKET = "/run/heron/audit.sock"
MODULES = ("__init__.py", "audit.py", "corpus.py", "model.py", "numerics.py", "runtime.py", "sampling.py",
           "state.py")


def _file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Audit:
    def __init__(self, environ=None):
        environ = os.environ if environ is None else environ
        self.job_id = environ["HERON_JOB_ID"]
        self.attempt_id = environ["HERON_ATTEMPT_ID"]
        self.stage = int(environ["HERON_STAGE"])
        self.stages = int(environ.get("HERON_STAGES", "4"))
        if self.stages != 4 or not 0 <= self.stage < 4:
            raise ValueError("invalid stage identity")
        self.sequence = 0
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.connect(environ.get("HERON_AUDIT_SOCKET", DEFAULT_SOCKET))

    def emit(self, event: str, **payload) -> None:
        record = {"protocol": PROTOCOL, "seq": self.sequence, "event": event, "job_id": self.job_id,
                  "attempt_id": self.attempt_id, "stage": self.stage, "stages": self.stages, **payload}
        data = json.dumps(record, separators=(",", ":"), allow_nan=False).encode() + b"\n"
        if len(data) > 65536:
            raise ValueError("audit record too large")
        self.socket.sendall(data)
        self.sequence += 1

    def process_start(self) -> None:
        package = Path(__file__).resolve().parent
        import torch
        self.emit("process_start", pid=os.getpid(),
                  workload_sha256={name: _file_sha256(package / name) for name in MODULES},
                  runtime=runtime.runtime_versions(),
                  determinism_env={key: os.environ.get(key, "") for key in runtime.DETERMINISM_ENV},
                  threads=torch.get_num_threads())

    def group_ready(self, rank: int, world_size: int, backend: str) -> None:
        self.emit("group_ready", rank=rank, world_size=world_size, backend=backend)

    def restore(self, source_step, next_step: int) -> None:
        self.emit("restore", source_step=source_step, next_step=next_step)

    def _samples(self, sample_ids) -> dict:
        return {} if sample_ids is None else {"sample_digest": sample_digest(list(sample_ids))}

    def fwd_begin(self, step: int, mb: int, rows: int, sample_ids=None) -> None:
        self.emit("fwd_begin", step=step, mb=mb, rows=rows, **self._samples(sample_ids))

    def fwd_end(self, step: int, mb: int) -> None:
        self.emit("fwd_end", step=step, mb=mb)

    def bwd_begin(self, step: int, mb: int, rows: int, recompute: bool) -> None:
        self.emit("bwd_begin", step=step, mb=mb, rows=rows, recompute=bool(recompute))

    def bwd_end(self, step: int, mb: int, loss=None) -> None:
        extra = {} if loss is None else {"mb_loss_hex": f32hex(loss)}
        self.emit("bwd_end", step=step, mb=mb, **extra)

    def step_end(self, step: int, module, grad_norm, lr: float, loss=None, sample_ids=None) -> None:
        payload = {"param_sha256": parameter_digest(module), "grad_norm_hex": f32hex(grad_norm),
                   "lr_hex": f64hex(lr), **self._samples(sample_ids)}
        if loss is not None:
            payload["loss_hex"] = f32hex(loss)
        self.emit("step_end", step=step, **payload)

    def eval_end(self, step: int, loss=None, sample_ids=None) -> None:
        payload = self._samples(sample_ids)
        if loss is not None:
            payload["loss_hex"] = f32hex(loss)
        self.emit("eval_end", step=step, **payload)

    def checkpoint_ready(self, step: int) -> None:
        self.emit("checkpoint_ready", step=step)

    def checkpoint_staged(self, step: int, directory) -> None:
        directory = Path(directory)
        self.emit("checkpoint_staged", step=step,
                  files={name: _file_sha256(directory / name) for name in SHARD_FILES})

    def process_end(self, next_step: int) -> None:
        self.emit("process_end", next_step=next_step)

    def close(self) -> None:
        self.socket.close()
