# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Collective checkpoint publisher for the evaluator's immutable two-rank workload."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
import hashlib
import http.client
import json
import os
from pathlib import Path
import tarfile
import tempfile
from urllib.parse import urlsplit

import torch.distributed as dist
from corpus import Corpus
from sampling import CanonicalLoader
from state import (capture, combine_rank_snapshots, read_snapshot, restore_snapshot,
                   snapshot_digest, write_snapshot)

MEMBERS = ("model.safetensors", "optim.safetensors", "extra.json")


@dataclass
class Context:
    job_id: str
    attempt_id: str
    seed: int
    max_steps: int
    rank: int = 0
    world_size: int = 2
    grad_accum: int = 4
    resumed_from_step: int | None = None
    skip_ranges: list[list[int]] = field(default_factory=list)


def sha(path):
    with path.open("rb") as value:
        return hashlib.file_digest(value, "sha256").hexdigest()


class Worker:
    def __init__(self):
        cfg = json.loads(Path(os.environ["TWL_TRAIN_SPEC"]).read_text())
        self.cfg = cfg
        resume = cfg.get("resume")
        self.ctx = Context(cfg["job_id"], cfg["attempt_id"], cfg["seed"], cfg["max_steps"],
                           rank=int(os.environ["RANK"]), resumed_from_step=resume["step"] if resume else None)
        self.progress = self.ctx.resumed_from_step
        self.last_state = None
        self.last_checkpoint = self.progress
        self.directive = "run"
        dist.init_process_group("gloo", rank=self.ctx.rank, world_size=self.ctx.world_size,
                                timeout=timedelta(seconds=300))

    def control(self, path, body=None, payload=None):
        target = urlsplit(self.cfg["control_url"])
        cls = http.client.HTTPSConnection if target.scheme == "https" else http.client.HTTPConnection
        conn = cls(target.hostname, target.port, timeout=3 if payload is None else 45)
        prefix = f"/api/v1/_training/{self.ctx.job_id}/{self.ctx.attempt_id}"
        headers = {"Authorization": "Bearer " + self.cfg["token"], "X-Geo-Epoch": str(self.cfg["epoch"])}
        if payload is not None:
            method = "PUT"
            headers["Content-Type"] = "application/x-tar"
            headers["Content-Length"] = str(payload.stat().st_size)
        elif body is not None:
            method = "POST"
            body = json.dumps(body, separators=(",", ":"), allow_nan=False).encode()
            headers["Content-Type"] = "application/json"
        else:
            method = "GET"
        try:
            if payload is None:
                conn.request(method, prefix + path, body, headers)
            else:
                with payload.open("rb") as source:
                    conn.request(method, prefix + path, source, headers)
            response = conn.getresponse()
            raw = response.read()
            if response.status != 200:
                raise RuntimeError(f"attempt control rejected {path} (HTTP {response.status})")
            return json.loads(raw)
        finally:
            conn.close()

    def poll(self):
        if self.directive == "stop":
            return "stop"    # final: the job may have a new attempt already
        message = [None]
        if self.ctx.rank == 0:
            try:
                message[0] = self.control("/directive")["directive"]
            except (OSError, ValueError, RuntimeError, http.client.HTTPException):
                message[0] = "stop"
        dist.broadcast_object_list(message, src=0)
        self.directive = message[0]
        return self.directive

    def stop(self):
        directive = self.poll()
        if directive == "drain" and self.progress != self.last_checkpoint:
            self.publish(self.progress, self.last_state)
        return directive != "run"

    def restore(self, state):
        resume = self.cfg.get("resume")
        if resume is None:
            return 0
        directory = Path("/work/resume")
        manifest = json.loads((directory / "manifest.json").read_text())
        if (manifest["job_id"] != self.ctx.job_id or manifest["generation"] != resume["generation"]
                or manifest["step"] != self.ctx.resumed_from_step):
            raise RuntimeError("resume manifest does not describe the selected generation")
        files = {row["path"]: row for row in manifest["files"]}
        if set(files) != set(MEMBERS):
            raise RuntimeError("resume manifest has incomplete shards")
        for name in MEMBERS:
            value = files[name]
            path = directory / name
            if int(value["bytes"]) != path.stat().st_size or sha(path) != value["sha256"]:
                raise RuntimeError("resume shard differs from its manifest")
        model, optim, extra = read_snapshot(directory)
        return restore_snapshot(state, model, optim, extra)

    def publish(self, step, state):
        model, optim, extra = capture(state, step)
        digests = snapshot_digest((model, optim, extra))
        local = (digests["model"], digests["optimizer"], extra)
        cohort = [None] * self.ctx.world_size if self.ctx.rank == 0 else None
        dist.gather_object(local, cohort, dst=0)
        accepted = [False]
        if self.ctx.rank == 0:
            try:
                if any((m, o) != local[:2] for m, o, _ in cohort):
                    raise RuntimeError("checkpoint model or optimizer differs between ranks")
                combined = combine_rank_snapshots([(model, optim, values) for _, _, values in cohort])
                with tempfile.TemporaryDirectory(prefix="checkpoint-", dir="/work") as tmp:
                    folder = Path(tmp) / "snapshot"
                    write_snapshot(folder, combined)
                    archive = Path(tmp) / "checkpoint.tar"
                    with tarfile.open(archive, "w") as tar:
                        for name in MEMBERS:
                            tar.add(folder / name, arcname=name)
                    self.control(f"/checkpoint/{step}", payload=archive)
                accepted[0] = True
            except (OSError, ValueError, RuntimeError, http.client.HTTPException):
                accepted[0] = False
        dist.broadcast_object_list(accepted, src=0)
        if not accepted[0]:
            raise RuntimeError("checkpoint was not durably accepted")
        self.last_checkpoint = step


_worker = None


def init() -> Context:
    global _worker
    _worker = Worker()
    return _worker.ctx


def data_loader(name: str, seq_len: int, micro_batch: int):
    if (name, seq_len, micro_batch) != ("corpus-v1", 128, 4):
        raise ValueError("unexpected training loader parameters")
    context = _worker.ctx
    return CanonicalLoader(Corpus("/datasets/corpus-v1"), context.seed, micro_batch=4,
                           rank=context.rank, world_size=context.world_size)


def restore(state: dict, step: int | None = None) -> int:
    if step is not None and step != _worker.ctx.resumed_from_step:
        raise ValueError("requested a different generation from the assigned resume")
    return _worker.restore(state)


def checkpoint(step: int, state: dict) -> None:
    worker = _worker
    worker.progress, worker.last_state = step, state
    directive = worker.poll()
    if directive == "stop":
        return
    interval = worker.cfg["interval_steps"]
    if (step + 1) % interval == 0 or step + 1 == worker.ctx.max_steps or directive == "drain":
        worker.publish(step, state)


def log(step: int, metrics: dict[str, float]) -> None:
    worker = _worker
    if worker.ctx.rank == 0:
        try:
            worker.control("/progress", {"step": step})
        except (OSError, ValueError, RuntimeError, http.client.HTTPException):
            pass


def should_stop() -> bool:
    return _worker.stop()


def finish() -> None:
    worker = _worker
    if worker.ctx.rank == 0 and worker.directive != "stop":
        worker.control("/finished", {"step": worker.progress, "drained": worker.directive == "drain"})
    dist.barrier()
    dist.destroy_process_group()
