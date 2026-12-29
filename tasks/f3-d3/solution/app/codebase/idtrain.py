# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Participant library for fixed-size Gloo jobs and synchronous distributed checkpoints."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
import json
import os
from pathlib import Path
import socket
import time

from trainplat import ckpt, nodes


@dataclass
class Context:
    job_id: str
    attempt_id: str
    rank: int
    world_size: int
    grad_accum: int
    seed: int
    max_steps: int
    resumed_from_step: int | None = None
    skip_ranges: list = field(default_factory=list)


_context = None
_spec = {}
_state = None
_next_step = 0
_begin = None
_stopped = False


def control(action, **values):
    reply = nodes.post(os.environ["IDTRAIN_CONTROL"], {
        "action": action, "job": _context.job_id, "attempt": _context.attempt_id, "rank": _context.rank, **values})
    if reply.get("fenced"):
        os._exit(76)
    return reply


def _wait_ranks(action):
    while not control(action)["complete"]:
        time.sleep(.1)


def _wait_flag(name):
    while True:
        reply = control("flag", name=name)
        if reply["ready"]:
            return reply["value"]
        time.sleep(.08)


def _data_peers_ready():
    others = sorted((n for n in nodes.topology() if n["role"] == "worker"), key=lambda n: n["id"])
    for peer in others[:_context.world_size]:
        if peer["id"] == os.environ["IDD_NODE_ID"]:
            continue
        while True:
            try:
                with socket.create_connection((nodes.address(peer), nodes.AGENT_PORT), timeout=.4):
                    break
            except OSError:
                time.sleep(.1)


def init():
    global _context, _spec
    from torch import distributed as dist
    _spec = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    rank, world = int(os.environ["IDTRAIN_RANK"]), int(os.environ["IDTRAIN_WORLD_SIZE"])
    _context = Context(os.environ["IDTRAIN_JOB_ID"], os.environ["IDTRAIN_ATTEMPT_ID"], rank, world,
                       8 // world, _spec["seed"], _spec["max_steps"])
    # Startup can wait for a late slot or a recovering network. Bound each *established*
    # collective independently from this attempt's controller-enforced gang deadline.
    _data_peers_ready()
    _wait_ranks("register")
    dist.init_process_group("gloo", init_method=os.environ["IDTRAIN_RDZV"], world_size=world, rank=rank,
                            timeout=timedelta(seconds=9))
    _wait_ranks("joined")
    return _context


def data_loader(name, seq_len, micro_batch):
    if (name, seq_len, micro_batch) != ("corpus-v1", 128, 4):
        raise ValueError("unsupported corpus or batch configuration")
    from corpus import Corpus
    from sampling import CanonicalLoader
    return CanonicalLoader(Corpus("/datasets/corpus-v1", verify=False), _context.seed,
                           micro_batch, _context.rank, _context.world_size)


def _select_source(step):
    job = _context.job_id
    ckpt.remove_staging(job)
    candidates = ckpt.committed_dirs(job)
    if step is not None:
        candidates = [item for item in candidates if item[0] == step]
        if not candidates:
            raise LookupError(f"checkpoint {step} does not exist")
    for number, directory in candidates:
        try:
            manifest, digest = ckpt.verify(directory, job, number)
            if manifest["world_size"] != _context.world_size:
                raise ckpt.Corrupt("world size changed")
        except ckpt.Corrupt:
            try:
                owner = ckpt.read_manifest(directory, job, number)[0]["attempt_id"]
            except ckpt.Corrupt:
                owner = "unknown"
            control("corrupt", step=number, owner=owner, path=str(directory))
            ckpt.quarantine(job, number, owner)
            if step is not None:
                raise ValueError(f"checkpoint {step} failed checksum verification")
            continue
        owner = manifest["attempt_id"]
        if not control("known", step=number, owner=owner)["known"]:
            control("commit", step=number, owner=owner, digest=digest)
        return number
    return None


def restore(state, step=None):
    global _state, _next_step
    from torch import distributed as dist
    _state = state
    if _context.rank == 0:
        selected = _select_source(step)
        control("publish_flag", name="restore", value=selected)
    else:
        selected = _wait_flag("restore")
    if selected is not None:
        from state import read_snapshot, restore_snapshot
        directory = ckpt.job_dir(_context.job_id) / str(selected)
        ckpt.verify(directory, _context.job_id, selected)  # independently before any rank deserializes
        _next_step = restore_snapshot(state, *read_snapshot(directory))
        if _next_step != selected + 1:
            raise ValueError("checkpoint content does not match step")
    else:
        _next_step = 0
    _context.resumed_from_step = selected
    if _context.rank == 0:
        control("recovery", step=selected, next_step=_next_step)
    # No rank may progress to retention while any peer is still consuming its source.
    dist.barrier()
    return _next_step


def _rank_states(local):
    """Gather small JSON state records and tensor hashes. Model and moments stay on each worker."""
    import torch
    from torch import distributed as dist
    from state import canonical_json, tensor_digest
    model, optim, extra = local
    row = {"model": tensor_digest(model), "optim": tensor_digest(optim), "extra": extra}
    payload = bytearray(canonical_json(row))
    length = torch.tensor([len(payload)], dtype=torch.int64)
    lengths = [torch.empty_like(length) for _ in range(_context.world_size)]
    dist.all_gather(lengths, length)
    size = max(int(n.item()) for n in lengths)
    payload.extend(bytes(size - len(payload)))
    value = torch.frombuffer(payload, dtype=torch.uint8)
    buffers = [torch.empty_like(value) for _ in lengths]
    dist.all_gather(buffers, value)
    rows = [json.loads(buf[:n.item()].numpy().tobytes()) for buf, n in zip(buffers, lengths)]
    for rank, record in enumerate(rows):
        item = record["extra"]
        if (record["model"], record["optim"], item["completed_step"], item["rank"], item["world_size"]) != (
                row["model"], row["optim"], extra["completed_step"], rank, _context.world_size):
            raise ValueError("inconsistent distributed checkpoint")
    return {"format": "f3-distributed-state-v2", "world_size": _context.world_size,
            "completed_step": extra["completed_step"], "next_step": extra["next_step"],
            "rank_states": [record["extra"] for record in rows]}


def _retain():
    job = _context.job_id
    for step, directory in ckpt.committed_dirs(job)[_spec["checkpoint"]["keep_last"]:]:
        owner = ckpt.read_manifest(directory, job, step)[0]["attempt_id"]
        ckpt.remove(job, step)
        control("removed", step=step, owner=owner)


def checkpoint(step, state):
    if (step + 1) % _spec["checkpoint"]["interval_steps"] and step + 1 != _context.max_steps:
        return
    from state import canonical_json, capture
    local = capture(state, step)
    extra = _rank_states(local)
    flag = f"checkpoint-{step}"
    if _context.rank != 0:
        _wait_flag(flag)
        return
    from safetensors.torch import save
    payloads = {"model.safetensors": save(local[0]), "optim.safetensors": save(local[1]),
                "extra.json": canonical_json(extra)}
    while True:
        try:
            digest = ckpt.publish(_context.job_id, _context.attempt_id, step, _context.world_size,
                                  payloads, lambda: control("permit"))
            break
        except ckpt.NoSpace:
            failure = time.monotonic()
            control("enospc", step=step)
            if _spec["on_checkpoint_error"] == "fail":
                _wait_flag("cancelled")
            while time.monotonic() - failure < 61:
                time.sleep(.2)
    control("commit", step=step, owner=_context.attempt_id, digest=digest)
    _retain()
    control("publish_flag", name=flag, value=True)


def log(step, metrics):
    global _next_step
    seconds = (time.monotonic_ns() - _begin) / 1e9
    control("log", step=step, metrics=metrics, duration=seconds)
    _next_step = step + 1


def should_stop():
    global _begin, _stopped
    _stopped = control("owned")["cancel"]
    _begin = time.monotonic_ns()
    return _stopped


def finish():
    if _stopped or _state is None or _next_step != _context.max_steps:
        return
    from torch import distributed as dist
    from safetensors.torch import save
    if _context.rank == 0:
        tensors = {name: tensor.detach().cpu().contiguous() for name, tensor in _state["model"].state_dict().items()}
        ckpt.write_final(_context.job_id, save(tensors))
        control("final")
    dist.barrier()
    dist.destroy_process_group()
