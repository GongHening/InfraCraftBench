# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Four-rank Gloo training integration with one detached checkpoint per rank."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import timedelta
import fcntl
import hashlib
import http.client
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.request

import torch
import torch.distributed as dist
from safetensors.torch import save
from corpus import Corpus
from sampling import CanonicalLoader
from state import capture, canonical_json, read_snapshot, restore_snapshot
from device import observe
from juniper_store import PAD_BYTES, RANK_BYTES, ROLES, measure_file, pins


@dataclass
class Context:
    job_id: str
    attempt_id: str
    seed: int
    max_steps: int
    rank: int
    world_size: int
    grad_accum: int
    resumed_from_step: int | None = None
    skip_ranges: list = field(default_factory=list)


_ctx = _job = _loader = _pending = None
_writer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="checkpoint")


def _root():
    return Path(os.environ.get("IDD_CKPT_ROOT", "/shared/ckpt")) / _ctx.job_id


def _observe(phase, step):
    observe(phase, step=step, rank=_ctx.rank, attempt=_ctx.attempt_id, job=_ctx.job_id)


def init():
    global _ctx, _job
    _job = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    rank, world = int(os.environ["IDTRAIN_RANK"]), int(os.environ["IDTRAIN_WORLD_SIZE"])
    resume = os.environ.get("IDTRAIN_RESUME_STEP", "")
    _ctx = Context(os.environ["IDTRAIN_JOB_ID"], os.environ["IDTRAIN_ATTEMPT_ID"],
                   _job["seed"], _job["max_steps"], rank, world, 8 // world,
                   int(resume) if resume else None)
    # On a single CPU, give the training thread first use of its timeslice
    # during compute. Gloo still has the core while the rank blocks in a
    # collective. Only adjust helper threads created by this process group.
    single_cpu = len(os.sched_getaffinity(0)) == 1
    if single_cpu:
        existing = set(os.listdir("/proc/self/task"))
    dist.init_process_group("gloo", init_method=os.environ["IDTRAIN_RENDEZVOUS"],
                            rank=rank, world_size=world, timeout=timedelta(seconds=60))
    if single_cpu:
        for tid in set(os.listdir("/proc/self/task")) - existing:
            try:
                priority = os.getpriority(os.PRIO_PROCESS, int(tid))
                os.setpriority(os.PRIO_PROCESS, int(tid), min(19, priority + 10))
            except (ProcessLookupError, PermissionError):
                pass
    # Initialize lazy codec imports and the single writer before training.
    # Reading the CPU RNG state does not advance it.
    _writer.submit(save, {"rng": torch.get_rng_state()}).result()
    return _ctx


def data_loader(name, seq_len, micro_batch):
    global _loader
    if (name, seq_len, micro_batch) != ("corpus-v1", 128, 4):
        raise ValueError("unsupported loader")
    _loader = CanonicalLoader(Corpus("/datasets/corpus-v1"), _ctx.seed,
                              rank=_ctx.rank, world_size=_ctx.world_size)
    return _loader


def restore(state, step=None):
    selected = _ctx.resumed_from_step if step is None else step
    if selected is None:
        return 0
    directory = _root() / str(selected)
    with pins(directory, fcntl.LOCK_SH):
        manifest = json.loads((directory / "manifest.json").read_bytes())
        if (manifest["format"], manifest["job_id"], manifest["step"], manifest["world_size"],
            manifest["pad_bytes"]) != ("s3-sharded-v1", _ctx.job_id, selected, 4, PAD_BYTES):
            raise ValueError("checkpoint identity mismatch")
        rows = {r["path"]: r for r in manifest["files"]}
        paths = {f"rank-{r}/{name}" for r in range(4) for name in ROLES}
        if set(rows) != paths or len(manifest["files"]) != 16:
            raise ValueError("checkpoint shard set mismatch")
        # Verify the files this rank will consume, before applying model or
        # optimizer state. The I/O coordinator has validated all sixteen files.
        for name in ("model.safetensors", "optim.safetensors", "extra.json"):
            rel = f"rank-{_ctx.rank}/{name}"
            if measure_file(directory / rel) != (rows[rel]["bytes"], rows[rel]["sha256"]):
                raise ValueError("corrupt rank state: " + rel)
        model, optim, extra = read_snapshot(directory / f"rank-{_ctx.rank}")
        _observe("after_first_state_read", selected)
        if (extra["rank"], extra["completed_step"], extra["next_step"], extra["loader"]["cursor"]) != (
                _ctx.rank, selected, selected + 1, (selected + 1) * 32):
            raise ValueError("wrong checkpoint cohort or step")
        target = memoryview(state["pad"].numpy())
        if len(target) != PAD_BYTES:
            raise ValueError("live padding size mismatch")
        for rank in range(4):
            rel = f"rank-{rank}/padding.bin"
            row, path = rows[rel], directory / rel
            start = rank * RANK_BYTES
            if (row["pad_offset"], row["bytes"], path.stat().st_size) != (start, RANK_BYTES, RANK_BYTES):
                raise ValueError("padding range mismatch")
            checksum = hashlib.sha256()
            with path.open("rb", buffering=0) as source:
                offset = 0
                while offset < RANK_BYTES:
                    buffer = target[start + offset:start + min(offset + 1024 * 1024, RANK_BYTES)]
                    count = source.readinto(buffer)
                    if not count:
                        raise ValueError("short padding read")
                    checksum.update(buffer[:count])
                    offset += count
            if checksum.hexdigest() != row["sha256"]:
                raise ValueError("corrupt padding range")
        _ctx.resumed_from_step = selected
        return restore_snapshot(state, model, optim, extra)


def _call(method, route, payload=None):
    host, port = os.environ["IDTRAIN_IO_ADDRESS"].rsplit(":", 1)
    con = http.client.HTTPConnection(host, int(port), timeout=120)
    body = canonical_json(payload) if isinstance(payload, dict) else payload
    try:
        headers = {} if body is None else {"Content-Length": str(len(body))}
        con.request(method, f"/v2/{_ctx.job_id}/{_ctx.attempt_id}/" + route, body=body, headers=headers)
        response = con.getresponse()
        raw = response.read()
        if response.status == 409:
            raise RuntimeError("obsolete checkpoint attempt: " + raw.decode())
        if response.status != 200:
            raise OSError("checkpoint I/O %d: %s" % (response.status, raw.decode()))
        return json.loads(raw)
    finally:
        con.close()


def _report(error):
    """Tell the controller that the job has to fail. Repeat this until the controller has answered.

    Without the report, the exit of this rank would look like a crash and start another cohort.
    """
    body = canonical_json({"attempt_id": _ctx.attempt_id, "error": str(error)})
    request = urllib.request.Request(os.environ["TRAIN_API_URL"] + f"/internal/jobs/{_ctx.job_id}/checkpoint-error",
                                     data=body, headers={"Content-Type": "application/json"})
    while True:
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                response.read()
            return
        except urllib.error.HTTPError as reply:
            if reply.code < 500:
                return
        except OSError:
            pass
        time.sleep(.2)


def _io(method, route, payload=None):
    while True:
        try:
            return _call(method, route, payload)
        except (OSError, http.client.HTTPException) as error:
            if _job["on_checkpoint_error"] == "fail":
                _report(error)
                raise
            time.sleep(.2)


def _write(step, snapshot, padding):
    model, optimizer, extra = snapshot
    files = {"model.safetensors": save(model), "optim.safetensors": save(optimizer),
             "extra.json": canonical_json(extra), "padding.bin": padding}
    del snapshot, model, optimizer, extra
    prefix = f"{step}/{_ctx.rank}/"
    sizes = {name: len(data) for name, data in files.items()}
    while True:
        declaration = _io("POST", prefix + "declare", sizes)
        if declaration["committed"]:
            return
        if declaration["ready"]:
            break
    accepted = set(declaration["files"])
    padding = files.pop("padding.bin")
    # Padding is already resident and uses its own connection and file reservation.
    # Let that transfer proceed while the writer sends the three smaller files.
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="checkpoint-padding") as uploader:
        padding_upload = None
        if f"rank-{_ctx.rank}/padding.bin" not in accepted:
            padding_upload = uploader.submit(_io, "PUT", prefix + "padding.bin", padding)
        for name in tuple(files):
            if f"rank-{_ctx.rank}/{name}" not in accepted:
                _io("PUT", prefix + name, files[name])
            del files[name]
        if padding_upload is not None:
            padding_upload.result()
    while True:
        if _ctx.rank == 0:
            progress = _io("POST", f"{step}/publish", {"authority": 0})
        else:
            progress = _io("GET", f"{step}/progress")
        if progress["committed"]:
            return


def checkpoint(step, state):
    global _pending
    if _pending and _pending.done():
        _pending.result()
    if (step + 1) % _job["checkpoint"]["interval_steps"] and step + 1 != _ctx.max_steps:
        return
    if _pending:
        _pending.result()
    snapshot = capture(state, step)
    _observe("after_snapshot_before_return", step)
    start = _ctx.rank * RANK_BYTES
    # Only the immutable resident padding may be borrowed across the call.
    padding = memoryview(state["pad"].numpy())[start:start + RANK_BYTES]
    _pending = _writer.submit(_write, step, snapshot, padding)


def log(step, metrics):
    if _ctx.rank == 0:
        payload = canonical_json({"step": step, "metrics": metrics})
        request = urllib.request.Request(os.environ["TRAIN_API_URL"] + f"/internal/jobs/{_ctx.job_id}/metrics",
                                         data=payload, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10) as response:
            response.read()


def should_stop():
    return Path(os.environ.get("IDD_DATA_DIR", "/data"), "stop-training").exists()


def finish():
    if _pending:
        _pending.result()
    if _ctx.rank == 0:
        _io("POST", "final", {})
    dist.barrier()
    _writer.shutdown()
    dist.destroy_process_group()
