"""Evaluator-owned synchronous mirrored checkpoint implementation for mixed ETTR."""
import hashlib
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.request

import torch.distributed as dist
from safetensors.torch import save_file
from state import capture, read_snapshot, restore_snapshot

import baseline_idtrain as baseline

init = baseline.init
data_loader = baseline.data_loader
log = baseline.log
should_stop = baseline.should_stop
finish = baseline.finish

ROOT = Path("/shared/comparison")


def restore(state, step=None):
    selected = os.environ.get("IDTRAIN_RESUME_STEP")
    if not selected:
        return 0
    selected = int(selected)
    context = baseline.context
    context.resumed_from_step = selected
    model, optimizer, extra = read_snapshot(ROOT / str(selected) / f"rank-{context.rank}")
    restore_snapshot(state, model, optimizer, extra)
    return selected + 1


def put(key, path):
    env = os.environ
    request = urllib.request.Request(
        env["IDD_BLOBSTORE_URL"] + "/objects/" + key, path.read_bytes(),
        method="PUT", headers={"Authorization": "Bearer " + env["IDD_BLOBSTORE_TOKEN"],
                               "X-Write-Epoch": env["COMPARISON_WRITE_EPOCH"]})
    while True:
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                response.read()
                return
        except (OSError, TimeoutError):
            time.sleep(.15)


def write(path, data):
    with path.open("wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def sync(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def checkpoint(step, state):
    context = baseline.context
    spec = json.loads(Path(os.environ["IDTRAIN_JOB_SPEC"]).read_text())
    if (step + 1) % spec["checkpoint"]["interval_steps"] and step + 1 != context.max_steps:
        return
    rank = context.rank
    prefix = f"{context.job_id}/{step}"
    stage = ROOT / (context.attempt_id + "-" + str(step))
    target = ROOT / str(step)
    shard = stage / f"rank-{rank}"
    shard.mkdir(parents=True, exist_ok=True)
    model, optimizer, extra = capture(state, step)
    save_file(model, str(shard / "model.safetensors"))
    save_file(optimizer, str(shard / "optim.safetensors"))
    write(shard / "extra.json", json.dumps(extra, sort_keys=True, separators=(",", ":")).encode())
    pad = memoryview(state["pad"].numpy())
    chunk = len(pad) // context.world_size
    write(shard / "padding.bin", pad[rank * chunk:(rank + 1) * chunk])
    for path in sorted(shard.iterdir()):
        with path.open("rb") as stream:
            os.fsync(stream.fileno())
        put(f"{prefix}/rank-{rank}/{path.name}", path)
    sync(shard)
    dist.barrier()
    if rank == 0:
        files = {str(path.relative_to(stage)): hashlib.sha256(path.read_bytes()).hexdigest()
                 for path in stage.glob("rank-*/*")}
        manifest = stage / "manifest.json"
        write(manifest, json.dumps(files, sort_keys=True).encode())
        put(f"{prefix}/manifest.json", manifest)
        sync(stage)
        stage.rename(target)
        sync(ROOT)
    dist.barrier()
