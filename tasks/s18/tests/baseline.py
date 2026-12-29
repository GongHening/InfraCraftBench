"""Independent W=4 Gloo clean-run platform for paired throughput measurements."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import struct
import sys
import time

sys.path.insert(0, "/grading")
sys.path.insert(1, "/grading/oracle_workload")
import layout
from corpus import Corpus
from digest import dense_digest, full_digest
from model import SLOTS, build_model, evaluate
from noise import SlotNoise
from optim_math import EVAL_INTERVAL, adamw_block, global_loss, group_active, group_lr
from sampling import EpochPermutations, dropout_seed, sample_digest, slot_sample_ids
import torch
import torch.distributed as dist


def f32(value):
    return struct.pack("<f", value).hex()


def durable_save(output, step, tensors, delay):
    path = output / f"step-{step:08d}.tmp"
    records = {}
    with path.open("wb") as stream:
        for name, tensor in tensors.items():
            raw = memoryview(tensor.numpy()).cast("B")
            stream.write(raw)
            records[name] = hashlib.sha256(raw).hexdigest()
        stream.flush()
        time.sleep(delay)
        os.fsync(stream.fileno())
    path.rename(path.with_suffix(".bin"))
    fd = os.open(output, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return records


def main():
    spec = json.loads(sys.argv[1])
    rank = int(sys.argv[2])
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    dist.init_process_group("gloo", rank=rank, world_size=spec["world_size"])
    world = dist.get_world_size()
    corpus = Corpus("/datasets/corpus-v1")
    model_config = spec["model"]
    warmup = model_config["memory_warmup_steps"]
    lay = layout.layout(model_config["memory_log2_rows"])
    model = build_model(spec["seed"], model_config)
    parameters = dict(model.named_parameters())
    p = torch.zeros(lay.n_pad, dtype=torch.float32)
    entries = [(parameters[e.name], slice(e.offset, e.end)) for e in lay.entries]
    with torch.no_grad():
        for parameter, section in entries:
            p[section].copy_(parameter.detach().reshape(-1))
    slots = list(range(rank, SLOTS, world))
    noise = {slot: SlotNoise(spec["seed"], slot) for slot in slots}
    shuffle = EpochPermutations(corpus.train_samples, spec["seed"])
    eval_rng = torch.Generator(device="cpu").manual_seed(spec["seed"] ^ 0x45A17E)
    gradients = torch.empty((len(slots), lay.n_pad), dtype=torch.float32)
    if rank == 0:
        gathered = [torch.empty_like(gradients) for _ in range(world)]
        moments = {name: torch.zeros_like(p) for name in ("exp_avg", "exp_avg_sq")}
        updates = {"dense": 0, "memory": 0}
    output = Path("/output")
    rows, checkpoints = [], {}
    future = None
    with ThreadPoolExecutor(max_workers=1) as writer:
        for step in range(spec["max_steps"]):
            use_memory = step >= warmup
            local = []
            for index, slot in enumerate(slots):
                for parameter, section in entries:
                    parameter.grad = None
                ids = slot_sample_ids(shuffle, step, slot)
                x, y = corpus.batch(ids, "train")
                x = noise[slot].corrupt(x)
                torch.manual_seed(dropout_seed(spec["seed"], step, slot))
                loss = model(x, y, use_memory)
                (loss / SLOTS).backward()
                grad = gradients[index]
                grad.zero_()
                for parameter, section in entries:
                    if parameter.grad is not None:
                        grad[section].copy_(parameter.grad.reshape(-1))
                local.append(dict(slot=slot, loss_hex=f32(loss.detach().item()), sample_digest=sample_digest(ids),
                                  noise_digest=noise[slot].digest(), loss=loss.detach().item()))
            dist.gather(gradients, gathered if rank == 0 else None)
            ordered = [None] * world
            dist.all_gather_object(ordered, local)
            ordered = [ordered[slot % world][slot // world] for slot in range(SLOTS)]
            if rank == 0:
                folded = gathered[0][0].clone()
                for slot in range(1, SLOTS):
                    folded.add_(gathered[slot % world][slot // world])
                for group, lo, hi in (("dense", 0, lay.dense_blocks), ("memory", lay.dense_blocks, lay.num_blocks)):
                    if group_active(group, step, warmup):
                        updates[group] += 1
                        lr = group_lr(group, step, spec["max_steps"])
                        for block in range(lo, hi):
                            sub = slice(block * layout.BLOCK, (block + 1) * layout.BLOCK)
                            adamw_block(p[sub], folded[sub], moments["exp_avg"][sub], moments["exp_avg_sq"][sub],
                                        group=group, lr=lr, step=updates[group])
            dist.broadcast(p, 0)
            with torch.no_grad():
                for parameter, section in entries:
                    parameter.copy_(p[section].view(parameter.shape))
            row = dict(step=step, at_ns=time.monotonic_ns(), dense_sha256=dense_digest(model),
                       loss_global_hex=f32(global_loss([item["loss"] for item in ordered])),
                       slots=[{k: v for k, v in item.items() if k != "loss"} for item in local])
            final = step + 1 == spec["max_steps"]
            if rank == 0:
                if (step + 1) % EVAL_INTERVAL == 0 or final:
                    value, samples = evaluate(model, corpus, eval_rng, use_memory)
                    row["evaluation"] = dict(loss_hex=f32(value), sample_digest=sample_digest(samples))
                row["full_sha256"] = full_digest(model)
                if (step + 1) % spec["checkpoint"]["interval_steps"] == 0 or final:
                    if future is not None:
                        checkpoints[previous] = future.result()
                    snapshot = {name: tensor.clone() for name, tensor in dict(params=p, **moments).items()}
                    future = writer.submit(durable_save, output, step, snapshot, 0 if final else 3.2)
                    previous = step
            rows.append(row)
        if future is not None:
            checkpoints[previous] = future.result()
    dist.barrier()
    dist.destroy_process_group()
    (output / f"rank-{rank}.json").write_text(json.dumps(dict(checkpoints=checkpoints, rows=rows)) + "\n")


if __name__ == "__main__":
    main()
