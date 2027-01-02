# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A small training program for the tests. It uses the model of the immutable workload on random tokens.

train.py --job FILE is a rank and drives the engine as the workload does. train.py --plain FILE does all the work of a
job in one process without the engine and prints the digests of the final state.
"""
import hashlib
import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True
CODEBASE = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(CODEBASE), str(CODEBASE / "workload")]

import torch
from model import CONTEXT, MICRO_BATCH, SLOTS, VOCAB, build_model
from noise import SlotNoise
from optim_math import adamw_block, fold_gradients, group_active, group_lr
import osprey
from osprey_format.layout import BLOCK, SECTIONS, layout
from sampling import dropout_seed
from updates import run_step


def backward(model, job, step, slot, noise):
    """Compute the gradient of a slot and return its loss."""
    generator = torch.Generator().manual_seed(step * SLOTS + slot)
    tokens = torch.randint(VOCAB, (MICRO_BATCH, CONTEXT + 1), generator=generator)
    x = noise.corrupt(tokens[:, :-1])
    torch.manual_seed(dropout_seed(job["seed"], step, slot))
    loss = model(x, tokens[:, 1:], step >= job["model"]["memory_warmup_steps"])
    (loss / SLOTS).backward()
    return loss.item()


def run_rank(job):
    context = osprey.init()
    model = build_model(job["seed"], job["model"])
    engine = osprey.Engine(context, model, job)
    for step in range(engine.restore(), job["max_steps"]):
        if engine.should_stop():
            break
        for slot in engine.local_slots(step):
            engine.begin_slot(step, slot)
            engine.end_slot(step, slot, backward(model, job, step, slot, engine.slot_noise(slot)))
        result, update = run_step(engine, step)
        assert update["moment_bytes"] == len(update["blocks"]) * BLOCK * 8
        assert update["storage_bytes"] <= 12 * (engine.end - engine.first)
        engine.log(step, result)
        engine.checkpoint(step)
    engine.finish()


def run_plain(job):
    """The canonical step of workload.md, as directly as possible."""
    model = build_model(job["seed"], job["model"])
    parameters = dict(model.named_parameters())
    desc = layout(job["model"]["memory_log2_rows"])
    noise = [SlotNoise(job["seed"], slot) for slot in range(SLOTS)]

    def flatten(tensors):
        vector = torch.zeros(desc["n_pad"])
        for entry in desc["params"]:
            if tensors[entry["name"]] is not None:
                vector[entry["offset"]:entry["offset"] + entry["numel"]] = tensors[entry["name"]].flatten()
        return vector

    params = flatten({name: parameter.detach() for name, parameter in parameters.items()})
    avg, square = torch.zeros_like(params), torch.zeros_like(params)
    updates = dict.fromkeys(desc["groups"], 0)
    for step in range(job["max_steps"]):
        gradients = []
        for slot in range(SLOTS):
            model.zero_grad()
            backward(model, job, step, slot, noise[slot])
            gradients.append(flatten({name: parameter.grad for name, parameter in parameters.items()}))
        gradient = fold_gradients(gradients)
        for group, blocks in desc["groups"].items():
            if not group_active(group, step, job["model"]["memory_warmup_steps"]):
                continue
            updates[group] += 1
            for block in range(blocks["first_block"], blocks["first_block"] + blocks["block_count"]):
                part = slice(block * BLOCK, (block + 1) * BLOCK)
                adamw_block(params[part], gradient[part], avg[part], square[part], group=group,
                            lr=group_lr(group, step, job["max_steps"]), step=updates[group])
        with torch.no_grad():
            for entry in desc["params"]:
                values = params[entry["offset"]:entry["offset"] + entry["numel"]]
                parameters[entry["name"]].copy_(values.view(entry["shape"]))
    return {name: hashlib.sha256(vector.numpy().tobytes()).hexdigest()
            for name, vector in zip(SECTIONS, (params, avg, square))}


if __name__ == "__main__":
    mode, path = sys.argv[1:]
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)
    content = json.loads(Path(path).read_text())
    if mode == "--job":
        run_rank(content)
    else:
        print(json.dumps(run_plain(content)))
