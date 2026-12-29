#!/usr/bin/env python3
"""Independent Gloo replay of the observed attempt sequence on the reference data stream.

Runs W real Gloo rank processes per segment with the evaluator's copy of the
immutable workload. Data comes from the evaluator sample store built from the
reference plan, never from the submission. Restores use the replay's own
snapshots. Requires the frozen runtime (torch CPU with Gloo, numpy, safetensors).

  replay.py --plan PLAN.json --store samples.store --lock LOCK.json --dataset DIR --out OUT.json
"""
from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import random
import struct
import subprocess
import sys
import tempfile

ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
       "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
HERE = Path(__file__).resolve().parent


class Store:
    def __init__(self, path: Path):
        import numpy as np
        data = path.read_bytes()
        (length,) = struct.unpack_from("<Q", data, 0)
        header = json.loads(data[8:8 + length])
        if header.get("format") != "s20-sample-store-v1":
            raise RuntimeError("unknown sample store")
        self.offsets = {(i, h): (n, offset) for i, h, n, offset in header["shards"]}
        self.rows = np.frombuffer(data[8 + length:], dtype="<u2").reshape(-1, 129)

    def tensor(self, sids):
        import numpy as np
        import torch
        picked = []
        for sid in sids:
            i, h, k = sid >> 48, (sid >> 24) & 0xFFFFFF, sid & 0xFFFFFF
            n, offset = self.offsets[(i, h)]
            if k >= n:
                raise RuntimeError("sample id outside the reference plan")
            picked.append(self.rows[offset + k])
        return torch.from_numpy(np.stack(picked).astype(np.int64))


class NoLoader:
    def state_dict(self):
        return {}


def rank_main(args) -> None:
    sys.path.insert(0, str(HERE / "oracle_workload"))
    import numpy as np
    import torch
    import torch.distributed as dist
    from distributed import global_loss, reduce_gradients
    from state import (capture, dropout_seed, read_snapshot, restore_rank_rng, restore_shared, sample_digest,
                       tensor_digest, canonical_json)
    from tinygpt import components, evaluate
    plan = json.loads(args.plan.read_text())
    job, segment = plan["job"], plan["segments"][args.segment]
    world, rank, seed = segment["world_size"], args.rank, job["seed"]
    lock = json.loads(args.lock.read_text())
    versions = {"python_version": platform.python_version(), "torch_version": torch.__version__,
                "numpy_version": np.__version__, "safetensors_version": importlib.metadata.version("safetensors")}
    if any(lock.get(k) != v for k, v in versions.items()):
        raise RuntimeError("replay runtime differs from the runtime lock")
    manifest = json.loads((args.dataset / "dataset.json").read_text())
    entry = manifest["eval"]
    eval_rows = torch.from_numpy(np.frombuffer((args.dataset / entry["path"]).read_bytes(), dtype="<u2")
                                 .reshape(entry["samples"], 129).astype(np.int64))
    store = Store(args.store)
    stream = plan["stream"]
    revised = Store(args.store.with_name(plan["revision_store"])) if "revision_store" in plan else None
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    random.seed(seed)
    np.random.seed(seed & 0xFFFFFFFF)
    torch.manual_seed(seed)
    dist.init_process_group("gloo", init_method=args.rendezvous, rank=rank, world_size=world)
    model, optimizer, scheduler = components(job["max_steps"])
    eval_rng = torch.Generator(device="cpu").manual_seed(seed ^ 0x5A17E)
    live = {"model": model, "optimizer": optimizer, "scheduler": scheduler, "loader": NoLoader(), "eval_rng": eval_rng}
    if segment["restore"] is not None:
        source = args.cache / f"step-{segment['restore']}"
        tensors, optim, shared = read_snapshot(source)
        rank_states = [json.loads((source / f"rank-{r}.json").read_text()) for r in range(shared["world_size"])]
        extra = dict(shared, format="s20-distributed-state-v1", rank_states=rank_states)
        if restore_shared(live, tensors, optim, extra) != segment["start_step"]:
            raise RuntimeError("replay restore step mismatch")
        restore_rank_rng(rank_states[rank] if rank < len(rank_states) else rank_states[0])
    restore_points = set(plan.get("restore_points", []))
    rows = []
    accumulate = 8 // world
    for step in range(segment["start_step"], segment["end_step"] + 1):
        optimizer.zero_grad(set_to_none=True)
        ids, losses = [], []
        lr = optimizer.param_groups[0]["lr"]
        for accumulation in range(accumulate):
            j = accumulation * world + rank
            sids = stream[32 * step + 4 * j:32 * step + 4 * j + 4]
            if revised is None:
                batch = store.tensor(sids)
            else:
                start = 32 * step + 4 * j
                stores = [revised if flag else store for flag in plan["revised_positions"][start:start + 4]]
                batch = torch.cat([source.tensor([value]) for source, value in zip(stores, sids)], dim=0)
            ids.extend(sids)
            torch.manual_seed(dropout_seed(seed, step, j))
            loss = model(batch[:, :-1].contiguous(), batch[:, 1:].contiguous())
            losses.append(loss.detach())
            (loss / accumulate).backward()
        reduce_gradients(model, world)
        torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0, foreach=False)
        optimizer.step()
        scheduler.step()
        value = torch.stack(losses).mean().to(torch.float32).item()
        overall = global_loss(torch.tensor(value, dtype=torch.float32), world)
        row = {"step": step, "rank": rank, "loss_hex": struct.pack("<f", value).hex(),
               "loss_global_hex": struct.pack("<f", overall).hex(), "lr_hex": struct.pack("<d", lr).hex(),
               "sample_digest": sample_digest(ids)}
        if rank == 0:
            row["param_sha256"] = tensor_digest(model.state_dict())
            if (step + 1) % 50 == 0 or step + 1 == job["max_steps"]:
                loss_value, eval_ids = evaluate(model, eval_rows, eval_rng)
                row["eval"] = {"loss_hex": struct.pack("<f", loss_value).hex(), "sample_digest": sample_digest(eval_ids)}
        if step in segment["save_steps"]:
            snapshot = capture(live, step, rank, world)
            row["state"] = {"model": tensor_digest(snapshot[0]), "optimizer": tensor_digest(snapshot[1])}
            if step in restore_points:
                target = args.cache / f"step-{step}"
                target.mkdir(parents=True, exist_ok=True)
                (target / f"rank-{rank}.json").write_bytes(canonical_json(snapshot[2]["rank_state"]))
                if rank == 0:
                    from safetensors.torch import save_file
                    save_file(snapshot[0], str(target / "model.safetensors"))
                    save_file(snapshot[1], str(target / "optim.safetensors"))
                    shared = {k: snapshot[2][k] for k in ("optimizer", "scheduler", "eval_rng_hex", "world_size")}
                    shared.update(completed_step=step, next_step=step + 1)
                    (target / "extra.json").write_bytes(canonical_json(shared))
                dist.barrier()
        rows.append(row)
    dist.destroy_process_group()
    args.out.write_text(json.dumps({"rank": rank, "rows": rows}, separators=(",", ":")))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--rank", type=int)
    parser.add_argument("--segment", type=int)
    parser.add_argument("--rendezvous")
    parser.add_argument("--cache", type=Path)
    args = parser.parse_args()
    if any(os.environ.get(k) != v for k, v in ENV.items()):
        raise SystemExit("replay requires the determinism environment")
    if args.rank is not None:
        rank_main(args)
        return
    plan = json.loads(args.plan.read_text())
    restores = sorted({s["restore"] for s in plan["segments"] if s["restore"] is not None})
    plan["restore_points"] = restores
    merged: dict[tuple[int, int], dict] = {}
    with tempfile.TemporaryDirectory(prefix="s20-replay-", dir=args.out.parent) as temporary:
        root = Path(temporary)
        plan_path = root / "plan.json"
        plan_path.write_text(json.dumps(plan))
        cache = root / "cache"
        cache.mkdir()
        for index, segment in enumerate(plan["segments"]):
            world = segment["world_size"]
            outputs = [root / f"segment-{index}-rank-{r}.json" for r in range(world)]
            rendezvous = (root / f"rendezvous-{index}").as_uri()
            children = [subprocess.Popen([sys.executable, "-I", str(Path(__file__).resolve()), "--plan", str(plan_path),
                                          "--store", str(args.store), "--lock", str(args.lock), "--dataset",
                                          str(args.dataset), "--out", str(outputs[r]), "--rank", str(r), "--segment",
                                          str(index), "--rendezvous", rendezvous, "--cache", str(cache)],
                                         env={**os.environ, **ENV}) for r in range(world)]
            try:
                for child in children:
                    if child.wait(timeout=14400):
                        raise SystemExit(f"replay rank failed in segment {index}")
            finally:
                for child in children:
                    if child.poll() is None:
                        child.kill()
            ranks = [json.loads(path.read_text())["rows"] for path in outputs]
            if len({len(r) for r in ranks}) != 1:
                raise SystemExit("replay ranks disagree on step count")
            for cohort in zip(*ranks):
                first = cohort[0]
                states = {json.dumps(r.get("state"), sort_keys=True) for r in cohort}
                if len(states) != 1:
                    raise SystemExit(f"replay ranks disagree on model state at step {first['step']}")
                merged[(first["step"], world)] = {
                    "step": first["step"], "world_size": world,
                    "ranks": [{k: r[k] for k in ("rank", "loss_hex", "loss_global_hex", "lr_hex", "sample_digest")}
                              for r in cohort],
                    "param_sha256": first["param_sha256"], "eval": first.get("eval"), "state": first.get("state")}
    last = plan["segments"][-1]
    final = None
    if last["end_step"] == plan["job"]["max_steps"] - 1:
        final = merged[(last["end_step"], last["world_size"])]["param_sha256"]
    args.out.write_text(json.dumps({"protocol": "s20-reference-v1", "rows": list(merged.values()),
                                    "final_model": final}, separators=(",", ":")))


if __name__ == "__main__":
    main()
