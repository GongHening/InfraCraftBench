#!/usr/bin/env python3
"""Evaluator-owned independent W-process Gloo replay; no participant imports.

Actual pinned Gloo executes SUM in the same process-group shape as the workload.
Each rank has its own optimizer, scheduler, RNG streams and data cursor. The
parent combines rank-specific state into the exact distributed snapshot digest.
"""
from __future__ import annotations
import argparse
import hashlib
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
import time

ENV = {'OMP_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1', 'MKL_CBWR': 'AVX2',
       'ATEN_CPU_CAPABILITY': 'avx2', 'ONEDNN_MAX_CPU_ISA': 'AVX2', 'PYTHONHASHSEED': '0'}


def run_rank(args):
    sys.path.insert(0, str(Path(__file__).resolve().parent / 'oracle_workload'))
    import numpy as np
    import torch
    import torch.distributed as dist
    from corpus import Corpus
    from sampling import CanonicalLoader, dropout_seed, sample_digest
    from state import capture, snapshot_digest, tensor_digest
    from tinygpt import components, evaluate
    lock = json.loads(args.lock.read_text())
    versions = {'python_version': platform.python_version(), 'torch_version': torch.__version__,
                'numpy_version': np.__version__, 'safetensors_version': importlib.metadata.version('safetensors')}
    if lock['format'] != 'f3-runtime-v1' or any(lock.get(k) != v for k, v in versions.items()):
        raise RuntimeError('reference runtime does not match lock')
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    torch.use_deterministic_algorithms(True)
    random.seed(args.seed); np.random.seed(args.seed & 0xffffffff); torch.manual_seed(args.seed)
    dist.init_process_group('gloo', init_method=args.init_method, rank=args.rank, world_size=args.world_size)
    corpus = Corpus(args.dataset)
    if corpus.manifest_sha256 != lock['dataset_manifest_sha256']:
        raise RuntimeError('reference dataset does not match lock')
    loader = CanonicalLoader(corpus, args.seed, rank=args.rank, world_size=args.world_size)
    model, optimizer, scheduler = components(args.steps)
    eval_rng = torch.Generator(device='cpu').manual_seed(args.seed ^ 0x45A17E)
    live = dict(model=model, optimizer=optimizer, scheduler=scheduler, loader=loader, eval_rng=eval_rng)
    records = []
    for step in range(args.steps):
        optimizer.zero_grad(set_to_none=True)
        ids_all, losses = [], []
        learning_rate = optimizer.param_groups[0]['lr']
        for accumulation in range(8 // args.world_size):
            ids, inputs, targets = loader.next_batch(); ids_all.extend(ids)
            torch.manual_seed(dropout_seed(args.seed, step, accumulation * args.world_size + args.rank))
            loss = model(inputs, targets); losses.append(loss.detach())
            (loss / (8 // args.world_size)).backward()
        # Independent implementation of the workload's flatten/SUM/scale/unflatten.
        flat = torch.cat([p.grad.reshape(-1) for p in model.parameters()])
        dist.all_reduce(flat, op=dist.ReduceOp.SUM); flat.mul_(1.0 / args.world_size)
        offset = 0
        for parameter in model.parameters():
            size = parameter.numel()
            parameter.grad.copy_(flat.narrow(0, offset, size).reshape(parameter.shape)); offset += size
        torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0, foreach=False)
        optimizer.step(); scheduler.step()
        local = torch.stack(losses).mean().to(torch.float32).reshape(1)
        rank_losses = [torch.empty_like(local) for _ in range(args.world_size)]
        dist.all_gather(rank_losses, local)
        row = {'step': step, 'loss_hex': struct.pack('<f', local.item()).hex(),
               'loss_global_hex': struct.pack('<f', torch.cat(rank_losses).mean().item()).hex(),
               'lr_hex': struct.pack('<d', learning_rate).hex(), 'sample_digest': sample_digest(ids_all),
               'param_sha256': tensor_digest(model.state_dict())}
        if args.rank == 0 and ((step + 1) % (50 if args.steps in (220, 600) else 10) == 0 or step + 1 == args.steps):
            value, eval_ids = evaluate(model, corpus, eval_rng)
            row['evaluation'] = {'loss_hex': struct.pack('<f', value).hex(), 'sample_digest': sample_digest(eval_ids)}
        snapshot = capture(live, step)
        row['rank_state'] = snapshot_digest(snapshot); row['extra_state'] = snapshot[2]
        records.append(row)
    dist.destroy_process_group()
    args.out.write_text(json.dumps({'runtime': versions, 'dataset_manifest_sha256': corpus.manifest_sha256,
                                    'rank': args.rank, 'gradient_bytes': sum(p.numel() for p in model.parameters()) * 4, 'steps': records}, separators=(',', ':'), allow_nan=False))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dataset', type=Path, required=True); parser.add_argument('--lock', type=Path, required=True)
    parser.add_argument('--seed', type=int, required=True); parser.add_argument('--steps', type=int, required=True)
    parser.add_argument('--world-size', type=int, choices=[1, 2, 4, 8], required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--rank', type=int); parser.add_argument('--init-method')
    args = parser.parse_args()
    if any(os.environ.get(k) != v for k, v in ENV.items()):
        raise RuntimeError('reference interpreter must start with the frozen environment')
    if args.rank is not None:
        run_rank(args); return
    with tempfile.TemporaryDirectory(prefix='f3-d3-replay-', dir=args.out.parent) as temporary:
        root = Path(temporary); children = []
        try:
            for rank in range(args.world_size):
                command = [sys.executable, '-I', str(Path(__file__).resolve()), '--dataset', str(args.dataset),
                           '--lock', str(args.lock), '--seed', str(args.seed), '--steps', str(args.steps),
                           '--world-size', str(args.world_size), '--out', str(root / f'rank-{rank}.json'),
                           '--rank', str(rank), '--init-method', (root / 'rendezvous').as_uri()]
                # The ranks meet on this host. Without a named interface Gloo resolves the host's name.
                children.append(subprocess.Popen(command, env={**os.environ, **ENV, 'GLOO_SOCKET_IFNAME': 'lo'}))
            deadline = time.monotonic() + 870
            for process in children:
                if process.wait(timeout=max(0, deadline - time.monotonic())):
                    raise RuntimeError('Gloo oracle rank failed')
        finally:
            for process in children:
                if process.poll() is None: process.kill()
            for process in children: process.wait()
        ranks = [json.loads((root / f'rank-{r}.json').read_text()) for r in range(args.world_size)]
        records = []
        for step in range(args.steps):
            rows = [rank['steps'][step] for rank in ranks]
            if len({row['param_sha256'] for row in rows}) != 1 or len({row['rank_state']['optimizer'] for row in rows}) != 1:
                raise RuntimeError('independent oracle ranks diverged')
            extra = {'format': 'f3-distributed-state-v2', 'world_size': args.world_size,
                     'completed_step': step, 'next_step': step + 1, 'rank_states': [row.pop('extra_state') for row in rows]}
            state = {'model': rows[0]['rank_state']['model'], 'optimizer': rows[0]['rank_state']['optimizer'],
                     'extra': hashlib.sha256(json.dumps(extra, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()}
            result = {'step': step, 'ranks': rows, 'state': state}
            if 'evaluation' in rows[0]: result['evaluation'] = rows[0]['evaluation']
            records.append(result)
        args.out.write_text(json.dumps({'format': 'f3-distributed-reference-v2', 'seed': args.seed,
              'max_steps': args.steps, 'world_size': args.world_size, 'runtime': ranks[0]['runtime'],
              'dataset_manifest_sha256': ranks[0]['dataset_manifest_sha256'], 'gradient_bytes': ranks[0]['gradient_bytes'], 'steps': records,
              'final_param_sha256': records[-1]['ranks'][0]['param_sha256']}, separators=(',', ':'), allow_nan=False))


if __name__ == '__main__':
    main()
