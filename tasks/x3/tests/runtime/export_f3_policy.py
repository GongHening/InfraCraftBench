#!/usr/bin/env python3
"""Rebuild the F3-D2 weights identified by a saved, independently graded F3 trajectory."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--f3-workload', type=Path,
                   default=Path(__file__).resolve().parent / 'initial_policy/oracle_workload')
    p.add_argument('--corpus', type=Path, required=True)
    p.add_argument('--trajectory', type=Path, required=True)
    p.add_argument('--out', type=Path, required=True)
    args = p.parse_args()
    sys.path.insert(0, str(args.f3_workload.resolve()))
    from train import configure, dropout_seed, evaluate, torch
    from corpus import Corpus
    from sampling import CanonicalLoader
    from state import tensor_digest
    from tinygpt import components
    from safetensors.torch import save_file

    oracle = json.loads(args.trajectory.read_text())
    seed, steps = oracle['seed'], oracle['max_steps']
    configure(seed)
    corpus = Corpus(args.corpus)
    if corpus.manifest_sha256 != oracle['dataset_manifest_sha256']:
        raise ValueError('F3 trajectory and corpus differ')
    loader = CanonicalLoader(corpus, seed)
    model, optimizer, scheduler = components(steps)
    eval_rng = torch.Generator(device='cpu').manual_seed(seed ^ 0x45A17E)
    for i, row in enumerate(oracle['steps']):
        optimizer.zero_grad(set_to_none=True)
        for microbatch in range(8):
            _, inputs, targets = loader.next_batch()
            torch.manual_seed(dropout_seed(seed, i, microbatch))
            (model(inputs, targets) / 8).backward()
        torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0, foreach=False)
        optimizer.step()
        scheduler.step()
        if 'evaluation' in row:
            evaluate(model, corpus, eval_rng)
        found = tensor_digest(model.state_dict())
        if row['step'] != i or found != row['param_sha256']:
            raise ValueError(f'F3 weights disagree with the saved trajectory at step {i}')
        if (i + 1) % 25 == 0:
            print(f'F3 step {i+1}/{steps} {found}', flush=True)
    if len(oracle['steps']) != steps or found != oracle['final_param_sha256']:
        raise ValueError('F3 trajectory is truncated')
    if args.out.exists():
        raise FileExistsError(args.out)
    save_file(model.state_dict(), args.out)
    print(json.dumps({'seed': seed, 'steps': steps, 'tensor_sha256': found}), flush=True)


if __name__ == '__main__':
    main()
