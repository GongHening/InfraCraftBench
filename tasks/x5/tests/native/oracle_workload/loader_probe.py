#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable API conformance probe; no optimizer training or scoring verdicts."""
import hashlib
import json
import os
from pathlib import Path
import torch
import idtrain
from corpus import Corpus


def main():
    ctx = idtrain.init()
    corpus = Corpus('/datasets/corpus-v1')
    n = corpus.train_samples
    # Exercise initial data, both sides of two epoch boundaries, and cursor restore.
    positions = [0, max(0, (n // 32 - 1) * 32), (n // 32) * 32,
                 (n // 32 + 1) * 32, (2 * n // 32) * 32]
    loader = idtrain.data_loader('corpus-v1', 128, 4)
    for cursor in positions:
        state = loader.state_dict()
        state.update(cursor=cursor, microbatch_cursor=0)
        loader.load_state_dict(state)
        for accumulation in range(ctx.grad_accum):
            ids, x, y = loader.next_batch()
            output = {'rank': ctx.rank, 'world_size': ctx.world_size, 'cursor': cursor,
                      'accumulation': accumulation, 'sample_ids': ids, 'next_state': loader.state_dict()}
            for key, tensor in (('x', x), ('y', y)):
                output[key + '_dtype'] = str(tensor.dtype)
                output[key + '_shape'] = list(tensor.shape)
                output[key + '_sha256'] = hashlib.sha256(tensor.contiguous().view(torch.uint8).numpy().tobytes()).hexdigest()
            print(json.dumps(output, sort_keys=True), flush=True)


if __name__ == '__main__':
    main()
