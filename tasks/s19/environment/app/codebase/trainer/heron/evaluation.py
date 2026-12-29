# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Forward-only evaluation pass through the pipeline."""
from __future__ import annotations

import logging

import torch

from heron_workload.model import eval_generator
from heron_workload.sampling import eval_ids

LOG = logging.getLogger("heron.evaluation")

EVAL_EVERY = 50


class PipelineEvaluator:
    def __init__(self, cfg, module, link, audit, corpus=None):
        self.cfg = cfg
        self.module = module
        self.link = link
        self.audit = audit
        self.corpus = corpus
        # stage 0 needs the inputs and stage 3 the targets; both draw the same IDs
        self.generator = eval_generator(cfg.spec.seed) if cfg.owns_data else None

    def due(self, step: int) -> bool:
        return (step + 1) % EVAL_EVERY == 0 or step + 1 == self.cfg.spec.max_steps

    def run(self, step: int):
        seq_len = self.cfg.spec.seq_len
        ids = eval_ids(self.generator, self.corpus, seq_len) if self.cfg.owns_data else None
        loss = None
        self.module.eval()
        try:
            with torch.no_grad():
                if self.cfg.is_first:
                    inputs, _ = self.corpus.batch(ids, "eval", seq_len)
                else:
                    inputs = self.link.recv_eval(seq_len)
                if self.cfg.is_last:
                    _, targets = self.corpus.batch(ids, "eval", seq_len)
                    loss = self.module(inputs, targets)
                else:
                    self.link.send_eval(self.module(inputs))
        finally:
            self.module.train()
        self.audit.eval_end(step, loss, ids)
        if loss is not None:
            LOG.info("step %d eval loss %.5f", step, loss.item())
        return loss
