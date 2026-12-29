# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Entry point of one pipeline stage process: python -m heron.stage_main."""
from __future__ import annotations

import logging
import signal
import sys

from .config import ConfigError, StageConfig

LOG = logging.getLogger("heron.stage")


def _install_signal_handlers() -> None:
    def terminate(signum, frame):
        LOG.warning("received signal %d, exiting", signum)
        sys.exit(128 + signum)
    signal.signal(signal.SIGTERM, terminate)


def run(cfg: StageConfig) -> int:
    from heron_workload import runtime
    lock = runtime.configure(cfg.runtime_lock)

    import torch
    from heron_workload.audit import Audit
    from heron_workload.corpus import Corpus, file_sha256
    from heron_workload.model import build_stage, components
    from heron_workload.sampling import CanonicalFeed

    from . import comm
    from .beacon import Beacon
    from .checkpoint import StageCheckpointer
    from .engine import PipelineEngine
    from .evaluation import PipelineEvaluator
    from .microbatch import receive_shape
    from .telemetry import Telemetry

    spec = cfg.spec
    audit = Audit()
    audit.process_start()
    beacon = Beacon(cfg.beacon_dir, cfg.stage).open()
    rank, world_size, backend = comm.init_group(cfg)
    audit.group_ready(rank, world_size, backend)

    manifest_sha256 = file_sha256(cfg.dataset / "manifest.json")
    if manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise RuntimeError("dataset manifest differs from the runtime lock")
    corpus = Corpus(cfg.dataset) if cfg.owns_data else None
    feed = CanonicalFeed(corpus, spec.seed, spec.seq_len) if cfg.owns_data else None

    module = build_stage(spec.seed, cfg.stage)
    optimizer, scheduler = components(module, spec.max_steps)
    state = {"stage": cfg.stage, "module": module, "optimizer": optimizer, "scheduler": scheduler,
             "job": spec.codec_identity(), "dataset_manifest_sha256": manifest_sha256, "feed": feed}
    checkpointer = StageCheckpointer(cfg, state, audit)
    source_step, start = checkpointer.restore()
    audit.restore(source_step, start)

    link = comm.StageLink(cfg.stage, cfg.stages, receive_shape(spec.micro_batch_size, spec.seq_len),
                          spec.micro_batches)
    engine = PipelineEngine(cfg, module, optimizer, scheduler, link, audit, beacon, feed=feed, corpus=corpus)
    evaluator = PipelineEvaluator(cfg, module, link, audit, corpus=corpus)
    telemetry = Telemetry(cfg)
    LOG.info("stage %d attempt %s training steps %d..%d (micro-batches %d, seq_len %d, threads %d)",
             cfg.stage, cfg.attempt_id, start, spec.max_steps - 1, spec.micro_batches, spec.seq_len,
             torch.get_num_threads())

    for step in range(start, spec.max_steps):
        result = engine.train_step(step)
        if evaluator.due(step):
            evaluator.run(step)
        checkpointer.maybe_save(step, final=step + 1 == spec.max_steps)
        telemetry.step(result)
        if cfg.is_last and result.loss is not None and step % 10 == 0:
            LOG.info("step %d loss %.5f lr %.3e", step, result.loss.item(), result.lr)

    audit.process_end(spec.max_steps)
    beacon.close()
    comm.shutdown()
    return 0


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    _install_signal_handlers()
    try:
        cfg = StageConfig.from_environ()
    except ConfigError as exc:
        LOG.error("%s", exc)
        return 2
    return run(cfg)


if __name__ == "__main__":
    sys.exit(main())
