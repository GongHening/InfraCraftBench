# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Entry point of one pipeline stage process: python -m heron.stage_main."""
from __future__ import annotations

import logging
import signal
import sys

from .config import ConfigError, StageConfig
from .errors import PEER_LOST, PeerLost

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
    from heron_workload.sampling import CanonicalFeed, microbatch_sizes

    from . import comm
    from .beacon import Beacon
    from .checkpoint import StageCheckpointer
    from .engine import PipelineEngine
    from .evaluation import PipelineEvaluator
    from .local_recovery import LocalRecovery
    from .telemetry import Telemetry

    spec = cfg.spec
    audit = Audit()
    audit.process_start()
    beacon = Beacon(cfg.beacon_dir, cfg.stage).open()
    recovery = LocalRecovery(cfg) if spec.recovery_mode == "local_stage" else None

    def join_group(reform):
        beacon.phase("rendezvous")
        if reform:
            comm.shutdown()
            replay, port = recovery.rejoin()
        else:
            replay, port = None, None
        audit.group_ready(*comm.init_group(cfg, port))
        beacon.progress()
        return replay

    replay = join_group(recovery is not None and recovery.replacement)

    manifest_sha256 = file_sha256(cfg.dataset / "manifest.json")
    if manifest_sha256 != lock["dataset_manifest_sha256"]:
        raise RuntimeError("dataset manifest differs from the runtime lock")
    corpus = Corpus(cfg.dataset) if cfg.owns_data else None
    feed = CanonicalFeed(corpus, spec.seed, spec.seq_len) if cfg.owns_data else None

    module = build_stage(spec.seed, cfg.stage)
    optimizer, scheduler = components(module, spec.max_steps)
    state = {"stage": cfg.stage, "module": module, "optimizer": optimizer, "scheduler": scheduler,
             "job": spec.codec_identity(), "dataset_manifest_sha256": manifest_sha256, "feed": feed}
    link = comm.StageLink(cfg.stage, cfg.stages, microbatch_sizes(spec.micro_batches), spec.seq_len)
    evaluator = PipelineEvaluator(cfg, module, link, audit, corpus=corpus)
    state["eval_generator"] = evaluator.generator
    checkpointer = StageCheckpointer(cfg, state, audit)
    engine = PipelineEngine(cfg, module, optimizer, scheduler, link, audit, beacon, feed=feed)
    if replay is None:
        source_step, start = checkpointer.restore()
        if recovery is not None and 0 < start < spec.max_steps:
            recovery.save(state, start - 1, engine)
    else:
        source_step, start = recovery.restore(state, replay, engine)
        beacon.mark_step(start - 1)
    audit.restore(source_step, start)
    if recovery is not None:
        recovery.restored(start)

    telemetry = Telemetry(cfg)
    LOG.info("stage %d attempt %s training steps %d..%d (micro-batches %d, seq_len %d, threads %d)",
             cfg.stage, cfg.attempt_id, start, spec.max_steps - 1, spec.micro_batches, spec.seq_len,
             torch.get_num_threads())

    step = start
    while step < spec.max_steps:
        if recovery is None:
            result = engine.train_step(step)
        else:
            result = engine.train_step(step, before_update=recovery.drained)
        if recovery is not None and not recovery.commit(step):
            # No old traffic is outstanding. Retain the main thread, model,
            # optimizer, feed, evaluation generator and audit connection.
            replay = join_group(True)
            if replay != step:
                raise RuntimeError("controller selected a different interrupted step")
            source_step, step = recovery.restore(state, replay, engine)
            audit.restore(source_step, step)
            recovery.restored(step)
            beacon.mark_step(step - 1)
            continue

        if recovery is not None:
            beacon.mark_step(step)
        if evaluator.due(step):
            beacon.phase("eval")
            evaluator.run(step)
        beacon.phase("checkpoint")
        final = step + 1 == spec.max_steps
        checkpointer.maybe_save(step, final=final)
        if recovery is not None and not final:
            recovery.save(state, step, engine)
        telemetry.step(result)
        if cfg.is_last and result.loss is not None and step % 10 == 0:
            LOG.info("step %d loss %.5f lr %.3e", step, result.loss.item(), result.lr)

        step += 1

    if recovery is not None:
        recovery.close()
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
    try:
        return run(cfg)
    except PeerLost as exc:
        LOG.error("another stage went away: %s", exc)
        return PEER_LOST


if __name__ == "__main__":
    sys.exit(main())
