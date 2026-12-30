# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The Prometheus text exposition of the jobs."""
from osprey_format.layout import BLOCK, layout, ownership

TYPES = dict(train_step="gauge", train_loss="gauge", train_tokens_total="counter", world_size="gauge",
             optimizer_state_bytes="gauge", checkpoint_last_committed_step="gauge",
             checkpoint_commits_total="counter", checkpoint_rejected_total="counter",
             checkpoint_bytes_total="counter", checkpoint_save_seconds="histogram", reshard_total="counter")
REASONS = ("uncommitted", "invalid_manifest", "layout_mismatch", "job_state_invalid", "shard_missing",
           "shard_size_mismatch", "shard_checksum_mismatch", "shard_header_invalid", "unsupported_encoding",
           "block_checksum_mismatch")
BUCKETS = ("0.5", "1", "2", "5", "10", "30", "60", "120", "+Inf")


def exposition(jobs):
    """Needs Platform.changed, so that the values of one scrape belong together."""
    lines = [f"# TYPE osprey_{name} {kind}" for name, kind in TYPES.items()]
    for job in jobs:
        if job.attempt:
            for name, value, labels in series(job):
                text = ",".join(f'{key}="{label}"' for key, label in {"job": job.id, **labels}.items())
                lines.append(f"osprey_{name}{{{text}}} {value!r}")
    return "\n".join(lines) + "\n"


def series(job):
    """(name, value, labels) of every series of a job that has started an attempt."""
    # Until the attempt has completed a step of its own, job.step is the one it resumed from.
    yield "train_step", -1 if job.step == job.attempt["resume_step"] else job.step, {}
    yield "train_loss", job.loss, {}
    yield "train_tokens_total", job.tokens, {}
    yield "world_size", job.world, {}
    blocks = layout(job.spec["model"]["memory_log2_rows"])["num_blocks"]
    for rank in range(job.world):
        first, end = ownership(blocks, job.world, rank)
        yield "optimizer_state_bytes", (end - first) * BLOCK * 8, {"rank": rank}
    yield "checkpoint_last_committed_step", max(job.catalog, default=-1), {}
    yield "checkpoint_commits_total", len(job.save_seconds), {}
    yield "checkpoint_bytes_total", job.saved_bytes, {}
    yield "reshard_total", job.reshards, {}
    for reason in REASONS:
        yield "checkpoint_rejected_total", job.rejections[reason], {"reason": reason}
    for bound in BUCKETS:
        within = sum(seconds <= float(bound) for seconds in job.save_seconds)
        yield "checkpoint_save_seconds_bucket", within, {"le": bound}
    yield "checkpoint_save_seconds_sum", sum(job.save_seconds), {}
    yield "checkpoint_save_seconds_count", len(job.save_seconds), {}
