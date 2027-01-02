"""Two short recovery trials on the probe deployment: ranks that lose each other, and no intact checkpoint left."""
from __future__ import annotations

import json
import time
from urllib.parse import quote

from .multinode_checkpoints import checkpoint_root, file_digest
from .multinode_faults import Partition, Site, flip_byte
from .multinode_probe import TRAINCTL, job_identity, stage_input
from .multinode_queries import http_all
from .multinode_training import RecoveryEvents


def cohorts(audit, job, after_ns):
    """Return the ranks and records of every attempt that was launched after the given time."""
    with audit.lock:
        workers = [dict(row) for row in audit.attempts.values()
                   if row["job_id"] == job and row["start_ns"] > after_ns]
        started = {row["attempt_id"] for row in workers}
        return workers, [row for row in audit.rows if row["record"]["job_id"] == job
                         and row["record"]["attempt_id"] in started]


def wait_restored(audit, job, world, after_ns, seconds):
    """Wait until every rank of one new attempt has completed a step, or until the time is over."""
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        _, rows = cohorts(audit, job, after_ns)
        ranks = {}
        for row in rows:
            if row["record"]["event"] == "step_end":
                ranks.setdefault(row["record"]["attempt_id"], set()).add(row["record"]["rank"])
        if any(len(group) == world for group in ranks.values()):
            return
        time.sleep(.1)


def recovery_trials(nodes, audit, storage, network, origin, out, plan, trials):
    """Fill trials with the observations of both. What is missing after an error was not observed."""
    controller, spec, fault = nodes["controller"], plan["job"], plan["fault"]
    submitted = controller.command(TRAINCTL, "submit", stage_input(controller, "recovery-trials.job",
                                                                   json.dumps(spec)), "--json")
    job = job_identity(submitted)
    path = "/api/v1/jobs/" + quote(job, safe="")
    trials.update(config=spec, job_id=job)
    deadline = time.monotonic() + plan["trigger_seconds"]
    cut = Partition(plan, [fault], job, Site(network, nodes, audit, storage, out, origin), out / "partition.json",
                    plan["trigger_seconds"])
    with RecoveryEvents(origin, job, audit) as views:
        cut.run()
        if cut.failure:
            raise RuntimeError(f"the peer connections of the trial job were not cut: {cut.failure}") from cut.failure
        delivered, = cut.results
        at_ns = delivered["at_ns"]
        remaining = min(deadline - time.monotonic(), 95 - (time.monotonic_ns() - at_ns) / 1e9)
        wait_restored(audit, job, spec["world_size"], at_ns, remaining)
        workers, rows = cohorts(audit, job, at_ns)
        with audit.lock:
            old = [dict(row) for row in audit.attempts.values() if row["job_id"] == job
                   and row["attempt_id"] == delivered["attempt_id"]]
        trials["partition"] = {"fault": delivered, "old_workers": old, "attempts": workers, "rows": rows,
                               "recovery_event_views": views.snapshot(), "events": http_all(origin, path, "events")}

        cancelled = controller.command(TRAINCTL, "cancel", job, "--json", timeout=30)
        if cancelled["exit_code"] != 0:
            raise RuntimeError("the trial job could not be cancelled: " + cancelled["stderr"][-400:])
        root = checkpoint_root(storage.data, job)
        mutated = []
        committed = [item for item in root.iterdir() if item.name.isdecimal() and item.is_dir() and not item.is_symlink()]
        for directory in sorted(committed, key=lambda item: int(item.name)):
            shard = directory / "optim.safetensors"
            before = file_digest(shard)
            flip_byte(shard)
            mutated.append({"step": int(directory.name), "before_sha256": before, "after_sha256": file_digest(shard)})
        resumed = controller.command(TRAINCTL, "resume", job, "--json", timeout=30)
        wait_restored(audit, job, spec["world_size"], resumed["at_ns"], deadline - time.monotonic())
        workers, rows = cohorts(audit, job, resumed["at_ns"])
        trials["reset"] = {"mutations": mutated, "resume": resumed, "attempts": workers, "rows": rows,
                           "recovery_event_views": views.snapshot(), "events": http_all(origin, path, "events")}
        controller.command(TRAINCTL, "cancel", job, "--json", timeout=30)
