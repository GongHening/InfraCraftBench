"""Trajectory predicates: order, mixture, exactly-once, loader state, numerical replay."""
from __future__ import annotations

from collections import Counter, defaultdict
import json

import measure
from common import Failure, Missing, canonical, needed, require, sha256_hex
from safetensors_reader import file_digest

TRAINING_300 = ["clean", "restart", "rescale", "worker-kill", "worker-slow", "coord-restart", "fallback",
                "transport", "starvation"]
W4_300 = [k for k in TRAINING_300 if k != "rescale"]
WINDOW, TOLERANCE = 1024, 2
FAULT_WINDOWS = {"worker-kill": ("kill_worker", "start_workers"), "worker-slow": ("throttle", "unthrottle"),
                 "fallback": ("freeze", "thaw")}


class Run:
    """One training case reduced to attempts and its final trajectory."""

    def __init__(self, ctx, kind: str, seed: int):
        self.ctx, self.kind, self.seed = ctx, kind, seed
        self.case = ctx.case(kind, seed)
        self.spec = ctx.spec(self.case)
        self.job = self.spec["job"]
        self.max_steps = self.job["max_steps"]
        self.attempts = measure.attempts(self.case.stream("audit"), self.job["name"])
        needed(self.attempts, f"{self.case.id}: no audited trainer attempts")
        self.final = measure.final_trajectory(self.attempts, self.max_steps)
        self.mixture = self.job["data"]["mixture"]
        if kind == "revision":
            self.reference = ctx.revision_order(self.job)
            self.stream = self.reference.stream(32 * self.max_steps)
        else:
            self.reference = ctx.reference(seed, self.mixture)
            self.stream = ctx.stream(seed, self.mixture, 32 * self.max_steps)

    def ordered_attempts(self) -> list[measure.Attempt]:
        return sorted(self.attempts.values(), key=lambda a: a.started_ns)

    def expected(self, step: int, world_size: int, rank: int, accumulation: int) -> list[int]:
        j = accumulation * world_size + rank
        start = 32 * step + 4 * j
        return self.stream[start:start + 4]

    def check_step(self, attempt: measure.Attempt, step: int) -> None:
        world = attempt.world_size
        for rank in range(world):
            for accumulation in range(8 // world):
                record = attempt.batches.get((step, rank, accumulation))
                require(record is not None, f"{self.case.id}: attempt {attempt.id} step {step} rank {rank} "
                                            f"accumulation {accumulation} has no audited batch")
                want = self.expected(step, world, rank, accumulation)
                require(record["sids"] == want, f"{self.case.id}: step {step} rank {rank} acc {accumulation} "
                                                f"(W={world}) got sids {record['sids']}, reference {want}")
                digest = (self.reference.digest(32 * step + 4 * (accumulation * world + rank))
                          if self.kind == "revision" else self.ctx.tokens_digest(want))
                require(record["tokens_sha256"] == digest,
                        f"{self.case.id}: step {step} rank {rank} acc {accumulation}: token bytes differ from "
                        f"the reference packing of {want}")

    def check_exact(self) -> int:
        for step, attempt in sorted(self.final.items()):
            self.check_step(attempt, step)
        return len(self.final)

    def positions(self) -> list[int]:
        """Sample id consumed at every global position by the final trajectory."""
        result = [None] * (32 * self.max_steps)
        for step, attempt in self.final.items():
            world = attempt.world_size
            for rank in range(world):
                for accumulation in range(8 // world):
                    record = attempt.batches.get((step, rank, accumulation))
                    require(record is not None, f"{self.case.id}: missing batch at step {step}")
                    j = accumulation * world + rank
                    start = 32 * step + 4 * j
                    result[start:start + 4] = record["sids"]
        return result

    def lifecycle(self, kind: str) -> list[dict]:
        return [row for row in self.case.stream("lifecycle") if row["kind"] == kind]

    def commits(self) -> list[dict]:
        return [row for row in self.case.stream("commits") if row["job"] == self.job["name"] and row["step"] is not None]

    def check_resume_points(self) -> None:
        commits = self.commits()
        damages = [row["at_ns"] for row in self.lifecycle("checkpoint_damaged")]
        for attempt in self.ordered_attempts():
            resumed = attempt.resumed_from_step
            # Damage hits every checkpoint of a stopped job. Only commits after it are usable.
            damaged = max((at for at in damages if at < attempt.started_ns), default=0)
            durable = [c["step"] for c in commits if damaged < c["at_ns"] < attempt.started_ns]
            latest = max(durable) if durable else None
            require(resumed == latest, f"{self.case.id}: attempt {attempt.id} resumed from {resumed}, latest durable "
                                       f"commit before its launch was {latest}")
            start = 0 if resumed is None else resumed + 1
            for rank, record in attempt.starts.items():
                require(record["position"] == 32 * start, f"{self.case.id}: attempt {attempt.id} rank {rank} "
                                                          f"starts at position {record['position']}, expected {32 * start}")


def window_violations(sources: list[int], phases, names_count: int, start: int, end: int) -> list[str]:
    problems = []
    for index, (phase_start, weights) in enumerate(phases):
        phase_end = phases[index + 1][0] if index + 1 < len(phases) else end
        lo, hi = max(phase_start, start), min(phase_end, end)
        if hi - lo < WINDOW:
            continue
        total = sum(weights)
        counts = Counter(sources[lo:lo + WINDOW])
        for p in range(lo, hi - WINDOW + 1):
            if p > lo:
                counts[sources[p - 1]] -= 1
                counts[sources[p + WINDOW - 1]] += 1
            for i in range(names_count):
                expected = WINDOW * weights[i] / total
                if abs(counts[i] - expected) > TOLERANCE:
                    problems.append(f"window [{p}, {p + WINDOW}) source {i}: {counts[i]} vs {expected:.1f}")
                    if len(problems) > 5:
                        return problems
    return problems


# ----------------------------------------------------------------------------- predicates
def order_clean(ctx, seed):
    run = Run(ctx, "clean", seed)
    require(len(run.attempts) == 1, f"healthy run restarted: attempts {sorted(run.attempts)}")
    steps = run.check_exact()
    return f"{steps} steps, every micro-batch equals the reference sids and token bytes"


def mixture_windows(ctx, seed):
    checked = []
    for kind in TRAINING_300:
        run = Run(ctx, kind, seed)
        names = len(run.reference.names)
        reference_sources = [sid >> 48 for sid in run.stream]
        bad_reference = window_violations(reference_sources, run.reference.phases, names, 0, len(run.stream))
        if bad_reference:
            raise RuntimeError("reference violates the mixture tolerance: " + bad_reference[0])
        observed = run.positions()
        require(all(sid is not None for sid in observed), f"{run.case.id}: unconsumed positions")
        problems = window_violations([sid >> 48 for sid in observed], run.reference.phases, names, 0, len(observed))
        require(not problems, f"{run.case.id}: mixture drift: " + "; ".join(problems))
        checked.append(run.case.id)
    return "mixture windows within tolerance in " + ", ".join(checked)


def mixture_under_faults(ctx, seed):
    details = []
    for kind, (start_kind, end_kind) in FAULT_WINDOWS.items():
        run = Run(ctx, kind, seed)
        starts, ends = run.lifecycle(start_kind), run.lifecycle(end_kind)
        needed(starts, f"{run.case.id}: no {start_kind} fault recorded")
        t0 = starts[0]["at_ns"]
        t1 = ends[0]["at_ns"] if ends else t0 + 120 * measure.NS
        steps = [s for s, a in run.final.items() if t0 <= a.step_begin_ns(s) <= t1]
        needed(steps, f"{run.case.id}: no final-trajectory step inside the fault window")
        for step in steps:
            run.check_step(run.final[step], step)
        observed = Counter(run.stream[p] >> 48 for s in steps for p in range(32 * s, 32 * s + 32))
        details.append(f"{run.case.id}: {len(steps)} steps in window, sources {dict(sorted(observed.items()))}")
    return "; ".join(details)


def checkpoint_steps(run: Run) -> list[int]:
    interval = run.job["checkpoint"]["interval_steps"]
    return sorted({*range(interval - 1, run.max_steps, interval), run.max_steps - 1})


def _scheduled_commits(run: Run) -> list[dict]:
    """All ordinary jobs must publish each due step once, including those later retired."""
    commits = run.commits()
    if run.kind == "checkpoint":
        # Storage damage requires repeated commits. damaged_checkpoints checks their order and identity.
        return commits
    expected = checkpoint_steps(run)
    observed = sorted(c["step"] for c in commits)
    require(len(observed) == len(set(observed)) and set(observed) <= set(expected),
            f"{run.case.id}: repeated or unexpected checkpoint steps {observed}, expected {expected}")
    missing = sorted(set(expected) - set(observed))
    if missing:
        retired = {r["detail"]["step"] for r in run.lifecycle("checkpoint_retired")}
        raise Missing(f"{run.case.id}: checkpoint evidence missing, never observed {sorted(set(missing) - retired)}, "
                      f"retired during capture {sorted(set(missing) & retired)}")
    return commits


def _retained(run: Run) -> None:
    """The finished job keeps its newest keep_last checkpoints and no other checkpoint directory."""
    listing = run.lifecycle("job_directory")
    needed(listing, f"{run.case.id}: job directory not listed")
    directories = listing[-1]["detail"]["directories"]
    files = {"model.safetensors", "optim.safetensors", "extra.json", "manifest.json"}
    keep = run.job["checkpoint"]["keep_last"]
    saved = checkpoint_steps(run)[-keep:]
    # Only a directory with checkpoint files is an outdated or abandoned checkpoint.
    found = {name for name, names in directories.items() if files & set(names) or name.isdecimal()}
    require(found == {str(step) for step in saved},
            f"{run.case.id}: checkpoint directories {sorted(found)}, keep_last={keep} retains {saved}")
    for step in saved:
        require(set(directories[str(step)]) == files, f"{run.case.id}: checkpoint {step} holds {directories[str(step)]}")


def _recomputed(run: Run) -> int:
    """Compare every step that a later attempt computed again at the same world size. Returns their number."""
    recomputed = 0
    ordered = run.ordered_attempts()
    for index, later in enumerate(ordered):
        for earlier in ordered[:index]:
            if earlier.world_size != later.world_size:
                continue
            for step in set(earlier.complete_steps()) & set(later.complete_steps()):
                recomputed += 1
                for rank in range(later.world_size):
                    for accumulation in range(8 // later.world_size):
                        a = earlier.batches.get((step, rank, accumulation))
                        b = later.batches.get((step, rank, accumulation))
                        require(a is not None and b is not None, f"step {step} rank {rank}: batch record missing")
                        require((a["sids"], a["tokens_sha256"]) == (b["sids"], b["tokens_sha256"]),
                                f"step {step} rank {rank}: recomputation saw different samples")
                    require(earlier.ends[(step, rank)]["loss_hex"] == later.ends[(step, rank)]["loss_hex"],
                            f"step {step} rank {rank}: recomputed loss bits differ")
    needed(recomputed, f"{run.case.id}: kills did not force any recomputation")
    return recomputed


def exactly_once_restart(ctx, seed):
    run = Run(ctx, "restart", seed)
    needed(run.lifecycle("kill_all") and run.lifecycle("kill_rank"), f"{run.case.id}: planned kills not recorded")
    require(len(run.attempts) >= 3, f"{run.case.id}: expected three attempts, saw {len(run.attempts)}")
    run.check_resume_points()
    run.check_exact()
    recomputed = _recomputed(run)
    _retained(run)
    return (f"{len(run.attempts)} attempts, {recomputed} recomputed steps identical, final trajectory exact, "
            f"newest checkpoints retained")


def _committed_state(run: Run, commit: dict) -> tuple[str, str]:
    """Tensor digests of a captured checkpoint whose manifest describes its files."""
    directory, step = run.ctx.need_bundle().path(commit["artifact"]), commit["step"]
    manifest = json.loads((directory / "manifest.json").read_text())
    # Each attempt's final directory scan precedes the next launch. A damaged
    # step may be committed twice, so the final trajectory cannot identify its first writer.
    writer = next((a for a in reversed(run.ordered_attempts()) if a.started_ns <= commit["at_ns"]), None)
    require(writer is not None and isinstance(manifest, dict)
            and manifest.get("format") == "s20-checkpoint-v1" and manifest.get("attempt_id") == writer.id
            and manifest.get("job") == run.job["name"] and type(manifest.get("step")) is int
            and manifest["step"] == step and type(manifest.get("world_size")) is int
            and manifest["world_size"] == writer.world_size,
            f"{run.case.id}: checkpoint {step} has an invalid manifest or names the wrong attempt")
    files = []
    for name in ("extra.json", "model.safetensors", "optim.safetensors"):
        data = (directory / name).read_bytes()
        files.append({"path": name, "sha256": sha256_hex(data), "bytes": len(data)})
    listed = manifest.get("files")
    require(isinstance(listed, list) and sorted(map(canonical, listed)) == sorted(map(canonical, files)),
            f"{run.case.id}: the manifest of checkpoint {step} does not describe its files")
    return file_digest(directory / "model.safetensors"), file_digest(directory / "optim.safetensors")


def damaged_checkpoints(ctx, seed):
    """All checkpoints of the first attempt are damaged. None of them may be restored, counted or kept."""
    run = Run(ctx, "checkpoint", seed)
    attempts = run.ordered_attempts()
    needed(len(run.lifecycle("kill_all")) == 2 and len(attempts) == 3, f"{run.case.id}: planned kills not recorded")
    damaged = {row["detail"]["step"]: row["at_ns"] for row in run.lifecycle("checkpoint_damaged")}
    require(damaged, f"{run.case.id}: the first attempt was stopped without a checkpoint directory")
    interval = run.job["checkpoint"]["interval_steps"]
    due = [step for step in attempts[1].complete_steps()[:-1] if (step + 1) % interval == 0]
    needed(due, f"{run.case.id}: the second attempt was stopped before its first checkpoint")
    resumed = attempts[2].resumed_from_step
    require(resumed is not None and resumed >= due[-1],
            f"{run.case.id}: the last attempt resumed from {resumed}, the second one had committed step {due[-1]}")
    run.check_resume_points()
    run.check_exact()
    recomputed = _recomputed(run)
    captured = defaultdict(list)
    for commit in run.commits():
        captured[commit["step"]].append((commit["at_ns"], _committed_state(run, commit)))
    for step, at in sorted(damaged.items()):
        require(any(committed > at for committed, _ in captured[step]),
                f"{run.case.id}: step {step} was not committed again after its checkpoint was damaged")
    for step, rows in captured.items():
        require(len({state for _, state in rows}) == 1, f"{run.case.id}: commits of step {step} differ")
    check_states(ctx, seed, ["checkpoint"])
    _retained(run)
    return (f"damaged checkpoints {sorted(damaged)} neither restored nor counted, resumed from {resumed}, "
            f"{recomputed} recomputed steps identical, trajectory and retained checkpoints exact")


def exactly_once_rescale(ctx, seed):
    run = Run(ctx, "rescale", seed)
    sizes = [a.world_size for a in run.ordered_attempts()]
    needed(len(sizes) >= 4, f"{run.case.id}: rescale segments not executed ({sizes})")
    require(sizes[:4] == [4, 2, 1, 4], f"{run.case.id}: unexpected world-size sequence {sizes}")
    needed(run.lifecycle("stop_workers") and run.lifecycle("start_workers"), "worker-count changes not recorded")
    run.check_resume_points()
    run.check_exact()
    used = sorted({run.final[s].world_size for s in run.final})
    return f"world sizes {sizes}; final trajectory exact under W {used}"


def loader_state(ctx, seed):
    return check_states(ctx, seed, TRAINING_300 + ["coord-plan"])


def check_states(ctx, seed, kinds):
    checked_steps, checked_commits = 0, 0
    for kind in kinds:
        run = Run(ctx, kind, seed)
        for attempt in run.ordered_attempts():
            world = attempt.world_size
            start = 0 if attempt.resumed_from_step is None else attempt.resumed_from_step + 1
            for rank, record in attempt.starts.items():
                want = run.reference.fast_state(32 * start, rank, world, run.max_steps)
                require(record["loader_state_sha256"] == sha256_hex(canonical(want)),
                        f"{run.case.id}: attempt {attempt.id} rank {rank} restored state differs from reference")
            for (step, rank), record in attempt.ends.items():
                want = run.reference.fast_state(32 * (step + 1), rank, world, run.max_steps)
                require(record["loader_state_sha256"] == sha256_hex(canonical(want)),
                        f"{run.case.id}: state_dict after step {step} rank {rank} (W={world}) differs from "
                        f"reference {want['format']}")
                checked_steps += 1
        for commit in _scheduled_commits(run):
            directory = ctx.need_bundle().path(commit["artifact"])
            extra = json.loads((directory / "extra.json").read_text())
            manifest = json.loads((directory / "manifest.json").read_text())
            world = extra.get("world_size")
            require(type(world) is int and world == run.final[commit["step"]].world_size
                    and manifest.get("world_size") == world and len(extra.get("rank_states", [])) == world,
                    f"{run.case.id}: checkpoint {commit['step']} world size/rank states inconsistent")
            for rank in range(world):
                want = run.reference.fast_state(32 * (commit["step"] + 1), rank, world, run.max_steps)
                got = extra["rank_states"][rank].get("loader")
                require(canonical(got) == canonical(want),
                        f"{run.case.id}: checkpoint {commit['step']} rank {rank} loader state differs "
                        f"from reference (position {got.get('position') if isinstance(got, dict) else got})")
            checked_commits += 1
    needed(checked_commits, "no committed checkpoint captured")
    return f"{checked_steps} step-boundary states and {checked_commits} committed checkpoints equal the reference"


def _compare_rank(run, row, rank, got):
    step = row["step"]
    want = next((r for r in row["ranks"] if r["rank"] == rank), None)
    needed(want is not None, f"replay lacks rank {rank} at step {step}")
    for field in ("loss_hex", "loss_global_hex", "lr_hex", "sample_digest"):
        require(got.get(field) == want[field], f"{run.case.id}: step {step} rank {rank} {field} "
                                              f"{got.get(field)} != replay {want[field]}")
    if rank == 0 or (step + 1) % 10 == 0 or "param_sha256" in got:
        require(got.get("param_sha256") == row["param_sha256"],
                f"{run.case.id}: step {step} rank {rank} parameters differ from replay")


def _compare_numerics(run: Run, reference_rows: dict, label: str) -> int:
    compared = 0
    for step, attempt in sorted(run.final.items()):
        row = reference_rows.get((step, attempt.world_size))
        needed(row is not None, f"replay {label} lacks step {step} at W={attempt.world_size}")
        for rank in range(attempt.world_size):
            _compare_rank(run, row, rank, attempt.ends[(step, rank)])
        if step in attempt.evals:
            require(row.get("eval") is not None and attempt.evals[step]["loss_hex"] == row["eval"]["loss_hex"]
                    and attempt.evals[step]["sample_digest"] == row["eval"]["sample_digest"],
                    f"{run.case.id}: evaluation after step {step} differs from replay")
        compared += 1
    return compared


def _compare_artifacts(ctx, run: Run, reference_rows: dict, final_digest: str | None) -> int:
    count = 0
    for commit in _scheduled_commits(run):
        row = reference_rows.get((commit["step"], commit["world_size"]))
        needed(row is not None and row.get("state"), f"replay lacks state at step {commit['step']}")
        directory = ctx.need_bundle().path(commit["artifact"])
        require(file_digest(directory / "model.safetensors") == row["state"]["model"],
                f"{run.case.id}: committed model at step {commit['step']} differs from replay")
        require(file_digest(directory / "optim.safetensors") == row["state"]["optimizer"],
                f"{run.case.id}: committed optimizer at step {commit['step']} differs from replay")
        count += 1
    finals = [r for r in run.case.stream("commits") if r["job"] == run.job["name"] and r["step"] is None]
    require(finals, f"{run.case.id}: final.safetensors was not produced")
    needed(final_digest is not None, "replay produced no final model digest")
    require(file_digest(ctx.need_bundle().path(finals[-1]["artifact"])) == final_digest,
            f"{run.case.id}: final.safetensors differs from replay")
    return count


def numerical_replay(ctx, seed):
    details = []
    for label, kinds in (("w4", W4_300), ("rescale", ["rescale"])):
        result = ctx.replay(seed, label)
        rows = {(row["step"], row["world_size"]): row for row in result["rows"]}
        for kind in kinds:
            run = Run(ctx, kind, seed)
            steps = _compare_numerics(run, rows, label)
            commits = _compare_artifacts(ctx, run, rows, result.get("final_model"))
            details.append(f"{run.case.id}: {steps} steps, {commits} checkpoints")
    return "bitwise equal to replay: " + "; ".join(details)


def replay_segments(ctx, seed) -> dict[str, dict]:
    """Replay plans derived from observed attempts (called by the grader before checks)."""
    plans = {}
    w4 = Run(ctx, "clean", seed)
    save = checkpoint_steps(w4)
    plans["w4"] = {"job": w4.job, "segments": [{"world_size": 4, "start_step": 0, "end_step": w4.max_steps - 1,
                                                 "restore": None, "save_steps": save}]}
    rescale = Run(ctx, "rescale", seed)
    segments = []
    ordered = rescale.ordered_attempts()
    for index, attempt in enumerate(ordered):
        start = 0 if attempt.resumed_from_step is None else attempt.resumed_from_step + 1
        later = [a for a in ordered[index + 1:]]
        end = (later[0].resumed_from_step if later else rescale.max_steps - 1)
        needed(end is not None and end >= start - 1, f"{rescale.case.id}: unusable attempt order")
        restore = None if attempt.resumed_from_step is None else attempt.resumed_from_step
        commit_steps = {c["step"] for c in rescale.commits() if start <= c["step"] <= end}
        segments.append({"world_size": attempt.world_size, "start_step": start, "end_step": end,
                         "restore": restore, "save_steps": sorted(commit_steps | {end})})
    plans["rescale"] = {"job": rescale.job, "segments": segments}
    stream = ctx.stream(seed, w4.mixture, 32 * w4.max_steps)
    for plan in plans.values():
        plan["stream"] = stream[:32 * plan["job"]["max_steps"]]
    return plans


def revision_segments(ctx, seed):
    """Keep the killed suffix in W4 replay, then restore the last W4 snapshot at W2."""
    run = Run(ctx, "revision", seed)
    run.check_resume_points()
    ordered = run.ordered_attempts()
    require([a.world_size for a in ordered] == [4, 2], "revision requires an observed W4 to W2 restart")
    first, second = ordered
    activation = run.job["data"]["revision"]["from_step"]
    restore = second.resumed_from_step
    require(restore == activation - 6, "restart missed the last pre-transition checkpoint")
    completed = first.complete_steps()
    # SIGKILL can land after just one rank audited the stop step. Keep that
    # step for the replay of the discarded suffix as well.
    last_w4 = max((step for step, _ in first.ends), default=-1)
    require(completed and last_w4 < restore + 25 and completed == list(range(completed[-1] + 1))
            and completed[-1] >= activation + 8 and last_w4 <= completed[-1] + 1,
            "W4 did not execute the transition before rollback")
    require(second.complete_steps() == list(range(restore + 1, run.max_steps)), "W2 replay has gaps")
    segments = []
    for world, start, end in ((4, 0, last_w4), (2, restore + 1, run.max_steps - 1)):
        saved = [s for s in range(start, end + 1)
                 if (s + 1) % run.job["checkpoint"]["interval_steps"] == 0 or s == run.max_steps - 1]
        segments.append(dict(world_size=world, start_step=start, end_step=end,
                             restore=None if world == 4 else restore, save_steps=saved))
    revised = ctx.revised_plan(seed)
    store = f"revision-{seed}.store"
    revised.write_store(ctx.out / store)
    flags = [row["plan_id"] == revised.plan_id for row in run.reference.details]
    return dict(job=run.job, segments=segments, stream=run.stream, revision_store=store,
                revised_positions=flags)
