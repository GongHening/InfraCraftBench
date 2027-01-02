"""Cross-stage checkpoint predicates (CKP): atomic publication, validation, completeness, retention."""
from __future__ import annotations

from collections import defaultdict
import re

import safetensors_lite
import schedule_model as model
from evidence import NS, Failure, Missing, beneath, need, require, sha256_file, sut
from plan import FAULT_KINDS

SHARD_FILES = ("extra.json", "model.safetensors", "optim.safetensors")
FLUSH_OPS = ("fsync", "fdatasync")
DAMAGE_REASONS = {"byte_flip": "checksum_mismatch", "truncation": "size_mismatch"}


def _shard_dirs(manifest):
    return [sut(shard, "dir", "manifest shard") for shard in sut(manifest, "shards", "manifest")]


def _by_path(e, case):
    grouped = defaultdict(list)
    for row in e.fs_events(case):
        grouped[need(row, "path")].append(row)
    return grouped


def _flushed(rows, before_ns, after_ns=None):
    return any(row.get("op") in FLUSH_OPS and row.get("result") == 0 and row["at_ns"] <= before_ns
               and (after_ns is None or row["at_ns"] >= after_ns) for row in rows)


def durable_order(e, case):
    """Every manifest was renamed into place after its shards were durable."""
    root, events, by_path = e.job_root(case), e.fs_events(case), _by_path(e, case)
    targets = re.compile(re.escape(root) + r"manifests/([0-9]{8})\.json")
    renamed = {}
    for row in events:
        match = targets.fullmatch(row.get("target") or "")
        if row.get("op") != "rename" or row.get("result") != 0 or not match:
            continue
        key = need(row, "attempt_id"), int(match[1])
        require(key not in renamed, f"{case['id']}: duplicate manifest publication {key}")
        renamed[key] = row
    for commit in e.publications(case):
        step, owner = commit["step"], need(commit, "writer_attempt_id")
        rename = renamed.pop((owner, step), None)
        require(rename and rename.get("pid") == need(commit, "writer_pid")
                and rename["at_ns"] == need(commit, "rename_ns"),
                f"{case['id']}: manifest {step} has no matching rename in {owner}")
        source = need(rename, "path")
        require(source == root + f"manifests/.tmp-{step:08d}-{owner}", f"{case['id']}: manifest {step} renamed from {source}")
        require(_flushed(by_path[source], rename["at_ns"]), f"{case['id']}: manifest {step} temp file not flushed")
        require(any(row.get("op") == "fsync" and row.get("result") == 0 and row.get("attempt_id") == owner
                    and row["at_ns"] >= rename["at_ns"] for row in by_path[root + "manifests"]),
                f"{case['id']}: manifests/ never fsynced after publishing step {step}")
        for directory in _shard_dirs(commit["manifest"]):
            stage_dir = root + directory
            attempt_dir = stage_dir.rsplit("/", 1)[0]
            step_dir = attempt_dir.rsplit("/", 1)[0]
            for name in SHARD_FILES:
                rows = by_path[stage_dir + "/" + name]
                writes = [row["at_ns"] for row in rows if row.get("op") == "write_close"]
                require(_flushed(rows, rename["at_ns"], max(writes) if writes else None),
                        f"{case['id']}: {directory}/{name} not durable before manifest {step}")
            for path in (stage_dir, attempt_dir, step_dir):
                require(_flushed(by_path[path], rename["at_ns"]),
                        f"{case['id']}: directory {path[len(root):]} not fsynced before manifest {step}")
            if any(row.get("op") == "mkdir" for row in by_path[step_dir]):
                require(_flushed(by_path[root + "shards"], rename["at_ns"]),
                        f"{case['id']}: shards/ not fsynced after creating {step_dir[len(root):]}")
    if renamed:
        raise Missing(f"{case['id']}: no archived copy for publications {list(renamed)}")


def publication(e, case):
    """Every manifest belongs to a cut that its attempt completed, and none that a finished job needs is missing."""
    spec = e.spec(case)
    scheduled = set(model.checkpoint_steps(spec["max_steps"], spec["checkpoint"]["interval_steps"]))
    completed = e.completed_steps(case)
    published = e.publications(case)
    state, _ = e.terminal(case)
    if state == "SUCCEEDED":
        # An interrupted cut may be recomputed by another attempt. A completed
        # job must still account for every scheduled checkpoint.
        steps = {row["step"] for row in published}
        require(steps == scheduled, f"{case['id']}: checkpoint schedule {sorted(steps)} != {sorted(scheduled)}")
    for commit in published:
        step = commit["step"]
        owner = commit["manifest"].get("attempt_id")
        done = completed.get((owner, step))
        require(step in scheduled and done is not None,
                f"{case['id']}: checkpoint {step} has no matching completed cut in {owner}")
        require(commit["rename_ns"] >= done, f"{case['id']}: checkpoint {step} in {owner} preceded its cut")
        e.measure("checkpoint_publish_s", commit["rename_ns"] - done)


def atomic_commit(e, seed):
    published = 0
    for case in e.cases(seed):
        durable_order(e, case)
        publication(e, case)
        published += len(e.publications(case))
    case = e.case(f"ckptrace-{seed}")
    hold = e.faults(case, "durability_hold")
    require(hold, f"{case['id']}: durability hold missing")
    held_attempt, held_step = need(hold[0], "attempt_id"), need(hold[0], "checkpoint_step")
    replacements = [row for row in e.publications(case) if row["step"] == held_step]
    for commit in replacements:
        manifest = commit["manifest"]
        require(manifest.get("attempt_id") != held_attempt
                and not any("/" + held_attempt + "/" in "/" + d + "/" for d in _shard_dirs(manifest)),
                f"{case['id']}: the interrupted checkpoint {held_step} of {held_attempt} was published")
        later = [row["start_ns"] for row in e.attempts(case) if row["start_ns"] > hold[0]["at_ns"]]
        require(later and commit["rename_ns"] > min(later),
                f"{case['id']}: checkpoint {held_step} published before the next attempt recomputed it")
    for view in need(case, "checkpoint_views"):
        body = view.get("body") if isinstance(view.get("body"), dict) else {}
        steps = [row.get("step") for row in body.get("checkpoints", []) if isinstance(row, dict)]
        if held_step in steps:
            require(replacements and replacements[0]["rename_ns"] <= view["at_ns"],
                    f"{case['id']}: interrupted checkpoint {held_step} listed")
    return f"{published} manifests published after durable shards; interrupted checkpoint never visible"


def manifests_exact(e, case):
    """Every manifest describes its job and lists the exact size and hash of each shard file."""
    spec = e.spec(case)
    for commit in e.publications(case):
        step = commit["step"]
        manifest = commit["manifest"]
        where = f"{case['id']}: manifest {step}"
        e.schemas.check("checkpoint-manifest.schema.json", manifest, f"{case['id']} manifest {step}")
        require(manifest["attempt_id"] == need(commit, "writer_attempt_id"), f"{where} writer attempt mismatch")
        require((manifest["job_id"], manifest["step"], manifest["next_step"]) == (case["job_id"], step, step + 1),
                f"{where} identity {manifest['job_id']}/{manifest['step']}")
        parameters = ("micro_batches", "seq_len", "seed", "max_steps", "schedule")
        require(all(manifest[name] == spec[name] for name in parameters), f"{where} job parameters differ from the job")
        require([shard["stage"] for shard in manifest["shards"]] == [0, 1, 2, 3], f"{where} shards not in stage order")
        for shard in manifest["shards"]:
            directory = shard["dir"]
            require(directory == f"shards/{step:08d}/{manifest['attempt_id']}/stage-{shard['stage']}",
                    f"{where} shard directory {directory}")
            require(sorted(item["name"] for item in shard["files"]) == list(SHARD_FILES),
                    f"{where} stage {shard['stage']} file set")
            for item in shard["files"]:
                copy = beneath(e.root, need(commit, "shards_copy") + "/" + directory + "/" + item["name"])
                require(copy.stat().st_size == item["bytes"] and sha256_file(copy) == item["sha256"],
                        f"{where} lists wrong size/hash for {directory}/{item['name']}")
    return len(e.publications(case))


def damaged_checkpoints(e, case):
    """The damaged checkpoints are reported once each and never loaded. Training resumes from the one below them."""
    *damage, kill = e.faults(case)
    published = {need(row, "step"): row for row in sorted(need(case, "commits"), key=lambda row: need(row, "rename_ns"))
                 if row["rename_ns"] <= kill["at_ns"]}
    damaged = {fault["checkpoint_step"]: fault for fault in damage}
    if max(published) != max(damaged):
        raise Missing(f"{case['id']}: checkpoint {max(published)} was published before the stage was killed")
    deserialized = [row for row in e.jsonl(case, "hooks_path") if row["kind"] == "tensor_deserialize"]
    for step, fault in damaged.items():
        original = e.copied_json(need(published[step], "manifest_copy"), f"{case['id']} manifest {step} before the damage")
        # Invalidating one shard rejects the entire generation, including the
        # intact tensors of the other ranks. A later rewrite has its own path.
        files = {e.job_root(case) + directory + "/" + name for directory in _shard_dirs(original)
                 for name in SHARD_FILES if name.endswith(".safetensors")}
        for row in deserialized:
            if need(row, "path") in files and row.get("clock_ns", row["at_ns"]) >= fault["at_ns"]:
                raise Failure(f"{case['id']}: {row['path']} of rejected checkpoint {step} was deserialized")
    details = [event.get("details") for event in e.final_events(case)
               if isinstance(event, dict) and event.get("type") == "checkpoint_rejected"]
    rejected = sorted((sut(row, "step", "checkpoint_rejected"), sut(row, "reason", "checkpoint_rejected"))
                      for row in details)
    expected = sorted((step, DAMAGE_REASONS[fault["kind"]]) for step, fault in damaged.items())
    require(rejected == expected, f"{case['id']}: rejected checkpoints {rejected}, expected {expected}")
    intact = max(set(published) - set(damaged))
    later = [row for row in e.attempts(case) if row["start_ns"] > kill["at_ns"]]
    require(later, f"{case['id']}: no attempt after the damage")
    sources = {row["source_step"] for row in e.restores(case, later[0]["attempt_id"])}
    require(sources == {intact}, f"{case['id']}: recovery restored {sources}, expected only {intact}")
    return f"damaged checkpoints {sorted(damaged)} rejected, {intact} restored"


def manifest_validation(e, seed):
    exact = sum(manifests_exact(e, case) for case in e.cases(seed))
    return f"{exact} manifests exact; " + damaged_checkpoints(e, e.case(f"corrupt-{seed}"))


def _explain_extra(extra, stage, step):
    if not isinstance(extra, dict) or extra.get("format") != "heron-stage-state-v2":
        return "extra.json is not heron-stage-state-v2"
    if extra.get("completed_step") != step or extra.get("stage") != stage:
        return f"extra.json describes stage {extra.get('stage')} step {extra.get('completed_step')}"
    if stage in (0, 3):
        if extra.get("data") is None:
            return "data cursor not saved"
        if extra["data"].get("cursor") != 32 * (step + 1):
            return f"data cursor {extra['data'].get('cursor')} != {32 * (step + 1)}"
        if extra.get("eval_rng_hex") is None:
            return "evaluation-generator state not saved"
        return "evaluation generator, optimizer or scheduler state differs from the reference"
    return "optimizer or scheduler state differs from the reference"


def states_exact(e, case):
    """Every shard holds the complete state of the reference after its step."""
    compared = 0
    reference = e.reference(case)["steps"]
    for commit in e.publications(case):
        step = commit["step"]
        for shard in sut(commit["manifest"], "shards", "manifest"):
            stage = sut(shard, "stage", "shard")
            base = need(commit, "shards_copy") + "/" + sut(shard, "dir", "shard") + "/"
            try:
                model_digest = safetensors_lite.file_digest(beneath(e.root, base + "model.safetensors"))
                optim_digest = safetensors_lite.file_digest(beneath(e.root, base + "optim.safetensors"))
                extra_digest, extra = safetensors_lite.extra_state(beneath(e.root, base + "extra.json"))
            except ValueError as error:
                raise Failure(f"{case['id']} step {step} stage {stage}: unreadable shard: {error}") from error
            want = reference[step]["stages"][stage]["state"]
            where = f"{case['id']} checkpoint {step} stage {stage}"
            require(model_digest == want["model"], f"{where}: parameters differ from the reference state")
            require(optim_digest == want["optimizer"], f"{where}: optimizer tensors differ from the reference")
            require(extra_digest == want["extra"], f"{where}: {_explain_extra(extra, stage, step)}")
            compared += 1
    return compared


def state_completeness(e, seed):
    compared = sum(states_exact(e, case) for case in e.cases(seed))
    return f"{compared} stage shards equal the reference state"


def _manifest_name(step):
    return "%08d.json" % step


def retained(e, case):
    """No inventory misses the newest checkpoint. The last one holds exactly the newest keep_last of them."""
    keep = e.spec(case)["checkpoint"]["keep_last"]
    # Replacing the manifest of a damaged step does not reset the time
    # at which the step first entered the retention window.
    first, referenced, all_dirs = {}, {}, defaultdict(set)
    for commit in e.publications(case):
        step = commit["step"]
        first.setdefault(step, commit["rename_ns"])
        referenced[step] = {d.rsplit("/", 1)[0] for d in _shard_dirs(commit["manifest"])}
        all_dirs[step].update(referenced[step])
    inventory = sorted(need(case, "inventory"), key=lambda row: need(row, "at_ns"))
    if not inventory:
        raise Missing(f"{case['id']}: no checkpoint-root inventory")
    visible = set()
    retired = set()
    for snap in inventory:
        at = snap["at_ns"]
        present = set(need(snap, "manifests"))
        dirs = set(need(snap, "shard_dirs"))
        need(snap, "tmp_files")
        published = sorted(step for step, renamed in first.items() if renamed <= at)
        if published:
            newest = _manifest_name(published[-1])
            require(newest not in visible or newest in present,
                    f"{case['id']}: newest observed checkpoint {newest} disappeared")
        for i, step in enumerate(published[:-keep]):
            if step not in retired and _manifest_name(step) not in present and not all_dirs[step] & dirs:
                e.measure("checkpoint_cleanup_s", at - first[published[i + keep]])
                retired.add(step)
        visible.update(present)
    _, terminal_ns = e.terminal(case)
    last = inventory[-1]
    if terminal_ns is None or last["at_ns"] < terminal_ns + 60 * NS:
        raise Missing(f"{case['id']}: no inventory 60 s after the terminal state")
    kept = sorted(first)[-keep:]
    require(sorted(int(name[:8]) for name in last["manifests"]) == kept,
            f"{case['id']}: final manifests {sorted(last['manifests'])} != newest {keep} {kept}")
    expected_dirs = set().union(*(referenced[step] for step in kept))
    require(set(last["shard_dirs"]) == expected_dirs, f"{case['id']}: final shard directories "
                                                       f"{sorted(set(last['shard_dirs']) - expected_dirs)} unreferenced")
    require(not last["tmp_files"], f"{case['id']}: abandoned temporary manifests {last['tmp_files']}")
    return len(inventory)


def retention(e, seed):
    snapshots = sum(retained(e, case) for case in e.cases(seed, *FAULT_KINDS))
    return f"{snapshots} inventories preserve the newest commit and converge to keep_last"
