"""Cross-stage checkpoint predicates (CKP): atomic publication, validation, completeness, retention."""
from __future__ import annotations

from collections import defaultdict

import safetensors_lite
import schedule_model as model
from evidence import NS, Failure, Missing, beneath, need, require, sha256_file, sut

SHARD_FILES = ("extra.json", "model.safetensors", "optim.safetensors")
FLUSH_OPS = ("fsync", "fdatasync")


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


def _durable_order(e, case):
    root, events, by_path = e.job_root(case), e.fs_events(case), _by_path(e, case)
    for step, commit in sorted(e.commits(case).items()):
        target = root + "manifests/%08d.json" % step
        renames = [row for row in events if row.get("op") == "rename" and row.get("target") == target
                   and row.get("result") == 0 and row["at_ns"] <= need(commit, "rename_ns")]
        require(renames, f"{case['id']}: manifest {step} was not published by rename(2)")
        rename = renames[-1]
        source = need(rename, "path")
        require(source.startswith(root + "manifests/.tmp-"), f"{case['id']}: manifest {step} renamed from {source}")
        require(_flushed(by_path[source], rename["at_ns"]), f"{case['id']}: manifest {step} temp file not flushed")
        require(any(row.get("op") == "fsync" and row["at_ns"] >= rename["at_ns"] for row in by_path[root + "manifests"]),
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


def _publication(e, case):
    spec = e.spec(case)
    scheduled = set(model.checkpoint_steps(spec["max_steps"], spec["checkpoint"]["interval_steps"]))
    completed = e.completed_steps(case)
    published = e.commits(case)
    state, _ = e.terminal(case)
    if state == "SUCCEEDED":
        # An interrupted cut may be recomputed by another attempt. A completed
        # job must still account for every scheduled checkpoint.
        require(set(published) == scheduled, f"{case['id']}: checkpoint schedule {sorted(published)} "
                                             f"!= {sorted(scheduled)}")
    for step, commit in published.items():
        owner = commit["manifest"].get("attempt_id")
        done = completed.get((owner, step))
        require(step in scheduled and done is not None,
                f"{case['id']}: checkpoint {step} has no matching completed cut in {owner}")
        e.measure("checkpoint_publish_s", commit["rename_ns"] - done)


def atomic_commit(e, seed):
    published = 0
    for case in e.cases(seed):
        _durable_order(e, case)
        _publication(e, case)
        published += len(e.commits(case))
    case = e.case(f"ckptrace-{seed}")
    hold = e.faults(case, "durability_hold")
    require(hold, f"{case['id']}: durability hold missing")
    held_attempt, held_step = need(hold[0], "attempt_id"), need(hold[0], "checkpoint_step")
    commit = e.commits(case).get(held_step)
    if commit is not None:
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
            require(commit is not None and commit["rename_ns"] <= view["at_ns"],
                    f"{case['id']}: interrupted checkpoint {held_step} listed")
    return f"{published} manifests published after durable shards; interrupted checkpoint never visible"


def manifest_validation(e, seed):
    validated = 0
    for case in e.cases(seed):
        spec = e.spec(case)
        for step, commit in e.commits(case).items():
            manifest = commit["manifest"]
            e.schemas.check("checkpoint-manifest.schema.json", manifest, f"{case['id']} manifest {step}")
            require((manifest["job_id"], manifest["step"], manifest["next_step"]) == (case["job_id"], step, step + 1),
                    f"{case['id']}: manifest {step} identity {manifest['job_id']}/{manifest['step']}")
            require((manifest["micro_batches"], manifest["seq_len"], manifest["seed"], manifest["max_steps"],
                     manifest["schedule"]) == (spec["micro_batches"], spec["seq_len"], spec["seed"],
                                                spec["max_steps"], spec["schedule"]),
                    f"{case['id']}: manifest {step} job parameters differ from the job")
            require([shard["stage"] for shard in manifest["shards"]] == [0, 1, 2, 3],
                    f"{case['id']}: manifest {step} shards not in stage order")
            for shard in manifest["shards"]:
                require(shard["dir"].startswith("shards/%08d/" % step) and shard["dir"].endswith("/stage-%d" % shard["stage"]),
                        f"{case['id']}: manifest {step} shard directory {shard['dir']}")
                require(sorted(item["name"] for item in shard["files"]) == list(SHARD_FILES),
                        f"{case['id']}: manifest {step} stage {shard['stage']} file set")
                for item in shard["files"]:
                    copy = beneath(e.root, need(commit, "shards_copy") + "/" + shard["dir"] + "/" + item["name"])
                    require(copy.stat().st_size == item["bytes"] and sha256_file(copy) == item["sha256"],
                            f"{case['id']}: manifest {step} lists wrong size/hash for {shard['dir']}/{item['name']}")
            validated += 1
    case = e.case(f"corrupt-{seed}")
    flips = e.faults(case, "byte_flip")
    require(flips, f"{case['id']}: corruption not applied")
    flip = flips[0]
    bad_step = need(flip, "checkpoint_step")
    rejected = [row for row in e.observed_events(case, "checkpoint_rejected")
                if isinstance(row["event"].get("details"), dict) and row["event"]["details"].get("step") == bad_step
                and row["first_seen_ns"] >= flip["at_ns"]]
    require(rejected, f"{case['id']}: no checkpoint_rejected event for corrupted step {bad_step}")
    require(rejected[0]["event"]["details"].get("reason") in ("checksum_mismatch", "size_mismatch"),
            f"{case['id']}: rejection reason {rejected[0]['event']['details'].get('reason')!r}")
    valid = [step for step, commit in e.commits(case).items() if commit["rename_ns"] <= flip["at_ns"] and step != bad_step]
    expected = max(valid) if valid else None
    later = [row for row in e.attempts(case) if row["start_ns"] > flip["at_ns"]]
    require(later, f"{case['id']}: no attempt after the corruption")
    sources = {row["source_step"] for row in e.restores(case, later[0]["attempt_id"])}
    require(sources == {expected}, f"{case['id']}: recovery restored {sources}, expected only {expected}")
    return f"{validated} manifests exact; corrupted step {bad_step} rejected, restored {expected}"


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


def state_completeness(e, seed):
    compared = 0
    for case in e.cases(seed):
        reference = e.reference(case)["steps"]
        for step, commit in sorted(e.commits(case).items()):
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
    return f"{compared} stage shards equal the reference state"


def _manifest_name(step):
    return "%08d.json" % step


def retention(e, seed):
    snapshots = 0
    for case in e.cases(seed, "kill", "stop", "partition", "ckptrace", "corrupt", "controller", "launchdelay",
                        "crashloop", "cancel", "local"):
        keep = e.spec(case)["checkpoint"]["keep_last"]
        commits = sorted(e.commits(case).values(), key=lambda c: c["rename_ns"])
        referenced = {step: {d.rsplit("/", 1)[0] for d in _shard_dirs(c["manifest"])}
                      for step, c in e.commits(case).items()}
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
            published = sorted((c for c in commits if c["rename_ns"] <= at), key=lambda c: c["step"])
            if published:
                newest = _manifest_name(published[-1]["step"])
                require(newest not in visible or newest in present,
                        f"{case['id']}: newest observed checkpoint {newest} disappeared")
            for i, old in enumerate(published[:-keep]):
                step = old["step"]
                if step not in retired and _manifest_name(step) not in present and not referenced[step] & dirs:
                    e.measure("checkpoint_cleanup_s", at - published[i + keep]["rename_ns"])
                    retired.add(step)
            visible.update(present)
            snapshots += 1
        state, terminal_ns = e.terminal(case)
        last = inventory[-1]
        if terminal_ns is None or last["at_ns"] < terminal_ns + 60 * NS:
            raise Missing(f"{case['id']}: no inventory 60 s after the terminal state")
        retained = sorted(c["step"] for c in commits)[-keep:]
        require(sorted(int(name[:8]) for name in last["manifests"]) == retained,
                f"{case['id']}: final manifests {sorted(last['manifests'])} != newest {keep} {retained}")
        expected_dirs = set().union(*(referenced[step] for step in retained)) if retained else set()
        require(set(last["shard_dirs"]) == expected_dirs, f"{case['id']}: final shard directories "
                                                           f"{sorted(set(last['shard_dirs']) - expected_dirs)} unreferenced")
        require(not last["tmp_files"], f"{case['id']}: abandoned temporary manifests {last['tmp_files']}")
    return f"{snapshots} inventories preserve the newest commit and converge to keep_last"
