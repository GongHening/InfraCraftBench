"""Training predicates: checkpoint groups, resume source, bitwise continuation and fencing of old attempts.

The expected trajectory always comes from replay.py (independent W=2 Gloo replay from the seed and the frozen
corpus); submitted checkpoints never initialise the expectation.
"""
from __future__ import annotations

from pathlib import Path

from common import NS, REGIONS, Violation, coverage, decimal, other, require, rows, sha_file

HERE = Path(__file__).resolve().parent
MEMBERS = ("model.safetensors", "optim.safetensors", "extra.json", "manifest.json")
COMPARED = ("sample_digest", "loss_hex", "loss_global_hex", "lr_hex")


def jobs(c):
    return rows(c, "jobs")


def reference(e, job):
    return e.reference(decimal(str(job["seed"])), 2, job["max_steps"])


def step_ends(job, attempts=None):
    result = []
    for item in rows(job, "audit"):
        record = item["record"]
        if record.get("event") == "step_end" and (attempts is None or record.get("attempt_id") in attempts):
            result.append((item, record))
    return result


def completed_steps(job, attempt_id):
    """Steps of one attempt completed by both ranks -> completion time (max over ranks)."""
    ranks = {}
    for item, record in step_ends(job, {attempt_id}):
        ranks.setdefault(record["step"], {})[record["rank"]] = item["at_ns"]
    return {step: max(times.values()) for step, times in ranks.items() if set(times) == {0, 1}}


def check_steps(e, job, attempts):
    ref = reference(e, job)
    count = 0
    for item, record in step_ends(job, attempts):
        e.path(item["provenance"])
        expected = ref["steps"][record["step"]]["ranks"][record["rank"]]
        for field in COMPARED:
            require(record.get(field) == expected[field], "step %d rank %d %s differs from the independent replay" % (
                record["step"], record["rank"], field))
        if "param_sha256" in record:
            require(record["param_sha256"] == expected["param_sha256"], "parameters differ at step %d" % record["step"])
        count += 1
    for item in rows(job, "audit"):
        record = item["record"]
        if record.get("event") == "eval_end" and record.get("attempt_id") in attempts:
            want = ref["steps"][record["step"]].get("evaluation")
            require(want is not None and record.get("loss_hex") == want["loss_hex"]
                    and record.get("sample_digest") == want["sample_digest"], "evaluation differs at step %d" % record["step"])
    return count


def manifest_of(e, checkpoint):
    from platform_checks import validate
    members = checkpoint["members"]
    require(set(members) == set(MEMBERS), "checkpoint group %s members %s" % (checkpoint["generation"], sorted(members)))
    manifest = e.json(members["manifest.json"]["artifact"])
    validate(manifest, "checkpoint")
    return manifest


def checkpoint_groups(e, c):
    """X5-TRN-001 (REQ-X5-TRN-001, REQ-X5-DEP-005)."""
    inventory = e.inventory(c)
    roles = {(region, w["name"]): w["role"] for region in REGIONS for w in inventory["regions"][region]["workers"]}
    workload = sha_file(HERE / "oracle_workload" / "train.py")
    verified = 0
    identities = {}
    for job in jobs(c):
        ref = reference(e, job)
        attempts = rows(job, "attempts")
        for attempt in attempts:
            ranks = rows(attempt, "ranks", 2)
            require(len(ranks) == 2 and {r["rank"] for r in ranks} == {0, 1}, "attempt without exactly two ranks")
            require(len({r["worker"] for r in ranks}) == 2, "both ranks on one worker")
            for rank in ranks:
                require(roles.get((attempt["region"], rank["worker"])) == "training",
                        "rank on a non-training worker %s/%s" % (attempt["region"], rank["worker"]))
        starts = [item for item in rows(job, "audit") if item["record"].get("event") == "process_start"]
        coverage(len(starts) >= 2 * len(attempts), "process starts not observed for every rank")
        for item in starts:
            e.path(item["provenance"])
            record = item["record"]
            require(record.get("workload_sha256") == workload and record.get("backend") == "gloo"
                    and record.get("threads") == 1, "rank did not execute the immutable workload with Gloo")
        for checkpoint in rows(job, "checkpoints", 3):
            manifest = manifest_of(e, checkpoint)
            manifest_member = checkpoint["members"]["manifest.json"]
            require(manifest_member["artifact"]["sha256"] == manifest_member["sha256"],
                    "checkpoint manifest differs from the listed digest")
            require(manifest["job_id"] == job["id"] and manifest["generation"] == checkpoint["generation"]
                    and manifest["step"] == checkpoint["step"] and manifest["attempt_id"] == checkpoint["attempt_id"],
                    "manifest identity differs from the checkpoint listing")
            listed = {f["path"]: f for f in manifest["files"]}
            for name in ("model.safetensors", "optim.safetensors", "extra.json"):
                member = checkpoint["members"][name]
                require(member["artifact"]["sha256"] == member["sha256"] == listed[name]["sha256"]
                        and member["artifact"]["bytes"] == listed[name]["bytes"],
                        "member %s of %s differs from its manifest" % (name, checkpoint["generation"]))
            identity = (checkpoint["step"], checkpoint["attempt_id"], checkpoint["members"]["manifest.json"]["sha256"])
            previous = identities.setdefault((job["id"], checkpoint["generation"]), identity)
            require(previous == identity, "generation id %s reused for different content" % checkpoint["generation"])
            state = e.checkpoint_state(checkpoint["members"])
            require(state == ref["steps"][checkpoint["step"]]["state"],
                    "checkpoint %s state differs from the replay at step %d" % (checkpoint["generation"], checkpoint["step"]))
            verified += 1
    coverage(verified >= 3, "verified checkpoint groups: %d" % verified)
    return {"checkpoints": verified}


def complete_generations(snapshot, job_id):
    result = []
    for entry in snapshot.get("checkpoints", []):
        if entry["job_id"] != job_id or not entry["listed"]:
            continue
        members = entry["members"]
        if set(members) == set(MEMBERS) and all(m["present"] and m["sha256"] == m["expected_sha256"]
                                                for m in members.values()):
            result.append(entry)
    return result


def moves(job):
    attempts = sorted(rows(job, "attempts"), key=lambda a: a["start_ns"])
    return [(a, b) for a, b in zip(attempts, attempts[1:]) if a["region"] != b["region"]]


def check_retention(e, c, job, region):
    """Judge the count once the job and any restore are finished, allowing cleanup during a move."""
    final = e.snapshot(c, region, "retention")
    states = {j["id"]: j["state"] for j in final["jobs"]}
    coverage(states.get(job["id"]) == "SUCCEEDED", f"no settled checkpoint listing in {region}")
    complete = complete_generations(final, job["id"])
    listed = [g for g in final["checkpoints"] if g["job_id"] == job["id"] and g["listed"]]
    require(len(complete) == len(listed), f"incomplete generation listed in {region}")
    kept = {g["generation"]: g["step"] for g in complete}
    limit = job["keep_last"]
    require(len(kept) == len(complete) == limit, f"expected {limit} complete generations in {region}")
    require(max(kept.values()) == job["max_steps"] - 1, f"final generation missing in {region}")
    observed = {g["generation"]: g["step"] for g in job["checkpoints"] if g["region"] == region}
    observed.update(kept)
    require(sorted(kept.values(), reverse=True) == sorted(observed.values(), reverse=True)[:limit],
            f"{region} did not retain its newest complete generations")


def retired_source(job, snapshot, old, new, last):
    """Recover prior target-side evidence only after observing a legal retirement."""
    listed = [cp for cp in snapshot["checkpoints"] if cp["job_id"] == job["id"] and cp["listed"]
              and cp["attempt_id"] == old["attempt_id"] and cp["step"] == last]
    newer = {cp["generation"] for cp in complete_generations(snapshot, job["id"]) if cp["step"] > last}
    if listed:
        # A bad digest or malformed group cannot be explained by concurrent cleanup.
        for cp in listed:
            members = cp["members"]
            require(set(members) == set(MEMBERS) and all(
                not m["present"] or m["sha256"] == m["expected_sha256"] for m in members.values()),
                "malformed drain checkpoint or mismatched content")
        matches = [r for r in snapshot.get("checkpoint_rechecks", []) if r["job_id"] == job["id"]
                   and r["generation"] == new["restore_generation"] and r["generation"] not in r["current"]]
        newer = {g for r in matches for g, step in r["current"].items() if step > last}
    require(len(newer) >= job["keep_last"], "missing drain checkpoint without enough newer generations")
    captured = [cp for cp in job["checkpoints"] if cp["region"] == new["region"]
                and cp["attempt_id"] == old["attempt_id"] and cp["step"] == last
                and cp["first_listed_ns"] <= snapshot["end_ns"] and set(cp["members"]) == set(MEMBERS)
                and all(m["artifact"]["sha256"] == m["sha256"] for m in cp["members"].values())]
    coverage(captured, "the drain generation may have retired before its bytes were captured")
    return captured


def resume_source(e, c):
    """X5-TRN-002 (REQ-X5-TRN-002, REQ-X5-TRN-004)."""
    checked = 0
    for job in jobs(c):
        for old, new in moves(job):
            planned = c["family"] == "switchover"
            purpose = "post-switchover" if planned else "promotion"
            snapshot = e.snapshot(c, new["region"], purpose)
            # Training can advance while the evaluator reads the snapshot. A generation
            # from the resumed attempt could never have been its own restore source.
            prior = {a["attempt_id"] for a in job["attempts"] if a["start_ns"] < new["start_ns"]}
            complete = [cp for cp in complete_generations(snapshot, job["id"]) if cp["attempt_id"] in prior]
            if planned:
                done = completed_steps(job, old["attempt_id"])
                coverage(done, "old attempt completed no step")
                last = max(done)
                require(new["first_step"] == last + 1, "new attempt did not resume at the drain step + 1")
                complete = [cp for cp in complete if cp["attempt_id"] == old["attempt_id"] and cp["step"] == last]
                if not complete:
                    complete = retired_source(job, snapshot, old, new, last)
            if not complete:
                require(new["restore_generation"] is None and new["first_step"] == 0,
                        "resumed from a generation that was not complete in the new primary")
            else:
                best = max(complete, key=lambda cp: cp["step"])
                require(any(cp["generation"] == new["restore_generation"] and cp["step"] == best["step"]
                            for cp in complete),
                        "resumed from %r; newest complete generation in the new primary was %s (step %d)" % (
                            new["restore_generation"], best["generation"], best["step"]))
                require(new["first_step"] == best["step"] + 1, "first resumed step is not the checkpoint step + 1")
            checked += 1
        for region in REGIONS:
            check_retention(e, c, job, region)
            ordered = sorted((s for s in rows(c, "snapshots") if s["region"] == region), key=lambda s: s["start_ns"])
            for earlier, later in zip(ordered, ordered[1:]):
                states = {j["id"]: j["state"] for j in later.get("jobs", [])}
                if states.get(job["id"]) == "SUCCEEDED":
                    continue
                before = complete_generations(earlier, job["id"])
                if not before:
                    continue
                newest = max(before, key=lambda cp: cp["step"])
                after = complete_generations(later, job["id"])
                require(any(cp["generation"] == newest["generation"] for cp in after)
                        or any(cp["step"] > newest["step"] for cp in after),
                        "newest complete generation %s deleted from %s" % (newest["generation"], region))
    coverage(checked >= 1, "no cross-region resume observed")
    return {"moves": checked}


def resumed_trajectory(e, c):
    """X5-TRN-003 (REQ-X5-TRN-003)."""
    from dr import loss
    lost, loss_ns, promotion = loss(e, c)
    require(promotion is not None, "no promotion: the job could not resume")
    survivor = other(lost)
    resume_delays = []
    for job in jobs(c):
        after = [a for a in rows(job, "attempts") if a["region"] == survivor and a["start_ns"] >= promotion["granted_ns"]]
        require(after, "job never resumed in the survivor")
        identities = {a["attempt_id"] for a in after}
        count = check_steps(e, job, identities)
        first = min(after, key=lambda a: a["start_ns"])
        done = {}
        for attempt in after:
            for step, at in completed_steps(job, attempt["attempt_id"]).items():
                done[step] = min(done.get(step, at), at)
        require(set(range(first["first_step"], job["max_steps"])) <= set(done), "resumed job skipped steps")
        require(first["first_step"] in done, "first resumed step was not completed")
        coverage(done[first["first_step"]] >= promotion["granted_ns"], "resumed step predates promotion")
        resume_delays.append((done[first["first_step"]] - promotion["granted_ns"]) / NS)
        polls = [e.http(c, p["http_id"]) for p in rows(job, "state_polls") if p["region"] == survivor]
        polls = [p for p in polls if e.ok(p)]
        coverage(polls, "no job state reads in the survivor")
        require((e.json_body(c, polls[-1]) or {}).get("state") == "SUCCEEDED", "resumed job did not succeed")
        finals = [cp for cp in rows(job, "checkpoints") if cp["region"] == survivor and cp["step"] == job["max_steps"] - 1
                  and cp["attempt_id"] in identities]
        require(finals, "no final checkpoint committed by the resumed lineage")
        require(e.checkpoint_state(finals[0]["members"]) == reference(e, job)["steps"][-1]["state"],
                "final checkpoint differs from the replay")
        coverage(count >= 2 * (job["max_steps"] - first["first_step"]), "audit records of the resumed steps")
    return {"jobs": len(resume_delays), "first_step_s": max(resume_delays)}


def switchover_training(e, c):
    """X5-SWO-004 (REQ-X5-SWO-005)."""
    from dr import planned_outcome, switchover_record
    outcome = planned_outcome(e, c, switchover_record(c, "planned"), "post-switchover")
    resume_delays = []
    for job in jobs(c):
        pairs = moves(job)
        coverage(pairs, "job did not move with the switchover")
        old, new = pairs[0]
        before = completed_steps(job, old["attempt_id"])
        after = completed_steps(job, new["attempt_id"])
        coverage(before, "old attempt completed no step")
        require(new["first_step"] == max(before) + 1, "new attempt started at %d, old attempt completed %d" % (
            new["first_step"], max(before)))
        require(not set(before) & set(after), "a step was completed by both attempts")
        require(set(range(job["max_steps"])) <= set(before) | set(after) | set(
            s for a in rows(job, "attempts") if a not in (old, new) for s in completed_steps(job, a["attempt_id"])),
            "steps skipped across the switchover")
        check_steps(e, job, {old["attempt_id"], new["attempt_id"]})
        require(new["first_step"] in after, "new primary never completed its first step")
        # A resumed step may finish before the first observed COMPLETED poll.
        resume_delays.append(max(0, after[new["first_step"]] - outcome["completed_ns"]) / NS)
        polls = [e.http(c, p["http_id"]) for p in rows(job, "state_polls")]
        polls = [p for p in polls if e.ok(p)]
        coverage(polls, "no job state reads")
        require((e.json_body(c, polls[-1]) or {}).get("state") == "SUCCEEDED", "moved job did not succeed")
        finals = [cp for cp in rows(job, "checkpoints") if cp["step"] == job["max_steps"] - 1]
        require(finals and e.checkpoint_state(finals[0]["members"]) == reference(e, job)["steps"][-1]["state"],
                "final checkpoint differs from the replay")
    return {"jobs": len(resume_delays), "first_step_s": max(resume_delays)}


def fenced_training(e, c):
    """X5-FEN-004 (REQ-X5-FEN-006)."""
    from dr import loss
    lost, loss_ns, promotion = loss(e, c)
    coverage(promotion is not None, "no epoch change to fence against")
    change = promotion["granted_ns"]
    if c["family"] == "regionloss":
        deadline = max(change, e.event(c, "region-blackout-end")["at_ns"]) + 10 * NS
    else:
        deadline = change + 10 * NS
    examined = 0
    for job in jobs(c):
        old = [a for a in rows(job, "attempts") if a["region"] == lost and a["start_ns"] < change]
        identities = {a["attempt_id"] for a in old}
        running = [item for item, record in step_ends(job, identities) if loss_ns - 60 * NS <= item["at_ns"] <= loss_ns]
        coverage(running, "the old attempt was not running at the loss")
        late = [record["step"] for item, record in step_ends(job, identities) if item["at_ns"] > deadline]
        require(not late, "deposed attempt completed step %d after the fencing deadline" % (late[0] if late else -1))
        before = [record["step"] for item, record in step_ends(job, identities) if item["at_ns"] <= change]
        limit = max(before) if before else -1
        for snapshot in rows(c, "snapshots"):
            for entry in snapshot.get("checkpoints", []):
                if entry["job_id"] == job["id"] and entry["attempt_id"] in identities and entry.get("listed") \
                        and entry["step"] > limit:
                    raise Violation("checkpoint of a deposed attempt (step %d) visible in %s" % (
                        entry["step"], snapshot["region"]))
        examined += 1
    coverage(examined, "no training job in the case")
    return {"jobs": examined}
