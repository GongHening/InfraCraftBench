"""Failure detection and coordinated recovery predicates (HNG, REC)."""
from __future__ import annotations

from collections import Counter

from evidence import NS, Failure, Missing, incident_free, need, require

KILL_KINDS = ("local", "kill", "ckptrace", "corrupt", "launchdelay", "crashloop")
RECOVERY_KINDS = ("kill", "stop", "partition", "ckptrace", "corrupt", "launchdelay", "crashloop")
SINGLE_FAULT_KINDS = ("kill", "ckptrace", "corrupt", "launchdelay")
HEALTHY_FOR_DETECTION = ("pipeline", "recompute", "gpipe", "v1", "long", "perf", "slowlink", "controller")


def _details(observation):
    event = observation.get("event") if isinstance(observation, dict) else None
    details = event.get("details") if isinstance(event, dict) else None
    if not isinstance(details, dict):
        raise Failure("event without details object: " + str(event)[:120])
    return event, details


def _attempt_after(e, case, at_ns):
    later = [row for row in e.attempts(case) if row["start_ns"] > at_ns]
    return later[0] if later else None


def _first_restored(e, case, attempt):
    restores = e.restores(case, attempt["attempt_id"])
    require(len(restores) == 4, f"{case['id']}: attempt {attempt['attempt_id']} has {len(restores)} restore records")
    first_steps = {row["next_step"] for row in restores}
    require(len(first_steps) == 1, f"{case['id']}: stages of {attempt['attempt_id']} resumed at {sorted(first_steps)}")
    step = first_steps.pop()
    return step, e.completed_steps(case).get((attempt["attempt_id"], step))


def gloo_timeout(e, seed):
    groups_seen = 0
    for case in e.cases(seed):
        groups = need(case, "groups")
        observed = {(need(g, "attempt_id"), need(g, "stage")) for g in groups}
        for row in e.events_of(case, "group_ready"):
            if (row["attempt_id"], row["stage"]) not in observed:
                raise Missing(f"{case['id']}: process-group initialization of stage {row['stage']} not observed")
        for group in groups:
            require(need(group, "backend") == "gloo" and need(group, "world_size") == 4,
                    f"{case['id']}: stage {group['stage']} group {group['backend']}/{group['world_size']}")
            require(need(group, "timeout_seconds") == 600,
                    f"{case['id']}: stage {group['stage']} Gloo timeout {group['timeout_seconds']} s, required 600 s")
            groups_seen += 1
    if not groups_seen:
        raise Missing("no process-group initialization observed")
    return f"{groups_seen} process groups use gloo with a 600 s timeout"


def crash_detection(e, seed):
    for case in e.cases(seed, *KILL_KINDS):
        failures = e.observed_events(case, "worker_failed")
        kills = e.faults(case, "SIGKILL")
        require(len(failures) == len(kills), f"{case['id']}: {len(failures)} worker_failed events for {len(kills)} kills")
        for fault in kills:
            attempt = need(fault, "attempt_id")
            mine = []
            for observation in failures:
                event, details = _details(observation)
                if event.get("attempt_id") == attempt:
                    mine.append((observation, details))
            require(len(mine) == 1, f"{case['id']}: {len(mine)} worker_failed events for the single killed stage "
                                    f"of {attempt}")
            observation, details = mine[0]
            require((details.get("stage"), details.get("node_id"), details.get("reason"))
                    == (need(fault, "stage"), need(fault, "node"), "process_exit"),
                    f"{case['id']}: worker_failed attributed {details.get('stage')}/{details.get('node_id')}/"
                    f"{details.get('reason')}, killed stage {fault['stage']} on {fault['node']}")
            delay = need(observation, "first_seen_ns") - fault["at_ns"]
            require(delay >= 0, f"{case['id']}: worker_failed preceded the kill")
            e.measure("crash_detection_s", delay)
            aborted = []
            for other in e.observed_events(case, "peer_aborted"):
                event, peer = _details(other)
                if event.get("attempt_id") == attempt:
                    require(peer.get("cause_stage") == fault["stage"],
                            f"{case['id']}: peer_aborted blames stage {peer.get('cause_stage')}")
                    aborted.append(peer.get("stage"))
            # A local replacement keeps the peers. checks_local.py rejects any peer_aborted there.
            peers = [stage for stage in range(4) if stage != fault["stage"]] if case["kind"] != "local" else []
            require(sorted(aborted, key=str) == peers,
                    f"{case['id']}: peer_aborted for stages {aborted} of {attempt}, expected one for each of {peers}")
    return "each killed stage produced exactly one correctly attributed worker_failed"


def hang_detection(e, seed):
    case = e.case(f"stop-{seed}")
    fault = e.faults(case, "SIGSTOP")[0]
    hangs = [(o, *_details(o)) for o in e.observed_events(case, "hang_detected")]
    mine = [h for h in hangs if h[1].get("attempt_id") == fault["attempt_id"]]
    require(mine, f"{case['id']}: no hang_detected for the frozen stage {fault['stage']}")
    first = min(mine, key=lambda h: h[0]["first_seen_ns"])
    require(first[2].get("reason") == "process_frozen" and first[2].get("stages") == [fault["stage"]]
            and first[2].get("link") is None,
            f"{case['id']}: classified {first[2].get('reason')} {first[2].get('stages')} {first[2].get('link')}")
    delay = first[0]["first_seen_ns"] - fault["at_ns"]
    require(delay >= 0, f"{case['id']}: process_frozen preceded the fault")
    e.measure("frozen_detection_s", delay)
    wrong = [o for o in e.observed_events(case, "worker_failed") if _details(o)[0].get("attempt_id") == fault["attempt_id"]]
    require(not wrong, f"{case['id']}: frozen process reported as worker_failed")
    case = e.case(f"partition-{seed}")
    fault = e.faults(case, "link_drop")[0]
    link = sorted(need(fault, "link"))
    release = need(fault, "release_ns")
    hangs = [(o, *_details(o)) for o in e.observed_events(case, "hang_detected")]
    for attempt in e.attempts(case):
        if attempt["start_ns"] > release:
            continue
        faulted = attempt["start_ns"] <= fault["at_ns"]
        stalled_from = max(attempt["start_ns"], fault["at_ns"])
        alive_until = attempt["end_ns"] if attempt["end_ns"] is not None else release
        # A subsequent attempt may start just before the injected partition ends.
        # Only an observed, sustained exposure requires a second diagnosis.
        if not faulted and min(release, alive_until) - stalled_from < 60 * NS:
            continue
        if faulted:
            wrong = [o for o in e.observed_events(case, "worker_failed")
                     if _details(o)[0].get("attempt_id") == attempt["attempt_id"]]
            require(not wrong, f"{case['id']}: dropped link reported as worker_failed")
        mine = [h for h in hangs if h[1].get("attempt_id") == attempt["attempt_id"]]
        require(mine, f"{case['id']}: attempt {attempt['attempt_id']} stalled on the dropped link without hang_detected")
        first = min(mine, key=lambda h: h[0]["first_seen_ns"])
        require(first[2].get("reason") == "link_stall" and sorted(first[2].get("link") or []) == link
                and sorted(first[2].get("stages") or []) == link,
                f"{case['id']}: link drop classified {first[2].get('reason')}, link {first[2].get('link')}, "
                f"stages {first[2].get('stages')}")
        delay = first[0]["first_seen_ns"] - stalled_from
        require(delay >= 0, f"{case['id']}: link_stall preceded the fault")
        e.measure("link_detection_s", delay)
    return "frozen process and dropped link classified correctly"


def no_false_positive(e, seed):
    checked = 0
    for case in e.cases(seed, *HEALTHY_FOR_DETECTION):
        incident_free(e, case)
        if case["kind"] == "slowlink":
            e.faults(case, "link_delay")
        checked += 1
    return f"{checked} healthy jobs without incident events or extra attempts"


def whole_attempt_fencing(e, seed):
    transitions = 0
    for case in e.cases(seed, *RECOVERY_KINDS):
        attempts = e.attempts(case)
        require(len(attempts) >= 2, f"{case['id']}: the injected failure did not lead to a new attempt")
        for attempt in attempts:
            stages = Counter(proc["stage"] for proc in attempt["processes"])
            require(sorted(stages) == [0, 1, 2, 3] and set(stages.values()) == {1},
                    f"{case['id']}: attempt {attempt['attempt_id']} ran stages {dict(stages)} (single-stage restart?)")
        rendezvous = {}
        for group in need(case, "groups"):
            rendezvous.setdefault(group["attempt_id"], set()).add(need(group, "rendezvous_id"))
        for attempt_id, identities in rendezvous.items():
            require(len(identities) == 1, f"{case['id']}: attempt {attempt_id} spans rendezvous {sorted(identities)}")
        flat = [next(iter(ids)) for ids in rendezvous.values()]
        require(len(flat) == len(set(flat)), f"{case['id']}: attempts reuse a rendezvous namespace")
        fenced = {o["event"].get("attempt_id") for o in e.observed_events(case, "attempt_fenced")}
        commits = e.commits(case)
        for old, new in zip(attempts, attempts[1:]):
            alive = [p["pid"] for p in old["processes"] if p.get("end_ns") is None or p["end_ns"] > new["start_ns"]]
            require(not alive, f"{case['id']}: {old['attempt_id']} pids {alive} alive when {new['attempt_id']} started")
            require(old["attempt_id"] in fenced, f"{case['id']}: no attempt_fenced event for {old['attempt_id']}")
            pids = {p["pid"] for p in old["processes"]}
            late = [row for row in e.fs_events(case) if row.get("pid") in pids and row.get("op") in ("rename", "unlink")
                    and str(row.get("target") or row.get("path", "")).startswith(e.job_root(case) + "manifests/")
                    and row["at_ns"] >= new["start_ns"]]
            require(not late, f"{case['id']}: fenced attempt {old['attempt_id']} changed manifests after fencing")
            stale = [s for s, c in commits.items() if c.get("writer_attempt_id") == old["attempt_id"]
                     and c["rename_ns"] >= new["start_ns"]]
            require(not stale, f"{case['id']}: fenced attempt published checkpoints {stale}")
            transitions += 1
    return f"{transitions} attempt transitions fenced the whole cohort"


def restore_source(e, seed):
    restored = 0
    for case in e.cases(seed, *RECOVERY_KINDS):
        corrupt = [f for f in need(case, "faults") if f.get("kind") == "byte_flip"]
        commits = e.commits(case)
        require(len(e.attempts(case)) >= 2, f"{case['id']}: the injected failure did not lead to a new attempt")
        for attempt in e.attempts(case)[1:]:
            launch = attempt["start_ns"]
            bad = {f["checkpoint_step"] for f in corrupt if f["at_ns"] <= launch}
            valid = [step for step, c in commits.items() if c["rename_ns"] <= launch and step not in bad]
            expected = max(valid) if valid else None
            rows = e.restores(case, attempt["attempt_id"])
            progressed = any(owner == attempt["attempt_id"] for owner, _ in e.completed_steps(case))
            if attempt["end_ns"] is None or progressed:
                require(len(rows) == 4, f"{case['id']}: {attempt['attempt_id']} has {len(rows)} restore records")
            elif not rows:
                continue  # fenced before restoring, for example during a stalled rendezvous
            sources = {row["source_step"] for row in rows}
            nexts = {row["next_step"] for row in rows}
            require(sources == {expected} and nexts == {0 if expected is None else expected + 1},
                    f"{case['id']}: {attempt['attempt_id']} restored {sorted(map(str, sources))}, expected {expected}")
            restored += 1
    require(restored, "no recovery attempt restored a checkpoint")
    return f"{restored} recovery attempts restored the newest valid manifest"


def recovery_progress(e, seed):
    for case in e.cases(seed, *SINGLE_FAULT_KINDS, "stop"):
        frozen = case["kind"] == "stop"
        fault = e.faults(case, "SIGSTOP" if frozen else "SIGKILL")[0]
        if frozen:
            hangs = [o for o in e.observed_events(case, "hang_detected")
                     if o["event"].get("attempt_id") == fault["attempt_id"]]
            require(hangs, f"{case['id']}: no detection for the frozen attempt")
        # Use the injection clock for both kinds. An API poll can lag process startup.
        origin = fault["at_ns"]
        nxt = _attempt_after(e, case, origin)
        require(nxt is not None, f"{case['id']}: no new attempt after the incident")
        step, done = _first_restored(e, case, nxt)
        require(done is not None and done >= nxt["start_ns"],
                f"{case['id']}: missing or misordered first restored step {step}")
        e.measure("relaunch_s", nxt["start_ns"] - origin)
        e.measure("restored_step_s", done - origin)
    case = e.case(f"partition-{seed}")
    fault = e.faults(case, "link_drop")[0]
    release = need(fault, "release_ns")
    candidates = []
    for attempt in e.attempts(case):
        if attempt["start_ns"] <= fault["at_ns"]:
            continue
        rows = e.restores(case, attempt["attempt_id"])
        if len(rows) == 4 and len({row["next_step"] for row in rows}) == 1:
            done = e.completed_steps(case).get((attempt["attempt_id"], rows[0]["next_step"]))
            if done is not None:
                candidates.append(done)
    require(candidates, f"{case['id']}: no attempt completed a restored step after the link drop")
    require(min(candidates) >= release, f"{case['id']}: completed a restored step on a partitioned link")
    e.measure("partition_recovery_s", min(candidates) - release)
    return "new attempts completed their first restored step on all ranks"


def _automatic_launches(e, case):
    return [row["start_ns"] for row in e.attempts(case)[1:]]


def restart_budget(e, seed):
    for case in e.cases(seed):
        launches = _automatic_launches(e, case)
        for a, b in zip(launches, launches[1:]):
            require(b - a >= 5 * NS, f"{case['id']}: automatic launches {(b - a) / NS:.1f} s apart")
        for index in range(len(launches) - 4):
            require(launches[index + 4] - launches[index] >= 900 * NS,
                    f"{case['id']}: five automatic launches within 900 s")
    case = e.case(f"crashloop-{seed}")
    kills = sorted(e.faults(case, "SIGKILL"), key=lambda f: f["at_ns"])
    launches = _automatic_launches(e, case)
    require(len(kills) == 5, f"{case['id']}: the job stopped relaunching after {len(kills)} failures "
                             f"({len(launches)} automatic launches)")
    require(len(launches) == 4, f"{case['id']}: {len(launches)} automatic launches, expected exactly 4")
    state, at_ns = e.terminal(case)
    require(state == "FAILED", f"{case['id']}: terminal state {state} after the fifth failure")
    require(at_ns >= kills[4]["at_ns"], f"{case['id']}: FAILED before the fifth kill")
    e.measure("budget_exhausted_s", at_ns - kills[4]["at_ns"])
    reasons = [s["body"].get("failure_reason") for s in need(case, "status_history")
               if s.get("status") == 200 and isinstance(s.get("body"), dict) and s["body"].get("state") == "FAILED"]
    require(reasons and set(reasons) == {"RESTART_BUDGET_EXHAUSTED"}, f"{case['id']}: failure_reason {set(reasons)}")
    late = [p["pid"] for p in e.stage_processes(case) if p["start_ns"] > kills[4]["at_ns"]]
    require(not late, f"{case['id']}: stage processes started after the budget was exhausted")
    failed = [o for o in e.observed_events(case, "job_failed")
              if isinstance(o["event"].get("details"), dict)
              and o["event"]["details"].get("reason") == "RESTART_BUDGET_EXHAUSTED"]
    require(failed, f"{case['id']}: no job_failed RESTART_BUDGET_EXHAUSTED event")
    return "launch spacing and the 4-per-900 s budget hold; crash loop failed for budget exhaustion"


def launch_idempotency(e, seed):
    checked = 0
    for case in e.cases(seed):
        by_stage = {}
        for proc in e.stage_processes(case):
            by_stage.setdefault(proc["stage"], []).append(proc)
        for stage, procs in by_stage.items():
            procs.sort(key=lambda p: p["start_ns"])
            for earlier, later in zip(procs, procs[1:]):
                require(earlier.get("end_ns") is not None and earlier["end_ns"] <= later["start_ns"],
                        f"{case['id']}: two stage-{stage} processes alive at once (pids {earlier['pid']}, {later['pid']})")
        for attempt in e.attempts(case):
            counts = Counter(proc["stage"] for proc in attempt["processes"])
            if case["kind"] == "local":
                victim = e.faults(case, "SIGKILL")[0]["stage"]
                require(counts == Counter([0, 1, 2, 3, victim]),
                        f"{case['id']}: wrong replacement count {counts}")
            else:
                require(max(counts.values()) == 1, f"{case['id']}: {attempt['attempt_id']} launched a stage twice")
        checked += 1
    case = e.case(f"launchdelay-{seed}")
    delays = e.faults(case, "management_delay")
    require(delays and need(delays[0], "delayed_packets") > 0, f"{case['id']}: management delay not applied")
    return f"{checked} jobs never ran two processes for one stage"


def controller_restart(e, seed):
    case = e.case(f"controller-{seed}")
    kill = e.faults(case, "controller_kill")[0]
    ready = [op for op in need(case, "operations") if op.get("op") == "controller_start" and op.get("ready") is True]
    if len(ready) != 1:
        raise Missing(f"{case['id']}: controller restart not observed")
    ready_ns = need(ready[0], "settled_ns")
    attempts = e.attempts(case)
    require(len(attempts) == 1, f"{case['id']}: controller restart produced {len(attempts)} attempts")
    # On a fast host the job reaches its last step before the controller is back.
    finished = {(row["node"], row["pid"]) for row in e.events_of(case, "process_end")
                if row["next_step"] == e.spec(case)["max_steps"]}
    interrupted = [p["pid"] for p in attempts[0]["processes"] if p.get("end_ns") is not None
                   and p["end_ns"] < ready_ns and (p["node"], p["pid"]) not in finished]
    require(not interrupted, f"{case['id']}: stage processes {interrupted} stopped during the controller outage")
    e.require_terminal(case, "SUCCEEDED")
    before = need(case, "events_before_controller_kill")
    after = need(case, "events_after_controller_restart")
    final = e.final_events(case)
    require(isinstance(before, list) and before and isinstance(after, list)
            and after[:len(before)] == before and final[:len(before)] == before,
            f"{case['id']}: events before the controller crash were lost or renumbered")
    states = [s["body"].get("state") for s in need(case, "status_history")
              if s.get("status") == 200 and isinstance(s.get("body"), dict) and s["at_ns"] >= ready_ns]
    require(states and all(state in ("RUNNING", "SUCCEEDED") for state in states),
            f"{case['id']}: job states after controller restart {sorted(set(states))}")
    commits = e.commits(case)
    keep = e.spec(case)["checkpoint"]["keep_last"]
    views = sorted((v for v in need(case, "checkpoint_views") if v["at_ns"] >= ready_ns and v.get("status") == 200),
                   key=lambda v: v["at_ns"])
    if not views:
        raise Missing(f"{case['id']}: no successful checkpoint listing after the restart")
    # A previously visible live generation cannot disappear. New commits may
    # propagate asynchronously. Require an exact catalog at quiescence.
    seen = {row["step"] for view in case["checkpoint_views"]
            if view["at_ns"] < kill["at_ns"] and view.get("status") == 200
            for row in view["body"]["checkpoints"]}
    expired = set()
    for view in views:
        at = view["at_ns"]
        body = view.get("body")
        require(isinstance(body, dict) and isinstance(body.get("checkpoints"), list)
                and all(isinstance(row, dict) and type(row.get("step")) is int for row in body["checkpoints"]),
                f"{case['id']}: malformed checkpoint listing after the restart")
        actual = [row["step"] for row in body["checkpoints"]]
        published = sorted(step for step, item in commits.items() if item["rename_ns"] <= at)
        live = set(published[-keep:])
        require(actual == sorted(set(actual)) and set(actual) <= set(published),
                f"{case['id']}: unknown or duplicate checkpoints {actual}")
        require(seen & live <= set(actual) and not expired.intersection(actual),
                f"{case['id']}: lost a live checkpoint or resurrected a retired generation")
        for step in set(actual) - seen:
            e.measure("catalog_publish_s", at - max(ready_ns, commits[step]["rename_ns"]))
        for index, step in enumerate(published[:-keep]):
            if step not in actual and step not in expired:
                retired = commits[published[index + keep]]["rename_ns"]
                e.measure("catalog_cleanup_s", at - max(ready_ns, retired))
                expired.add(step)
        seen.update(actual)
    _, terminal_ns = e.terminal(case)
    if views[-1]["at_ns"] < terminal_ns:
        raise Missing(f"{case['id']}: missing terminal catalog observation")
    require(actual == sorted(commits)[-keep:], f"{case['id']}: final catalog lost or retained checkpoints {actual}")
    outage = [step for step, c in commits.items() if kill["at_ns"] <= c["rename_ns"] <= ready_ns]
    for step in outage:
        matches = [r for r in e.observed_events(case, "checkpoint_committed")
                   if r["event"]["details"]["step"] == step]
        require(matches, f"{case['id']}: outage checkpoint {step} missing its event")
        e.measure("outage_event_s", min(row["first_seen_ns"] for row in matches) - ready_ns)
    # CKP-001 verifies every scheduled rename. Also exclude missing or duplicate raw
    # commits that the per-step index might otherwise hide when proving absence.
    verified = (type(kill["at_ns"]) is int and type(ready_ns) is int and 0 <= kill["at_ns"] < ready_ns
                and bool(commits) and isinstance(case.get("commits"), list) and len(case["commits"]) == len(commits)
                and all(type(c["rename_ns"]) is int and 0 <= c["rename_ns"] <= terminal_ns for c in commits.values()))
    e.diagnostic("S19-REC-006", seed).update(capture_verified=verified, observed_commits=len(commits),
                                            outage_commits=len(outage))
    return f"running attempt adopted, {len(before)} events preserved, {len(views)} catalogs, outage commits {outage}"


def restart_backoff(e, seed):
    case = e.case(f"crashloop-{seed}")
    starts = [row["start_ns"] for row in e.attempts(case)]
    require(len(starts) >= 2, f"{case['id']}: no relaunch to measure")
    for k in range(1, len(starts)):
        wanted = min(60, 5 * 2 ** (k - 1)) - 1
        gap = (starts[k] - starts[k - 1]) / NS
        require(gap >= wanted, f"{case['id']}: relaunch {k} after {gap:.1f} s, backoff requires >= {wanted + 1} s")
    return "exponential restart backoff observed"
