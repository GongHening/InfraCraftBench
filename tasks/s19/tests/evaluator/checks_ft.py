"""Failure detection and coordinated recovery predicates (HNG, REC)."""
from __future__ import annotations

from collections import Counter, defaultdict

from evidence import NS, PAYLOAD_MIN_BYTES, Failure, Missing, incident_free, need, require
from plan import HEALTHY_KINDS

KILL_KINDS = ("local", "kill", "ckptrace", "corrupt")
RECOVERY_KINDS = ("kill", "stop", "partition", "ckptrace", "corrupt")
LAUNCH_SPACING_NS = 5 * NS - 20_000_000     # The kernel rounds both start times down to 10 ms.


def _details(observation):
    event = observation.get("event") if isinstance(observation, dict) else None
    details = event.get("details") if isinstance(event, dict) else None
    if not isinstance(details, dict):
        raise Failure("event without details object: " + str(event)[:120])
    return event, details


# Per-case predicates ----------------------------------------------------------------
def exact_groups(e, case):
    """Every process group that a stage created uses Gloo, the four ranks and the 600 s timeout."""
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
    return len(groups)


def crash_reports(e, case):
    """Each SIGKILL has its own worker_failed, in order, which names the killed process. Returns their delays."""
    kills, failures = e.faults(case, "SIGKILL"), e.observed_events(case, "worker_failed")
    require(len(failures) == len(kills), f"{case['id']}: {len(failures)} worker_failed events for {len(kills)} kills")
    delays = []
    for fault, observation in zip(kills, failures):
        event, details = _details(observation)
        reported = tuple(details.get(name) for name in ("stage", "node_id", "reason"))
        require(event.get("attempt_id") == need(fault, "attempt_id")
                and reported == (need(fault, "stage"), need(fault, "node"), "process_exit"),
                f"{case['id']}: worker_failed attributed {reported} of {event.get('attempt_id')}, killed stage "
                f"{fault['stage']} of {fault['attempt_id']} on {fault['node']}")
        delays.append(need(observation, "first_seen_ns") - fault["at_ns"])
        require(delays[-1] >= 0, f"{case['id']}: worker_failed preceded the kill")
    return delays


def peers_aborted(e, case, fault):
    """The attempt that this kill ended reports each of the other stages once, as a consequence of it."""
    aborted = [details for event, details in map(_details, e.observed_events(case, "peer_aborted"))
               if event.get("attempt_id") == fault["attempt_id"]]
    peers = [stage for stage in range(4) if stage != fault["stage"]]
    require(sorted((peer.get("stage") for peer in aborted), key=str) == peers,
            f"{case['id']}: peer_aborted for stages {[peer.get('stage') for peer in aborted]} of "
            f"{fault['attempt_id']}, expected one for each of {peers}")
    require(all(peer.get("cause_stage") == fault["stage"] for peer in aborted),
            f"{case['id']}: peer_aborted blames {[peer.get('cause_stage') for peer in aborted]}, "
            f"stage {fault['stage']} was killed")


def recovery_attempts(e, case):
    attempts = e.attempts(case)
    require(len(attempts) >= 2, f"{case['id']}: the injected failure did not lead to a new attempt")
    return attempts


def fenced_transitions(e, case):
    """An attempt has ended, with everything it could still do, before a process of the next one starts."""
    attempts = e.attempts(case)
    rendezvous = defaultdict(set)
    for group in need(case, "groups"):
        rendezvous[need(group, "attempt_id")].add(need(group, "rendezvous_id"))
    for attempt in attempts:
        identities = rendezvous[attempt["attempt_id"]]
        # The replacement of a stage process brings one more generation.
        require(len(identities) <= max(1, len(attempt["processes"]) - 3),
                f"{case['id']}: attempt {attempt['attempt_id']} spans rendezvous {sorted(identities)}")
    require(sum(map(len, rendezvous.values())) == len(set().union(*rendezvous.values())),
            f"{case['id']}: attempts reuse a rendezvous namespace")
    fenced = Counter(o["event"].get("attempt_id") for o in e.observed_events(case, "attempt_fenced"))
    # The last attempt can end without a fence. No attempt is fenced twice, not even by a cancellation.
    for attempt_id in dict.fromkeys([*(old["attempt_id"] for old in attempts[:-1]), *fenced]):
        require(fenced[attempt_id] == 1, f"{case['id']}: {fenced[attempt_id]} attempt_fenced events for {attempt_id}")
    commits = e.publications(case)
    for old, new in zip(attempts, attempts[1:]):
        alive = [p["pid"] for p in old["processes"] if p.get("end_ns") is None or p["end_ns"] > new["start_ns"]]
        require(not alive, f"{case['id']}: {old['attempt_id']} pids {alive} alive when {new['attempt_id']} started")
        pids = {p["pid"] for p in old["processes"]}
        late = [row for row in e.fs_events(case) if row.get("pid") in pids and row.get("op") in ("rename", "unlink")
                and str(row.get("target") or row.get("path", "")).startswith(e.job_root(case) + "manifests/")
                and row["at_ns"] >= new["start_ns"]]
        require(not late, f"{case['id']}: fenced attempt {old['attempt_id']} changed manifests after fencing")
        stale = [c["step"] for c in commits if c.get("writer_attempt_id") == old["attempt_id"]
                 and c["rename_ns"] >= new["start_ns"]]
        require(not stale, f"{case['id']}: fenced attempt published checkpoints {stale}")
    return len(attempts) - 1


def newest_restored(e, case):
    """All stages of every later attempt restored the newest manifest that was valid when the attempt started."""
    damage = [f for f in need(case, "faults") if f.get("kind") in ("byte_flip", "truncation")]
    commits = e.publications(case)
    restored = 0
    for attempt in e.attempts(case)[1:]:
        launch = attempt["start_ns"]
        valid = [c["step"] for c in commits if c["rename_ns"] <= launch and not any(
            c["step"] == f["checkpoint_step"] and c["rename_ns"] <= f["at_ns"] <= launch for f in damage)]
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
    return restored


def restored_step_ns(e, case, attempt):
    """When the last of the four stages completed the first step after the restore."""
    restores = e.restores(case, attempt["attempt_id"])
    require(len(restores) == 4, f"{case['id']}: attempt {attempt['attempt_id']} has {len(restores)} restore records")
    first_steps = {row["next_step"] for row in restores}
    require(len(first_steps) == 1, f"{case['id']}: stages of {attempt['attempt_id']} resumed at {sorted(first_steps)}")
    step = first_steps.pop()
    done = e.completed_steps(case).get((attempt["attempt_id"], step))
    require(done is not None and done >= attempt["start_ns"],
            f"{case['id']}: missing or misordered first restored step {step}")
    return done


def launch_spacing(e, case):
    """Automatic launches are at least 5 s apart and at most four start within 900 s."""
    launches = [min(need(proc, "created_ns") for proc in row["processes"]) for row in e.attempts(case)[1:]]
    for a, b in zip(launches, launches[1:]):
        require(b - a >= LAUNCH_SPACING_NS, f"{case['id']}: automatic launches {(b - a) / NS:.2f} s apart")
    for index in range(len(launches) - 4):
        require(launches[index + 4] - launches[index] >= 900 * NS,
                f"{case['id']}: five automatic launches within 900 s")
    return launches


def started_once(e, case):
    """No stage had two processes at any instant, and no launch identity was executed twice."""
    by_stage = defaultdict(list)
    for proc in e.stage_processes(case):
        by_stage[proc["stage"]].append(proc)
    for stage, procs in by_stage.items():
        procs.sort(key=lambda p: p["start_ns"])
        for earlier, later in zip(procs, procs[1:]):
            require(earlier.get("end_ns") is not None and earlier["end_ns"] <= later["start_ns"],
                    f"{case['id']}: two stage-{stage} processes alive at once "
                    f"(pids {earlier['pid']}, {later['pid']})")
    # Only the stage that dies in a split update is started a second time within its attempt.
    replaced = [f["stage"] for f in e.plan(case)["faults"] if f.get("phase") == "split_update"]
    for index, attempt in enumerate(e.attempts(case)):
        allowed = Counter([*range(4), *(replaced if index == 0 else [])])
        extra = Counter(proc["stage"] for proc in attempt["processes"]) - allowed
        require(not extra, f"{case['id']}: {attempt['attempt_id']} started stages {sorted(extra.elements())} again")


def controller_ready(e, case):
    ready = [op for op in need(case, "operations") if op.get("op") == "controller_start" and op.get("ready") is True]
    if len(ready) != 1:
        raise Missing(f"{case['id']}: controller restart not observed")
    return need(ready[0], "settled_ns")


def history_survives(e, case):
    """The events that were visible before the controller was killed keep their place."""
    before = need(case, "events_before_controller_kill")
    after = need(case, "events_after_controller_restart")
    final = e.final_events(case)
    require(isinstance(before, list) and before and isinstance(after, list)
            and after[:len(before)] == before and final[:len(after)] == after,
            f"{case['id']}: events before the controller crash were lost or renumbered")
    return len(before)


# Checks ---------------------------------------------------------------------------
def gloo_timeout(e, seed):
    groups_seen = sum(exact_groups(e, case) for case in e.cases(seed))
    if not groups_seen:
        raise Missing("no process-group initialization observed")
    return f"{groups_seen} process groups use gloo with a 600 s timeout"


def crash_detection(e, seed):
    for case in e.cases(seed, *KILL_KINDS):
        for delay in crash_reports(e, case):
            e.measure("crash_detection_s", delay)
        # A local replacement keeps the peers. checks_local.py rejects any peer_aborted there.
        if case["kind"] != "local":
            peers_aborted(e, case, e.faults(case, "SIGKILL")[0])
    return "each killed stage produced exactly one correctly attributed worker_failed"


def _stalled_retry(e, case, attempt, release, link):
    """A retry can be fenced inside initialization or its first transfer."""
    owner = attempt["attempt_id"]
    ended = attempt["end_ns"] is not None and attempt["end_ns"] <= release
    fenced = any(row["event"].get("attempt_id") == owner and row["first_seen_ns"] <= release
                 for row in e.observed_events(case, "attempt_fenced"))
    if not (ended or fenced):
        return False
    initializing = set()
    for row in e.jsonl(case, "hooks_path"):
        if row.get("attempt_id") != owner or row["clock_ns"] >= release or row["stage"] not in link:
            continue
        if row["kind"] == "group_begin":
            initializing.add(row["stage"])
        elif row["kind"] == "group":
            initializing.discard(row["stage"])
        elif row["kind"] in ("send", "recv_begin") and row.get("peer") in link and row["peer"] != row["stage"]:
            return True
    return bool(initializing)


def hang_detection(e, seed):
    case = e.case(f"stop-{seed}")
    fault = e.faults(case, "SIGSTOP")[0]
    hangs = [(o, *_details(o)) for o in e.observed_events(case, "hang_detected")]
    require(len(hangs) == 1 and hangs[0][1].get("attempt_id") == fault["attempt_id"],
            f"{case['id']}: {len(hangs)} hang_detected events, expected one for the frozen stage {fault['stage']}")
    observation, _, details = hangs[0]
    require(details.get("reason") == "process_frozen" and details.get("stages") == [fault["stage"]]
            and details.get("link") is None,
            f"{case['id']}: classified {details.get('reason')} {details.get('stages')} {details.get('link')}")
    delay = observation["first_seen_ns"] - fault["at_ns"]
    require(delay >= 0, f"{case['id']}: process_frozen preceded the fault")
    e.measure("frozen_detection_s", delay)
    require(not e.observed_events(case, "worker_failed"), f"{case['id']}: frozen process reported as worker_failed")

    case = e.case(f"partition-{seed}")
    fault = e.faults(case, "link_drop")[0]
    link = sorted(need(fault, "link"))
    release = need(fault, "release_ns")
    hangs = [(o, *_details(o)) for o in e.observed_events(case, "hang_detected")]
    attempts = e.attempts(case)
    owners = {a["attempt_id"] for a in attempts}
    require(all(h[1].get("attempt_id") in owners for h in hangs), f"{case['id']}: hang for an unknown attempt")
    for attempt in attempts:
        mine = [h for h in hangs if h[1].get("attempt_id") == attempt["attempt_id"]]
        if attempt["start_ns"] >= release:
            require(not mine, f"{case['id']}: hang reported for {attempt['attempt_id']} on a restored link")
            continue
        faulted = attempt["attempt_id"] == fault["attempt_id"]
        stalled_from = max(attempt["start_ns"], fault["at_ns"])
        alive_until = attempt["end_ns"] if attempt["end_ns"] is not None else release
        # Brief overlap alone is insufficient. A reported incident or a
        # fenced, blocked call still needs attribution even on a short retry.
        if (not faulted and not mine and min(release, alive_until) - stalled_from < 60 * NS
                and not _stalled_retry(e, case, attempt, release, link)):
            continue
        wrong = [o for o in e.observed_events(case, "worker_failed")
                 if _details(o)[0].get("attempt_id") == attempt["attempt_id"]]
        require(not wrong, f"{case['id']}: dropped link reported as worker_failed")
        require(len(mine) == 1, f"{case['id']}: attempt {attempt['attempt_id']} stalled on the dropped link with "
                                f"{len(mine)} hang_detected events, expected one")
        observation, _, details = mine[0]
        require(details.get("reason") == "link_stall" and sorted(details.get("link") or []) == link
                and sorted(details.get("stages") or []) == link,
                f"{case['id']}: link drop classified {details.get('reason')}, link {details.get('link')}, "
                f"stages {details.get('stages')}")
        delay = observation["first_seen_ns"] - stalled_from
        require(delay >= 0, f"{case['id']}: link_stall preceded the fault")
        e.measure("link_detection_s", delay)
    return "frozen process and dropped link classified correctly"


def no_false_positive(e, seed):
    checked = 0
    for case in e.cases(seed, *HEALTHY_KINDS, "controller"):
        incident_free(e, case)
        if case["kind"] == "slowlink":
            e.faults(case, "link_delay")
        checked += 1
    return f"{checked} healthy jobs without incident events or extra attempts"


def whole_attempt_fencing(e, seed):
    transitions = 0
    for case in e.cases(seed, *RECOVERY_KINDS):
        for attempt in recovery_attempts(e, case):
            stages = Counter(proc["stage"] for proc in attempt["processes"])
            require(stages == Counter(range(4)),
                    f"{case['id']}: attempt {attempt['attempt_id']} ran stages {dict(stages)} (single-stage restart?)")
        transitions += fenced_transitions(e, case)
    return f"{transitions} attempt transitions fenced the whole cohort"


def restore_source(e, seed):
    restored = 0
    for case in e.cases(seed, *RECOVERY_KINDS):
        recovery_attempts(e, case)
        restored += newest_restored(e, case)
    require(restored, "no recovery attempt restored a checkpoint")
    return f"{restored} recovery attempts restored the newest valid manifest"


def recovery_progress(e, seed):
    for case in e.cases(seed, "kill", "stop", "ckptrace", "corrupt"):
        attempts = recovery_attempts(e, case)
        require(len(attempts) == 2, f"{case['id']}: one failure led to {len(attempts)} attempts")
        # Measured from the injection. An API poll can lag process startup.
        fault = e.faults(case, "SIGSTOP" if case["kind"] == "stop" else "SIGKILL")[0]
        e.measure("restored_step_s", restored_step_ns(e, case, attempts[1]) - fault["at_ns"])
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


def _outage_progress(e, case, killed, restart, diagnostic):
    """Look for training while the controller is absent, before deploy starts."""
    if restart <= killed:
        raise Missing(f"{case['id']}: no controller outage window")
    completed = e.completed_steps(case)
    controls = [end - completed[owner, step - 1] for (owner, step), end in completed.items()
                if (owner, step - 1) in completed and (end <= killed or completed[owner, step - 1] >= restart)]
    progress = [row["event"] for row in e.audit(case) if killed < row["at_ns"] < restart
                and row["event"] in ("fwd_end", "bwd_end", "step_end", "eval_end", "checkpoint_ready",
                                     "checkpoint_staged")]
    for row in e.jsonl(case, "hooks_path"):
        if row["kind"] == "recv" and row["bytes"] >= PAYLOAD_MIN_BYTES and killed < row["clock_ns"] < restart:
            progress.append("recv")
        if row["kind"] == "compute_span" and row["started_ns"] <= killed and row["clock_ns"] >= restart:
            # A single long operation can span the outage. The compute
            # thread cannot spend more CPU time outside it than wall time.
            outside = killed - row["started_ns"] + row["clock_ns"] - restart
            if row["cpu_ns"] > outside:
                progress.append("active_compute")
    diagnostic.update(progress=dict(Counter(progress)), outage_s=(restart - killed) / NS,
                      longest_healthy_step_s=max(controls) / NS if controls else None)
    if not progress:
        if controls and max(controls) < restart - killed:
            raise Failure(f"{case['id']}: no training progress during the controller outage")
        raise Missing(f"{case['id']}: could not resolve training progress during the controller outage")


def controller_restart(e, seed):
    case = e.case(f"controller-{seed}")
    kill = e.faults(case, "controller_kill")[0]
    ready_ns = controller_ready(e, case)
    attempts = e.attempts(case)
    require(len(attempts) == 1, f"{case['id']}: controller restart produced {len(attempts)} attempts")
    # On a fast host the job reaches its last step before the controller is back.
    finished = {(row["node"], row["pid"]) for row in e.events_of(case, "process_end")
                if row["next_step"] == e.spec(case)["max_steps"]}
    interrupted = [p["pid"] for p in attempts[0]["processes"] if p.get("end_ns") is not None
                   and p["end_ns"] < ready_ns and (p["node"], p["pid"]) not in finished]
    require(not interrupted, f"{case['id']}: stage processes {interrupted} stopped during the controller outage")
    e.require_terminal(case, "SUCCEEDED")
    restart = next(op for op in case["operations"] if op["op"] == "controller_start" and op.get("ready"))
    _outage_progress(e, case, kill["at_ns"], need(restart, "at_ns"), e.diagnostic("S19-REC-006", seed))
    preserved = history_survives(e, case)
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
    return f"running attempt adopted, {preserved} events preserved, {len(views)} catalogs, outage commits {outage}"


def restart_backoff(e, seed):
    case = e.case(f"crashloop-{seed}")
    starts = [row["start_ns"] for row in e.attempts(case)]
    require(len(starts) >= 2, f"{case['id']}: no relaunch to measure")
    for k in range(1, len(starts)):
        wanted = min(60, 5 * 2 ** (k - 1)) - 1
        gap = (starts[k] - starts[k - 1]) / NS
        require(gap >= wanted, f"{case['id']}: relaunch {k} after {gap:.1f} s, backoff requires >= {wanted + 1} s")
    return "exponential restart backoff observed"
