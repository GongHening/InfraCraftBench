# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Judge the split-update incident using observer evidence and the serial oracle."""
from collections import defaultdict

from checks_obs import _scrapes
from evidence import PAYLOAD_MIN_BYTES, compare_trajectory, need, require
import promtext
import schedule_model as model


def _cohort(processes, fault, groups, hooks):
    stage, at = fault["stage"], fault["at_ns"]
    initial = [p for p in processes if p["start_ns"] <= at]
    later = [p for p in processes if p["start_ns"] > at]
    require(sorted(p["stage"] for p in initial) == list(range(4)) and len(later) == 1,
            "expected exactly four original stage processes and one replacement")
    old = {p["stage"]: p for p in initial}
    victim, replacement = old[stage], later[0]
    require(victim["pid"] == fault["pid"] and victim["node"] == fault["node"]
            and victim["exit_signal"] == 9 and replacement["stage"] == stage
            and replacement["node"] == victim["node"], "signal or replacement targeted the wrong process")
    require(victim["end_ns"] is not None and victim["end_ns"] <= replacement["start_ns"],
            "replacement overlapped its predecessor")
    require(len({p["pid"] for p in processes}) == 5
            and {p["attempt_id"] for p in processes} == {fault["attempt_id"]},
            "replacement must keep the original attempt and use a new PID")
    new = {**old, stage: replacement}
    require(all(p["end_ns"] is not None and p["end_ns"] >= replacement["start_ns"] for p in new.values()),
            "surviving rank did not live through the replacement")

    generations = []
    for original, roster in ((True, old), (False, new)):
        selected = [g for g in groups if (g["completed_ns"] < at) == original]
        urls = {g["rendezvous_id"] for g in selected}
        require(len(urls) == 1 and sorted(g["stage"] for g in selected) == list(range(4)),
                "each communication generation must rendezvous exactly once on each rank")
        url = urls.pop()
        for g in selected:
            p = roster[g["stage"]]
            require(url and (g["pid"], g["attempt_id"], g["rank"], g["backend"], g["world_size"],
                             g["timeout_seconds"]) == (p["pid"], p["attempt_id"], p["stage"], "gloo", 4, 600),
                    "observed Gloo group does not match its live cohort")
        generations.append((url, {s: p["pid"] for s, p in roster.items()}))
    require(generations[0][0] != generations[1][0], "reused the failed Gloo rendezvous")
    for s, proc in old.items():
        if s == stage:
            continue
        pid = proc["pid"]
        records = [h for h in hooks if h["pid"] == pid]
        require(len({need(h, "channel") for h in records}) == 1,
                f"rank {s} reconnected its telemetry channel during recovery")
        joined = next(g["completed_ns"] for g in groups if g["pid"] == pid and g["completed_ns"] >= at)
        retired = [h for h in records if h["kind"] == "group_retired"
                   and h["rendezvous_id"] == generations[0][0] and at <= h["clock_ns"] < joined]
        require(len(retired) == 1, f"rank {s} did not retire its original Gloo group before rejoining")
    return generations


def _updates(hooks, generations, fault, planned, last, reference):
    t, at = planned["trigger_step"], fault["at_ns"]
    early = planned["released"]
    grouped = defaultdict(list)
    for row in sorted(hooks, key=lambda h: h["clock_ns"]):
        if row["kind"] in ("adam_enter", "adam_return", "split_hold"):
            grouped[row["rendezvous_id"], row["stage"]].append(row)
    require(set(grouped) == {(url, s) for url, _ in generations for s in range(4)},
            "optimizer ran outside a registered Gloo generation")
    before, after, snapshots = [], [], {}
    for index, (url, roster) in enumerate(generations):
        steps = range(t + 1) if index == 0 else range(t, last + 1)
        for s, pid in roster.items():
            events = grouped[url, s]
            want = [(kind, step) for step in steps for kind in ("adam_enter", "adam_return")]
            if index == 0 and s in early:
                want.append(("split_hold", t))
            require([(h["kind"], h["step"]) for h in events] == want and all(h["pid"] == pid for h in events),
                    f"rank {s} optimizer calls do not cover the expected steps exactly once")
            entry, done = [h for h in events if h["step"] == t][:2]
            require(need(entry, "optimizer") == reference[t - 1]["stages"][s]["state"]["optimizer"],
                    f"rank {s} entered AdamW without the canonical moments from step {t - 1}")
            if index == 0:
                snapshots[s] = need(entry, "inputs")
                before.append(entry["clock_ns"])
                after.append(done["clock_ns"])
                require(entry["at_ns"] < at and (done["clock_ns"] < at) == (s in early),
                        "SIGKILL did not split the optimizer update two against two")
                if s in early:
                    require(events[-1]["at_ns"] < at, "released stage was not held before the kill")
            else:
                require(entry["clock_ns"] > at and snapshots[s] == need(entry, "inputs"),
                        f"rank {s} restored different parameters or computed different gradients")
    require(max(before) < min(after), "an optimizer completed before all ranks reached the barrier")
    return min(before)


def _audit(rows, generations, plan, fault):
    t = plan["faults"][0]["trigger_step"]
    released = plan["faults"][0]["released"]
    spec = plan["spec"]
    n = spec["max_steps"]
    evaluations = model.eval_steps(n)
    checkpoints = model.checkpoint_steps(n, spec["checkpoint"]["interval_steps"])
    for stage in range(4):
        stream = [r for r in rows if r["stage"] == stage]
        first, second = (roster[stage] for _, roster in generations)
        starts = [r["pid"] for r in stream if r["event"] == "process_start"]
        require(starts == ([first, second] if first != second else [first]),
                f"rank {stage} restarted outside the selected process")
        ends = [(r["pid"], r["next_step"]) for r in stream if r["event"] == "process_end"]
        require(ends == [(second, n)], f"rank {stage} missing final process_end or exited early")
        for kind, wanted in (("eval_end", evaluations), ("checkpoint_ready", checkpoints),
                             ("checkpoint_staged", checkpoints)):
            require([r["step"] for r in stream if r["event"] == kind] == wanted,
                    f"rank {stage} missing or extra {kind}")
        # Staging can overlap later compute. Exact compute order and its
        # placement between group_ready, restore and step_end cannot vary.
        actual = [(r["pid"], r["event"], r.get("step"), r.get("mb")) for r in stream
                  if r["event"] not in ("checkpoint_staged", "checkpoint_ready", "eval_end")]
        expected = []
        for idx, pid in enumerate((first, second)):
            if idx == 0 or first != second:
                expected.append((pid, "process_start", None, None))
            expected.extend([(pid, "group_ready", None, None), (pid, "restore", None, None)])
            for step in (range(t + 1) if idx == 0 else range(t, n)):
                for kind, mb in model.one_f_one_b(stage, spec["micro_batches"]):
                    op = "fwd" if kind == "F" else "bwd"
                    expected.extend([(pid, op + "_begin", step, mb), (pid, op + "_end", step, mb)])
                expected.append((pid, "step_end", step, None))
        expected.append((second, "process_end", None, None))
        require(actual == expected, f"rank {stage} skipped, replayed or reordered work outside the split")
        restores = [r for r in stream if r["event"] == "restore"]
        require([(r["source_step"], r["next_step"]) for r in restores] == [(None, 0), (t - 1, t)]
                and restores[1]["at_ns"] > fault["at_ns"], f"rank {stage} restored the wrong cut")
        old, new = [r for r in stream if r["event"] == "step_end" and r["step"] == t]
        require((old["at_ns"] < fault["at_ns"]) == (stage in released),
                "kill ordering differs from the two released step_end receipts")
        require(new["at_ns"] > fault["at_ns"], f"rank {stage} did not redo step {t} after the kill")


def _payloads(messages, generations, spec, t, barrier_ns):
    # Match complete ordered streams per direction, without mixing the
    # receipt clock of the audit socket and transport start timestamps.
    streams = defaultdict(list)
    rosters = dict(generations)
    for m in sorted(messages, key=lambda row: row["first_byte_ns"]):
        src, dst, url = m["src_stage"], m["dst_stage"], need(m, "rendezvous_id")
        require(url in rosters and rosters[url].get(src) == m["src_pid"] and rosters[url].get(dst) == m["dst_pid"],
                "traffic used a stale or foreign process")
        if url == generations[0][0]:
            require(m["last_byte_ns"] < barrier_ns, "old communication was not drained before the update")
        if m["bytes"] < PAYLOAD_MIN_BYTES:
            continue
        require(abs(src - dst) == 1 and need(m, "dtype") == "torch.float32" and need(m, "contiguous") is True,
                "payload type, contiguity or endpoints differ from the pipeline")
        streams[url, src, dst].append((m["bytes"], need(m, "shape")))
    n, length = spec["max_steps"], spec["seq_len"]
    for idx, (url, _) in enumerate(generations):
        steps = range(t + 1) if idx == 0 else range(t, n)
        for src in range(4):
            for dst in (src - 1, src + 1):
                if not 0 <= dst < 4:
                    continue
                want = []
                for step in steps:
                    sizes = model.sizes(spec["micro_batches"])
                    if src < dst and step in model.eval_steps(n):
                        sizes.append(8)
                    want.extend((model.payload_bytes(rows, length), [rows, length, 256]) for rows in sizes)
                require(streams[url, src, dst] == want,
                        f"generation {idx} link {src}->{dst} skipped or replayed payloads")


def _public(e, case, fault, t):
    events = e.final_events(case)
    allowed = {"job_submitted", "attempt_started", "checkpoint_committed", "worker_failed",
               "stage_replaced", "job_succeeded"}
    require(all(row["type"] in allowed for row in events), "unexpected incident or relaunch event")
    incident = [row for row in events if row["type"] in ("worker_failed", "stage_replaced")]
    require([row["type"] for row in incident] == ["worker_failed", "stage_replaced"]
            and all(row["attempt_id"] == fault["attempt_id"] for row in incident),
            "missing, duplicate or foreign replacement events")
    replaced = incident[1]["details"]
    require((replaced.get("stage"), replaced.get("source_step"), replaced.get("next_step"))
            == (fault["stage"], t - 1, t), "replacement event reports the wrong cut")
    seen = e.observed_events(case, "stage_replaced")
    require(len(seen) == 1 and seen[0]["event"] == incident[1]
            and seen[0]["first_seen_ns"] >= fault["at_ns"],
            "replacement missing or visible before the kill")
    e.measure("replacement_event_s", seen[0]["first_seen_ns"] - fault["at_ns"])
    status = [r["body"] for r in case["status_history"] if r["status"] == 200]
    require(status and all(r.get("automatic_launches") == 0 for r in status)
            and all(r.get("attempt") == 1 and r.get("attempt_id") == fault["attempt_id"]
                    for r in status if r.get("state") in ("RUNNING", "SUCCEEDED")),
            "status changed attempt or counted a whole relaunch")
    metrics = _scrapes(e, case)[-1][1]
    count = promtext.value(metrics, "heron_restarts_total", job_id=case["job_id"], reason="worker_failed")
    require(count == 1, "local replacement was not counted exactly once")


def local_recovery(e, seed):
    case = e.case(f"local-{seed}")
    e.require_terminal(case, "SUCCEEDED")
    plan, spec = e.plan(case), e.spec(case)
    target = plan["faults"][0]
    t = target["trigger_step"]
    fault = e.faults(case, "SIGKILL")[0]
    require(need(fault, "observed_step") == t, "kill did not target the selected optimizer step")
    hooks = e.jsonl(case, "hooks_path")
    processes = e.stage_processes(case)
    generations = _cohort(processes, fault, case["groups"], hooks)
    e.measure("replacement_s", max(p["start_ns"] for p in processes) - fault["at_ns"])
    barrier = _updates(hooks, generations, fault, target, spec["max_steps"] - 1, e.reference(case)["steps"])
    audit = e.audit(case)
    _audit(audit, generations, plan, fault)
    redo = max(row["at_ns"] for row in audit if row["event"] == "step_end" and row["step"] == t)
    e.measure("local_redo_s", redo - fault["at_ns"])
    compare_trajectory(e, case, require_complete=True)
    require(case["p2p_observer"]["complete"] is True, "incomplete Gloo traffic across generations")
    _payloads(e.p2p(case), generations, spec, t, barrier)
    _public(e, case, fault, t)
    expected = model.checkpoint_steps(spec["max_steps"], spec["checkpoint"]["interval_steps"])
    require(sorted(e.commits(case)) == expected and len(case["commits"]) == len(expected),
            "local snapshots altered the shared checkpoint schedule")
    require(sorted(r["details"]["step"] for r in e.final_events(case)
                   if r["type"] == "checkpoint_committed") == expected, "unexpected catalog events")
    require(not any(h["kind"] == "tensor_deserialize" for h in hooks),
            "local replacement deserialized a shared checkpoint")
    require(case["inventory"] and need(fault, "shared_extra_bytes") <= 1 << 20
            and all(need(s, "shared_extra_bytes") <= 1 << 20 for s in case["inventory"]),
            "shared storage exceeded the local recovery metadata limit")
    return f"split step {t} on stage {fault['stage']}, one replacement, three surviving peers and exact replay"
