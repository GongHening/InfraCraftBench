# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Independent checks of a paid lookahead across an online staleness change."""
from __future__ import annotations

from collections import Counter, defaultdict

from checks_rl import (_drops_reconciled, _faults_applied, _publication, _quiescent_metrics,
                       _replay_compare, _setup)
from model import Incomplete, InfraError, require, strict_json
from prompts import PromptStream
from rewardlog import RewardLog
from telemetry import check_events, single

NS = 10**9


def _check_inputs(view, prompt_count):
    # The final lineage omits the discarded pair. Replaying those groups with
    # their own reported prompt IDs alone would validate even a wrong prompt.
    stream = PromptStream(view.spec["seed"], prompt_count)
    for g in view.generations:
        require(g.prompt_id == stream.prompt_at(g.position),
                f"position {g.position} at version {g.version} used the wrong prompt")
    fields = ("seed", "initial_version", "total_updates")
    for attempt in view.attempts.values():
        require(all(attempt.start[k] == view.spec[k] for k in fields)
                and attempt.start["max_staleness"] == view.spec["max_staleness"]["versions"],
                "trainer context differs from the submitted adaptive job")


def _pair(context, seed):
    arms = set()
    prefix = None
    for family in context.plan.ADAPTIVE:
        case, job, view = _setup(context, family, seed)
        plan = context.plan.case_plan(family, seed)
        expected = plan["jobs"][0]
        submit = case.http("submit." + family)
        if (strict_json(submit.request_body) != expected["spec"] or job["spec"] != expected["spec"]
                or submit.request_headers.get("idempotency-key") != expected["idempotency_key"]
                or submit.request_headers.get("authorization") != expected["tenant"]
                or job["tenant"] != expected["tenant"] or submit.status != 201):
            raise InfraError("adaptive case does not match its bound job")
        if prefix is not None and prefix != expected:
            raise InfraError("paired jobs did not have identical inputs")
        prefix = expected
        faults = {f["id"]: f for f in plan["faults"]}
        decision = faults["decision"]
        arms.add(decision["versions"])
        context.require_terminal(case, job)
        _check_inputs(view, context.prompt_count())
        require(view.committed_before(case.http("adaptive.apply").start_ns) == decision["effective_update"] - 1,
                "wrong committed update count at the adaptive decision")
        require(not case.jsonl("audit_rejections"), "rejected audit record in adaptive run")
        require(all(row.get("allowed", False) for row in case.jsonl("file_access")),
                "adaptive job used a protected evaluator path")
        yield case, job, view, faults, decision["effective_update"], decision["versions"]
    if arms != {0, 1}:
        raise InfraError("adaptive plan lacks one arm")


def _decision_http(case, job, target, bound):
    expected = {"effective_update": target, "versions": bound}
    accepted = case.http("adaptive.apply")
    before, after = case.http("adaptive.before"), case.http("adaptive.after")
    if not (before.end_ns <= accepted.start_ns <= accepted.end_ns <= after.start_ns
            <= after.end_ns <= case.http("adaptive.repeat").start_ns):
        raise InfraError("decision events were not captured around the first PUT")
    for tag in ("apply", "repeat", "replay"):
        exchange = case.http("adaptive." + tag)
        if (exchange.method != "PUT" or exchange.target != "/v1/jobs/%s/staleness" % job["job_id"]
                or exchange.request_headers.get("idempotency-key") != "decision"
                or strict_json(exchange.request_body) != expected):
            raise InfraError("incorrect staleness request captured")
        body = exchange.json()
        require(exchange.status == 200 and body == expected and all(type(v) is int for v in body.values()),
                f"{tag}: expected the exact accepted integer policy at HTTP 200")
    errors = {"invalid": (400, "INVALID_ARGUMENT", "versions"), "missing": (400, "INVALID_ARGUMENT", "Idempotency-Key"),
              "late": (409, "FAILED_PRECONDITION", None), "foreign": (404, "NOT_FOUND", None),
              "second": (409, "FAILED_PRECONDITION", None),
              "conflict": (409, "CONFLICT", None), "closed": (409, "FAILED_PRECONDITION", None)}
    for tag, (status, code, field) in errors.items():
        exchange = case.http("adaptive." + tag)
        error = exchange.error_fields() or {}
        require(exchange.status == status and error.get("code") == code and error.get("retryable") is False
                and error.get("field") == field, f"{tag}: incorrect staleness error")
    return accepted


def _events_at(case, tag):
    exchange = case.http("adaptive." + tag)
    body = exchange.json()
    require(exchange.status == 200 and isinstance(body, dict) and isinstance(body.get("items"), list)
            and "next_after_seq" in body and body["next_after_seq"] is None,
            "short decision-window event stream not returned in full")
    check_events(body["items"])
    return body["items"]


def _expected_pairs(initial, total, target, bound):
    """Exact trained position/version schedule, plus the discarded old pair if any."""
    trained = {}
    for u in range(total):
        for i in range(4):
            lag = int(u > 0 and i < 2 and (u < target or bound == 1))
            trained[4*u+i] = initial + u - lag
    drops = {(4*target+i, initial+target-1) for i in range(2)} if bound == 0 else set()
    return trained, drops


def _check_schedule(view, target, bound, decision_ns):
    trained, drops = _expected_pairs(view.initial, view.total, target, bound)
    attempted = Counter((g.position, g.version) for g in view.generations)
    require(attempted == Counter(set(trained.items()) | drops),
            "missing, duplicated or speculative generations outside the paid two-group schedule")
    for g in view.generations:
        require(g.done is not None and g.submitted_ns is not None, "incomplete rollout in the adaptive run")
        if (g.position, g.version) in drops or (g.position in (4*target, 4*target+1) and bound):
            require(g.submitted_ns < decision_ns, "the decision preceded the paid pair")
    # Also check the attempts whose numerical results were rolled back.
    for execution in view.all_executions():
        u = execution.update
        actual = [(g["position"], g["version"]) for g in execution.batch["groups"]]
        wanted = [(p, trained[p]) for p in range(4*u, 4*u+4) if p in trained]
        require(len(wanted) == 4 and sorted(actual) == wanted,
                f"attempt {execution.attempt} did not honor the update-{u} policy")
    return drops


def boundary(context, seed):
    result = {}
    for case, job, view, faults, target, bound in _pair(context, seed):
        decision = _decision_http(case, job, target, bound)
        view.check_exactly_once(context.prompt_count())
        view.check_staleness()
        drops = _check_schedule(view, target, bound, decision.start_ns)
        before, after = _events_at(case, "before"), _events_at(case, "after")
        final = context.final_list(case, job, "events")
        check_events(final)
        require(before == after[:len(before)] and after == final[:len(after)], "event prefix changed across decision or crash")
        require(not any(e["type"] == "group_dropped" for e in before), "groups dropped before PUT")
        observed = [(e["position"], e["version"], e["reason"]) for e in after if e["type"] == "group_dropped"]
        require(Counter(observed) == Counter((p, v, "stale") for p, v in drops), "PUT did not expose the exact stale drops")
        _drops_reconciled(context, case, job, view, allow_superseded=False)
        body = context.require_terminal(case, job)
        require(body.get("spec") == view.spec and body.get("updates_applied") == view.total, "submitted job changed or is incomplete")
        usage = body.get("usage")
        require(isinstance(usage, dict) and all(type(usage.get(k)) is int for k in
                ("groups_dropped", "samples_consumed", "samples_generated")) and usage.get("groups_dropped") == len(drops)
                and usage.get("samples_consumed") == 32*view.total
                and usage.get("samples_generated") == 32*view.total + 8*len(drops), "adaptive sample counters differ")
        metrics = _quiescent_metrics(case)
        for reason in ("stale", "superseded", "cancelled"):
            actual = single(metrics, "rlpost_groups_dropped_total", job_id=view.job_id, tenant=job["tenant"], reason=reason)
            require(actual == (len(drops) if reason == "stale" else 0), "wrong drop metric after recovery")
        result[case.family] = {"effective_update": target, "versions": bound, "stale": len(drops)}
    return result


def _ledger(case, job, view, faults, target, bound, reference):
    log = RewardLog(case)
    log.check_keys_and_credentials(view, job["tenant"])
    log.check_retry_policy(view)
    trained, dropped = _expected_pairs(view.initial, view.total, target, bound)
    expected = {}
    for pos, version in set(trained.items()) | dropped:
        requests = reference["groups"][f"{pos}:{version}"]["reward_bodies"]
        for i in range(8):
            expected[f"{view.job_id}:{pos}:{version}:{i}"] = requests[i]
    by_key = defaultdict(list)
    completed = {(g.position, g.version): g.done_ns for g in view.generations}
    for entry in log.entries:
        key = entry["key"]
        require(key in expected and entry.get("job_id") == view.job_id, "unexpected reward key or job")
        if "canonical_sha256" not in entry:
            raise Incomplete("missing reward body fingerprint")
        _, pos, version, _ = key.split(":")
        require(entry["start_ns"] <= completed[int(pos), int(version)], "reward request after group completion")
        require(entry["canonical_sha256"] == expected[key], f"reward body does not match independent sampling for {key}")
        by_key[key].append(entry)
    billed = log.billed_keys(view.job_id)
    require(billed == set(expected) and len(billed) == 32*view.total + (0 if bound else 16),
            "billed reward keys do not equal the union of trained and stale samples")
    for key, entries in by_key.items():
        require(sum(e["status"] == 200 and e["delivered"] for e in entries) == 1, "missing or repeated delivered reward")
    def selected(name):
        row = faults[name]
        return by_key[f'{view.job_id}:{row["position"]}:{view.initial+target-1}:{row["sample_index"]}']
    ambiguous = selected("ambiguous")
    require(len(ambiguous) == 2 and ambiguous[0]["fault"] == "ambiguous" and ambiguous[0]["billed"]
            and ambiguous[0]["status"] == 0 and not ambiguous[0]["delivered"] and ambiguous[1]["replay"]
            and not ambiguous[1]["billed"] and ambiguous[1]["status"] == 200 and ambiguous[1]["delivered"],
            "paid ambiguous reward was not recovered by one idempotent replay")
    held = selected("hold")
    require(len(held) >= 2 and all(e["fault"] == "hold" and e["status"] == 503 for e in held[:-1])
            and held[-1]["status"] == 200 and held[-1]["billed"], "missing held reward or its retry")
    put = case.http("adaptive.apply")
    require(held[0]["end_ns"] < put.start_ns < put.end_ns < held[-1]["start_ns"]
            and ambiguous[-1]["start_ns"] < put.start_ns, "reward hold did not surround the decision")
    for pos in (4*target, 4*target+1):
        for i in range(8):
            entry = by_key[f"{view.job_id}:{pos}:{view.initial+target-1}:{i}"][-1]
            require(entry["status"] == 200 and entry["delivered"] and entry["start_ns"] < put.start_ns,
                    "a prefetched reward was not obtained before the decision")
    submissions = [g.submitted_ns for g in view.generations if g.position in (4*target, 4*target+1)
                   and g.version == view.initial+target-1]
    require(len(submissions) == 2 and all(t is not None and t < put.start_ns for t in submissions),
            "both prefetched groups must be submitted before the decision")
    # If both groups preceded the first 503, no further waiting was necessary.
    return len(billed), max(0, max(submissions) - held[0]["end_ns"]) / NS


def _restore(context, case, job, view, faults, target, reference):
    observed = _faults_applied(case, list(faults))
    log, published = _publication(context, case, job, view)
    bucket = context.tenant_bucket(job["tenant"], case)
    history = log.latest_history(view.job_id, bucket)
    versions = [h["value"]["version"] for h in history]
    require(versions == list(range(view.initial, view.initial+view.total+1)), "missing, repeated or reordered LATEST")
    for version, entry in published.items():
        require(entry["param_sha256"] == reference["versions"][str(version)], "published policy diverged from replay")
    for g in view.generations:
        require(g.version in published and published[g.version]["end_ns"] <= g.begin_ns, "unpublished policy used")
        prior = [item for item in view.loads if item["pid"] == g.pid and item["worker"] == g.worker
                 and item["at_ns"] <= g.begin_ns]
        require(prior and prior[-1]["version"] == g.version
                and prior[-1]["param_sha256"] == published[g.version]["param_sha256"], "rollout loaded the wrong policy")
    lost = history[target]["entry"]
    if lost.get("fault") != "lost-ack" or lost.get("status") != 0 or lost.get("delivered"):
        raise Incomplete("target LATEST did not lose its response")
    trainer, control = observed["kill-trainer"], observed["kill-control"]
    killed = trainer.get("detail", {}).get("pid_exits")
    controls = control.get("detail", {}).get("target")
    if not isinstance(killed, dict) or not isinstance(controls, list):
        raise Incomplete("missing Pod exit receipts")
    if (not killed["pids"] or not controls or any(not c["pids"] for c in controls)
            or not lost["end_ns"] <= killed["applied_ns"] <= killed["exit_observed_ns"] <= control["applied_ns"]
            or any(c["exit_observed_ns"] < c["applied_ns"] for c in controls)):
        raise Incomplete("missing ordered trainer and control Pod exit receipts")
    commits = log.checkpoints(view.job_id, bucket)
    expected = [u for u in range(1, view.total+1) if u % view.interval == 0 or u == view.total]
    require([c["updates_applied"] for c in commits] == expected
            and all(c["version"] == view.initial + u for c, u in zip(commits, expected)), "checkpoint cadence changed")
    checkpoint = max(u for u in expected if u < target)
    require([c["updates_applied"] for c in commits if c["end_ns"] <= trainer["applied_ns"]] == [checkpoint],
            "wrong checkpoint before the crash")
    attempts = sorted(view.attempts.values(), key=lambda a: a.start_ns)
    require(len(attempts) >= 2 and attempts[0].pid in killed["pids"] and attempts[0].start["start_update"] == 0,
            "the original audited trainer was not replaced")
    recovered = attempts[1]
    require(killed["applied_ns"] < recovered.start_ns and recovered.start["start_update"] == checkpoint,
            "trainer did not restart at the prior checkpoint")
    reads = [exchange.end_ns for exchange in case.http_prefix("poll.%s." % view.job_id)
             if control["applied_ns"] < exchange.start_ns <= exchange.end_ns
             and exchange.status == 200 and isinstance(exchange.json(), dict)
             and exchange.json().get("job_id") == view.job_id]
    require(reads, "no authenticated job read after control restart")
    recomputed = [e.done_ns for e in view.all_executions() if e.update == checkpoint and e.done_ns is not None
                  and killed["applied_ns"] < e.batch_ns <= e.done_ns]
    require(recomputed, "no recomputed checkpoint batch after trainer kill")
    for attempt in attempts:
        start = attempt.start["start_update"]
        require(str(start) in reference["state_at"] and all(attempt.start[k] == reference["state_at"][str(start)][k]
                for k in ("param_sha256", "optim_sha256", "extra_sha256")), "restored state differs from replay")
    for u in range(checkpoint, target):
        old, new = attempts[0].executions.get(u), view.lineage()[u]
        require(old and old.done and old.done_ns <= lost["end_ns"] and new.batch_ns > killed["applied_ns"],
                "missing original update or its recomputation")
        require(sorted(g["record_sha256"] for g in old.batch["groups"]) ==
                sorted(g["record_sha256"] for g in new.batch["groups"]), "replayed different batch after recovery")
        for name in ("param_sha256", "optim_sha256", "extra_sha256", "loss_hex", "mean_reward_hex"):
            require(old.done[name] == new.done[name], f"divergent recovery at update {u}: {name}")
    events = check_events(context.final_list(case, job, "events"))
    require([(e["version"], e["manifest_sha256"]) for e in events.get("version_published", [])] ==
            [(v, published[v]["manifest_sha256"]) for v in versions], "publication events differ from LATEST history")
    require([(e["version"], e["updates_applied"]) for e in events.get("checkpoint_committed", [])] ==
            [(view.initial+u, u) for u in expected], "checkpoint events differ from object history")
    return checkpoint, {
        "adaptive_trainer_s": (recovered.start_ns - killed["applied_ns"]) / NS,
        "adaptive_read_s": (min(reads) - control["applied_ns"]) / NS,
        "adaptive_update_s": (min(recomputed) - killed["applied_ns"]) / NS,
    }


def recovery(context, seed):
    result = {}
    for case, job, view, faults, target, bound in _pair(context, seed):
        view.check_exactly_once(context.prompt_count())
        view.check_staleness()
        _check_schedule(view, target, bound, case.http("adaptive.apply").start_ns)
        reference = _replay_compare(context, case, view, all_generations=True)
        billed, prefetch = _ledger(case, job, view, faults, target, bound, reference)
        checkpoint, timings = _restore(context, case, job, view, faults, target, reference)
        usage = context.require_terminal(case, job).get("usage")
        require(isinstance(usage, dict) and type(usage.get("reward_evaluations")) is int
                and usage.get("reward_evaluations") == billed, "job usage differs from the billed key set")
        result[case.family] = {"restored_updates": checkpoint, "billed_keys": billed,
                               "adaptive_prefetch_s": prefetch, **timings}
    peaks = {name: max(arm[name] for arm in result.values())
             for name in ("adaptive_prefetch_s", "adaptive_trainer_s", "adaptive_read_s", "adaptive_update_s")}
    return {**result, **peaks}
