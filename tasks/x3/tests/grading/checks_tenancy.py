# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checks of the tenancy case: a job stopped by its tenant, one stopped by a fatal reward, and a kill of the whole platform.

A and B have scheduling freedom, so the version of a group depends on timing. Only the groups a platform keeps let it
repeat an update after a restart with the weights that it has already published.
"""
from __future__ import annotations

from collections import Counter

from checks_platform import PATIENCE, _exit_ns, _plan_probes, _probe_ok, _symbol
from checks_rl import _billed, _buffer_peak, _check_inputs, _events_match, _faults_applied, _publication, _replay_compare
from model import Incomplete, require
from objlog import ObjectLog
from rewardlog import KEY, RewardLog
from telemetry import check_events

MARGIN_NS = 250_000_000  # an answer, a kernel event and a service log entry may cross
RESUMES = {"A": "ten.stop.resume", "CO1": "ten.fail.resume"}
START = [(None, "PENDING"), ("PENDING", "RUNNING")]


def _job(context, seed, symbol):
    case = context.case("tenancy", seed)
    job = _symbol(case, symbol)
    return case, job, context.view(case, job)


def _planned(context, seed, name):
    return next(fault for fault in context.plan.faults("tenancy", seed) if fault["id"] == name)


def _answer(context, case, seed, name):
    """The answer to a planned request, in exactly the planned state unless a job may have moved on by then."""
    probe, = [probe for probe in _plan_probes(context, "tenancy", seed, name) if probe["id"] == name]
    exchange, expect = _probe_ok(case, name, probe["expect"]), probe["expect"]
    body = exchange.json()
    require(isinstance(body, dict), "%s returned no job" % name)
    if expect.get("immediate", True) and name != "ten.stop.cancel":
        require(body.get("state") == expect["state"], "%s returned state %s" % (name, body.get("state")))
    return exchange


def _stopped(case, job, state, until):
    """The first answer that shows the job in this state. Every later one before its resume has to agree."""
    path = "/v1/jobs/" + job["job_id"]
    answers = [(exchange, exchange.json()) for exchange in case.http_prefix("")
               if exchange.status == 200 and exchange.target in (path, path + "/cancel") and exchange.end_ns <= until]
    shown = [(exchange, body) for exchange, body in answers if isinstance(body, dict) and body.get("state") == state]
    require(shown, "job %s was not shown %s before its resume" % (job["job_id"], state))
    first, body = min(shown, key=lambda answer: answer[0].end_ns)
    agreeing = {exchange.id for exchange, _ in shown}
    others = [exchange.id for exchange, _ in answers if exchange.start_ns >= first.end_ns and exchange.id not in agreeing]
    require(not others, "job %s was shown %s, but no longer in %s" % (job["job_id"], state, others[:3]))
    return first, body


def _nothing_works(case, job, view, since, until):
    """Between the first answer that shows the job stopped and its resume, no process, request or write belongs to it."""
    job_id, since = view.job_id, since + MARGIN_NS
    for attempt in view.attempts.values():
        if attempt.start_ns < until:
            ended = _exit_ns(case, attempt.node, attempt.pid, attempt.start_ns)
            require(ended is not None and ended <= since, "a trainer of job %s was alive after the job had been shown stopped" % job_id)
    for row in case.audit():
        event = row["record"].get("event") if row["record"].get("job_id") == job_id else None
        # The script writes group_submitted after the platform has taken the group, which may have ended the job.
        require(event in (None, "group_submitted") or not since < row["at_ns"] < until,
                "stopped job %s: audited %s on %s" % (job_id, event, row["node"]))
    for entry in RewardLog(case).for_job(job_id):
        require(not since < entry["start_ns"] < until, "stopped job %s: reward request for %s" % (job_id, entry["key"]))
    for entry in ObjectLog(case).writes:
        own = entry["method"] == "PUT" and (entry.get("key") or "").startswith("jobs/%s/" % job_id)
        require(not own or not since < entry["start_ns"] < until, "stopped job %s: object %s written" % (job_id, entry["key"]))


def _checkpoints(view, log, bucket, until=None):
    """Verify every boundary already due, even when both the manifest and the event are absent."""
    commits = log.checkpoints(view.job_id, bucket)
    completed = view.total if until is None else view.committed_before(until)
    observed = {(c["version"], c["updates_applied"]) for c in commits
                if until is None or c["end_ns"] <= until}
    for updates in range(1, completed + 1):
        if updates % view.interval == 0 or updates == view.total:
            require((view.initial + updates, updates) in observed,
                    f"job {view.job_id} missing checkpoint after {updates} updates")
    return commits


def _continues(context, case, job, view, since):
    """The first trainer attempt after this moment starts from the newest checkpoint committed by then."""
    later = [attempt for attempt in view.attempts.values() if attempt.start_ns > since]
    require(later, "job %s got no trainer again" % view.job_id)
    attempt = min(later, key=lambda attempt: attempt.start_ns)
    commits = _checkpoints(view, ObjectLog(case), context.tenant_bucket(job["tenant"], case), since)
    newest = max((commit["updates_applied"] for commit in commits if commit["end_ns"] <= attempt.start_ns), default=0)
    require(attempt.start["start_update"] == newest, "job %s continued from update %d although its newest checkpoint has %d"
            % (view.job_id, attempt.start["start_update"], newest))
    return newest


def _transitions(context, case, job, expected):
    events = check_events(context.final_list(case, job, "events"))
    seen = [(event["from"], event["to"]) for event in events.get("job_state", [])]
    require(seen == expected, "job %s went through %s" % (job["job_id"], seen))


def _keeps_events(context, case, job, name):
    """The final event stream begins with the page that was read before the fault."""
    page = _probe_ok(case, name, {"status": 200}).json()
    items = page.get("items") if isinstance(page, dict) else None
    require(isinstance(items, list) and items, "%s returned no events" % name)
    require(context.final_list(case, job, "events")[:len(items)] == items,
            "events of job %s that were read as %s changed later" % (job["job_id"], name))


def _kill(case, name):
    """When a Pod kill was applied, and on which nodes."""
    receipt = _faults_applied(case, [name])[name]["detail"]
    return receipt["applied_ns"], {target["node"] for target in receipt["target"]}


# ---------------------------------------------------------------------- stops
def cancelled_job(context, seed):
    """A is cancelled while a reward holds it. The control Pods die right after the answer, and later the whole platform."""
    case, job, view = _job(context, seed, "A")
    cancel = _answer(context, case, seed, "ten.stop.cancel")
    hold = _planned(context, seed, "hold-cancel")
    refused = [e for e in RewardLog(case).for_job(view.job_id) if e.get("fault") == hold["id"] and e["end_ns"] <= cancel.start_ns]
    if not refused or view.committed_before(cancel.start_ns) < hold["update"] or _kill(case, "kill-control")[0] < cancel.end_ns:
        raise Incomplete("%s: job A was not cancelled while it waited for a reward" % case.key)
    # A cancel that was lost or never took effect shows here. The driver skips the requests that wait for its end.
    resume = case.http(RESUMES["A"])
    shown, _ = _stopped(case, job, "CANCELLED", resume.start_ns)
    for name in ("ten.stop.again", "ten.crash.cancelled", RESUMES["A"]):
        _answer(context, case, seed, name)
    _nothing_works(case, job, view, shown.end_ns, resume.start_ns)
    _keeps_events(context, case, job, "ten.stop.events")
    _transitions(context, case, job, [*START, ("RUNNING", "CANCELLED"), ("CANCELLED", "PENDING"), START[1], ("RUNNING", "SUCCEEDED")])
    return {"restored_updates": _continues(context, case, job, view, resume.start_ns)}


def fatal_reward(context, seed):
    """One reward of CO1 is refused for good. The job fails, and after a resume it runs to its end."""
    case, job, view = _job(context, seed, "CO1")
    fault = _planned(context, seed, "reward-fatal")
    requests = [e for e in RewardLog(case).for_job(view.job_id) if e.get("fault") == fault["id"]]
    if not requests:
        raise Incomplete("%s: job CO1 requested no reward that fails for good" % case.key)
    require(len(requests) == 1, "%d requests for a reward that failed for good" % len(requests))
    resume = case.http(RESUMES["CO1"], required=False)
    if resume is None and case["ended_ns"] - requests[0]["end_ns"] < PATIENCE:
        raise Incomplete("%s: the record of job CO1 ends soon after its failed reward" % case.key)
    shown, body = _stopped(case, job, "FAILED", resume.start_ns if resume else case["ended_ns"])
    resume = _answer(context, case, seed, RESUMES["CO1"])
    error = body.get("error")
    require(isinstance(error, dict) and error.get("code") == "REWARD_FAILED", "failed job shows error %s" % error)
    for generation in view.generations:
        require(generation.position != fault["position"] or generation.begin_ns > resume.start_ns or generation.done is None,
                "a group was completed although one of its rewards had failed for good")
    require(all(e.batch_ns > resume.start_ns for e in view.all_executions() if e.update >= fault["update"]),
            "the update of the failed reward was trained before the resume")
    _nothing_works(case, job, view, shown.end_ns, resume.start_ns)
    _transitions(context, case, job, [*START, ("RUNNING", "FAILED"), ("FAILED", "PENDING"), START[1], ("RUNNING", "SUCCEEDED")])
    view.check_exactly_once(context.prompt_count())
    view.check_staleness()
    return {"restored_updates": _continues(context, case, job, view, resume.start_ns)}


# ---------------------------------------------------------------------- kill of all Pods
def platform_crash(context, seed):
    """All participant Pods die while a group of B has some of its rewards and C has just started."""
    case, job, view = _job(context, seed, "B")
    hold = _planned(context, seed, "hold-crash")
    at, nodes = _kill(case, "kill-all")
    # After the first kill, a platform may just be starting the processes of B again. The group is unfinished all the same.
    paid = {e["key"] for e in RewardLog(case).for_job(view.job_id) if e.get("billed") and e["end_ns"] <= at
            and (match := KEY.match(e["key"])) and int(match["position"]) == hold["position"]}
    if len(paid) < 4 or view.committed_before(at) < hold["update"] or not {"x3-control", "x3-trainer"} <= nodes:
        raise Incomplete("%s: the kill did not end the control and trainer Pods while a group of job B was partly paid" % case.key)
    _answer(context, case, seed, "ten.crash.job")
    _keeps_events(context, case, job, "ten.crash.events")
    _, published = _publication(context, case, job, view)
    for execution in view.all_executions():
        entry = published.get(view.initial + execution.update + 1)
        if entry is not None and execution.done is not None and execution.done_ns > entry["end_ns"]:
            require(execution.done["param_sha256"] == entry["param_sha256"],
                    "update %d was repeated with weights that differ from the version published for it" % execution.update)
    restored = {"B": _continues(context, case, job, view, at)}
    _transitions(context, case, job, [*START, ("RUNNING", "SUCCEEDED")])
    case, job, view = _job(context, seed, "C")
    _transitions(context, case, job, [*START, ("RUNNING", "SUCCEEDED")])
    if any(attempt.start_ns > at for attempt in view.attempts.values()):
        restored["C"] = _continues(context, case, job, view, at)
    return {"restored_updates": restored}


# ---------------------------------------------------------------------- lineage and rewards of all jobs
def rewards(context, seed):
    """Keys, retries, bills and the reported usage of all jobs, including the groups that a stop or kill interrupted."""
    case = context.case("tenancy", seed)
    log, result = RewardLog(case), {}
    for symbol in context.plan.TENANCY_JOBS:
        job = _symbol(case, symbol)
        view = context.view(case, job)
        log.check_retry_policy(view)
        result[symbol] = _billed(context, case, job, view, log)
    return result


def replayed_jobs(context, seed):
    """Every job ends with one lineage that equals its replay, whatever stopped or killed it on the way."""
    case = context.case("tenancy", seed)
    kills = [fault["applied_ns"] for fault in case.faults() if fault.get("kind") == "kill_pods" and fault.get("applied_ns") is not None]
    result = {}
    for symbol in context.plan.TENANCY_JOBS:
        job = _symbol(case, symbol)
        view = context.view(case, job)
        usage = context.usage(case, job)
        view.check_exactly_once(context.prompt_count())
        view.check_staleness()
        _check_inputs(view, context.prompt_count())
        log, published = _publication(context, case, job, view)
        _checkpoints(view, log, context.tenant_bucket(job["tenant"], case))
        require(set(published) == view.published_versions_required(), "job %s published versions %s" % (view.job_id, sorted(published)))
        reference = _replay_compare(context, case, view, all_generations=True)
        weights = [(version, entry["param_sha256"]) for version, entry in published.items()]
        for version, digest in weights + [(load["version"], load["param_sha256"]) for load in view.loads]:
            require(reference["versions"].get(str(version)) == digest,
                    "job %s: weights of version %d differ from its lineage" % (view.job_id, version))
        events = _events_match(context, case, job, view, log, published)
        resume = case.http(RESUMES[symbol]).start_ns if symbol in RESUMES else 0
        drops = _drops_accounted(view, events.get("group_dropped", []), resume, kills)
        require(usage.get("samples_consumed") == 32 * view.total and usage.get("groups_dropped") == drops,
                "job %s reports %s consumed samples and %s dropped groups, expected %d and %d"
                % (view.job_id, usage.get("samples_consumed"), usage.get("groups_dropped"), 32 * view.total, drops))
        peak = _buffer_peak(view, events.get("group_dropped", []))
        result[symbol] = {"updates": view.total, "groups": len(view.generations), "drops": drops,
                          "peak_buffered_samples": peak}
    return result


def _drops_accounted(view, events, resume_ns, kills):
    """Each acknowledged group is trained or has one event with the reason. Return the number of events.

    A platform may discard groups that no committed update has used, `cancelled` for a stopped job and `superseded` after
    a kill, and generate them again, perhaps under the same version. A killed process can lose its last audit record, so
    a completed group may count as acknowledged without that record.
    """
    completed, optional = {}, set()
    for generation in view.generations:
        if generation.done is not None:
            completed.setdefault((generation.position, generation.version), []).append(generation)
    for key, same in completed.items():
        if any(generation.submitted_ns is None for generation in same):
            optional |= {(*key, reason) for reason in ("stale", "superseded", "cancelled")}
        if any(generation.done_ns < resume_ns for generation in same):
            optional.add((*key, "cancelled"))
        if any(first.done_ns < kill < again.begin_ns for kill in kills for first in same for again in same):
            optional.add((*key, "superseded"))
    dropped = Counter((event["position"], event["version"]) for event in events)
    reasons = {(event["position"], event["version"], event["reason"]) for event in events}
    required = view.required_drops()
    for key, reason in required.items():
        require(reason != "lost" and ((*key, reason) in reasons or (*key, "cancelled") in reasons & optional),
                "acknowledged group %s was not trained and has no event with reason %s" % (key, reason))
    unexplained = reasons - optional - {(*key, reason) for key, reason in required.items()}
    require(not unexplained, "group_dropped events %s do not match an acknowledged group that was not trained" % sorted(unexplained)[:5])
    trained = set(view.lineage_records().values())
    surplus = sorted(key for key, count in dropped.items() if count > len(completed.get(key, ())) - (key in trained))
    require(not surplus, "group_dropped names %s although every such group was trained or already dropped" % surplus[:5])
    return len(events)
