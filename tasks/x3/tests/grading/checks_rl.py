"""Check functions for the RL loop. Each takes (context, seed) and returns an observation dict,
raising Violation (FAIL), Incomplete (INCONCLUSIVE) or InfraError (ERROR_INFRA)."""
from __future__ import annotations

import base64
from bisect import bisect_left
from collections import defaultdict
from pathlib import Path
import re
import statistics
import struct
import sys

from model import Incomplete, require
from lineage import GROUP_SIZE
from objlog import ObjectLog, VERSION_KEY
from rewardlog import RewardLog
from plan import PAGE_LIMITS
from telemetry import check_events, collect_pages, parse_prometheus, series, single, spans

sys.path.insert(0, str(Path(__file__).resolve().parent / "oracle_workload"))
from prompts import PromptStream  # noqa: E402
import records  # noqa: E402

TRACEPARENT = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$")


def _setup(context, family, seed, index=0):
    case = context.case(family, seed)
    job = context.jobs(case)[index]
    return case, job, context.view(case, job)


def _publication(context, case, job, view):
    log = ObjectLog(case)
    return log, log.check_publication(view.job_id, context.tenant_bucket(job["tenant"], case), job["tenant"])


def _faults_applied(case, ids):
    applied = {f["id"]: f for f in case.faults() if f.get("applied_ns") is not None}
    missing = [i for i in ids if i not in applied]
    if missing:
        raise Incomplete("%s: planned faults not applied by the driver: %s" % (case.key, missing))
    return applied


def _drops_reconciled(context, case, job, view):
    """Without a stop or crash every acknowledged group is trained, or can never be and has one event that says why."""
    required = view.required_drops()
    discarded = sorted(key for key, reason in required.items() if reason in ("lost", "superseded"))
    require(not discarded, "acknowledged admissible groups were not trained: %s" % discarded[:5])
    events = context.final_list(case, job, "events")
    drops = {}
    for event in events:
        if event.get("type") == "group_dropped":
            key = (event["position"], event["version"])
            require(key not in drops, "group_dropped emitted twice for %s" % (key,))
            drops[key] = event["reason"]
    require(set(drops) == set(required), "group_dropped events %s differ from evidence-derived drops %s"
            % (sorted(drops)[:5], sorted(required)[:5]))
    for key, reason in required.items():
        require(drops[key] == reason, "%s group %s reported as %s" % (reason, key, drops[key]))
    return {"drops": len(required), "stale": sum(1 for r in required.values() if r == "stale")}


def _check_inputs(view, prompt_count):
    # A group outside the final lineage is replayed with the prompt that its own record names,
    # so the replay alone would accept a wrong prompt.
    stream = PromptStream(view.spec["seed"], prompt_count)
    for g in view.generations:
        require(g.prompt_id == stream.prompt_at(g.position),
                f"position {g.position} at version {g.version} used the wrong prompt")
    fields = ("seed", "initial_version", "total_updates")
    for attempt in view.attempts.values():
        require(all(attempt.start[k] == view.spec[k] for k in fields)
                and attempt.start["max_staleness"] == view.spec["max_staleness"]["versions"],
                "trainer context differs from the submitted job")


def _lineage_valid(context, case, job, view):
    context.require_terminal(case, job)
    observation = view.check_exactly_once(context.prompt_count())
    view.check_staleness()
    observation.update(_drops_reconciled(context, case, job, view))
    return observation


def _replay_compare(context, case, view, all_generations=False):
    reference = context.replay(case, view)
    for update, execution in enumerate(view.lineage()):
        for group in execution.batch["groups"]:
            expected = reference["groups"].get("%d:%d" % (group["position"], group["version"]))
            require(expected is not None, "replay lacks group %d:%d" % (group["position"], group["version"]))
            require(group["record_sha256"] == expected["record_sha256"],
                    "update %d trained a record of position %d version %d that differs from the replay"
                    % (update, group["position"], group["version"]))
        done = execution.done
        wanted = reference["updates"][str(update)]
        for name in ("param_sha256", "optim_sha256", "extra_sha256", "loss_hex", "mean_reward_hex"):
            require(done[name] == wanted[name], "update %d %s differs from the replay" % (update, name))
    if all_generations:
        for generation in view.generations:
            if generation.done is None or not view.initial <= generation.version <= view.initial + view.total:
                continue
            expected = reference["groups"].get("%d:%d" % (generation.position, generation.version))
            require(expected is not None, "replay lacks generated group %d:%d" % (generation.position, generation.version))
            require(generation.done["record_sha256"] == expected["record_sha256"],
                    "group %d:%d generated by %s differs from the reference for its key"
                    % (generation.position, generation.version, generation.worker))
    return reference


# ---------------------------------------------------------------------- versions and staleness
def version_tags(context, seed):
    case, job, view = _setup(context, "clean", seed)
    context.require_terminal(case, job)
    _, published = _publication(context, case, job, view)
    for load in view.loads:
        entry = published.get(load["version"])
        require(entry is not None and entry["end_ns"] <= load["at_ns"],
                "worker %s loaded version %d before it was published" % (load["worker"], load["version"]))
        require(load["param_sha256"] == entry["param_sha256"],
                "worker %s loaded version %d with weights that differ from its manifest" % (load["worker"], load["version"]))
    for generation in view.generations:
        loads = [l for l in view.loads if l["worker"] == generation.worker and l["pid"] == generation.pid and l["at_ns"] <= generation.begin_ns]
        require(loads and loads[-1]["version"] == generation.version,
                "group %d tagged version %d but the worker had loaded another version" % (generation.position, generation.version))
    return {"loads": len(view.loads), "groups": len(view.generations)}


def version_identity(context, seed):
    checked = 0
    family = "clean"
    case, job, view = _setup(context, family, seed)
    reference = context.replay(case, view)
    _, published = _publication(context, case, job, view)
    for version, entry in published.items():
        require(reference["versions"].get(str(version)) == entry["param_sha256"],
                "%s: published version %d differs from the lineage version" % (family, version))
    for load in view.loads:
        require(reference["versions"].get(str(load["version"])) == load["param_sha256"],
                "%s: a worker loaded weights for version %d that differ from the lineage" % (family, load["version"]))
    checked += len(published)
    _int64_exact(context, case, job, view, published)
    return {"published_versions": checked}


def _int64_exact(context, case, job, view, published):
    require(view.initial > 2 ** 53, "clean family must use an initial_version above 2^53")
    body, raw = context.final_job(case, job)
    text = raw.decode("utf-8").replace(" ", "")
    for field, value in (("initial_version", view.initial), ("latest_published_version", view.initial + view.total),
                         ("seed", view.spec["seed"])):
        require('"%s":%d' % (field, value) in text, "job body does not carry %s=%d as an exact integer" % (field, value))
    events = context.final_list(case, job, "events")
    versions = sorted(e["version"] for e in events if e.get("type") == "version_published")
    require(versions == sorted(published), "version_published events %s differ from published versions" % versions[:4])
    metrics = _quiescent_metrics(case)
    info = series(metrics, "rlpost_policy_version_info", job_id=view.job_id)
    require(len(info) == 1 and info[0][0].get("version") == str(view.initial + view.total) and info[0][1] == 1.0,
            "rlpost_policy_version_info does not carry the exact final version label")


# ---------------------------------------------------------------------- staleness, cadence, lineage
def staleness(context, seed):
    result = {}
    family = "clean"
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    lags = view.check_staleness()
    result[family] = {"max_lag": max(lags), **_drops_reconciled(context, case, job, view)}
    return result


def publish_cadence(context, seed):
    result = {}
    for family in ("clean", "tenancy"):
        case = context.case(family, seed)
        selected = [j for j in context.jobs(case) if family != "tenancy" or j.get("symbol") in ("A", "B")]
        require(selected, "%s: planned jobs not recorded" % family)
        for job in selected:
            view = context.view(case, job)
            _, published = _publication(context, case, job, view)
            allowed = required = view.published_versions_required()
            if family == "tenancy":
                # Whether A and B reach their last update is for the checks of the tenancy faults to decide.
                context.require_workload(case, (job["symbol"],))
                newest = view.initial + view.committed_before(case["ended_ns"])
                required = {version for version in allowed if version <= newest}
            else:
                context.require_terminal(case, job)
            require(required <= set(published) <= allowed, "%s: published versions %s differ from the cadence set %s"
                    % (family, sorted(published)[:6], sorted(required)[:6]))
            for generation in view.generations:
                entry = published.get(generation.version)
                require(entry is not None and entry["end_ns"] <= generation.begin_ns,
                        "%s: group generated with unpublished version %d" % (family, generation.version))
            result["%s:%s" % (family, job["job_id"])] = len(published)
    return result


def stale_waste(context, seed):
    case, job, view = _setup(context, "clean", seed)
    generated = sum(1 for g in view.generations if g.done is not None)
    stale = sum(1 for reason in view.required_drops().values() if reason == "stale")
    require(generated > 0, "no groups generated")
    require(stale <= 0.10 * generated, "stale drops %d exceed 10%% of %d generated groups" % (stale, generated))
    return {"generated": generated, "stale": stale}


def lineage(context, seed):
    result = {}
    family = "clean"
    case, job, view = _setup(context, family, seed)
    result[family] = _lineage_valid(context, case, job, view)
    drops = [e for e in context.final_list(case, job, "events") if e.get("type") == "group_dropped"]
    result[family]["peak_buffered_samples"] = _buffer_peak(view, drops)
    return result


def _buffer_peak(view, drops=(), decision_ns=0):
    """Count each acknowledged record until first delivery or its explicit drop, including rolled-back attempts."""
    limit = view.spec["buffer"]["max_samples"]
    dropped, delivered = defaultdict(list), defaultdict(list)
    if drops:
        # The public event carries Unix milliseconds. Use the earliest possible instant in that
        # millisecond and the largest observed clock offset so ties do not invent overflows.
        offsets = [row["at_unix_ns"] - row["at_ns"] for row in view.case.audit() if "at_unix_ns" in row]
        if not offsets:
            raise Incomplete("no audit clock sample for the drop events")
        offset = max(offsets)
        for event in drops:
            require(type(event.get("at_ms")) is int, "group_dropped lacks an integer timestamp")
            at = max(decision_ns, event["at_ms"] * 1_000_000 - offset)
            dropped[event["position"], event["version"]].append(at)
    for execution in view.all_executions():
        for group in execution.batch["groups"]:
            delivered[group["record_sha256"]].append(execution.batch_ns)
    for times in (*dropped.values(), *delivered.values()):
        times.sort()
    # Identical resubmissions share a reservation. A new generation after a drop may
    # have the same digest and needs its own reservation, even on the same worker.
    first_submit = {}
    for g in view.generations:
        if g.submitted_ns is None or g.done is None:
            continue
        times = dropped.get((g.position, g.version), ())
        index = bisect_left(times, g.begin_ns - 1_000_000)
        previous = times[index - 1] if index else 0
        following = times[index] if index < len(times) else None
        key = g.done["record_sha256"], previous, following
        first_submit[key] = min(first_submit.get(key, g.submitted_ns), g.submitted_ns)
    points = []
    for (digest, previous, end), start in first_submit.items():
        times = delivered[digest]
        index = bisect_left(times, previous)
        if index < len(times) and (end is None or times[index] < end):
            end = times[index]
        if end is None or end > start:
            points.append((start, GROUP_SIZE))
            if end is not None:
                points.append((end, -GROUP_SIZE))
    occupancy, peak = 0, 0
    for _, delta in sorted(points, key=lambda p: (p[0], p[1])):
        occupancy += delta
        peak = max(peak, occupancy)
    require(peak <= limit, "buffered samples reached %d, above buffer.max_samples %d" % (peak, limit))
    return peak


# ---------------------------------------------------------------------- rewards
def reward_billing(context, seed):
    result = {}
    family = "clean"
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    reference = context.replay(case, view)
    for generation in view.generations:
        if generation.done is None or not view.initial <= generation.version <= view.initial + view.total:
            continue
        expected = reference["groups"]["%d:%d" % (generation.position, generation.version)]["rewards_hex"]
        require(generation.done["rewards_hex"] == expected, "%s: rewards of group %d:%d differ from the reference rule-based reward"
                % (family, generation.position, generation.version))
    result[family] = _billed(context, case, job, view, RewardLog(case))
    return result


def _billed(context, case, job, view, log):
    """Every trained sample was billed under its own key and the job reports the ledger's number of keys."""
    log.check_keys_and_credentials(view, job["tenant"])
    billed = log.billed_keys(view.job_id)
    for execution in view.lineage():
        for group in execution.batch["groups"]:
            for index in range(8):
                key = "%s:%d:%d:%d" % (view.job_id, group["position"], group["version"], index)
                require(key in billed, "%s: trained sample %s has no billed reward request" % (case.key, key))
    reported = context.usage(case, job).get("reward_evaluations")
    require(reported == len(billed), "%s: usage.reward_evaluations %s differs from %d billed keys" % (case.key, reported, len(billed)))
    return len(billed)


# ---------------------------------------------------------------------- weights
def publish_atomicity(context, seed):
    result = {}
    family = "clean"
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    log, published = _publication(context, case, job, view)
    require(published, "%s: nothing was published" % family)
    result[family] = len(published)
    result["deleted_versions"] = _retention(context, case, job, view, log, published)
    return result


def load_consistency(context, seed):
    result = {}
    stale_starts = []
    family = "clean"
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    log, published = _publication(context, case, job, view)
    for load in view.loads:
        entry = published.get(load["version"])
        require(entry is not None and load["param_sha256"] == entry["param_sha256"],
                "%s: policy load of version %d does not equal its manifest" % (family, load["version"]))
    history = log.latest_history(view.job_id, context.tenant_bucket(job["tenant"], case))
    require(history and view.generations and view.loads, "%s: missing LATEST, generation or load" % family)
    for item in history:
        for generation in view.generations:
            if generation.begin_ns > item["end_ns"] and generation.version < item["value"]["version"]:
                stale_starts.append(generation.begin_ns - item["end_ns"])
    result[family] = {"loads": len(view.loads), "publications": len(history)}
    # Zero means all observed starts already used the latest published version.
    return {**result, "stale_start_s": max(stale_starts, default=0) / 1e9}


def _retention(context, case, job, view, log, published):
    """Versions inside the window or named by a retained checkpoint stay readable; every other one is deleted."""
    bucket = context.tenant_bucket(job["tenant"], case)
    keep, final = view.spec["checkpoint"]["keep_last"], view.initial + view.total
    commits = sorted(log.checkpoints(view.job_id, bucket), key=lambda c: c["end_ns"])
    # version -> the time from which it is protected no longer. A commit may take effect as soon as it is called.
    unprotected = {}
    for execution in sorted(view.all_executions(), key=lambda e: e.commit_begin_ns or 0):
        if execution.commit_begin_ns is None:
            continue
        committed = view.initial + execution.update + 1
        for version in published:
            if version != final and version < committed - view.staleness - 1:
                unprotected.setdefault(version, execution.commit_begin_ns)
    for index, commit in enumerate(commits):
        if commit["version"] not in unprotected:
            continue
        if index + keep >= len(commits):
            del unprotected[commit["version"]]
        else:
            unprotected[commit["version"]] = max(unprotected[commit["version"]], commits[index + keep]["start_ns"])

    deletions = log.deletions(view.job_id, bucket)
    for version, entry in deletions:
        require(version in unprotected and entry["end_ns"] >= unprotected[version],
                "version %d deleted while inside the retention window" % version)
    for version, entry in log.failed_version_reads(view.job_id, bucket):
        require(version in unprotected and entry["end_ns"] >= unprotected[version],
                "read of retained version %d failed with 404" % version)
    live = set()
    for entry in log.writes:
        match = VERSION_KEY.match(entry.get("key") or "")
        if entry["bucket"] == bucket and match and match.group("job") == view.job_id:
            (live.add if entry["method"] == "PUT" else live.discard)(entry["key"])
    remaining = {int(VERSION_KEY.match(key).group("version")) for key in live} & set(unprotected)
    require(not remaining, "versions %s are not fully deleted" % sorted(remaining)[:4])
    return len({version for version, _ in deletions})


# ---------------------------------------------------------------------- checkpoints
def checkpoint_cadence(context, seed):
    result = {}
    delays = []
    family = "clean"
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    log = ObjectLog(case)
    bucket = context.tenant_bucket(job["tenant"], case)
    commits = {c["version"]: c for c in log.checkpoints(view.job_id, bucket)}
    lineage_ = view.lineage()
    interval, keep = view.interval, view.spec["checkpoint"]["keep_last"]
    for update, execution in enumerate(lineage_):
        if (update + 1) % interval and update + 1 != view.total:
            continue
        version = view.initial + update + 1
        require(version in commits, "%s: no checkpoint committed for version %d" % (family, version))
        require(commits[version]["updates_applied"] == update + 1, "%s: checkpoint %d updates_applied wrong" % (family, version))
        later = update + interval
        if later < view.total and lineage_[later].commit_done_ns is not None:
            require(commits[version]["end_ns"] <= lineage_[later].commit_done_ns,
                    "%s: checkpoint %d committed more than one interval late" % (family, version))
    ordered = sorted(commits.values(), key=lambda c: c["end_ns"])
    removed = {}
    for entry in log.writes:
        key = entry.get("key") or ""
        if entry["bucket"] == bucket and entry["method"] == "DELETE" and key.startswith("jobs/%s/checkpoints/" % view.job_id):
            removed.setdefault(int(key.split("/")[3]), []).append((key, entry["end_ns"]))
    written = {}
    for entry in log.writes:
        key = entry.get("key") or ""
        if entry["bucket"] == bucket and entry["method"] == "PUT" and key.startswith("jobs/%s/checkpoints/" % view.job_id):
            written.setdefault(int(key.split("/")[3]), set()).add(key)
    for index, commit in enumerate(ordered):
        if index + keep >= len(ordered):
            continue
        obsolete = ordered[index + keep]["end_ns"]
        version = commit["version"]
        gone = {key: at for key, at in removed.get(version, [])}
        members = written.get(version, set())
        require(members, "%s: no writes for checkpoint %d" % (family, version))
        require(members <= set(gone), "%s: checkpoint %d not fully deleted" % (family, version))
        require(min(gone[key] for key in members) >= obsolete, "deleted a retained checkpoint")
        delays.append(max(gone[key] for key in members) - obsolete)
    result[family] = len(commits)
    if not delays:
        raise Incomplete("no obsolete checkpoint cleanup observed")
    retained = ordered[-keep:]
    listing = context.final_list(case, job, "checkpoints")
    require(len(listing) == len(retained), "wrong number of retained checkpoints in the final listing")
    states = context.replay(case, view)["state_at"]
    for commit, item in zip(retained, listing):
        require(isinstance(item, dict) and item.get("manifest_key") == commit["key"]
                and all(item.get(field) == commit[field] for field in ("version", "updates_applied", "manifest_sha256")),
                "retained checkpoint listing differs from the object store")
        updates = commit["updates_applied"]
        require(0 <= updates <= view.total and commit["version"] == view.initial + updates,
                "retained checkpoint version differs from its update count")
        log.check_retained(commit, bucket, job["tenant"], states[str(updates)])
    return {**result, "checkpoint_gc_s": max(delays) / 1e9}


# ---------------------------------------------------------------------- replay
def bitwise_replay(context, seed):
    result = {}
    family = "clean"
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    _replay_compare(context, case, view)
    result[family] = view.total
    return result


def keyed_sampling(context, seed):
    result = {}
    family = "clean"
    case, job, view = _setup(context, family, seed)
    reference = _replay_compare(context, case, view, all_generations=True)
    for probe in view.probes:
        expected = reference["probes"].get("%d:%d:%d" % (probe["prompt_id"], probe["version"], probe["sample_index"]))
        require(expected is not None, "replay lacks probe")
        body = records.probe_response(view.job_id, probe["request_id"], probe["prompt_id"], probe["version"], probe["sample_index"],
                                      expected["sample_key"], expected["param_sha256"], _Completion(expected))
        require(records.record_sha256(body) == probe["response_sha256"], "%s: Generate sample differs from its key's reference" % family)
    result[family] = {"groups": len(view.generations), "probes": len(view.probes)}
    return result


class _Completion:
    def __init__(self, expected):
        self.tokens = tuple(expected["tokens"])
        raw = bytes.fromhex(expected["logprobs_hex"])
        self.logprobs = struct.unpack("<%df" % (len(raw) // 4), raw)
        self.finish_reason = expected["finish_reason"]


# ---------------------------------------------------------------------- throughput
def _work_rate(context, family, seed):
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    reference = _replay_compare(context, case, view)
    lineage_ = view.lineage()
    require(view.total >= 8, "family too short for throughput")
    duration = lineage_[-1].done_ns - lineage_[3].done_ns
    work = 0
    by_record = {g.done["record_sha256"]: g.done["work"] for g in view.generations if g.done is not None}
    for execution in lineage_[4:]:
        for group in execution.batch["groups"]:
            work += by_record[group["record_sha256"]]
    if duration <= 0 or work <= 0:
        raise Incomplete("non-positive throughput interval or work")
    return case, job, view, work, duration, reference


def _alpha(case):
    baseline = case.get("baseline")
    if not baseline or len(baseline.get("runs", [])) != 5:
        raise Incomplete("%s: evaluator sampler baseline not measured" % case.key)
    runs = baseline["runs"]
    if any(any(type(run.get(k)) is not int or run[k] <= 0 for k in ("elapsed_ns", "positions")) for run in runs):
        raise Incomplete("invalid sampler baseline timing or work")
    values = [run["elapsed_ns"] / run["positions"] for run in runs]
    return statistics.median(values)


def efficiency(context, seed):
    case, job, view, work, duration, _ = _work_rate(context, "clean", seed)
    alpha = _alpha(case)
    workers = view.spec["rollout_workers"]
    value = alpha * work / (workers * duration)
    return {"rollout_efficiency": value, "efficiency": value, "work_positions": work, "window_s": duration / 1e9}


def commit_latency(context, seed):
    case, job, view = _setup(context, "clean", seed)
    durations = [(e.commit_done_ns - e.commit_begin_ns) / 1e9 for e in view.lineage() if e.commit_done_ns and e.commit_begin_ns]
    require(durations, "no commit timings")
    median = statistics.median(durations)
    require(median <= 1.5, "median commit_update %.2f s above 1.5 s" % median)
    return {"median_s": median}


# ---------------------------------------------------------------------- observability
def _quiescent_metrics(case):
    scrapes = [row for row in case.jsonl("metrics") if row.get("phase") == "quiescent"]
    if not scrapes:
        raise Incomplete("%s: no quiescent metrics scrape" % case.key)
    row = scrapes[-1]
    require(row.get("status") == 200, "quiescent metrics scrape returned %s" % row.get("status"))
    return parse_prometheus(base64.b64decode(row["body_b64"]).decode("utf-8"))


def metrics(context, seed):
    case, job, view = _setup(context, "clean", seed)
    context.require_terminal(case, job)
    data = _quiescent_metrics(case)
    expected_types = {"rlpost_updates_applied_total": "counter", "rlpost_samples_generated_total": "counter",
                      "rlpost_samples_consumed_total": "counter", "rlpost_groups_dropped_total": "counter",
                      "rlpost_staleness_versions": "histogram", "rlpost_reward_requests_total": "counter",
                      "rlpost_buffer_samples": "gauge", "rlpost_rollout_workers": "gauge",
                      "rlpost_policy_version_info": "gauge", "rlpost_job_state": "gauge"}
    for name, kind in expected_types.items():
        require(data["types"].get(name) == kind, "metric %s missing or not a %s" % (name, kind))
    labels = {"job_id": view.job_id, "tenant": job["tenant"]}
    require(single(data, "rlpost_updates_applied_total", **labels) == view.total, "updates_applied_total differs")
    require(single(data, "rlpost_samples_consumed_total", **labels) == 32 * view.total, "samples_consumed_total differs")
    drops = view.required_drops()
    for reason in ("stale", "superseded", "cancelled"):
        expected = sum(1 for r in drops.values() if r == reason)
        require(single(data, "rlpost_groups_dropped_total", reason=reason, **labels) == expected, "groups_dropped_total{%s} differs" % reason)
    lags = view.check_staleness()
    for bound in ("0", "1", "2", "3", "4", "8", "+Inf"):
        limit = float("inf") if bound == "+Inf" else int(bound)
        require(single(data, "rlpost_staleness_versions_bucket", le=bound, **labels) == sum(1 for lag in lags if lag <= limit),
                "staleness histogram bucket le=%s differs" % bound)
    require(single(data, "rlpost_staleness_versions_count", **labels) == len(lags), "staleness _count differs")
    require(single(data, "rlpost_staleness_versions_sum", **labels) == sum(lags), "staleness _sum differs")
    log = RewardLog(case)
    outcomes = {"ok": 0, "retryable_error": 0, "fatal_error": 0, "transport_error": 0}
    for entry in log.for_job(view.job_id):
        if not entry.get("delivered"):
            outcomes["transport_error"] += 1
        elif entry.get("status") == 200:
            outcomes["ok"] += 1
        else:
            outcomes["retryable_error" if entry.get("retryable") else "fatal_error"] += 1
    for outcome, count in outcomes.items():
        require(single(data, "rlpost_reward_requests_total", outcome=outcome, **labels) == count, "reward_requests_total{%s} differs" % outcome)
    state = series(data, "rlpost_job_state", **labels)
    require(sorted((l["state"], v) for l, v in state) == sorted((s, 1.0 if s == "SUCCEEDED" else 0.0)
                                                                 for s in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED")),
            "rlpost_job_state does not show SUCCEEDED only")
    return {"series": len(data["samples"])}


def traces(context, seed):
    case, job, view = _setup(context, "clean", seed)
    context.require_terminal(case, job)
    exported = spans(case)
    groups = [s for s in exported if s["name"] == "rlpost.rollout.group" and s["attributes"].get("rlpost.job_id") == view.job_id]
    by_id = {(s["trace_id"], s["span_id"]): s for s in exported}
    calls = {(s["trace_id"], s["span_id"]): s for s in exported if s["name"] == "rlpost.reward.call"}
    delays = []
    for span in exported:
        received = span.get("received_unix_ns")
        if type(received) is not int or received <= 0:
            raise Incomplete("missing collector timestamp for exported span")
        require(0 < span["end_unix_ns"] <= received, "invalid span end timestamp")
        delays.append(received - span["end_unix_ns"])
    trained = {(g["position"], g["version"]) for e in view.lineage() for g in e.batch["groups"]}
    tagged = {}
    for span in groups:
        attributes = span["attributes"]
        for name in ("rlpost.position", "rlpost.prompt_id", "rlpost.policy_version"):
            require(type(attributes.get(name)) is int, "group span attribute %s missing or not an int" % name)
        require(attributes.get("rlpost.tenant") == job["tenant"] and isinstance(attributes.get("rlpost.worker_id"), str),
                "group span tenant/worker attributes missing")
        tagged.setdefault((attributes["rlpost.position"], attributes["rlpost.policy_version"]), []).append(span)
    missing = trained - set(tagged)
    require(not missing, "trained groups without rlpost.rollout.group spans: %s" % sorted(missing)[:4])
    for entry in RewardLog(case).for_job(view.job_id):
        match = TRACEPARENT.match(entry.get("traceparent") or "")
        require(match is not None, "reward request without a valid traceparent")
        call = calls.get((match.group(1), match.group(2)))
        require(call is not None, "reward request traceparent does not identify an exported rlpost.reward.call span")
        parent = by_id.get((call["trace_id"], call["parent"]))
        require(parent is not None and parent["name"] == "rlpost.rollout.group", "reward.call span is not a child of a group span")
        require(call["attributes"].get("rlpost.reward_key") == entry["key"], "reward.call span key attribute differs")
    updates = [s for s in exported if s["name"] == "rlpost.trainer.update" and s["attributes"].get("rlpost.job_id") == view.job_id]
    by_update = {}
    for span in updates:
        by_update.setdefault(span["attributes"].get("rlpost.update_index"), []).append(span)
    for update, execution in enumerate(view.lineage()):
        spans_ = by_update.get(update)
        require(spans_, "no rlpost.trainer.update span for update %d" % update)
        expected = {(g["position"], g["version"]) for g in execution.batch["groups"]}
        ok = False
        for span in spans_:
            linked = set()
            for link in span["links"]:
                target = by_id.get((link["trace_id"], link["span_id"]))
                if target is not None and target["name"] == "rlpost.rollout.group":
                    linked.add((target["attributes"]["rlpost.position"], target["attributes"]["rlpost.policy_version"]))
            if linked == expected and len(span["links"]) == 4 and span["attributes"].get("rlpost.policy_version") == view.initial + update + 1:
                ok = True
        require(ok, "update %d span does not link exactly its four trained group spans" % update)
    publishes = [s for s in exported if s["name"] == "rlpost.weights.publish" and s["attributes"].get("rlpost.job_id") == view.job_id]
    require({s["attributes"].get("rlpost.policy_version") for s in publishes} >= view.published_versions_required(),
            "rlpost.weights.publish spans missing for published versions")
    return {"spans": len(exported), "span_export_s": max(delays) / 1e9}


def events(context, seed):
    result = {}
    family = "clean"
    case, job, view = _setup(context, family, seed)
    context.require_terminal(case, job)
    result[family] = sum(map(len, _events_match(context, case, job, view, *_publication(context, case, job, view)).values()))
    _small_pages(context, case, job)
    return result


def _events_match(context, case, job, view, log, published):
    """The events of a finished job by type, which name every publication, checkpoint and state exactly once and in order."""
    by_type = check_events(context.final_list(case, job, "events"))
    require([(e["version"], e["manifest_sha256"]) for e in by_type.get("version_published", [])]
            == [(version, published[version]["manifest_sha256"]) for version in sorted(published)],
            "%s: version_published events of job %s differ from the published versions" % (case.key, view.job_id))
    bucket = context.tenant_bucket(job["tenant"], case)
    commits = sorted({(c["version"], c["updates_applied"]) for c in log.checkpoints(view.job_id, bucket)})
    require([(e["version"], e["updates_applied"]) for e in by_type.get("checkpoint_committed", [])] == commits,
            "%s: checkpoint_committed events of job %s differ from the committed checkpoints" % (case.key, view.job_id))
    transitions = [(e["from"], e["to"]) for e in by_type.get("job_state", [])]
    require(transitions and transitions[0] == (None, "PENDING") and transitions[-1][1] == "SUCCEEDED",
            "%s: job_state events of job %s do not run from creation to SUCCEEDED" % (case.key, view.job_id))
    for previous, current in zip(transitions, transitions[1:]):
        require(previous[1] == current[0], "%s: job_state events of job %s are not contiguous" % (case.key, view.job_id))
    return by_type


def _small_pages(context, case, job):
    """Pages with a small limit return the same items as one large page, each exactly once and in order."""
    for kind, limit in PAGE_LIMITS.items():
        field, cursor = ("next_after_seq", "after_seq") if kind == "events" else ("next_after", "after")
        key = "seq" if kind == "events" else "version"
        name = "clean.page." + kind
        paged = [item[key] for item in collect_pages(case, name, field, cursor)]
        whole = [item[key] for item in context.final_list(case, job, kind)]
        require(paged == whole == sorted(set(whole)), "%s in pages of %d differ from the full listing" % (kind, limit))
        require(all(len(page.json()["items"]) <= limit for page in case.http_prefix(name + "#")),
                "a page of %s has more than %d items" % (kind, limit))


def memory(context, seed):
    result = {}
    family = "clean"
    case = context.case(family, seed)
    context.require_workload(case)
    pods = case.jsonl("pods")
    require(not any(p.get("oom_killed") for p in pods), "%s: a participant container was OOM-killed" % family)
    samples = case.jsonl("resources")
    require(samples, "no cgroup samples")
    roles = {p["pod"]: p.get("role") for p in pods if p.get("pod")}
    peaks = {}
    for sample in samples:
        role = roles.get(sample["pod"])
        peaks[(role, sample["pod"])] = max(peaks.get((role, sample["pod"]), 0), sample["memory_peak_bytes"])
    for (role, pod), peak in peaks.items():
        if role == "rollout":
            require(peak <= 1073741824, "rollout Pod %s memory peak %d above 1 GiB" % (pod, peak))
        elif role == "trainer":
            require(peak <= 2147483648, "trainer Pod %s memory peak %d above 2 GiB" % (pod, peak))
    require(any(r == "rollout" for r, _ in peaks) and any(r == "trainer" for r, _ in peaks), "rollout/trainer Pods not sampled")
    result[family] = {"pods": len(peaks)}
    return result
