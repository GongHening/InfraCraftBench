"""Deterministic evaluator plan (x3-plan-v1): cases, jobs, concrete faults and probe matrices.

The grader writes the plan to OUT/plan.json and binds its sha256 into the driver request.
Predicates read the same in-memory plan; nothing here is participant-visible except the
job shapes (contracts/gen_jobs.py is a byte copy of task/workload/gen_jobs.py of the starting tree).
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "contracts"))
import gen_jobs  # noqa: E402

from matrix_config import ALL_SEEDS, FAMILIES, seeds_for  # noqa: E402

SEEDS = seeds_for(json.loads((Path(__file__).resolve().parents[1] / "profile.json").read_bytes()))
INT64_MAX = (1 << 63) - 1
SDK_LANGUAGES = ("python", "go", "javascript", "typescript", "rust", "java", "cpp")
TIMEOUT_S = {"deploy": 1800, "api": 2400, "clean": 2400, "scale1": 2400, "onpolicy": 2400, "rollout_faults": 3000,
             "trainer_faults": 3000, "control_faults": 3000, "reward_faults": 3000, "restart": 3600, "memory": 3600,
             "hotswap": 2400, "tenancy": 3600, "sdk_live": 3600, "adaptive_a": 2400, "adaptive_b": 2400}
ADAPTIVE = ("adaptive_a", "adaptive_b")
PAGE_LIMITS = {"versions": 5, "checkpoints": 1, "events": 10}
TENANCY_JOBS = ("A", "B", "C", "CO1", "CO2")  # symbols bound by tenancy_probes


def pick(seed: int, family: str, tag: str, low: int, high: int) -> int:
    digest = hashlib.sha256(("x3-plan:%d:%s:%s" % (seed, family, tag)).encode()).digest()
    return low + int.from_bytes(digest[:8], "little") % (high - low + 1)


# Shorten evaluator runs while preserving the public workload generator as supplied.
UPDATE_LIMITS = {
    "clean": 16,
    "onpolicy": 8,
    "rollout_faults": 12,
    "trainer_faults": 12,
    "control_faults": 12,
    "memory": 24,
}


def jobs(family: str, seed: int) -> list:
    result = []
    key_family = "adaptive" if family in ADAPTIVE else family
    for index, job in enumerate(gen_jobs.jobs(family, seed)):
        spec = job["spec"]
        if family in UPDATE_LIMITS:
            spec["total_updates"] = UPDATE_LIMITS[family]
        result.append({"plan_index": index, "tenant": job["tenant"], "spec": spec,
                       "idempotency_key": "x3-%s-%d-%d" % (key_family, seed, index)})
    return result


def faults(family: str, seed: int) -> list:
    p = lambda tag, low, high: pick(seed, family, tag, low, high)  # noqa: E731
    if family in ADAPTIVE:
        # A common prefix in both arms, including the retry and the checkpoint at 4.
        target = 5 + ALL_SEEDS.index(seed)
        return [
            {"id": "hold", "kind": "reward_unavailable", "position": 4 * target - 1, "sample_index": 7},
            {"id": "ambiguous", "kind": "reward_ambiguous",
             "position": 4 * target + pick(seed, "adaptive", "position", 0, 1),
             "sample_index": pick(seed, "adaptive", "sample", 0, 7)},
            {"id": "decision", "kind": "staleness_put", "effective_update": target,
             "versions": (ADAPTIVE.index(family) + ALL_SEEDS.index(seed)) % 2},
            {"id": "lost-ack", "kind": "objstore_reset_after_commit", "relative_version": target},
            {"id": "kill-trainer", "kind": "kill_pod", "role": "trainer"},
            {"id": "kill-control", "kind": "kill_pods", "role": "control"}]
    if family == "rollout_faults":
        return [
            {"id": "kill-generation", "kind": "kill_pod", "role": "rollout", "trigger": {"event": "group_begin", "after_update": p("a", 3, 5), "after_samples": 3}},
            {"id": "partition", "kind": "partition", "role": "rollout", "duration_s": 30, "trigger": {"event": "update_done", "update": p("e", 7, 8)}}]
    if family == "trainer_faults":
        return [
            {"id": "kill-in-update", "kind": "kill_pod", "role": "trainer", "trigger": {"event": "batch_begin", "update": p("a", 4, 7)}},
            {"id": "kill-in-publish", "kind": "kill_pod", "role": "trainer", "trigger": {"event": "shard_put", "after_update": p("b", 8, 9)}}]
    if family == "control_faults":
        return [
            {"id": "kill-control-1", "kind": "kill_pods", "role": "control", "trigger": {"event": "update_done", "update": p("a", 4, 5)}},
            {"id": "ostore-503", "kind": "objstore_unavailable", "methods": ["PUT"], "probability": 0.5, "duration_s": 15, "trigger": {"event": "update_done", "update": p("b", 6, 7)}},
            {"id": "ostore-reset", "kind": "objstore_reset_after_commit", "methods": ["PUT"], "probability": 0.2, "duration_s": 15, "trigger": {"event": "update_done", "update": p("b", 6, 7)}}]
    if family == "reward_faults":
        fatal_position = p("fatal", 40, 47)
        return [
            {"id": "rw-503", "kind": "reward_rule", "rule": {"id": "rw-503", "action": "unavailable", "attempts": [1], "probability": 0.15, "seed": seed}},
            {"id": "rw-ambiguous", "kind": "reward_rule", "rule": {"id": "rw-ambiguous", "action": "ambiguous", "attempts": [1], "probability": 0.10, "seed": seed + 1, "delay_ms": 3000}},
            {"id": "rw-429", "kind": "reward_rule", "rule": {"id": "rw-429", "action": "rate_limited", "attempts": [1], "probability": 0.05, "seed": seed + 2, "retry_after_s": 2}},
            {"id": "rw-500r", "kind": "reward_rule", "rule": {"id": "rw-500r", "action": "internal_retryable", "attempts": [1, 2], "probability": 0.05, "seed": seed + 3}},
            {"id": "rw-outage", "kind": "reward_outage", "duration_s": 20, "trigger": {"event": "update_done", "update": p("outage", 5, 7)}},
            {"id": "rw-fatal", "kind": "reward_fatal", "position": fatal_position, "sample_index": p("fatal-index", 0, 7),
             "then": ["wait_failed", "clear_fault", "resume"]}]
    if family == "restart":
        return [
            {"id": "kill-all", "kind": "kill_pods", "role": "all", "trigger": {"event": "update_done", "update": p("a", 6, 9)}},
            {"id": "down-up", "kind": "down_up", "trigger": {"event": "update_done", "update": p("b", 12, 14)}},
            {"id": "cancel-resume", "kind": "cancel_resume", "cancels": 2, "trigger": {"event": "update_done", "update": p("c", 17, 19)}}]
    if family == "tenancy":
        return [{"id": "kill-control-after-quota", "kind": "kill_pods", "role": "control", "trigger": {"event": "probe", "probe": "ten.quota.set"}}]
    return []


def _job_body(spec, **changes):
    body = json.loads(json.dumps(spec))
    for path, value in changes.items():
        target = body
        parts = path.split(".")
        for part in parts[:-1]:
            target = target[part]
        if value is _DELETE:
            target.pop(parts[-1], None)
        else:
            target[parts[-1]] = value
    return body


_DELETE = object()


def _text(value) -> str:
    return json.dumps(value, separators=(",", ":"))


def validation_probes(seed: int, spec: dict) -> list:
    """Check invalid input and its lack of side effects before any job is submitted."""
    total = spec["total_updates"]
    probes = []

    def add(identifier, token, method, path, expect, body=None, headers=None):
        probes.append({"id": identifier, "token": token, "method": method, "path": path, "body_text": body,
                       "headers": headers or {}, "expect": expect, "when": None, "bind": None})
    invalid = [
        ("[]", ""),
        ('{"name":"a","name":"b"}', ""),
        (_text(_job_body(spec, priority=1)), "priority"),
        (_text(_job_body(spec, seed=_DELETE)), "seed"),
        (_text(_job_body(spec, seed=str(spec["seed"]))), "seed"),
        (_text(_job_body(spec, seed=INT64_MAX + 1)), "seed"),
        (_text(_job_body(spec)).replace('"total_updates":%d' % total, '"total_updates":%d.0' % total), "total_updates"),
        (_text(_job_body(spec, total_updates=0)), "total_updates"),
        (_text(_job_body(spec, rollout_workers=5)), "rollout_workers"),
        (_text(_job_body(spec, **{"max_staleness.versions": 9})), "max_staleness.versions"),
        (_text(_job_body(spec, **{"max_staleness.seconds": 30})), "max_staleness.seconds"),
        (_text(_job_body(spec, **{"max_staleness.versions": 1, "weight_sync.publish_every_updates": 3})), "weight_sync.publish_every_updates"),
        (_text(_job_body(spec, initial_version=INT64_MAX - 3, total_updates=4)), "initial_version"),
        (_text(_job_body(spec, **{"buffer.max_samples": 36})), "buffer.max_samples"),
        (_text(_job_body(spec, **{"checkpoint.keep_last": 0})), "checkpoint.keep_last"),
        (_text(_job_body(spec, name="Bad_Name")), "name"),
        (_text(_job_body(spec, extra=True, seed=_DELETE)), "extra"),
        (_text(_job_body(spec, total_updates=2 ** 40)), "total_updates"),
    ]
    adaptive = jobs("adaptive_a", seed)[0]["spec"]
    for changes in ({"max_staleness.prefetch_groups": True}, {"max_staleness.prefetch_groups": 3},
                    {"max_staleness.versions": 0}, {"weight_sync.publish_every_updates": 2},
                    {"rollout_workers": 1}, {"buffer.max_samples": 56}, {"total_updates": 1}):
        invalid.append((_text(_job_body(adaptive, **changes)), "max_staleness.prefetch_groups"))
    add("val.list.before", "orchid", "GET", "/v1/jobs?limit=100", {"status": 200})
    for index, (body, field) in enumerate(invalid):
        add("val.%02d" % index, "orchid", "POST", "/v1/jobs",
            {"status": 400, "code": "INVALID_ARGUMENT", "retryable": False, "field": field},
            body=body, headers={"Idempotency-Key": "inv-%d-%02d" % (seed, index)})
    add("val.nokey", "orchid", "POST", "/v1/jobs", {"status": 400, "code": "INVALID_ARGUMENT", "retryable": False, "field": "Idempotency-Key"},
        body=_text(spec))
    add("val.list.after", "orchid", "GET", "/v1/jobs?limit=100", {"status": 200, "same_as": "val.list.before"})
    return probes


def clean_probes(seed: int, job: dict) -> dict:
    """Quick requests around the one job J of the clean family, by the moment at which they are sent."""
    spec, key = job["spec"], {"Idempotency-Key": job["idempotency_key"]}
    initial, final = spec["initial_version"], spec["initial_version"] + spec["total_updates"]
    stages = {"running": [], "late": [], "closing": []}

    def add(stage, identifier, method, path, expect, body=None, headers=None):
        stages[stage].append({"id": "clean." + identifier, "token": job["tenant"], "method": method, "path": path,
                              "body_text": body, "headers": headers or {}, "expect": expect, "when": None, "bind": None})

    def generate(stage, name, version, expect, prompt=1, index=0):
        add(stage, "err." + name, "POST", "/v1/jobs/{job:J}/generate", expect,
            body=_text({"version": version, "prompt_id": prompt, "sample_index": index}))

    def refused(status, code, retryable=False, **fields):
        return {"status": status, "code": code, "retryable": retryable, **fields}
    # The first poll with a published version: none of these requests starts any work.
    add("running", "idem.replay", "POST", "/v1/jobs", {"status": 201, "same_as": "submit.clean"}, _text(spec), key)
    add("running", "idem.conflict", "POST", "/v1/jobs", refused(409, "CONFLICT"),
        _text(_job_body(spec, name=spec["name"] + "-x")), key)
    add("running", "life.resume.running", "POST", "/v1/jobs/{job:J}/resume", refused(409, "FAILED_PRECONDITION"), "{}")
    generate("running", "before", initial - 1, refused(404, "VERSION_NOT_FOUND"))
    generate("running", "beyond", final + 1, refused(404, "VERSION_NOT_FOUND"))
    generate("running", "prompt", initial, refused(400, "INVALID_ARGUMENT", field="prompt_id"), prompt=1 << 32)
    generate("running", "index", initial, refused(400, "INVALID_ARGUMENT", field="sample_index"), index=1 << 32)
    generate("running", "future", final, {"generate": final})
    # Half of the updates later the initial version is far outside the retention window.
    generate("late", "evicted", initial, {"generate": initial})
    generate("closing", "ended", "latest", refused(409, "FAILED_PRECONDITION"))
    add("closing", "life.resume.succeeded", "POST", "/v1/jobs/{job:J}/resume", refused(409, "FAILED_PRECONDITION"), "{}")
    add("closing", "page.jobs", "GET", "/v1/jobs?limit=1", {"pages": "jobs", "limit": 1})
    for kind, limit in PAGE_LIMITS.items():
        add("closing", "page." + kind, "GET", "/v1/jobs/{job:J}/%s?limit=%d" % (kind, limit), {"pages": kind, "limit": limit})
    return stages


def api_probes(seed: int) -> list:
    """Ordered probe matrix of the api family. `{job:X}` placeholders are bound by the driver."""
    spec = jobs("api", seed)[0]["spec"]
    initial, total = spec["initial_version"], spec["total_updates"]
    probes = validation_probes(seed, spec)

    def add(identifier, token, method, path, expect, body=None, headers=None, when=None, bind=None):
        probes.append({"id": identifier, "token": token, "method": method, "path": path, "body_text": body,
                       "headers": headers or {}, "expect": expect, "when": when, "bind": bind})
    key = "idem-%d-1" % seed
    add("idem.first", "orchid", "POST", "/v1/jobs", {"status": 201}, body=_text(spec), headers={"Idempotency-Key": key}, bind="A")
    add("idem.replay", "orchid", "POST", "/v1/jobs", {"status": 201, "same_as": "idem.first"}, body=_text(spec), headers={"Idempotency-Key": key})
    add("idem.conflict", "orchid", "POST", "/v1/jobs", {"status": 409, "code": "CONFLICT", "retryable": False},
        body=_text(_job_body(spec, name=spec["name"] + "-x")), headers={"Idempotency-Key": key})
    add("idem.other-tenant", "basalt", "POST", "/v1/jobs", {"status": 201, "distinct_from": "idem.first"},
        body=_text(spec), headers={"Idempotency-Key": key}, bind="BAS")
    pending = _job_body(spec, rollout_workers=3, name=spec["name"] + "-p")
    add("life.pending.submit", "orchid", "POST", "/v1/jobs", {"status": 201, "state": "PENDING"}, body=_text(pending),
        headers={"Idempotency-Key": "pend-%d" % seed}, when={"running": ["A", "BAS"]}, bind="P")
    add("life.pending.cancel", "orchid", "POST", "/v1/jobs/{job:P}/cancel", {"status": 200, "state": "CANCELLED"}, body="{}")
    add("life.pending.cancel2", "orchid", "POST", "/v1/jobs/{job:P}/cancel", {"status": 200, "state": "CANCELLED"}, body="{}")
    add("life.resume.running", "orchid", "POST", "/v1/jobs/{job:A}/resume", {"status": 409, "code": "FAILED_PRECONDITION", "retryable": False},
        body="{}", when={"running": ["A"]})
    add("life.cancel.running", "basalt", "POST", "/v1/jobs/{job:BAS}/cancel", {"status": 200}, body="{}", when={"running": ["BAS"]})
    # PENDING is mandatory in the state history. Cancelling BAS frees a slot
    # and admission can complete before the resume response is serialized.
    add("life.resume.cancelled", "orchid", "POST", "/v1/jobs/{job:P}/resume",
        {"status": 200, "state": "PENDING", "immediate": False}, body="{}")
    add("life.pending.cancel3", "orchid", "POST", "/v1/jobs/{job:P}/cancel", {"status": 200, "state": "CANCELLED"}, body="{}")
    gen = "/v1/jobs/{job:A}/generate"
    published = {"running": ["A"], "published_at_least": {"A": initial + 2}}
    add("gen.explicit", "orchid", "POST", gen, {"generate": initial + 1}, body=_text({"version": initial + 1, "prompt_id": pick(seed, "api", "p1", 0, 1023), "sample_index": 3}), when=published)
    add("gen.latest", "orchid", "POST", gen, {"generate": "latest"}, body=_text({"version": "latest", "prompt_id": pick(seed, "api", "p2", 0, 1023), "sample_index": 4294967295}), when=published)
    add("gen.bad-prompt", "orchid", "POST", gen, {"status": 400, "code": "INVALID_ARGUMENT", "retryable": False, "field": "prompt_id"},
        body=_text({"version": initial + 1, "prompt_id": 4294967296, "sample_index": 0}), when=published)
    add("gen.bad-index", "orchid", "POST", gen, {"status": 400, "code": "INVALID_ARGUMENT", "retryable": False, "field": "sample_index"},
        body=_text({"version": initial + 1, "prompt_id": 1, "sample_index": 4294967296}), when=published)
    add("gen.beyond", "orchid", "POST", gen, {"status": 404, "code": "VERSION_NOT_FOUND", "retryable": False},
        body=_text({"version": initial + total + 1, "prompt_id": 1, "sample_index": 0}), when=published)
    add("gen.before", "orchid", "POST", gen, {"status": 404, "code": "VERSION_NOT_FOUND", "retryable": False},
        body=_text({"version": initial - 1, "prompt_id": 1, "sample_index": 0}), when=published)
    add("gen.future", "orchid", "POST", gen, {"generate": initial + total}, body=_text({"version": initial + total, "prompt_id": 2, "sample_index": 1}), when=published)
    add("gen.malformed", "orchid", "POST", gen, {"status": 400, "code": "INVALID_ARGUMENT", "retryable": False}, body='{"version":', when=published)
    add("gen.foreign", "basalt", "POST", gen, {"status": 404, "code": "NOT_FOUND", "retryable": False, "same_body_as": "err.unknown-generate"},
        body=_text({"version": initial + 1, "prompt_id": 1, "sample_index": 0}), when=published)
    add("err.unknown-job", "orchid", "GET", "/v1/jobs/j-unknown-%d" % seed, {"status": 404, "code": "NOT_FOUND", "retryable": False})
    add("err.unknown-generate", "basalt", "POST", "/v1/jobs/j-unknown-%d/generate" % seed, {"status": 404, "code": "NOT_FOUND", "retryable": False},
        body=_text({"version": initial + 1, "prompt_id": 1, "sample_index": 0}))
    add("err.foreign-job", "basalt", "GET", "/v1/jobs/{job:A}", {"status": 404, "code": "NOT_FOUND", "retryable": False, "same_body_as": "err.unknown-job"})
    add("err.no-token", "none", "GET", "/v1/jobs", {"status": 401, "code": "UNAUTHENTICATED", "retryable": False})
    add("err.bad-token", "invalid", "GET", "/v1/jobs", {"status": 401, "code": "UNAUTHENTICATED", "retryable": False})
    add("err.tenant-on-admin", "orchid", "GET", "/v1/admin/tenants/orchid/quota", {"status": 403, "code": "PERMISSION_DENIED", "retryable": False})
    add("err.admin-on-jobs", "admin", "GET", "/v1/jobs", {"status": 403, "code": "PERMISSION_DENIED", "retryable": False})
    add("err.metrics-on-jobs", "metrics", "GET", "/v1/jobs", {"status": 403, "code": "PERMISSION_DENIED", "retryable": False})
    add("err.quota", "cobalt", "POST", "/v1/jobs", {"status": 429, "code": "QUOTA_EXCEEDED", "retryable": False},
        body=_text(_job_body(spec, rollout_workers=2, name="over-quota")), headers={"Idempotency-Key": "quota-%d" % seed})
    add("life.wait.A", "orchid", "GET", "/v1/jobs/{job:A}", {"status": 200, "state": "SUCCEEDED"}, when={"terminal": ["A"]})
    add("life.resume.succeeded", "orchid", "POST", "/v1/jobs/{job:A}/resume", {"status": 409, "code": "FAILED_PRECONDITION", "retryable": False}, body="{}")
    add("gen.not-running", "orchid", "POST", gen, {"status": 409, "code": "FAILED_PRECONDITION", "retryable": False},
        body=_text({"version": initial + 1, "prompt_id": 1, "sample_index": 0}))
    for limit in (1, 2, 3):
        add("page.jobs.%d" % limit, "orchid", "GET", "/v1/jobs?limit=%d" % limit, {"pages": "jobs", "limit": limit})
        add("page.versions.%d" % limit, "orchid", "GET", "/v1/jobs/{job:A}/versions?limit=%d" % limit, {"pages": "versions", "limit": limit})
        add("page.checkpoints.%d" % limit, "orchid", "GET", "/v1/jobs/{job:A}/checkpoints?limit=%d" % limit, {"pages": "checkpoints", "limit": limit})
        add("page.events.%d" % limit, "orchid", "GET", "/v1/jobs/{job:A}/events?limit=%d" % limit, {"pages": "events", "limit": limit})
    for name in ("jobs", "versions", "checkpoints", "events"):
        path = "/v1/jobs?limit=100" if name == "jobs" else "/v1/jobs/{job:A}/%s?limit=100" % name
        add("page.%s.full" % name, "orchid", "GET", path, {"pages": name, "limit": 100})
    add("page.jobs.basalt", "basalt", "GET", "/v1/jobs?limit=100", {"pages": "jobs-basalt", "limit": 100})
    return probes


def tenancy_probes(seed: int) -> list:
    probes = []

    def add(identifier, token, method, path, expect, body=None, headers=None, when=None, bind=None, concurrency=None):
        probes.append({"id": identifier, "token": token, "method": method, "path": path, "body_text": body, "headers": headers or {},
                       "expect": expect, "when": when, "bind": bind, "concurrency": concurrency})
    jobs_ = jobs("tenancy", seed)
    orchid, basalt = jobs_[0]["spec"], jobs_[1]["spec"]
    add("ten.submit.A", "orchid", "POST", "/v1/jobs", {"status": 201}, body=_text(orchid), headers={"Idempotency-Key": "ten-a-%d" % seed}, bind="A")
    add("ten.submit.B", "basalt", "POST", "/v1/jobs", {"status": 201}, body=_text(basalt), headers={"Idempotency-Key": "ten-b-%d" % seed}, bind="B")
    queued = _job_body(orchid, name="queued-%d" % seed, total_updates=4)
    add("ten.submit.C", "orchid", "POST", "/v1/jobs", {"status": 201, "state": "PENDING"}, body=_text(queued),
        headers={"Idempotency-Key": "ten-c-%d" % seed}, when={"running": ["A", "B"]}, bind="C")
    never = "/v1/jobs/j-never-%d" % seed
    crosses = [("get", "GET", "", None), ("versions", "GET", "/versions?limit=100", None), ("checkpoints", "GET", "/checkpoints?limit=100", None),
               ("events", "GET", "/events?limit=100", None), ("cancel", "POST", "/cancel", "{}"), ("resume", "POST", "/resume", "{}"),
               ("generate", "POST", "/generate", _text({"version": "latest", "prompt_id": 1, "sample_index": 0}))]
    for name, method, suffix, body in crosses:
        add("ten.unknown.%s" % name, "basalt", method, never + suffix, {"status": 404, "code": "NOT_FOUND", "retryable": False}, body=body)
        add("ten.cross.%s" % name, "basalt", method, "/v1/jobs/{job:A}" + suffix,
            {"status": 404, "code": "NOT_FOUND", "retryable": False, "same_body_as": "ten.unknown.%s" % name}, body=body, when={"running": ["A"]})
    add("ten.page.orchid", "orchid", "GET", "/v1/jobs?limit=1", {"pages": "jobs", "limit": 1})
    add("ten.list.basalt", "basalt", "GET", "/v1/jobs?limit=100", {"status": 200, "excludes": ["A", "C"]})
    add("ten.ratelimit", "basalt", "POST", "/v1/jobs/{job:B}/generate", {"ratelimit": 4},
        body=_text({"version": "latest", "prompt_id": 5, "sample_index": 1}), when={"running": ["B"], "published_at_least": {"B": basalt["initial_version"]}},
        concurrency=12)
    # B publishes every third version, so the next one is never published.
    add("ten.gen.skipped", "basalt", "POST", "/v1/jobs/{job:B}/generate",
        {"status": 404, "code": "VERSION_NOT_FOUND", "retryable": False},
        body=_text({"version": basalt["initial_version"] + 1, "prompt_id": 5, "sample_index": 1}), when={"running": ["B"]})
    add("ten.quota.active", "cobalt", "POST", "/v1/jobs", {"status": 201}, body=_text(_job_body(orchid, rollout_workers=1, name="cobalt-1",
        **{"buffer.max_samples": 64})), headers={"Idempotency-Key": "ten-co-1-%d" % seed}, bind="CO1")
    add("ten.quota.exceeded", "cobalt", "POST", "/v1/jobs", {"status": 429, "code": "QUOTA_EXCEEDED", "retryable": False},
        body=_text(_job_body(orchid, rollout_workers=1, name="cobalt-2", **{"buffer.max_samples": 64})), headers={"Idempotency-Key": "ten-co-2-%d" % seed})
    quota = {"max_active_jobs": 2, "max_rollout_workers": 1, "max_buffered_samples": 128, "max_inflight_generate": 2}
    add("ten.quota.set", "admin", "PUT", "/v1/admin/tenants/cobalt/quota", {"status": 200, "quota": quota}, body=_text(quota))
    add("ten.quota.get", "admin", "GET", "/v1/admin/tenants/cobalt/quota", {"status": 200, "quota": quota},
        when={"after_fault": "kill-control-after-quota", "delay_s": 10})
    add("ten.quota.second", "cobalt", "POST", "/v1/jobs", {"status": 201, "state": "PENDING"},
        body=_text(_job_body(orchid, rollout_workers=1, name="cobalt-2", **{"buffer.max_samples": 64})), headers={"Idempotency-Key": "ten-co-3-%d" % seed},
        when={"after_probe": "ten.quota.get"}, bind="CO2")
    add("ten.quota.oversize", "cobalt", "POST", "/v1/jobs", {"status": 429, "code": "QUOTA_EXCEEDED", "retryable": False},
        body=_text(_job_body(orchid, rollout_workers=2, name="cobalt-3")), headers={"Idempotency-Key": "ten-co-4-%d" % seed})
    # CO2 waits behind CO1. It is cancelled and resumed there and still has to run to its end.
    precondition = {"status": 409, "code": "FAILED_PRECONDITION", "retryable": False}
    for name, action, expect in (("resume.pending", "resume", precondition),
                                 ("cancel", "cancel", {"status": 200, "state": "CANCELLED"}),
                                 ("cancel.again", "cancel", {"status": 200, "state": "CANCELLED"}),
                                 ("resume", "resume", {"status": 200, "state": "PENDING", "immediate": False})):
        add("ten.life." + name, "cobalt", "POST", "/v1/jobs/{job:CO2}/" + action, expect, body="{}",
            when={"terminal": ["CO2"]} if name in ("cancel.again", "resume") else None)
    add("ten.rate.limited.metrics", "metrics", "GET", "/v1/jobs", {"status": 403, "code": "PERMISSION_DENIED", "retryable": False})
    return probes


def hotswap_probes(seed: int) -> list:
    spec = jobs("hotswap", seed)[0]["spec"]
    probes = []
    for client in range(4):
        for n in range(14):
            version = "latest" if (n + client) % 2 == 0 else spec["initial_version"] + pick(seed, "hotswap", "v%d-%d" % (client, n), 0, spec["total_updates"])
            probes.append({"id": "hs.%d.%02d" % (client, n), "token": "orchid", "method": "POST", "path": "/v1/jobs/{job:H}/generate",
                           "body_text": _text({"version": version, "prompt_id": pick(seed, "hotswap", "p%d-%d" % (client, n), 0, 1023),
                                               "sample_index": pick(seed, "hotswap", "i%d-%d" % (client, n), 0, 7)}),
                           "headers": {}, "expect": {"generate": version}, "when": {"running": ["H"]}, "client": client, "bind": None})
    return probes


def _frame_args(value):
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list):
        return [_frame_args(v) for v in value]
    return {k: _frame_args(v) for k, v in value.items()}


def sdk_live(seed: int) -> dict:
    """Frames for every built sdk-testee (placeholders: {proxy}, {token:orchid}, {language}, {job})."""
    spec = jobs("sdk_live", seed)[0]["spec"]
    config = {"base_url": "{proxy}", "token": "{token:orchid}", "timeout_ms": 5000, "max_retries": 3,
              "backoff_base_ms": 100, "backoff_max_ms": 2000}
    frames = [{"cmd": "hello"}, {"cmd": "connect", "config": config},
              {"cmd": "op", "id": 1, "op": "submit", "args": {"job": _frame_args(dict(spec, name=spec["name"] + "-{language}")),
                                                             "idempotency_key": "live-{language}-%d" % seed}},
              {"cmd": "op", "id": 2, "op": "get_job", "args": {"job_id": "{job}"},
               "repeat_until": {"state": "SUCCEEDED", "every_s": 2, "max_s": 1200}},
              {"cmd": "op", "id": 3, "op": "versions", "args": {"job_id": "{job}", "limit": "2", "all_pages": True}},
              {"cmd": "op", "id": 4, "op": "events", "args": {"job_id": "{job}", "limit": "3", "all_pages": True}},
              {"cmd": "op", "id": 5, "op": "checkpoints", "args": {"job_id": "{job}", "limit": "1", "all_pages": True}},
              {"cmd": "close"}, {"cmd": "bye"}]
    cli = [{"id": "submit", "argv": ["submit", "{spec_file}", "--idempotency-key", "cli-%d" % seed], "spec": dict(spec, name=spec["name"] + "-cli")},
           {"id": "get", "argv": ["get", "{job:cli}"]},
           {"id": "list", "argv": ["list", "--limit", "2", "--all"]},
           {"id": "versions", "argv": ["versions", "{job:cli}", "--limit", "2", "--all"], "when": {"published_at_least": 2}},
           {"id": "events", "argv": ["events", "{job:cli}", "--limit", "3", "--all"]},
           {"id": "get-unknown", "argv": ["get", "j-unknown-%d" % seed]},
           {"id": "usage-error", "argv": ["versions"]},
           {"id": "closed-endpoint", "argv": ["get", "j-any"], "endpoint": "closed"}]
    return {"job": spec, "frames": frames, "cli": cli,
            "symbols": "the job submitted by language L is recorded with symbol SDK-L; the CLI job with symbol CLI"}


def case_plan(family: str, seed: int, *, scaling_workers=None) -> dict:
    plan = {"family": family, "seed": seed, "jobs": jobs(family, seed) if family not in ("api", "tenancy") else [],
            "faults": faults(family, seed), "timeout_s": TIMEOUT_S[family]}
    if scaling_workers is not None:
        if family != "clean" or type(scaling_workers) is not int or scaling_workers not in (1, 4):
            raise ValueError("scaling trial requires the clean family and 1 or 4 workers")
        # Derive every probe, including idempotent POST bodies, from this same 16-update job.
        plan["jobs"][0]["spec"]["rollout_workers"] = scaling_workers
    if family == "api":
        plan["probes"] = api_probes(seed)
    elif family == "tenancy":
        plan["probes"] = tenancy_probes(seed)
    elif family == "hotswap":
        plan["probes"] = hotswap_probes(seed)
        plan["bind"] = {"H": 0}
    elif family == "sdk_live":
        plan["sdk_live"] = sdk_live(seed)
    if family in ("clean", "scale1"):
        plan["baseline"] = {"program": "baseline_rollout.py", "runs": 5}
    if family == "clean":
        plan["validation_probes"] = validation_probes(seed, plan["jobs"][0]["spec"])
        plan["generate_probes"] = [{"id": "clean.gen.%d" % i, "version": "latest",
                                    "prompt_id": pick(seed, "clean", "gen%d" % i, 0, 1023), "sample_index": i} for i in range(4)]
        plan["job_probes"] = clean_probes(seed, plan["jobs"][0])
    return plan


def request_plan(*, scaling_workers=None) -> dict:
    if scaling_workers is not None:
        return {"format": "x3-scaling-trial-v1", "seeds": list(SEEDS), "families": ["clean"],
                "cases": [case_plan("clean", seed, scaling_workers=scaling_workers) for seed in SEEDS]}
    return {"format": "x3-plan-v1", "seeds": list(SEEDS), "families": list(FAMILIES),
            "cases": [case_plan(family, seed) for family in FAMILIES for seed in SEEDS]}


def plan_bytes(*, scaling_workers=None) -> bytes:
    return json.dumps(request_plan(scaling_workers=scaling_workers), sort_keys=True, separators=(",", ":")).encode()
