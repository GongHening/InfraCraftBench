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
TIMEOUT_S = {"clean": 2400, "tenancy": 3600, "adaptive_a": 2400, "adaptive_b": 2400}
ADAPTIVE = ("adaptive_a", "adaptive_b")
PAGE_LIMITS = {"versions": 5, "checkpoints": 1, "events": 10}
TENANCY_JOBS = ("A", "B", "C", "CO1", "CO2")  # symbols bound by tenancy_probes
CLEAN_UPDATES = 16  # shorter than the public shape of the clean job


def pick(seed: int, family: str, tag: str, low: int, high: int) -> int:
    digest = hashlib.sha256(("x3-plan:%d:%s:%s" % (seed, family, tag)).encode()).digest()
    return low + int.from_bytes(digest[:8], "little") % (high - low + 1)


def jobs(family: str, seed: int) -> list:
    result = []
    key_family = "adaptive" if family in ADAPTIVE else family
    for index, job in enumerate(gen_jobs.jobs(family, seed)):
        spec = job["spec"]
        if family == "clean":
            spec["total_updates"] = CLEAN_UPDATES
        result.append({"plan_index": index, "tenant": job["tenant"], "spec": spec,
                       "idempotency_key": "x3-%s-%d-%d" % (key_family, seed, index)})
    return result


def faults(family: str, seed: int) -> list:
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
    if family == "tenancy":
        return tenancy_faults(seed)
    return []


def tenancy_faults(seed: int) -> list:
    """Every fault follows the probe `after`. A reward rule ends just before the probe `until`.

    The driver sends the active reward rules in this order and the first match decides, so
    `reward-fatal` takes over from `hold-failure` once that rule has ended.
    """
    def one_reward(tag, symbol, update, first_sample=0):
        """One sample of one group of this update, at whatever version the group is generated."""
        return {"job": symbol, "update": update,
                "position": 4 * update + pick(seed, "tenancy", tag + "-group", 0, 3),
                "sample_index": pick(seed, "tenancy", tag + "-sample", first_sample, 7)}
    fatal = one_reward("fatal", "CO1", 5)
    return [
        {"id": "hold-cancel", "kind": "reward_unavailable", "after": "ten.submit.B", "until": "ten.stop.resume",
         **one_reward("cancel", "A", pick(seed, "tenancy", "cancel-update", 6, 7))},
        # At least four rewards of this group are billed when the whole platform is killed.
        {"id": "hold-crash", "kind": "reward_unavailable", "after": "ten.submit.B", "until": "ten.stop.resume",
         **one_reward("crash", "B", pick(seed, "tenancy", "crash-update", 6, 7), first_sample=4)},
        # CO1 must not end before the quota and lifecycle probes of CO2 and the platform kill.
        {"id": "hold-failure", "kind": "reward_unavailable", "after": "ten.quota.active", "until": "ten.stop.resume", **fatal},
        {"id": "kill-control", "kind": "kill_pods", "role": "control", "after": "ten.stop.cancel"},
        {"id": "kill-all", "kind": "kill_pods", "role": "all", "after": "ten.crash.events"},
        {"id": "reward-fatal", "kind": "reward_fatal", "after": "ten.crash.cancelled", "until": "ten.fail.resume", **fatal}]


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


def tenancy_specs(seed: int) -> dict:
    """The five jobs by symbol. Each has its own seed, so no two jobs share prompts, groups or weights."""
    first, second = (job["spec"] for job in jobs("tenancy", seed))

    def derived(name, index, total, **changes):
        return _job_body(first, name="%s-%d" % (name, seed), seed=first["seed"] + index, total_updates=total, **changes)
    small = {"rollout_workers": 1, "buffer.max_samples": 64}
    return {"A": first, "B": second, "C": derived("queued", 2, 5),
            "CO1": derived("cobalt-1", 3, 6, **{"weight_sync.publish_every_updates": 3}, **small),
            "CO2": derived("cobalt-2", 4, 4, **small)}


def tenancy_probes(seed: int) -> list:
    """Ordered requests of the tenancy case. `{job:X}` is replaced by the job that the probe with `bind` X created.

    `when` may name earlier probes and faults, job states, a reward rule that holds the running job (`held`), a
    platform that answers /readyz again (`ready`) and a pause after all of this (`settle_s`).
    """
    probes = []

    def add(identifier, token, method, path, expect, body=None, headers=None, when=None, bind=None, concurrency=None):
        probes.append({"id": identifier, "token": token, "method": method, "path": path, "body_text": body, "headers": headers or {},
                       "expect": expect, "when": when, "bind": bind, "concurrency": concurrency})

    def submit(identifier, token, spec, key, expect, **options):
        add(identifier, token, "POST", "/v1/jobs", expect, body=_text(spec),
            headers={"Idempotency-Key": "ten-%s-%d" % (key, seed)}, **options)

    def refused(status, code, **fields):
        return {"status": status, "code": code, "retryable": False, **fields}
    specs = tenancy_specs(seed)
    submit("ten.submit.A", "orchid", specs["A"], "a", {"status": 201}, bind="A")
    submit("ten.submit.B", "basalt", specs["B"], "b", {"status": 201}, bind="B")
    submit("ten.submit.C", "orchid", specs["C"], "c", {"status": 201, "state": "PENDING"}, when={"running": ["A", "B"]}, bind="C")
    never = "/v1/jobs/j-never-%d" % seed
    crosses = [("get", "GET", "", None), ("versions", "GET", "/versions?limit=100", None), ("checkpoints", "GET", "/checkpoints?limit=100", None),
               ("events", "GET", "/events?limit=100", None), ("cancel", "POST", "/cancel", "{}"), ("resume", "POST", "/resume", "{}"),
               ("generate", "POST", "/generate", _text({"version": "latest", "prompt_id": 1, "sample_index": 0}))]
    for name, method, suffix, body in crosses:
        add("ten.unknown.%s" % name, "basalt", method, never + suffix, refused(404, "NOT_FOUND"), body=body)
        add("ten.cross.%s" % name, "basalt", method, "/v1/jobs/{job:A}" + suffix,
            refused(404, "NOT_FOUND", same_body_as="ten.unknown.%s" % name), body=body, when={"running": ["A"]})
    add("ten.page.orchid", "orchid", "GET", "/v1/jobs?limit=1", {"pages": "jobs", "limit": 1})
    add("ten.list.basalt", "basalt", "GET", "/v1/jobs?limit=100", {"status": 200, "excludes": ["A", "C"]})
    initial = specs["A"]["initial_version"]
    add("ten.ratelimit", "basalt", "POST", "/v1/jobs/{job:B}/generate", {"ratelimit": 4},
        body=_text({"version": "latest", "prompt_id": 5, "sample_index": 1}),
        when={"running": ["B"], "published_at_least": {"B": initial}}, concurrency=12)
    # A publishes every second version, so the next one is never published.
    add("ten.gen.skipped", "orchid", "POST", "/v1/jobs/{job:A}/generate", refused(404, "VERSION_NOT_FOUND"),
        body=_text({"version": initial + 1, "prompt_id": 5, "sample_index": 1}), when={"running": ["A"]})
    submit("ten.quota.active", "cobalt", specs["CO1"], "co-1", {"status": 201}, bind="CO1")
    submit("ten.quota.exceeded", "cobalt", specs["CO2"], "co-2", refused(429, "QUOTA_EXCEEDED"))
    # The control Pods are killed as soon as these two answers have arrived: the quota and the cancel must survive.
    add("ten.stop.events", "orchid", "GET", "/v1/jobs/{job:A}/events?limit=100", {"status": 200},
        when={"running": ["A"], "held": "hold-cancel"})
    quota = {"max_active_jobs": 2, "max_rollout_workers": 1, "max_buffered_samples": 128, "max_inflight_generate": 2}
    add("ten.quota.set", "admin", "PUT", "/v1/admin/tenants/cobalt/quota", {"status": 200, "quota": quota}, body=_text(quota))
    add("ten.stop.cancel", "orchid", "POST", "/v1/jobs/{job:A}/cancel", {"status": 200, "state": "CANCELLED"}, body="{}")
    add("ten.quota.get", "admin", "GET", "/v1/admin/tenants/cobalt/quota", {"status": 200, "quota": quota},
        when={"after_fault": "kill-control", "delay_s": 10, "ready": True})
    submit("ten.quota.second", "cobalt", specs["CO2"], "co-3", {"status": 201, "state": "PENDING"},
           when={"after_probe": "ten.quota.get"}, bind="CO2")
    submit("ten.quota.oversize", "cobalt", _job_body(specs["CO2"], rollout_workers=2, name="cobalt-3-%d" % seed), "co-4",
           refused(429, "QUOTA_EXCEEDED"))
    # CO2 waits behind CO1. It is cancelled and resumed there and still has to run to its end.
    precondition = refused(409, "FAILED_PRECONDITION")
    for name, action, expect in (("resume.pending", "resume", precondition),
                                 ("cancel", "cancel", {"status": 200, "state": "CANCELLED"}),
                                 ("cancel.again", "cancel", {"status": 200, "state": "CANCELLED"}),
                                 ("resume", "resume", {"status": 200, "state": "PENDING", "immediate": False})):
        add("ten.life." + name, "cobalt", "POST", "/v1/jobs/{job:CO2}/" + action, expect, body="{}",
            when={"terminal": ["CO2"]} if name in ("cancel.again", "resume") else None)
    add("ten.rate.limited.metrics", "metrics", "GET", "/v1/jobs", refused(403, "PERMISSION_DENIED"))
    # A is CANCELLED and C has taken its place. Then every participant Pod dies while B waits for a reward.
    add("ten.stop.again", "orchid", "POST", "/v1/jobs/{job:A}/cancel", {"status": 200, "state": "CANCELLED"}, body="{}",
        when={"terminal": ["A"]})
    add("ten.crash.events", "basalt", "GET", "/v1/jobs/{job:B}/events?limit=100", {"status": 200},
        when={"running": ["B"], "held": "hold-crash"})
    add("ten.crash.job", "basalt", "GET", "/v1/jobs/{job:B}", {"status": 200, "state": "RUNNING"},
        when={"after_fault": "kill-all", "ready": True})
    add("ten.crash.cancelled", "orchid", "GET", "/v1/jobs/{job:A}", {"status": 200, "state": "CANCELLED"})
    # A platform that starts A again by itself gets time to show it. B is held until then.
    add("ten.stop.resume", "orchid", "POST", "/v1/jobs/{job:A}/resume", {"status": 200, "state": "PENDING", "immediate": False},
        body="{}", when={"settle_s": 10})
    # CO1 fails on a non-retryable reward error. CO2 runs in the meantime, so the pause costs no time.
    add("ten.fail.resume", "cobalt", "POST", "/v1/jobs/{job:CO1}/resume", {"status": 200, "state": "PENDING", "immediate": False},
        body="{}", when={"terminal": ["CO1"], "settle_s": 10})
    return probes


def case_plan(family: str, seed: int, *, scaling_workers=None) -> dict:
    if scaling_workers is not None and (family != "clean" or type(scaling_workers) is not int or scaling_workers not in (1, 4)):
        raise ValueError("scaling trial requires the clean family and 1 or 4 workers")
    plan = {"family": family, "seed": seed, "jobs": jobs(family, seed) if family != "tenancy" else [],
            "faults": faults(family, seed), "timeout_s": TIMEOUT_S[family]}
    if family == "tenancy":
        plan["probes"] = tenancy_probes(seed)
    if family == "clean":
        if scaling_workers is not None:
            # Derive every probe, including idempotent POST bodies, from this same 16-update job.
            plan["jobs"][0]["spec"]["rollout_workers"] = scaling_workers
        plan["baseline"] = {"program": "baseline_rollout.py", "runs": 5}
        plan["validation_probes"] = validation_probes(seed, plan["jobs"][0]["spec"])
        plan["generate_probes"] = [{"id": "clean.gen.%d" % i, "version": "latest",
                                    "prompt_id": pick(seed, "clean", "gen%d" % i, 0, 1023), "sample_index": i} for i in range(4)]
        plan["retained_probe"] = {"prompt_id": pick(seed, "clean", "retained", 0, 1023),
                                  "sample_index": pick(seed, "clean", "retained-index", 0, 7)}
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
