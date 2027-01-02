"""Seeded REQUIRED SDK cases: frames sent, scripted HTTP responses and expected frames/requests."""
from __future__ import annotations

import json
from urllib.parse import quote

INT64_MAX = (1 << 63) - 1
TOKEN = "sdk-token-%d-0123456789abcdef"


def normalized(value):
    if isinstance(value, bool) or value is None or isinstance(value, (str, float)):
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list):
        return [normalized(v) for v in value]
    return {k: normalized(v) for k, v in value.items()}


def stringify(value):
    """Frame form of op args: every integer becomes a decimal string."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list):
        return [stringify(v) for v in value]
    return {k: stringify(v) for k, v in value.items()}


def respond(value=None, status=200, headers=None, delay_ms=0, raw=None):
    body = raw if raw is not None else json.dumps(value, separators=(",", ":"))
    return {"status": status, "headers": headers or {}, "body": body, "delay_ms": delay_ms}


def error(code, status, retryable, headers=None, field=None):
    payload = {"error": {"code": code, "message": "scripted", "retryable": retryable}}
    if field is not None:
        payload["error"]["field"] = field
    return respond(payload, status, headers)


def cases(seed: int) -> list:
    token = TOKEN % seed
    big = INT64_MAX - seed
    v53 = 9007199254740993 + seed
    spec = {"name": "sdk-%d" % seed, "seed": big, "initial_version": INT64_MAX - 1000 - seed, "total_updates": 12,
            "rollout_workers": 2, "max_staleness": {"versions": 2}, "weight_sync": {"publish_every_updates": 1},
            "checkpoint": {"interval_updates": 4, "keep_last": 2}, "buffer": {"max_samples": 128}}
    job = {"job_id": "j-sdk-%d" % seed, "tenant": "orchid", "name": spec["name"], "state": "RUNNING", "spec": spec,
           "created_at_ms": v53, "updated_at_ms": v53 + 1, "updates_applied": 3, "latest_published_version": INT64_MAX - 997 - seed,
           "latest_checkpoint_version": None, "rollout_workers_active": 2, "error": None,
           "usage": {"samples_generated": v53, "samples_consumed": 96, "groups_dropped": 0, "reward_evaluations": v53}}
    probe = {"format": "rlpost-probe-v1", "job_id": job["job_id"], "request_id": "r-%d" % seed, "prompt_id": 7,
             "version": INT64_MAX - 2, "sample_index": 4294967295, "sample_key": big - 5, "param_sha256": "c" * 64,
             "completion_tokens": [17, 4095, 0], "logprobs_f32_hex": "000000bf000080be0000c0bf", "finish_reason": "eos"}
    path_job = "/v1/jobs/" + job["job_id"]
    result = []

    def add(name, op, args, script, requests, expect, config=None, frames=None, split=False):
        config_full = {"base_url": None, "token": token, "timeout_ms": 2000, "max_retries": 2, "backoff_base_ms": 50,
                       "backoff_max_ms": 400, **(config or {})}
        result.append({"id": name, "op": op, "args": stringify(args), "script": script, "requests": requests,
                       "expect": expect, "config": config_full, "frames": frames or "normal", "split": split})

    def ok(value, attempts, status=200):
        return {"result": "ok", "value": normalized(value), "attempts": attempts, "http_status": status}

    def err(code, retryable, attempts, status):
        return {"result": "error", "code": code, "retryable": retryable, "attempts": attempts, "http_status": status}

    def req(method, target, body=None, waits=None, key=None):
        return {"method": method, "target": target, "body": body, "min_wait_ms": waits, "idempotency_key": key}

    add("get-int64", "get_job", {"job_id": job["job_id"]}, [respond(job)], [req("GET", path_job)], ok(job, 1))
    add("get-int64-split", "get_job", {"job_id": job["job_id"]}, [respond(job)], [req("GET", path_job)], ok(job, 1), split=True)
    add("submit-int64", "submit", {"job": spec, "idempotency_key": "k-%d" % seed}, [respond(job, 201)],
        [req("POST", "/v1/jobs", spec, key="k-%d" % seed)], ok(job, 1, 201))
    adaptive = dict(spec, max_staleness={"versions": 1, "prefetch_groups": 2})
    accepted = dict(job, spec=adaptive)
    add("submit-retry-key", "submit", {"job": adaptive}, [error("UNAVAILABLE", 503, True), respond(accepted, 201)],
        [req("POST", "/v1/jobs", adaptive, key="same"), req("POST", "/v1/jobs", adaptive, waits=50, key="same")],
        ok(accepted, 2, 201))
    add("submit-conflict", "submit", {"job": spec, "idempotency_key": "k2-%d" % seed}, [error("CONFLICT", 409, False)],
        [req("POST", "/v1/jobs", spec, key="k2-%d" % seed)], err("CONFLICT", False, 1, 409))
    add("quota-exceeded", "submit", {"job": spec, "idempotency_key": "k3-%d" % seed}, [error("QUOTA_EXCEEDED", 429, False)],
        [req("POST", "/v1/jobs", spec, key="k3-%d" % seed)], err("QUOTA_EXCEEDED", False, 1, 429))
    gen_body = {"version": "latest", "prompt_id": 7, "sample_index": 4294967295}
    add("rate-limited", "generate", {"job_id": job["job_id"], **gen_body},
        [error("RATE_LIMITED", 429, True, {"Retry-After": "1"}), respond(probe)],
        [req("POST", path_job + "/generate", gen_body), req("POST", path_job + "/generate", gen_body, waits=1000)], ok(probe, 2))
    exact = {"version": INT64_MAX - 1, "prompt_id": 7, "sample_index": 0}
    add("generate-int64", "generate", {"job_id": job["job_id"], **exact}, [respond(probe)],
        [req("POST", path_job + "/generate", exact)], ok(probe, 1))
    add("internal-retryable", "get_job", {"job_id": job["job_id"]}, [error("INTERNAL", 500, True), respond(job)],
        [req("GET", path_job), req("GET", path_job, waits=50)], ok(job, 2))
    add("internal-fatal", "get_job", {"job_id": job["job_id"]}, [error("INTERNAL", 500, False)], [req("GET", path_job)],
        err("INTERNAL", False, 1, 500))
    add("unavailable-exhausted", "get_job", {"job_id": job["job_id"]}, [error("UNAVAILABLE", 503, True)] * 3,
        [req("GET", path_job), req("GET", path_job, waits=50), req("GET", path_job, waits=100)], err("UNAVAILABLE", True, 3, 503))
    add("evicted-410", "generate", {"job_id": job["job_id"], **exact}, [error("VERSION_EVICTED", 410, False)],
        [req("POST", path_job + "/generate", exact)], err("VERSION_EVICTED", False, 1, 410))
    add("not-published-409", "generate", {"job_id": job["job_id"], **exact},
        [error("VERSION_NOT_PUBLISHED", 409, True), respond(probe)],
        [req("POST", path_job + "/generate", exact), req("POST", path_job + "/generate", exact, waits=50)], ok(probe, 2))
    add("not-found-404", "get_job", {"job_id": job["job_id"]}, [error("NOT_FOUND", 404, False)], [req("GET", path_job)],
        err("NOT_FOUND", False, 1, 404))
    add("invalid-400", "submit", {"job": spec, "idempotency_key": "k4-%d" % seed},
        [error("INVALID_ARGUMENT", 400, False, field="seed")], [req("POST", "/v1/jobs", spec, key="k4-%d" % seed)],
        err("INVALID_ARGUMENT", False, 1, 400))
    add("unauthenticated", "get_job", {"job_id": job["job_id"]}, [error("UNAUTHENTICATED", 401, False)], [req("GET", path_job)],
        err("UNAUTHENTICATED", False, 1, 401))
    add("timeout", "get_job", {"job_id": job["job_id"]}, [respond(job, delay_ms=1500)], [req("GET", path_job)],
        err("TIMEOUT", True, 1, 0), config={"timeout_ms": 300, "max_retries": 0})
    add("malformed", "get_job", {"job_id": job["job_id"]}, [respond(raw="{\"job_id\":")], [req("GET", path_job)],
        err("PROTOCOL", False, 1, 200))
    cursor = "c+/=%d" % seed
    first = {"items": [{"job_id": "j-a", "updates_applied": v53}], "next_cursor": cursor}
    second = {"items": [{"job_id": "j-b", "updates_applied": 1}], "next_cursor": None}
    add("pages-jobs", "list_jobs", {"limit": 1, "all_pages": True}, [respond(first), respond(second)],
        [req("GET", "/v1/jobs?limit=1"), req("GET", "/v1/jobs?limit=1&cursor=" + quote(cursor, safe=""))],
        ok({"items": first["items"] + second["items"], "next_cursor": None}, 2))
    for op, field, cursor_name, start in (("versions", "next_after", "after", v53), ("checkpoints", "next_after", "after", v53 + 7),
                                          ("events", "next_after_seq", "after_seq", INT64_MAX - 100 - seed)):
        page_a = {"items": [{"version": start + 1, "marker": "α"}, {"version": start + 2, "marker": "β"}], field: start + 2}
        page_b = {"items": [{"version": start + 3, "marker": "γ"}], field: None}
        add("pages-" + op, op, {"job_id": job["job_id"], cursor_name: start, "limit": 2, "all_pages": True},
            [respond(page_a), respond(page_b)],
            [req("GET", "%s/%s?%s=%d&limit=2" % (path_job, op, cursor_name, start)),
             req("GET", "%s/%s?%s=%d&limit=2" % (path_job, op, cursor_name, start + 2))],
            ok({"items": page_a["items"] + page_b["items"], field: None}, 2))
    add("cancel-retry", "cancel", {"job_id": job["job_id"]}, [error("UNAVAILABLE", 503, True), respond(job)],
        [req("POST", path_job + "/cancel", {}), req("POST", path_job + "/cancel", {}, waits=50)], ok(job, 2))
    quota = {"max_active_jobs": 2, "max_rollout_workers": 1, "max_buffered_samples": 128, "max_inflight_generate": 2}
    add("quota-set", "quota_set", {"tenant": "cobalt", "quota": quota}, [respond(dict(quota, tenant="cobalt"))],
        [req("PUT", "/v1/admin/tenants/cobalt/quota", quota)], ok(dict(quota, tenant="cobalt"), 1))
    add("quota-get", "quota_get", {"tenant": "cobalt"}, [respond(dict(quota, tenant="cobalt"))],
        [req("GET", "/v1/admin/tenants/cobalt/quota")], ok(dict(quota, tenant="cobalt"), 1))
    add("resume", "resume", {"job_id": job["job_id"]}, [respond(job)], [req("POST", path_job + "/resume", {})], ok(job, 1))
    add("missing-argument", "get_job", {}, [], [], err("INVALID_ARGUMENT", False, 0, 0))
    add("malformed-error", "get_job", {"job_id": job["job_id"]}, [respond({"error": {"code": "INTERNAL"}}, status=500)],
        [req("GET", path_job)], err("PROTOCOL", False, 1, 500))
    next_target = "/v1/jobs?limit=1&cursor=" + quote(cursor, safe="")
    add("repeated-cursor", "list_jobs", {"limit": 1, "all_pages": True}, [respond(first), respond(first)],
        [req("GET", "/v1/jobs?limit=1"), req("GET", next_target)], err("PROTOCOL", False, 2, 200))
    add("page-error", "list_jobs", {"limit": 1, "all_pages": True}, [respond(first), error("UNAUTHENTICATED", 401, False)],
        [req("GET", "/v1/jobs?limit=1"), req("GET", next_target)], err("UNAUTHENTICATED", False, 2, 401))
    reserved = "/v1/jobs/" + quote("j/fleet?worker#1", safe="")
    add("path-segment", "get_job", {"job_id": "j/fleet?worker#1"}, [respond(job)], [req("GET", reserved)], ok(job, 1))
    add("unknown-op", "launch_rockets", {}, [], [], err("INVALID_ARGUMENT", False, 0, 0))
    add("unknown-arg", "get_job", {"job_id": job["job_id"], "verbose": True}, [], [], err("INVALID_ARGUMENT", False, 0, 0))
    add("before-connect", "get_job", {"job_id": job["job_id"]}, [], [], err("INVALID_STATE", False, 0, 0), frames="before-connect")
    return result


def cli_cases() -> list:
    """rlpostctl commands: script, expected request, exit code and the JSON document on stdout or stderr."""
    by_id = {case["id"]: case for case in cases(29)}
    submit, token = by_id["submit-int64"], TOKEN % 29
    job, spec = json.loads(submit["script"][0]["body"]), submit["requests"][0]["body"]
    probe = json.loads(by_id["generate-int64"]["script"][0]["body"])
    name, path = job["job_id"], "/v1/jobs/" + job["job_id"]
    result = []

    def add(identifier, argv, script, requests, code, expect=None):
        result.append({"id": identifier, "argv": argv, "script": script, "exit": code, "expect": expect, "token": token,
                       "spec": spec, "requests": [{"method": m, "target": t, "body": b, "idempotency_key": k}
                                                  for m, t, b, k in requests]})
    add("submit", ["submit", "/tmp/spec.json", "--idempotency-key", "cli-key"], [respond(job, 201)],
        [("POST", "/v1/jobs", spec, "cli-key")], 0, job)
    add("get", ["get", name], [respond(job)], [("GET", path, None, None)], 0, job)
    for action in ("cancel", "resume"):
        add(action, [action, name], [respond(job)], [("POST", "%s/%s" % (path, action), {}, None)], 0, job)
    pages = [json.loads(answer["body"]) for answer in by_id["pages-jobs"]["script"]]
    add("list", ["list", "--limit", "1", "--all"], [respond(page) for page in pages],
        [("GET", want["target"], None, None) for want in by_id["pages-jobs"]["requests"]], 0,
        {"items": pages[0]["items"] + pages[1]["items"], "next_cursor": None})
    for kind, option, cursor in (("versions", "--after", "after"), ("events", "--after-seq", "after_seq")):
        page = {"items": [{"version": INT64_MAX - 2}], "next_" + cursor: INT64_MAX - 2}
        add(kind, [kind, name, option, str(INT64_MAX - 3), "--limit", "1"], [respond(page)],
            [("GET", "%s/%s?%s=%d&limit=1" % (path, kind, cursor, INT64_MAX - 3), None, None)], 0, page)
    for version in ("latest", INT64_MAX - 1):
        body = {"version": version, "prompt_id": 7, "sample_index": 0}
        add("generate-%s" % ("latest" if version == "latest" else "version"),
            ["generate", name, "--version", str(version), "--prompt-id", "7", "--sample-index", "0"], [respond(probe)],
            [("POST", path + "/generate", body, None)], 0, probe)
    add("api-error", ["get", name], [error("NOT_FOUND", 404, False)], [("GET", path, None, None)], 1,
        {"code": "NOT_FOUND", "retryable": False, "http_status": 404})
    add("usage-error", ["versions"], [], [], 2)
    add("transport-error", ["get", name], [], [], 3, {"code": "CONNECTION", "retryable": True, "http_status": 0})
    return result
