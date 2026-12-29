# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""rlpost Python SDK starter (written against the v0 API draft; task/interfaces/sdk.md v1 is normative).

Native HTTP client, standard library only. Python integers are arbitrary
precision, so JSON integers round-trip exactly.
"""
from __future__ import annotations

import http.client
import json
import socket
import time
from urllib.parse import quote, urlencode, urlsplit
import uuid

SDK_VERSION = "1.0.0-dev"
INTEGER_FIELDS = {"seed", "initial_version", "total_updates", "versions", "publish_every_updates", "rollout_workers",
                  "interval_updates", "keep_last", "max_samples", "prompt_id", "sample_index", "version", "limit",
                  "after", "after_seq", "max_active_jobs", "max_rollout_workers", "max_buffered_samples",
                  "max_inflight_generate"}
OPERATIONS = {
    "submit": {"job", "idempotency_key"}, "get_job": {"job_id"}, "list_jobs": {"cursor", "limit", "all_pages"},
    "cancel": {"job_id"}, "resume": {"job_id"}, "versions": {"job_id", "after", "limit", "all_pages"},
    "checkpoints": {"job_id", "after", "limit", "all_pages"}, "events": {"job_id", "after_seq", "limit", "all_pages"},
    "generate": {"job_id", "version", "prompt_id", "sample_index"}, "quota_get": {"tenant"},
    "quota_set": {"tenant", "quota"},
}
REQUIRED = {"submit": {"job"}, "get_job": {"job_id"}, "cancel": {"job_id"}, "resume": {"job_id"},
            "versions": {"job_id"}, "checkpoints": {"job_id"}, "events": {"job_id"},
            "generate": {"job_id", "version", "prompt_id", "sample_index"}, "quota_get": {"tenant"},
            "quota_set": {"tenant", "quota"}}
PAGES = {"list_jobs": ("cursor", "next_cursor"), "versions": ("after", "next_after"),
         "checkpoints": ("after", "next_after"), "events": ("after_seq", "next_after_seq")}


class SDKError(Exception):
    def __init__(self, code, retryable, attempts, http_status=0):
        super().__init__(code)
        self.code, self.retryable, self.attempts, self.http_status = code, retryable, attempts, http_status


def to_wire(value, key=""):
    if isinstance(value, dict):
        return {k: to_wire(v, k) for k, v in value.items()}
    if isinstance(value, list):
        return [to_wire(v, key) for v in value]
    if key in INTEGER_FIELDS and isinstance(value, str) and value.lstrip("-").isdigit():
        return int(value)
    return value


class Client:
    def __init__(self, config: dict):
        allowed = {"base_url", "token", "timeout_ms", "max_retries", "backoff_base_ms", "backoff_max_ms"}
        if set(config) - allowed or not isinstance(config.get("base_url"), str) or not isinstance(config.get("token"), str):
            raise SDKError("INVALID_ARGUMENT", False, 0)
        self.config = {"timeout_ms": 5000, "max_retries": 3, "backoff_base_ms": 100, "backoff_max_ms": 2000, **config}
        parts = urlsplit(self.config["base_url"])
        self.host, self.port, self.prefix = parts.hostname, parts.port or 80, parts.path.rstrip("/")

    def _once(self, method, path, body, headers):
        connection = http.client.HTTPConnection(self.host, self.port, timeout=self.config["timeout_ms"] / 1000.0)
        try:
            payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
            connection.request(method, self.prefix + path, payload, headers)
            response = connection.getresponse()
            return response.status, response.getheader("Retry-After"), response.read()
        finally:
            connection.close()

    def request(self, method, path, body=None, idempotent_key=None):
        attempts = 0
        while True:
            attempts += 1
            headers = {"Authorization": "Bearer " + self.config["token"], "Accept": "application/json"}
            if body is not None:
                headers["Content-Type"] = "application/json"
            if method == "POST" and path == "/v1/jobs":
                headers["Idempotency-Key"] = idempotent_key or str(uuid.uuid4())
            retry_after = None
            try:
                status, retry_after, raw = self._once(method, path, body, headers)
            except socket.timeout:
                code, retryable, status = "TIMEOUT", True, 0
            except (OSError, http.client.HTTPException):
                code, retryable, status = "CONNECTION", True, 0
            else:
                try:
                    value = json.loads(raw)
                except ValueError:
                    raise SDKError("PROTOCOL", False, attempts, status) from None
                if 200 <= status < 300:
                    return value, attempts, status
                error = value.get("error") if isinstance(value, dict) else None
                if not isinstance(error, dict) or not isinstance(error.get("code"), str):
                    raise SDKError("PROTOCOL", False, attempts, status)
                code, retryable = error["code"], status in (429, 503, 504)
            if not retryable or attempts > self.config["max_retries"]:
                raise SDKError(code, retryable, attempts, status)
            delay = min(self.config["backoff_max_ms"], self.config["backoff_base_ms"] * 2 ** (attempts - 1))
            if retry_after and retry_after.isdigit():
                delay = max(delay, int(retry_after) * 1000)
            time.sleep(delay / 1000.0)

    def call(self, op, args):
        if op not in OPERATIONS or set(args) - OPERATIONS[op] or REQUIRED.get(op, set()) - set(args):
            raise SDKError("INVALID_ARGUMENT", False, 0)
        args = to_wire(args)
        job = quote(str(args.get("job_id", "")), safe="")
        if op == "submit":
            return self.request("POST", "/v1/jobs", args["job"], args.get("idempotency_key"))
        if op == "get_job":
            return self.request("GET", "/v1/jobs/" + job)
        if op in ("cancel", "resume"):
            return self.request("POST", "/v1/jobs/%s/%s" % (job, op), {})
        if op == "generate":
            body = {k: args[k] for k in ("version", "prompt_id", "sample_index")}
            return self.request("POST", "/v1/jobs/%s/generate" % job, body)
        tenant = quote(str(args.get("tenant", "")), safe="")
        if op == "quota_get":
            return self.request("GET", "/v1/admin/tenants/%s/quota" % tenant)
        if op == "quota_set":
            return self.request("PUT", "/v1/admin/tenants/%s/quota" % tenant, args["quota"])
        cursor_name, next_name = PAGES[op]
        path = "/v1/jobs" if op == "list_jobs" else "/v1/jobs/%s/%s" % (job, op)
        query = {k: str(args[k]) for k in (cursor_name, "limit") if k in args}
        items, total, seen = [], 0, set()
        while True:
            value, attempts, status = self.request("GET", path + ("?" + urlencode(query) if query else ""))
            total += attempts
            if not args.get("all_pages"):
                return value, total, status
            if not isinstance(value, dict) or not isinstance(value.get("items"), list) or next_name not in value:
                raise SDKError("PROTOCOL", False, total, status)
            items.extend(value["items"])
            if value[next_name] is None:
                return {"items": items, next_name: None}, total, status
            token = str(value[next_name])
            if token in seen:
                raise SDKError("PROTOCOL", False, total, status)
            seen.add(token)
            query[cursor_name] = token
