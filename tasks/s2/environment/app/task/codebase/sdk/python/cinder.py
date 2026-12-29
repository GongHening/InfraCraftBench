# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Cinder Python SDK. Wire framing lives in driver.py; HTTP policy lives here."""
import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request


class Failure(Exception):
    def __init__(self, code, retryable):
        self.code, self.retryable = code, retryable


def classify(status):
    return {401: "authentication", 403: "permission", 404: "not_found", 409: "conflict",
            413: "payload_too_large", 429: "rate_limited", 503: "overloaded"}.get(status, "internal" if status >= 500 else "invalid_request")


def usage(value):
    return {k: str(value[k]) for k in ("prompt_tokens", "completion_tokens", "total_tokens")} if value else None


class Client:
    def __init__(self, config):
        self.config = config

    def chat(self, args):
        payload = {k: v for k, v in args.items() if k not in ("idempotency_key", "request_id", "include_usage", "traffic_class")}
        if "seed" in payload:
            payload["seed"] = int(payload["seed"])
        if args.get("include_usage"):
            payload["stream_options"] = {"include_usage": True}
        key = args.get("idempotency_key", "")
        headers = {"Authorization": "Bearer " + self.config["api_key"], "Content-Type": "application/json"}
        if key:
            headers["Idempotency-Key"] = key
        if args.get("request_id"):
            headers["X-IDD-Request-Id"] = args["request_id"]
        headers["X-IDD-Class"] = args.get("traffic_class", "interactive")
        attempts = 0
        while True:
            attempts += 1
            started_stream = False
            retry_after = 0
            try:
                request = urllib.request.Request(self.config["base_url"].rstrip("/") + "/v1/chat/completions", data=json.dumps(payload).encode(), headers=headers)
                with urllib.request.urlopen(request, timeout=self.config.get("timeout_ms", 10000)/1000) as response:
                    if args.get("stream"):
                        started_stream = True
                        events, finish, billed, done = [], None, None, False
                        for raw in response:
                            if not raw.startswith(b"data: "):
                                continue
                            data = raw[6:].strip()
                            if data == b"[DONE]":
                                done = True
                                break
                            event = json.loads(data)
                            if "error" in event:
                                raise Failure("stream_error", True)
                            if event.get("usage"):
                                billed = usage(event["usage"])
                            for choice in event.get("choices", []):
                                if "content" in choice.get("delta", {}):
                                    events.append(choice["delta"]["content"])
                                if choice.get("finish_reason"):
                                    finish = choice["finish_reason"]
                        if not done or not finish:
                            raise Failure("stream_error", True)
                        value = dict(text="".join(events), finish_reason=finish, usage=billed, token_events=events, idempotency_key=key)
                    else:
                        body = json.load(response)
                        choice = body["choices"][0]
                        value = dict(text=choice["message"]["content"], finish_reason=choice["finish_reason"], usage=usage(body.get("usage")), token_events=None, idempotency_key=key)
                return dict(result="ok", attempts=attempts, value=value)
            except urllib.error.HTTPError as exc:
                code = classify(exc.code)
                retryable = exc.code in (409, 429) or exc.code >= 500
                retry_after = int(exc.headers.get("Retry-After", "0"))
                exc.close()
            except (socket.timeout, TimeoutError):
                code, retryable = "timeout", True
            except urllib.error.URLError as exc:
                code, retryable = ("timeout" if isinstance(exc.reason, (socket.timeout, TimeoutError)) else "connection"), True
            except Failure as exc:
                code, retryable = exc.code, exc.retryable
            except (ValueError, KeyError, UnicodeError):
                code, retryable = "protocol", False
            if started_stream or not retryable or attempts > self.config.get("max_retries", 3):
                return dict(result="error", code=code, retryable=retryable, attempts=attempts)
            # Historical Python policy: deterministic exponential waits, no shared budget.
            delay = max(retry_after*1000, min(self.config.get("backoff_max_ms", 8000), self.config.get("backoff_base_ms", 100)*2**(attempts-1)))
            time.sleep(delay/1000)

    def billing(self, args):
        url = self.config.get("billing_url", self.config["base_url"]).rstrip("/") + "/v1/billing/usage?" + urllib.parse.urlencode(args)
        request = urllib.request.Request(url, headers={"Authorization": "Bearer " + self.config["api_key"]})
        with urllib.request.urlopen(request, timeout=5) as response:
            rows = json.load(response)["data"]
        for row in rows:
            for key in ("requests", "prompt_tokens", "completion_tokens", "total_tokens"):
                row[key] = str(row[key])
        return dict(result="ok", attempts=1, value=rows)
