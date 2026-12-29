#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Public regression test against a running deployment (existing lf-api-1 behaviour).

    public_test.py --endpoints endpoints.json --inventory inventory.json

Checks only what the shipped system already promises: health, authentication, completions,
streaming, determinism, prompt expansion, whoami, own usage and metrics. Passing it says nothing
about the S14 requirements.
"""
import argparse
import http.client
import json
import sys
import time
from urllib.parse import urlencode


class Failure(Exception):
    pass


def request(address, method, path, key=None, body=None, timeout=60):
    host, _, port = address.rpartition(":")
    connection = http.client.HTTPConnection(host, int(port), timeout=timeout)
    headers = {"Accept": "application/json"}
    if key:
        headers["Authorization"] = "Bearer " + key
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    try:
        connection.request(method, path, body=data, headers=headers)
        response = connection.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
    finally:
        connection.close()


def check(condition, message):
    if not condition:
        raise Failure(message)


def sse_events(raw):
    events = []
    for block in raw.decode("utf-8").split("\n\n"):
        lines = [line[5:].lstrip() for line in block.split("\n") if line.startswith("data:")]
        if lines:
            data = "\n".join(lines)
            events.append(None if data == "[DONE]" else json.loads(data))
    return events


def chat_body(text, stream=False, max_tokens=8, seed=7):
    body = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": text}], "max_tokens": max_tokens,
            "temperature": 0, "seed": seed, "stream": stream}
    if stream:
        body["stream_options"] = {"include_usage": True}
    return body


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoints", required=True)
    parser.add_argument("--inventory", required=True)
    args = parser.parse_args()
    services = json.load(open(args.endpoints))["services"]
    config = json.load(open(args.inventory))["config"]
    tenants = config["tenants"]
    llm = services["llm"]
    failures = []

    def case(name, function):
        try:
            function()
            print("PASS", name)
        except (Failure, OSError, ValueError, KeyError, IndexError) as exc:
            failures.append(name)
            print("FAIL", name, exc)

    def health():
        for address in llm:
            status, _, _ = request(address, "GET", "/healthz")
            check(status == 200, "healthz on " + address)

    def whoami():
        for index, tenant in enumerate(tenants):
            status, _, raw = request(llm[index % len(llm)], "GET", "/v1/whoami", tenant["keys"][0]["key"])
            body = json.loads(raw)
            check(status == 200 and body["tenant_id"] == tenant["tenant_id"], "whoami for " + tenant["name"])

    def completion():
        key = tenants[0]["keys"][0]["key"]
        status, headers, raw = request(llm[0], "POST", "/v1/chat/completions", key, chat_body("Name three rivers."))
        body = json.loads(raw)
        check(status == 200 and headers.get("x-lf-request-id"), "completion status")
        check(isinstance(body["choices"][0]["message"]["content"], str), "completion text")
        usage = body["usage"]
        check(usage["prompt_tokens"] > 0 and 1 <= usage["completion_tokens"] <= 8, "completion usage")
        check(usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"], "usage total")

    def streaming():
        key = tenants[-1]["keys"][0]["key"]
        status, headers, raw = request(llm[-1], "POST", "/v1/chat/completions", key, chat_body("Count to five.", stream=True))
        check(status == 200 and headers.get("content-type", "").startswith("text/event-stream"), "stream status")
        events = sse_events(raw)
        check(events and events[-1] is None, "stream ends with [DONE]")
        contents = [c["delta"]["content"] for e in events if e for c in e.get("choices", []) if "content" in c["delta"]]
        usage = [e["usage"] for e in events if e and e.get("usage")]
        check(usage and len(contents) == usage[-1]["completion_tokens"], "one content event per token")

    def determinism():
        key = tenants[0]["keys"][0]["key"]
        texts = set()
        for address in llm:
            status, _, raw = request(address, "POST", "/v1/chat/completions", key, chat_body("Describe a lantern.", seed=-9223372036854775808))
            check(status == 200, "determinism status")
            texts.add(json.loads(raw)["choices"][0]["message"]["content"])
        check(len(texts) == 1, "greedy output differs between replicas")

    def errors():
        status, _, _ = request(llm[0], "POST", "/v1/chat/completions", "lf-not-a-key", chat_body("x"))
        check(status == 401, "unknown key must be 401")
        key = tenants[0]["keys"][0]["key"]
        status, _, _ = request(llm[0], "POST", "/v1/chat/completions", key, {"messages": []})
        check(status == 400, "empty messages must be 400")
        body = chat_body("x")
        body["model"] = "sim-70b"
        status, _, _ = request(llm[0], "POST", "/v1/chat/completions", key, body)
        check(status == 404, "unknown model must be 404")

    def prompt_ref():
        prompts = config.get("prompts", [])
        if not prompts:
            return
        key = tenants[0]["keys"][0]["key"]
        body = chat_body("Hello.")
        body["lf_prompt_ref"] = prompts[0]["prompt_id"]
        status, _, raw = request(llm[1 % len(llm)], "POST", "/v1/chat/completions", key, body)
        check(status == 200, "prompt reference")
        plain = chat_body("Hello.")
        plain["messages"] = [{"role": "system", "content": prompts[0]["text"]}] + plain["messages"]
        _, _, inline = request(llm[1 % len(llm)], "POST", "/v1/chat/completions", key, plain)
        check(json.loads(raw)["usage"]["prompt_tokens"] == json.loads(inline)["usage"]["prompt_tokens"], "expansion length")

    def usage():
        tenant = tenants[0]
        now = int(time.time())
        query = urlencode({"from": now - 3600, "to": now + 60})
        status, _, raw = request(llm[0], "GET", "/v1/usage?" + query, tenant["keys"][0]["key"])
        body = json.loads(raw)
        check(status == 200 and body["tenant_id"] == tenant["tenant_id"] and body["requests"] >= 1, "own usage")

    def metrics():
        for address in services["metrics"]:
            status, _, raw = request(address, "GET", "/metrics")
            check(status == 200 and raw.startswith(b"#"), "metrics on " + address)

    for name, function in (("health", health), ("whoami", whoami), ("completion", completion),
                           ("streaming", streaming), ("determinism", determinism), ("errors", errors),
                           ("prompt-ref", prompt_ref), ("usage", usage), ("metrics", metrics)):
        case(name, function)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
