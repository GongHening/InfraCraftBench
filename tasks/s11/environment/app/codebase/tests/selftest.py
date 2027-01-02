#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Fennel regression suite against a running deployment; writes JUnit XML.

These cases pin the public behavior of interfaces/fennel-api.md and the admin endpoints that the
2.2 release has. They are a development aid: passing them says nothing about the change request.
"""
import argparse
import json
import threading
import time
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path


class Deployment:
    def __init__(self, endpoints, inventory):
        services = endpoints["services"]
        self.llm = "http://" + services["llm"][0]
        self.admin = "http://" + services["admin"][0]
        self.billing = "http://" + services["billing"][0]
        self.api_key = inventory["config"]["tenants"][0]["api_key"]
        self.admin_token = inventory["config"]["admin_token"]

    def call(self, base, path, body=None, method=None, token=None, headers=None, timeout=60):
        data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
        request = urllib.request.Request(base + path, data=data, method=method or ("POST" if data else "GET"))
        request.add_header("Content-Type", "application/json")
        if token is not False:
            request.add_header("Authorization", "Bearer " + (token or self.api_key))
        for key, value in (headers or {}).items():
            request.add_header(key, value)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.status, dict(response.headers), response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, dict(exc.headers), exc.read()

    def chat(self, body, **kw):
        return self.call(self.llm, "/v1/chat/completions", body, **kw)


def sse_events(raw):
    events = []
    for block in raw.decode("utf-8").split("\n\n"):
        for line in block.split("\n"):
            if line.startswith("data:"):
                events.append(line[5:].strip())
    return events


def base_body(**extra):
    body = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": "Summarize: cache shard replica queue."}],
            "max_tokens": 24, "temperature": 0}
    body.update(extra)
    return body


def make_cases(d):
    def models():
        status, _, raw = d.call(d.llm, "/v1/models")
        assert status == 200 and json.loads(raw)["data"][0]["id"] == "sim-7b-v1"

    def deterministic():
        first = d.chat(base_body())
        second = d.chat(base_body())
        assert first[0] == 200 and second[0] == 200
        a, b = json.loads(first[2]), json.loads(second[2])
        assert a["choices"][0]["message"] == b["choices"][0]["message"]
        usage = a["usage"]
        assert usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"]
        assert 1 <= usage["completion_tokens"] <= 24

    def stream_matches():
        status, headers, raw = d.chat(base_body(stream=True, stream_options={"include_usage": True}))
        assert status == 200 and headers.get("Content-Type", "").startswith("text/event-stream")
        events = sse_events(raw)
        assert events[-1] == "[DONE]"
        chunks = [json.loads(e) for e in events[:-1]]
        text = "".join(c["choices"][0]["delta"].get("content", "") for c in chunks if c.get("choices"))
        content = [c for c in chunks if c.get("choices") and "content" in c["choices"][0]["delta"]]
        usage = [c["usage"] for c in chunks if c.get("usage")]
        assert usage and usage[0]["completion_tokens"] == len(content)
        plain = json.loads(d.chat(base_body())[2])
        assert text == plain["choices"][0]["message"]["content"]

    def alias_and_id():
        rid = "selftest-" + uuid.uuid4().hex[:12]
        status, headers, raw = d.chat(base_body(model="sim-7b"), headers={"X-Fennel-Request-Id": rid})
        assert status == 200 and headers.get("X-Fennel-Request-Id") == rid
        doc = json.loads(raw)
        assert doc["id"] == "chatcmpl-" + rid and doc["model"] == "sim-7b-v1"

    def seeded_sampling():
        body = base_body(temperature=1.1, seed=-9223372036854775808)
        a, b = d.chat(body), d.chat(body)
        assert a[0] == 200 and json.loads(a[2])["choices"] == json.loads(b[2])["choices"]

    def errors():
        assert d.chat(base_body(), token=False)[0] == 401
        assert d.chat(base_body(), token="sk-wrong")[0] == 401
        assert d.chat(base_body(max_tokens=0))[0] == 400
        assert d.chat(base_body(model="sim-9b"))[0] == 404
        assert d.chat(b"{\"model\":")[0] == 400
        status, _, raw = d.chat(base_body(), headers={"X-Fennel-Request-Id": "sys:reserved"})
        assert status == 400 and json.loads(raw)["error"]["code"] == "invalid_request_id"

    def duplicate_in_flight():
        rid = "selftest-dup-" + uuid.uuid4().hex[:8]
        long_body = base_body(max_tokens=400, stream=True,
                              messages=[{"role": "user", "content": "x1" * 1500}])
        # Race two equally long calls. Either can reach the gateway first.
        ready = threading.Barrier(2)
        replies = []

        def send():
            ready.wait(timeout=10)
            replies.append(d.chat(long_body, headers={"X-Fennel-Request-Id": rid}))

        worker = threading.Thread(target=send)
        worker.start()
        send()
        worker.join(120)
        assert sorted(r[0] for r in replies) == [200, 409]
        _, headers, raw = next(r for r in replies if r[0] == 409)
        assert headers.get("X-Fennel-Definite") == "true"
        assert json.loads(raw)["error"]["code"] == "request_in_progress"

    def serving_config():
        status, _, raw = d.call(d.admin, "/admin/v1/serving-config", token=d.admin_token)
        doc = json.loads(raw)
        assert status == 200 and doc["mode"] == "colocated" and doc["state"] == "applied" and doc["version"] >= 1
        assert d.call(d.admin, "/admin/v1/serving-config", token="wrong")[0] == 401

    def usage_record():
        rid = "selftest-bill-" + uuid.uuid4().hex[:8]
        start = int(time.time() * 1000) - 1000
        status, _, raw = d.chat(base_body(), headers={"X-Fennel-Request-Id": rid})
        assert status == 200
        usage = json.loads(raw)["usage"]
        deadline = time.time() + 5
        rows = []
        while time.time() < deadline:
            _, _, listing = d.call(d.admin, "/admin/v1/usage/records?from=%d&to=%d" % (start, int(time.time() * 1000) + 1000),
                                   token=d.admin_token)
            rows = [r for r in json.loads(listing)["data"] if r["request_id"] == rid]
            if rows:
                break
            time.sleep(0.25)
        assert len(rows) == 1 and rows[0]["prompt_tokens"] == usage["prompt_tokens"]
        assert rows[0]["completion_tokens"] == usage["completion_tokens"] and rows[0]["outcome"] == "completed"

    def flush():
        status, _, raw = d.call(d.admin, "/admin/v1/flush", body={}, token=d.admin_token, timeout=15)
        assert status == 200 and json.loads(raw)["flushed"] is True

    return [("models", models), ("deterministic-nonstream", deterministic), ("stream-equals-nonstream", stream_matches),
            ("alias-and-request-id", alias_and_id), ("seeded-sampling", seeded_sampling), ("error-statuses", errors),
            ("duplicate-request-id", duplicate_in_flight), ("serving-config-get", serving_config),
            ("usage-record", usage_record), ("flush", flush)]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoints", type=Path, required=True)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    deployment = Deployment(json.loads(args.endpoints.read_text()), json.loads(args.inventory.read_text()))
    suite = ET.Element("testsuite", name="fennel-regression")
    failures = 0
    for name, case in make_cases(deployment):
        started = time.monotonic()
        element = ET.SubElement(suite, "testcase", classname="fennel", name=name)
        try:
            case()
        except Exception as exc:  # noqa: BLE001 - every failure is reported in the XML
            failures += 1
            ET.SubElement(element, "failure", message="%s: %s" % (type(exc).__name__, exc))
        element.set("time", "%.3f" % (time.monotonic() - started))
    suite.set("tests", str(len(suite)))
    suite.set("failures", str(failures))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(suite).write(args.out, encoding="utf-8", xml_declaration=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
