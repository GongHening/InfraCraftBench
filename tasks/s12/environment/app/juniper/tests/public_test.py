#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Juniper public regression tests.

    selftest.sh --offline --out results.xml                 unit tests, no deployment needed
    selftest.sh --endpoints endpoints.json --out results.xml  regression tests against a deployment

Results are JUnit XML. A passing selftest is a regression aid, not evidence for a requirement.
"""
import argparse
import http.client
import json
import os
import sys
import tempfile
import time
import traceback
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "registry"))
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT / "deploy"))

TENANT_KEY_ENV = "JUNIPER_SELFTEST_API_KEY"


class Failure(AssertionError):
    pass


def expect(condition, message):
    if not condition:
        raise Failure(message)


# ---------------------------------------------------------------- offline tests

def test_registry_publish_and_resolve():
    from store import Store
    with tempfile.TemporaryDirectory() as directory:
        store = Store(os.path.join(directory, "registry.db"))
        store.publish("summarizer", 1, "summarizer-v1", "adapters/sim-7b-v1/summarizer/v1/", "", "sim-7b-v1", static=True)
        expect(store.resolve("summarizer") == 1, "latest of a single version")
        store.publish("summarizer", 2, "summarizer-v2", "adapters/sim-7b-v1/summarizer/v2/", "", "sim-7b-v1")
        expect(store.resolve("summarizer") == 2, "latest follows the newest version")
        store.set_latest("summarizer", 1)
        expect(store.resolve("summarizer") == 1, "latest can be moved back")
        expect([a["name"] for a in store.static_adapters()] == ["summarizer"], "static adapter list")
        before = store.revision()
        store.delete("summarizer", 2)
        expect(store.revision() == before + 1, "deletes bump the revision")


def test_registry_seed():
    from store import Store
    with tempfile.TemporaryDirectory() as directory:
        store = Store(os.path.join(directory, "registry.db"))
        store.seed(str(ROOT / "registry" / "seed.json"))
        names = sorted(a["name"] for a in store.static_adapters())
        expect(names == ["extract-json", "sql-helper", "summarizer", "tone-formal"], "legacy adapters seeded")


def test_names():
    import names
    expect(names.valid_name("sql-helper") and not names.valid_name("Bad"), "name grammar")
    expect(names.release_for("summarizer", 1) == "summarizer-v1", "release naming")
    expect(names.split_release("sql-helper-v1") == ("sql-helper", "v1"), "release split at the last hyphen")


def test_deploy_plan():
    import deploy
    inventory = json.loads((ROOT.parent / "task" / "topology.json").read_text())
    services, endpoints = deploy.plan(inventory)
    expect([s[1] for s in services][0] == "registry" and services[-1][1] == "router", "start order")
    expect(len(endpoints["services"]["engine"]) == 4, "four engine endpoints")
    expect(set(endpoints["services"]) >= {"llm", "admin", "metrics", "engine"}, "required services")


def test_sse_parser():
    import io
    from juniper import sse
    stream = io.BytesIO(b'data: {"a":1}\n\ndata: [DONE]\n\n')
    expect(list(sse.events(stream)) == [b'{"a":1}', b"[DONE]"], "SSE events")


OFFLINE = [test_registry_publish_and_resolve, test_registry_seed, test_names, test_deploy_plan, test_sse_parser]


# ---------------------------------------------------------------- deployment tests

class Api:
    def __init__(self, address, key):
        host, _, port = address.rpartition(":")
        self.host, self.port, self.key = host, int(port), key

    def call(self, method, path, body=None, key=None, headers=None):
        connection = http.client.HTTPConnection(self.host, self.port, timeout=60)
        try:
            all_headers = {"Authorization": "Bearer " + (key if key is not None else self.key),
                           "Content-Type": "application/json"}
            all_headers.update(headers or {})
            connection.request(method, path, body=None if body is None else json.dumps(body), headers=all_headers)
            response = connection.getresponse()
            return response.status, dict(response.getheaders()), response.read()
        finally:
            connection.close()


def chat_body(adapter=None, stream=False, seed=7):
    body = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": "selftest " + str(seed)}],
            "max_tokens": 16, "temperature": 0, "seed": seed, "stream": stream}
    if adapter:
        body["adapter"] = adapter
    if stream:
        body["stream_options"] = {"include_usage": True}
    return body


def sse_payloads(raw):
    out = []
    for block in raw.split(b"\n\n"):
        for line in block.split(b"\n"):
            if line.startswith(b"data:"):
                out.append(line[5:].strip())
    return out


def deployment_tests(api):
    def base_nonstream():
        status, _, raw = api.call("POST", "/v1/chat/completions", chat_body())
        expect(status == 200, "status %d" % status)
        value = json.loads(raw)
        expect(value["usage"]["completion_tokens"] >= 1, "usage reported")

    def base_stream():
        status, headers, raw = api.call("POST", "/v1/chat/completions", chat_body(stream=True))
        expect(status == 200, "status %d" % status)
        payloads = sse_payloads(raw)
        expect(payloads and payloads[-1] == b"[DONE]", "stream ends with [DONE]")

    def deterministic():
        first = json.loads(api.call("POST", "/v1/chat/completions", chat_body(seed=11))[2])
        second = json.loads(api.call("POST", "/v1/chat/completions", chat_body(seed=11))[2])
        expect(first["choices"][0]["message"]["content"] == second["choices"][0]["message"]["content"], "greedy output repeats")

    def legacy_adapter():
        status, _, raw = api.call("POST", "/v1/chat/completions", chat_body(adapter="summarizer"))
        expect(status == 200, "status %d: %s" % (status, raw[:200]))

    def unauthorized():
        status, _, _ = api.call("POST", "/v1/chat/completions", chat_body(), key="wrong-key")
        expect(status == 401, "status %d" % status)

    def invalid():
        body = chat_body()
        body["max_tokens"] = 0
        status, _, _ = api.call("POST", "/v1/chat/completions", body)
        expect(status == 400, "status %d" % status)

    def unknown_model():
        body = chat_body()
        body["model"] = "sim-3b-v1"
        status, _, _ = api.call("POST", "/v1/chat/completions", body)
        expect(status == 404, "status %d" % status)

    def unknown_adapter():
        status, _, _ = api.call("POST", "/v1/chat/completions", chat_body(adapter="no-such-adapter"))
        expect(status == 404, "status %d" % status)

    return [base_nonstream, base_stream, deterministic, legacy_adapter, unauthorized, invalid, unknown_model,
            unknown_adapter]


def run(tests, suite_name):
    suite = ET.Element("testsuite", name=suite_name)
    failures = 0
    for test in tests:
        case = ET.SubElement(suite, "testcase", classname=suite_name, name=test.__name__)
        started = time.monotonic()
        try:
            test()
        except Exception as error:  # noqa: BLE001 - every failure is reported
            failures += 1
            node = ET.SubElement(case, "failure", message=str(error))
            node.text = traceback.format_exc()
        case.set("time", "%.3f" % (time.monotonic() - started))
    suite.set("tests", str(len(tests)))
    suite.set("failures", str(failures))
    return suite, failures


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoints", type=Path)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if not args.offline and args.endpoints is None:
        parser.error("give --endpoints or --offline")
    if args.offline:
        suite, failures = run(OFFLINE, "juniper.offline")
    else:
        endpoints = json.loads(args.endpoints.read_text())
        key = os.environ.get(TENANT_KEY_ENV, "sk-juniper-dev-acme")
        suite, failures = run(deployment_tests(Api(endpoints["services"]["llm"][0], key)), "juniper.deployment")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    root = ET.Element("testsuites")
    root.append(suite)
    ET.ElementTree(root).write(args.out, encoding="utf-8", xml_declaration=True)
    print("%s: %d tests, %d failures" % (suite.get("name"), len(suite), failures))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
