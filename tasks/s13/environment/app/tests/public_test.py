#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Public regression tests for a running Halyard deployment; writes JUnit XML.

These tests describe behavior that every Halyard version must keep. They are a local aid and do not
reproduce the evaluator's measurements.
"""
import argparse
import http.client
import json
import sys
import time
import traceback
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

HERE = Path(__file__).resolve().parent
ENDPOINTS = {}


def request(service, method, path, body=None, key=None, headers=None):
    host, port = ENDPOINTS["services"][service][0].rsplit(":", 1)
    conn = http.client.HTTPConnection(host, int(port), timeout=60)
    all_headers = dict(headers or {})
    if key:
        all_headers["Authorization"] = "Bearer " + key
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        all_headers["Content-Type"] = "application/json"
    try:
        conn.request(method, path, body=data, headers=all_headers)
        response = conn.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
    finally:
        conn.close()


def tenant(index=0):
    return ENDPOINTS["selftest"]["tenants"][index]


def sse_events(raw):
    events = []
    for block in raw.split(b"\n\n"):
        data = b"\n".join(l[5:].lstrip() for l in block.split(b"\n") if l.startswith(b"data:"))
        if data:
            events.append(data)
    return events


class DeploymentTest(unittest.TestCase):
    def chat(self, **extra):
        body = {"model": "sim-7b", "messages": [{"role": "user", "content": "selftest harbor check"}],
                "max_tokens": 8, "temperature": 0, "seed": 7}
        body.update(extra)
        return request("llm", "POST", "/v1/chat/completions", body, key=tenant()["api_key"])

    def test_health_and_readiness(self):
        self.assertEqual(request("llm", "GET", "/healthz")[0], 200)
        self.assertEqual(request("llm", "GET", "/readyz")[0], 200)

    def test_models_listed(self):
        status, _, body = request("llm", "GET", "/v1/models", key=tenant()["api_key"])
        self.assertEqual(status, 200)
        self.assertIn("sim-7b", [m["id"] for m in json.loads(body)["data"]])

    def test_nonstream_completion(self):
        status, _, body = self.chat(model="sim-7b-v1")
        self.assertEqual(status, 200, body)
        obj = json.loads(body)
        usage = obj["usage"]
        self.assertEqual(usage["total_tokens"], usage["prompt_tokens"] + usage["completion_tokens"])
        self.assertIn(obj["choices"][0]["finish_reason"], ("stop", "length"))

    def test_stream_matches_nonstream(self):
        status, _, plain = self.chat(model="sim-7b-v1")
        self.assertEqual(status, 200)
        status, headers, raw = self.chat(model="sim-7b-v1", stream=True, stream_options={"include_usage": True})
        self.assertEqual(status, 200)
        self.assertIn("text/event-stream", headers.get("content-type", ""))
        events = sse_events(raw)
        self.assertEqual(events[-1], b"[DONE]")
        text = "".join(c.get("delta", {}).get("content", "") for e in events[:-1]
                       for c in json.loads(e).get("choices", []))
        self.assertEqual(text, json.loads(plain)["choices"][0]["message"]["content"])

    def test_int64_seed_accepted(self):
        status, _, body = self.chat(model="sim-7b-v1", seed=-9223372036854775808, temperature=0.7)
        self.assertEqual(status, 200, body)

    def test_errors(self):
        self.assertEqual(request("llm", "POST", "/v1/chat/completions", {"model": "sim-7b"}, key="wrong-key")[0], 401)
        self.assertEqual(self.chat(messages=[{"role": "robot", "content": "x"}])[0], 400)
        self.assertEqual(self.chat(model="sim-7b-v9")[0], 404)

    def test_billing_tenant_isolation(self):
        now = int(time.time())
        mine, other = tenant(0), tenant(1)
        query = "/v1/billing/usage?tenant=%s&from=%d&to=%d" % (mine["id"], now - 3600, now + 60)
        self.assertEqual(request("billing", "GET", query, key=mine["api_key"])[0], 200)
        query = "/v1/billing/usage?tenant=%s&from=%d&to=%d" % (other["id"], now - 3600, now + 60)
        self.assertEqual(request("billing", "GET", query, key=mine["api_key"])[0], 403)

    def test_metrics_exposed(self):
        status, _, body = request("llm", "GET", "/metrics")
        self.assertEqual(status, 200)
        self.assertIn(b"halyard_requests_total", body)


class Recorder(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cases = []

    def startTest(self, test):
        self._started = time.monotonic()
        super().startTest(test)

    def _record(self, test, kind=None, err=None):
        self.cases.append((test.id(), time.monotonic() - self._started, kind,
                           "".join(traceback.format_exception(*err)) if err else ""))

    def addSuccess(self, test):
        super().addSuccess(test)
        self._record(test)

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self._record(test, "failure", err)

    def addError(self, test, err):
        super().addError(test, err)
        self._record(test, "error", err)

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self.cases.append((test.id(), 0.0, "skipped", reason))


def write_junit(path, cases):
    suite = ET.Element("testsuite", name="halyard-selftest", tests=str(len(cases)),
                       failures=str(sum(c[2] == "failure" for c in cases)),
                       errors=str(sum(c[2] == "error" for c in cases)))
    for name, seconds, kind, detail in cases:
        case = ET.SubElement(suite, "testcase", name=name, time="%.3f" % seconds)
        if kind:
            ET.SubElement(case, kind).text = detail
    ET.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoints", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    ENDPOINTS.update(json.loads(args.endpoints.read_text()))
    loader = unittest.TestLoader()
    suite = unittest.TestSuite([loader.discover(str(HERE / "unit"), pattern="test_*.py", top_level_dir=str(HERE / "unit")),
                                loader.loadTestsFromTestCase(DeploymentTest)])
    runner = unittest.TextTestRunner(resultclass=Recorder, verbosity=2)
    result = runner.run(suite)
    write_junit(args.out, result.cases)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
