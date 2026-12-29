#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Existing v0 API regressions. Run only against a disposable deployment."""
import argparse
import base64
import json
from pathlib import Path
import time
import unittest
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET

ENDPOINT = ""


def b64(data):
    return base64.b64encode(data).decode()


def request(body):
    payload = json.dumps(body).encode()
    wire = urllib.request.Request(ENDPOINT + "/v1/op", payload, {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(wire, timeout=15) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as response:
        return response.code, json.load(response)


class Regression(unittest.TestCase):
    def setUp(self):
        self.session = uuid.uuid4().hex
        self.key = b64(("test-" + self.session).encode())
        self.seq = 0

    def mutate(self, op="put", value=b"one", **extra):
        self.seq += 1
        q = {"op": op, "key": self.key, "value": b64(value), "session": self.session, "sequence": str(self.seq)}
        q.update(extra)
        return q, request(q)[1]

    def test_binary_crud(self):
        self.key = b64(bytes(range(256)) + self.session.encode())
        _, put = self.mutate(value=bytes(range(256)) * 4)
        self.assertEqual(put["status"], "ok")
        got = request({"op": "get", "key": self.key})[1]
        self.assertEqual(got["value"], b64(bytes(range(256)) * 4))
        self.assertEqual(got["version"], "1")

    def test_conditional_versions(self):
        _, first = self.mutate(expected_version="0")
        self.assertEqual(first["version"], "1")
        _, conflict = self.mutate(value=b"rejected", expected_version="0")
        self.assertEqual(conflict["code"], "CONFLICT")
        self.assertTrue(conflict["definite"])
        _, second = self.mutate(value=b"two", expected_version="1")
        self.assertEqual(second["version"], "2")

    def test_session_replay(self):
        q, first = self.mutate()
        replay = request(q)[1]
        self.assertEqual(replay, first)
        self.assertEqual(request({"op": "get", "key": self.key})[1]["version"], "1")

    def test_session_conflict(self):
        q, _ = self.mutate()
        q["value"] = b64(b"different")
        result = request(q)[1]
        self.assertEqual(result["code"], "SESSION_CONFLICT")
        self.assertFalse(result["retryable"])

    def test_delete_tombstone(self):
        self.mutate()
        _, deleted = self.mutate(op="delete")
        self.assertEqual(deleted["version"], "2")
        self.assertEqual(request({"op": "get", "key": self.key})[1]["code"], "NOT_FOUND")
        _, replacement = self.mutate(expected_version="2")
        self.assertEqual(replacement["version"], "3")

    def test_object_namespace(self):
        self.mutate(value=b"kv")
        value = bytes(range(256)) * 4097
        _, written = self.mutate(op="object_put", value=value)
        self.assertEqual(written["status"], "ok")
        self.assertEqual(request({"op": "object_get", "key": self.key})[1]["value"], b64(value))
        self.assertEqual(request({"op": "get", "key": self.key})[1]["value"], b64(b"kv"))

    def test_empty_value(self):
        self.mutate(value=b"")
        got = request({"op": "get", "key": self.key})[1]
        # An omitted empty value is accepted by the legacy JSON representation.
        self.assertEqual(got.get("value", ""), "")
        self.assertEqual(got["status"], "ok")

    def test_invalid_input(self):
        for bad in ({"op": "get", "key": "!"}, {"op": "put", "key": self.key, "value": "AA=="},
                    {"op": "get", "key": self.key, "unknown": 1}):
            status, result = request(bad)
            self.assertEqual(status, 400)
            self.assertEqual(result["code"], "INVALID_REQUEST")


class JUnitResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.rows = []

    def startTest(self, test):
        self.started = time.monotonic()
        super().startTest(test)

    def addSuccess(self, test):
        super().addSuccess(test)
        self.rows.append((test.id(), time.monotonic() - self.started, None))

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.rows.append((test.id(), time.monotonic() - self.started, self._exc_info_to_string(err, test)))

    def addError(self, test, err):
        super().addError(test, err)
        self.rows.append((test.id(), time.monotonic() - self.started, self._exc_info_to_string(err, test)))


def main():
    global ENDPOINT
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoints", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    ENDPOINT = json.loads(args.endpoints.read_text())["gateway"]
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Regression)
    result = unittest.TextTestRunner(verbosity=2, resultclass=JUnitResult).run(suite)
    root = ET.Element("testsuite", name="harborstone.public", tests=str(result.testsRun),
                      failures=str(len(result.failures)), errors=str(len(result.errors)))
    for name, elapsed, failure in result.rows:
        case = ET.SubElement(root, "testcase", classname="harborstone.Regression", name=name.rsplit(".", 1)[-1], time=f"{elapsed:.6f}")
        if failure:
            ET.SubElement(case, "failure").text = failure
    args.out.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(args.out, encoding="utf-8", xml_declaration=True)
    raise SystemExit(0 if result.wasSuccessful() else 1)


if __name__ == "__main__":
    main()
