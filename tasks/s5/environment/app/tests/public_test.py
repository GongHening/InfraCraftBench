#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Public Tidewater 1.4 regressions and replica retirement checks. Writes JUnit XML."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
import tidewater  # noqa: E402

ENDPOINTS = {}
MiB = 1024 * 1024


def payload(size, salt):
    block = (salt.encode() * 64)[:251]
    return (block * (size // len(block) + 1))[:size]


def raw(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    if data is not None:
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


class Replicated(unittest.TestCase):
    def setUp(self):
        self.client = tidewater.Client(ENDPOINTS["meta"], timeout_ms=20000)
        self.prefix = "public/" + uuid.uuid4().hex + "/"

    def test_small_roundtrip_and_versions(self):
        key = self.prefix + "small"
        first = self.client.put(key, b"hello tidewater")
        self.assertEqual(self.client.get(key), b"hello tidewater")
        second = self.client.put(key, b"second version")
        self.assertGreater(second.version, first.version)
        self.assertNotEqual(second.object_id, first.object_id)
        self.assertEqual(self.client.get(key), b"second version")

    def test_multi_chunk_ranges(self):
        key = self.prefix + "multi"
        data = payload(9 * MiB + 12345, "multi")
        self.client.put(key, data)
        self.assertEqual(self.client.get(key), data)
        start = 4 * MiB - 100
        self.assertEqual(self.client.get_range(key, start, 300), data[start:start + 300])
        self.assertEqual(self.client.get_range(key, 8 * MiB, 12345), data[8 * MiB:8 * MiB + 12345])

    def test_zero_byte_object(self):
        key = self.prefix + "empty"
        self.client.put(key, b"")
        self.assertEqual(self.client.get(key), b"")
        self.assertEqual(self.client.stat(key)["chunks"], [])

    def test_delete_writes_tombstone(self):
        key = self.prefix + "gone"
        put = self.client.put(key, b"x" * 1000)
        version = self.client.delete(key)
        self.assertGreater(version, put.version)
        with self.assertRaises(tidewater.TideError) as ctx:
            self.client.get(key)
        self.assertEqual(ctx.exception.code, "NOT_FOUND")

    def test_unicode_key(self):
        key = self.prefix + "café/数据"
        self.client.put(key, b"unicode")
        self.assertEqual(self.client.get(key), b"unicode")

    def test_upload_begin_is_idempotent(self):
        body = {"key": self.prefix + "idem", "size": "10", "upload_token": uuid.uuid4().hex}
        statuses, replies = zip(*(raw("POST", url + "/v1/uploads", body) for url in ENDPOINTS["meta"][:1] * 2))
        self.assertEqual(statuses, (200, 200))
        self.assertEqual(replies[0]["upload_id"], replies[1]["upload_id"])
        self.assertEqual(replies[0]["object_id"], replies[1]["object_id"])

    def test_invalid_requests(self):
        base = ENDPOINTS["meta"][0]
        status, reply = raw("POST", base + "/v1/uploads", {"key": "", "size": "1", "upload_token": uuid.uuid4().hex})
        self.assertEqual((status, reply["code"]), (400, "INVALID_ARGUMENT"))
        status, reply = raw("GET", base + "/v1/keys/" + self.prefix + "never")
        self.assertEqual((status, reply["code"], reply["version"]), (404, "NOT_FOUND", "0"))

    def test_replica_delete_requires_exact_cycle(self):
        key = self.prefix + "conditional-reclaim"
        data = b"cycle zero"
        oid = self.client.put(key, data).object_id
        base = ENDPOINTS["meta"][0]
        status, cluster = raw("GET", base + "/admin/v1/cluster")
        self.assertEqual(status, 200)
        status, layout = raw("GET", f"{base}/admin/v1/objects/{oid}/layout")
        self.assertEqual(status, 200)
        if "replica_cycle" not in layout:
            self.skipTest("the administrative layout has no replica_cycle (meta-api.md section 6.3)")
        self.assertEqual(layout["replica_cycle"], 0)
        replica = layout["chunks"][0]["replicas"][0]
        url = f"{replica['url']}/v1/chunks/{oid}/0"
        for cycle, code, error in ((None, 400, "INVALID_ARGUMENT"), ("00", 400, "INVALID_ARGUMENT"),
                                   ("4294967296", 400, "INVALID_ARGUMENT"),
                                   ("4294967295", 409, "STALE_REPLICA")):
            headers = {"x-tide-meta-epoch": str(cluster["meta_epoch"])}
            if cycle is not None:
                headers["x-tide-replica-cycle"] = cycle
            status, response = raw("DELETE", url, headers=headers)
            self.assertEqual((status, response["code"]), (code, error))
            self.assertIs(response["definite"], True)
            with urllib.request.urlopen(url, timeout=10) as direct:
                self.assertEqual(direct.read(), data)

    def test_cluster_view(self):
        status, reply = raw("GET", ENDPOINTS["meta"][0] + "/admin/v1/cluster")
        self.assertEqual(status, 200)
        self.assertEqual(sorted(n["id"] for n in reply["nodes"]), [f"c{i:02d}" for i in range(1, 13)])


class Components(unittest.TestCase):
    def test_chunkserver_unit_tests(self):
        binary = ROOT / "bin" / "tidechunk-unit-tests"
        if not binary.exists():
            self.skipTest("bin/tidechunk-unit-tests not built")
        result = subprocess.run([str(binary)], capture_output=True, text=True, timeout=300)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_meta_unit_tests(self):
        if shutil.which("go") is None:
            self.skipTest("go toolchain not available")
        env = dict(os.environ, GOPROXY="off", GOFLAGS="-count=1")
        result = subprocess.run(["go", "test", "./..."], cwd=ROOT / "meta", capture_output=True, text=True, timeout=600, env=env)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


def write_junit(result, tests, path, elapsed):
    suite = ET.Element("testsuite", name="tidewater-public", tests=str(tests),
                       failures=str(len(result.failures)), errors=str(len(result.errors)),
                       skipped=str(len(result.skipped)), time=f"{elapsed:.3f}")
    outcomes = {}
    for case, text in result.failures:
        outcomes[case.id()] = ("failure", text)
    for case, text in result.errors:
        outcomes[case.id()] = ("error", text)
    for case, text in result.skipped:
        outcomes[case.id()] = ("skipped", text)
    for case_id in result.executed:
        element = ET.SubElement(suite, "testcase", classname=case_id.rsplit(".", 1)[0], name=case_id.rsplit(".", 1)[1])
        if case_id in outcomes:
            kind, text = outcomes[case_id]
            ET.SubElement(element, kind, message=text.splitlines()[-1] if text else kind).text = text
    ET.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)


class Recorder(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.executed = []

    def startTest(self, test):
        self.executed.append(test.id())
        super().startTest(test)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoints", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    ENDPOINTS.update(json.loads(args.endpoints.read_text()))
    loader = unittest.TestLoader()
    suite = unittest.TestSuite([loader.loadTestsFromTestCase(Replicated), loader.loadTestsFromTestCase(Components)])
    started = time.monotonic()
    runner = unittest.TextTestRunner(verbosity=2, resultclass=Recorder)
    result = runner.run(suite)
    write_junit(result, suite.countTestCases(), args.out, time.monotonic() - started)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
