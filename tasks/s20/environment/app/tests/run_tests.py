#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Runs every public suite and writes one JUnit XML report.

Suites: `cargo test` (worker), `go test ./...` (coordinator), Python unittest
(tests/unit) and, with --endpoints, live smoke tests against a deployment.
Exit status is 0 only when every executed test passed.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET


class Report:
    def __init__(self):
        self.suites: list[ET.Element] = []

    def suite(self, name: str) -> ET.Element:
        element = ET.Element("testsuite", name=name)
        self.suites.append(element)
        return element

    @staticmethod
    def case(suite: ET.Element, name: str, seconds: float, failure: str | None = None, error: bool = False):
        case = ET.SubElement(suite, "testcase", classname=suite.get("name"), name=name, time=f"{seconds:.3f}")
        if failure is not None:
            ET.SubElement(case, "error" if error else "failure", message=failure[:200]).text = failure

    def write(self, path: Path) -> bool:
        root = ET.Element("testsuites")
        ok = True
        for suite in self.suites:
            cases = suite.findall("testcase")
            failures = sum(1 for c in cases if c.find("failure") is not None)
            errors = sum(1 for c in cases if c.find("error") is not None)
            suite.set("tests", str(len(cases)))
            suite.set("failures", str(failures))
            suite.set("errors", str(errors))
            ok &= failures == 0 and errors == 0
            root.append(suite)
        path.parent.mkdir(parents=True, exist_ok=True)
        ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)
        return ok


def external(report: Report, name: str, argv: list[str], cwd: Path, env: dict) -> None:
    suite = report.suite(name)
    started = time.monotonic()
    try:
        result = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=900)
        output = (result.stdout + result.stderr)[-4000:]
        Report.case(suite, " ".join(argv), time.monotonic() - started,
                    None if result.returncode == 0 else f"exit {result.returncode}\n{output}")
    except (OSError, subprocess.TimeoutExpired) as error:
        Report.case(suite, " ".join(argv), time.monotonic() - started, repr(error), error=True)


class JUnitResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.timings: dict[str, float] = {}
        self._started = 0.0

    def startTest(self, test):
        self._started = time.monotonic()
        super().startTest(test)

    def stopTest(self, test):
        self.timings[test.id()] = time.monotonic() - self._started
        super().stopTest(test)


def python_suite(report: Report, root: Path) -> None:
    sys.path.insert(0, str(root / "client" / "python"))
    sys.path.insert(0, str(root / "tests" / "unit"))
    loader = unittest.TestLoader()
    tests = loader.discover(str(root / "tests" / "unit"), top_level_dir=str(root / "tests" / "unit"))
    runner = unittest.TextTestRunner(resultclass=JUnitResult, verbosity=1, stream=sys.stderr)
    result = runner.run(tests)
    suite = report.suite("python")
    problems = {t.id(): (msg, False) for t, msg in result.failures}
    problems.update({t.id(): (msg, True) for t, msg in result.errors})
    for test_id, seconds in result.timings.items():
        message, is_error = problems.get(test_id, (None, False))
        Report.case(suite, test_id, seconds, message, error=is_error)


def get(url: str, data: bytes | None = None) -> tuple[int, bytes]:
    request = urllib.request.Request(url, data=data, method="POST" if data is not None else "GET")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def live_suite(report: Report, endpoints: Path) -> None:
    suite = report.suite("live")
    data = json.loads(endpoints.read_text())
    checks = [("coordinator healthz", lambda: get(data["coordinator"] + "/healthz")[0] == 200),
              ("coordinator lists workers", lambda: len(json.loads(get(data["coordinator"] + "/v1/workers")[1])["workers"]) >= 1)]
    for worker_id, url in sorted(data["workers"].items()):
        checks.append((f"{worker_id} healthz", lambda url=url: get(url + "/healthz")[0] == 200))
        checks.append((f"{worker_id} tokenizes ascii",
                       lambda url=url: len(json.loads(get(url + "/v1/tokenize", b"data loader")[1])["tokens"]) > 0))
    for name, check in checks:
        started = time.monotonic()
        try:
            ok = check()
            Report.case(suite, name, time.monotonic() - started, None if ok else "check returned false")
        except (OSError, ValueError, KeyError) as error:
            Report.case(suite, name, time.monotonic() - started, repr(error), error=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--endpoints", type=Path)
    parser.add_argument("--junit", type=Path)
    parser.add_argument("--skip-native", action="store_true", help="skip cargo/go suites")
    args = parser.parse_args()
    root = args.root.resolve()
    report = Report()
    env = dict(os.environ, CARGO_NET_OFFLINE="true", GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local")
    if not args.skip_native:
        external(report, "worker", ["cargo", "test", "--offline", "--quiet"], root / "worker", env)
        external(report, "coordinator", ["go", "test", "./..."], root / "coord", env)
    python_suite(report, root)
    if args.endpoints:
        live_suite(report, args.endpoints)
    ok = report.write(args.junit or root / "build" / "selftest.xml")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
