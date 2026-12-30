#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run Heron's public test suites and write a single JUnit XML report.

Suites: Python unit tests (tests/unit), Go tests (codebase/controller), the C++
watchdog test binary (build/bin/watchdog-test, produced by build.sh) and, with
--endpoints, the end-to-end smoke test against a running deployment.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import unittest
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent.parent


class Case:
    def __init__(self, suite, name, status="passed", message="", seconds=0.0):
        self.suite, self.name, self.status, self.message, self.seconds = suite, name, status, message, seconds


class RecordingResult(unittest.TestResult):
    def __init__(self):
        super().__init__()
        self.cases = []
        self._started = {}

    def startTest(self, test):
        super().startTest(test)
        self._started[test.id()] = time.monotonic()

    def _record(self, test, status, message=""):
        seconds = time.monotonic() - self._started.get(test.id(), time.monotonic())
        self.cases.append(Case("python", test.id(), status, message, seconds))

    def addSuccess(self, test):
        super().addSuccess(test)
        self._record(test, "passed")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self._record(test, "failure", self._exc_info_to_string(err, test))

    def addError(self, test, err):
        super().addError(test, err)
        self._record(test, "error", self._exc_info_to_string(err, test))

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self._record(test, "skipped", reason)

    def addSubTest(self, test, subtest, err):
        super().addSubTest(test, subtest, err)
        if err is not None:  # unittest reports no result for the test itself then
            status = "failure" if issubclass(err[0], test.failureException) else "error"
            self._record(subtest, status, self._exc_info_to_string(err, test))


def python_suite():
    sys.path[:0] = [str(ROOT / "codebase/trainer"), str(ROOT / "codebase/workload")]
    suite = unittest.TestLoader().discover(str(ROOT / "tests/unit"), pattern="test_*.py",
                                           top_level_dir=str(ROOT / "tests/unit"))
    result = RecordingResult()
    suite.run(result)
    return result.cases


def offline_env():
    env = {key: os.environ[key] for key in ("PATH", "HOME", "LANG", "GOCACHE", "GOROOT") if key in os.environ}
    env.update({"GOFLAGS": "-mod=mod", "GOPROXY": "off", "GOSUMDB": "off", "GOTOOLCHAIN": "local",
                "CGO_ENABLED": "0"})
    env.setdefault("GOCACHE", str(ROOT / "build/go-cache"))
    return env


def go_suite():
    go = shutil.which("go")
    if go is None:
        return [Case("go", "go-toolchain", "skipped", "go toolchain not installed")]
    try:
        proc = subprocess.run([go, "test", "-json", "./..."], cwd=ROOT / "codebase/controller", env=offline_env(),
                              capture_output=True, text=True, timeout=900)
    except subprocess.TimeoutExpired:
        return [Case("go", "go-test", "error", "go test timed out")]
    cases = []
    for line in proc.stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("Test") and event.get("Action") in ("pass", "fail", "skip"):
            status = {"pass": "passed", "fail": "failure", "skip": "skipped"}[event["Action"]]
            cases.append(Case("go", event["Package"] + "." + event["Test"], status, "",
                              float(event.get("Elapsed") or 0.0)))
    if proc.returncode != 0 and not any(case.status == "failure" for case in cases):
        cases.append(Case("go", "go-test", "error", (proc.stderr or proc.stdout)[-4000:]))
    return cases


def cpp_suite():
    binary = ROOT / "build/bin/watchdog-test"
    if not binary.is_file():
        return [Case("cpp", "watchdog-test", "error", "missing build/bin/watchdog-test; run ./build.sh first")]
    try:
        proc = subprocess.run([str(binary)], capture_output=True, text=True, timeout=120)
    except subprocess.TimeoutExpired:
        return [Case("cpp", "watchdog-test", "error", "watchdog tests timed out")]
    cases = []
    for line in proc.stdout.splitlines():
        if line.startswith("ok "):
            cases.append(Case("cpp", line[3:].strip()))
        elif line.startswith("not ok "):
            cases.append(Case("cpp", line[7:].strip(), "failure", proc.stdout[-4000:]))
    if proc.returncode != 0 and not any(case.status == "failure" for case in cases):
        cases.append(Case("cpp", "watchdog-test", "error", proc.stdout[-2000:] + proc.stderr[-2000:]))
    return cases


def integration_suite(endpoints: Path):
    try:
        proc = subprocess.run([sys.executable, str(ROOT / "tests/integration_smoke.py"), "--endpoints",
                               str(endpoints)], capture_output=True, text=True, timeout=1800)
    except subprocess.TimeoutExpired:
        return [Case("integration", "smoke", "error", "integration smoke test timed out")]
    try:
        rows = json.loads(proc.stdout)
    except ValueError:
        return [Case("integration", "smoke", "error", (proc.stdout + proc.stderr)[-4000:])]
    return [Case("integration", row["name"], "passed" if row["ok"] else "failure", row.get("message", ""),
                 float(row.get("seconds", 0.0))) for row in rows]


def write_junit(cases, path: Path):
    suites = ET.Element("testsuites")
    for suite_name in sorted({case.suite for case in cases}):
        members = [case for case in cases if case.suite == suite_name]
        suite = ET.SubElement(suites, "testsuite", name=suite_name, tests=str(len(members)),
                              failures=str(sum(c.status == "failure" for c in members)),
                              errors=str(sum(c.status == "error" for c in members)),
                              skipped=str(sum(c.status == "skipped" for c in members)))
        for case in members:
            element = ET.SubElement(suite, "testcase", classname=suite_name, name=case.name,
                                    time="%.3f" % case.seconds)
            if case.status in ("failure", "error", "skipped"):
                child = ET.SubElement(element, case.status, message=case.message[:200])
                child.text = case.message
    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(suites).write(path, encoding="utf-8", xml_declaration=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT / "build/selftest-junit.xml")
    parser.add_argument("--endpoints", type=Path, help="JSON file with controller_api of a running deployment")
    args = parser.parse_args()
    cases = python_suite() + go_suite() + cpp_suite()
    if args.endpoints is not None:
        cases += integration_suite(args.endpoints)
    write_junit(cases, args.out)
    bad = [case for case in cases if case.status in ("failure", "error")]
    for case in bad:
        print("%s %s: %s" % (case.status.upper(), case.name, case.message.splitlines()[-1] if case.message else ""))
    print("%d test cases, %d failed, report %s" % (len(cases), len(bad), args.out))
    return 1 if bad or not cases else 0


if __name__ == "__main__":
    raise SystemExit(main())
