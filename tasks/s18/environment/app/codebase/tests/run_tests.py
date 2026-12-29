#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Runs the public Osprey test suites and writes one JUnit XML report.

Python unittest modules always run. Go tests and the ckptd C++ unit tests run
when their toolchain/binary is available; otherwise they are reported as
skipped, never as passed.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import shutil
import subprocess
import sys
import time
import unittest
import xml.etree.ElementTree as ET

HERE = Path(__file__).resolve().parent
CODEBASE = HERE.parent


class Recorder(unittest.TestResult):
    def __init__(self):
        super().__init__()
        self.cases = []
        self._started = {}

    def startTest(self, test):
        super().startTest(test)
        self._started[test.id()] = time.monotonic()

    def _record(self, test, outcome, detail=""):
        elapsed = time.monotonic() - self._started.get(test.id(), time.monotonic())
        self.cases.append((test.id(), outcome, detail, elapsed))

    def addSuccess(self, test):
        super().addSuccess(test)
        self._record(test, "pass")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self._record(test, "failure", self._exc_info_to_string(err, test))

    def addError(self, test, err):
        super().addError(test, err)
        self._record(test, "error", self._exc_info_to_string(err, test))

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self._record(test, "skipped", reason)


def python_suite(recorder):
    sys.path.insert(0, str(HERE))
    suite = unittest.defaultTestLoader.discover(str(HERE), pattern="test_*.py", top_level_dir=str(HERE))
    suite.run(recorder)


def command_case(name, command, cwd, available, reason):
    if not available:
        return (name, "skipped", reason, 0.0)
    started = time.monotonic()
    try:
        result = subprocess.run(command, cwd=cwd, capture_output=True, text=True, timeout=900)
    except (OSError, subprocess.SubprocessError) as error:
        return (name, "error", str(error), time.monotonic() - started)
    output = (result.stdout + result.stderr)[-20000:]
    return (name, "pass" if result.returncode == 0 else "failure", output, time.monotonic() - started)


def write_junit(path: Path, cases):
    suite = ET.Element("testsuite", name="osprey-selftest", tests=str(len(cases)),
                       failures=str(sum(c[1] == "failure" for c in cases)),
                       errors=str(sum(c[1] == "error" for c in cases)),
                       skipped=str(sum(c[1] == "skipped" for c in cases)))
    for name, outcome, detail, elapsed in cases:
        case = ET.SubElement(suite, "testcase", classname=name.rsplit(".", 1)[0], name=name,
                             time=f"{elapsed:.3f}")
        if outcome in ("failure", "error", "skipped"):
            ET.SubElement(case, outcome, message=detail.splitlines()[-1][:200] if detail else outcome).text = detail
    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--junit", type=Path, required=True)
    args = parser.parse_args()
    recorder = Recorder()
    python_suite(recorder)
    cases = list(recorder.cases)
    go = shutil.which("go")
    cases.append(command_case("controller.go_test", [go or "go", "test", "./..."], CODEBASE / "controller",
                              go is not None, "go toolchain not on PATH"))
    ckptd_test = CODEBASE / "ckptd" / "build" / "ckptd_test"
    cases.append(command_case("ckptd.unit_tests", [str(ckptd_test)], CODEBASE / "ckptd", ckptd_test.is_file(),
                              "ckptd_test not built (run build.sh)"))
    write_junit(args.junit, cases)
    failed = [c for c in cases if c[1] in ("failure", "error")]
    for name, outcome, _detail, _elapsed in cases:
        print(f"{outcome.upper():8} {name}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
