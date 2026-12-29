#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run the public unittest suites and write JUnit XML (used by selftest.sh)."""
from __future__ import annotations

import argparse
import sys
import time
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path


class Recorder(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cases = []
        self._started = {}

    def startTest(self, test):
        self._started[test.id()] = time.monotonic()
        super().startTest(test)

    def _finish(self, test, outcome, detail=""):
        elapsed = time.monotonic() - self._started.get(test.id(), time.monotonic())
        self.cases.append((test.id(), outcome, detail, elapsed))

    def addSuccess(self, test):
        super().addSuccess(test)
        self._finish(test, "pass")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self._finish(test, "failure", self._exc_info_to_string(err, test))

    def addError(self, test, err):
        super().addError(test, err)
        self._finish(test, "error", self._exc_info_to_string(err, test))

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self._finish(test, "skipped", reason)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default=str(Path(__file__).resolve().parent))
    parser.add_argument("--junit", required=True)
    args = parser.parse_args(argv)
    suite = unittest.defaultTestLoader.discover(args.start, pattern="test_*.py", top_level_dir=args.start)
    runner = unittest.TextTestRunner(stream=sys.stderr, verbosity=2, resultclass=Recorder)
    result = runner.run(suite)
    root = ET.Element("testsuite", name="twinlake-public-contract", tests=str(len(result.cases)),
                      failures=str(len(result.failures)), errors=str(len(result.errors)),
                      skipped=str(len(result.skipped)))
    for identity, outcome, detail, elapsed in result.cases:
        case = ET.SubElement(root, "testcase", classname=identity.rsplit(".", 1)[0], name=identity.rsplit(".", 1)[-1],
                             time="%.3f" % elapsed)
        if outcome in ("failure", "error", "skipped"):
            ET.SubElement(case, outcome, message=detail.splitlines()[0] if detail else outcome).text = detail
    Path(args.junit).parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(args.junit, encoding="utf-8", xml_declaration=True)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
