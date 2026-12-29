#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run the public component tests and write JUnit XML (selftest.sh)."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
import time
import unittest
import xml.etree.ElementTree as ET


class Recorder(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cases = []
        self._started = {}

    def startTest(self, test):
        self._started[test.id()] = time.monotonic()
        super().startTest(test)

    def _finish(self, test, kind, detail=""):
        self.cases.append((test.id(), kind, detail, time.monotonic() - self._started.get(test.id(), time.monotonic())))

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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--junit", type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    suite = unittest.defaultTestLoader.discover(str(here), pattern="test_*.py", top_level_dir=str(here))
    result = unittest.TextTestRunner(resultclass=Recorder, verbosity=1).run(suite)
    root = ET.Element("testsuite", name="x3-components", tests=str(len(result.cases)),
                      failures=str(len(result.failures)), errors=str(len(result.errors)), skipped=str(len(result.skipped)))
    for identifier, kind, detail, seconds in result.cases:
        case = ET.SubElement(root, "testcase", classname=identifier.rsplit(".", 1)[0], name=identifier.rsplit(".", 1)[-1],
                             time="%.3f" % seconds)
        if kind in ("failure", "error", "skipped"):
            ET.SubElement(case, kind, message=detail.splitlines()[-1] if detail else kind).text = detail
    args.junit.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(args.junit, encoding="utf-8", xml_declaration=True)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
