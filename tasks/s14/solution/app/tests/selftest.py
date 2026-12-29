#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Runs the component unit tests and, given a deployment, the public regression test.

Writes JUnit XML. A suite whose toolchain is missing is reported as skipped, never as passed.
"""
import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from pathlib import Path


def run(name, argv, cwd, env, timeout=900):
    started = time.monotonic()
    missing = shutil.which(argv[0]) is None
    if missing:
        return {"name": name, "status": "skipped", "seconds": 0.0, "output": argv[0] + " is not installed"}
    try:
        completed = subprocess.run(argv, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   timeout=timeout, check=False)
        status = "passed" if completed.returncode == 0 else "failed"
        output = completed.stdout.decode("utf-8", "replace")[-20000:]
    except subprocess.TimeoutExpired as exc:
        status, output = "failed", "timeout after %ss: %s" % (timeout, exc)
    return {"name": name, "status": status, "seconds": time.monotonic() - started, "output": output}


def junit(results, path):
    suite = ET.Element("testsuite", name="lanternfish-selftest", tests=str(len(results)),
                       failures=str(sum(r["status"] == "failed" for r in results)),
                       skipped=str(sum(r["status"] == "skipped" for r in results)))
    for result in results:
        case = ET.SubElement(suite, "testcase", classname="selftest", name=result["name"], time="%.3f" % result["seconds"])
        if result["status"] == "failed":
            ET.SubElement(case, "failure", message="failed").text = result["output"]
        elif result["status"] == "skipped":
            ET.SubElement(case, "skipped", message=result["output"])
        else:
            ET.SubElement(case, "system-out").text = result["output"][-4000:]
    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--endpoints", type=Path)
    parser.add_argument("--inventory", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    env = dict(os.environ)
    scratch = Path(tempfile.mkdtemp(prefix="lf-selftest-"))
    env.setdefault("GOCACHE", str(scratch / "go-cache"))
    env.update(GOPROXY="off", GOSUMDB="off", CARGO_NET_OFFLINE="true")
    results = []
    results.append(run("gateway-go-test", ["go", "test", "./..."], root / "lanternfish/gateway", env))
    results.append(run("engine-cargo-test", ["cargo", "test", "--offline", "--locked", "--manifest-path",
                                             str(root / "lanternfish/engine/Cargo.toml"),
                                             "--target-dir", str(scratch / "cargo-target")], root, env))
    results.append(run("python-unit", [sys.executable, "-m", "unittest", "-v", "tests.test_units"], root, env))
    compiled = root / ".lf-build/sdk/typescript/test"
    test_modules = sorted(str(path) for path in compiled.rglob("*.test.js"))
    if test_modules:
        results.append(run("typescript-node-test", ["node", "--test", *test_modules], root, env))
    else:
        results.append({"name": "typescript-node-test", "status": "skipped", "seconds": 0.0,
                        "output": "run ./build.sh first"})
    if args.endpoints is not None:
        if args.inventory is None:
            parser.error("--endpoints needs --inventory (API keys)")
        results.append(run("deployment-regression", [sys.executable, str(root / "tests/public_test.py"),
                                                     "--endpoints", str(args.endpoints),
                                                     "--inventory", str(args.inventory)], root, env, timeout=600))
    junit(results, args.out)
    shutil.rmtree(scratch, ignore_errors=True)
    failed = [r["name"] for r in results if r["status"] == "failed"]
    for result in results:
        print("%-24s %s" % (result["name"], result["status"]))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
