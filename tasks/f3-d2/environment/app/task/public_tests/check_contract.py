#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Static starter checks only. Does not run the runner, workload, or grader."""
import ast
import hashlib
import json
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[2]
    for path in (root / "codebase").rglob("*.py"):
        ast.parse(path.read_text(), filename=str(path))
    for path in (root / "task").rglob("*.json"):
        json.loads(path.read_text())
    manifest = json.loads((root / "task/immutable.json").read_text())
    for relative, digest in manifest["files"].items():
        path = root / relative
        if path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise SystemExit("immutable workload changed: " + relative)
    requirements = json.loads((root / "task/requirements.json").read_text())
    if len({row["id"] for row in requirements}) != len(requirements):
        raise SystemExit("duplicate requirement ID")
    print("STATIC ONLY: source parses and immutable workload matches; behavior has not been tested.")


if __name__ == "__main__":
    main()
