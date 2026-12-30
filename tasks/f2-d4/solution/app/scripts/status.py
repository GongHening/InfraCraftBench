#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Render the reference's self-assessment or check it against the public contract.

    scripts/status.py --task-dir DIR
    scripts/status.py --task-dir DIR --check

DIR contains reqs.yaml and interfaces/status.schema.json. Edit selftest/evidence.yaml to change
an implementation assessment, a probability estimate or the cases that exercise a requirement.
This tool reads Python source to check case IDs. It does not run the tests or infer success from
their presence. It requires PyYAML and jsonschema.
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import sys

sys.dont_write_bytecode = True

import jsonschema  # noqa: E402
import yaml  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
SOLUTION = os.path.dirname(HERE)
DEFAULT_OUT = os.path.join(SOLUTION, "STATUS.yaml")
EVIDENCE = os.path.join(SOLUTION, "selftest", "evidence.yaml")
RUN_PY = os.path.join(SOLUTION, "selftest", "run.py")
PARAMS = os.path.join(SOLUTION, "params.json")

HEADER = ("# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444\n"
          "# Source assessment from selftest/evidence.yaml. Refresh with scripts/status.py.\n"
          "# Probabilities are estimates. Evidence names test cases, without claiming any execution or result.\n")


def selftest_ids() -> set[str]:
    """The IDs (classname.name) of the cases of selftest/run.py, read from its @case("classname", "name") decorators."""
    with open(RUN_PY, encoding="utf-8") as f:
        tree = ast.parse(f.read(), RUN_PY)
    ids = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            for dec in node.decorator_list:
                if (isinstance(dec, ast.Call) and isinstance(dec.func, ast.Name) and dec.func.id == "case" and len(dec.args) == 2
                        and all(isinstance(a, ast.Constant) and isinstance(a.value, str) for a in dec.args)):
                    ids.add(f"{dec.args[0].value}.{dec.args[1].value}")
    return ids


def build(task_dir: str) -> tuple[dict, list[str]]:
    """Report a missing assessment instead of silently claiming a requirement."""
    problems: list[str] = []
    with open(os.path.join(task_dir, "reqs.yaml"), encoding="utf-8") as f:
        reqs = yaml.safe_load(f)
    req_ids = [r["id"] for r in reqs]
    if len(set(req_ids)) != len(req_ids):
        problems.append("reqs.yaml has a repeated requirement id")
    with open(EVIDENCE, encoding="utf-8") as f:
        evidence = yaml.safe_load(f) or {}
    cases = selftest_ids()
    for req in evidence.keys() - set(req_ids):
        problems.append(f"evidence.yaml: {req} is not a requirement of reqs.yaml")
    with open(PARAMS, encoding="utf-8") as f:
        params = json.load(f)
    claims = []
    for rid in req_ids:
        assessment = evidence.get(rid)
        if not isinstance(assessment, dict) or not {"status", "p_pass"} <= assessment.keys():
            problems.append(f"evidence.yaml: {rid} needs its own status and p_pass")
            continue
        claim = {"req": rid, "status": assessment["status"], "p_pass": assessment["p_pass"]}
        for field in ("note", "reason"):
            if field in assessment:
                claim[field] = assessment[field]
        ids = assessment.get("cases", [])
        if len(set(ids)) != len(ids):
            problems.append(f"evidence.yaml: {rid} lists a case twice")
        for cid in ids:
            if cid not in cases:
                problems.append(f"evidence.yaml: {rid}: {cid} is not a test case of selftest/run.py")
        if ids:
            claim["evidence"] = [f"selftest:{cid}" for cid in ids]
        claims.append(claim)
    doc = {"task": params["task"], "variant": params["variant"], "claims": claims}
    return doc, problems


def validate(doc: dict, task_dir: str, label: str) -> list[str]:
    with open(os.path.join(task_dir, "interfaces", "status.schema.json"), encoding="utf-8") as f:
        schema = json.load(f)
    validator = jsonschema.Draft202012Validator(schema)
    return [f"{label}: schema: {'/'.join(map(str, e.absolute_path)) or '<root>'}: {e.message}" for e in validator.iter_errors(doc)]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task-dir", required=True, help="the rendered task package (reqs.yaml, interfaces/status.schema.json)")
    ap.add_argument("--check", action="store_true", help="do not write; verify the existing STATUS.yaml")
    ap.add_argument("--out", default=DEFAULT_OUT, help="the file to write or check (default: solution/app/STATUS.yaml)")
    a = ap.parse_args(argv)
    doc, problems = build(a.task_dir)
    problems += validate(doc, a.task_dir, "generated document")
    if not a.check:
        if problems:
            print("\n".join("status.py: " + p for p in problems), file=sys.stderr)
            return 1
        tmp = a.out + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(HEADER + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True))
        os.replace(tmp, a.out)
        print(f"status.py: wrote {a.out}: {len(doc['claims'])} claims, valid against status.schema.json")
        return 0
    try:
        with open(a.out, encoding="utf-8") as f:
            have = yaml.safe_load(f)
    except FileNotFoundError:
        problems.append(f"{a.out} does not exist")
        have = None
    if have is None and not problems:
        problems.append(f"{a.out} contains no assessment")
    if have is not None:
        problems += validate(have, a.task_dir, a.out)
        want, got = doc, have
        if got != want:
            problems.append(f"{a.out} is not what the generator makes now (run scripts/status.py --task-dir {a.task_dir})")
            if isinstance(got, dict):
                have_claims = {c.get("req"): c for c in got.get("claims", [])}
                for c in want["claims"]:
                    if have_claims.get(c["req"]) != c:
                        problems.append(f"  claim {c['req']}: have {have_claims.get(c['req'])}, want {c}")
        n = len(have.get("claims", [])) if isinstance(have, dict) else 0
        if n != len(doc["claims"]):
            problems.append(f"{a.out} has {n} claims, reqs.yaml has {len(doc['claims'])} requirements")
    if problems:
        print("\n".join("status.py: " + p for p in problems), file=sys.stderr)
        return 1
    n_ev = sum(1 for c in doc["claims"] if c.get("evidence"))
    print(f"status.py: {a.out}: {len(doc['claims'])} claims (one per requirement of reqs.yaml), valid against status.schema.json; "
          f"{n_ev} with evidence, every evidence entry names a case of selftest/run.py")
    return 0


if __name__ == "__main__":
    sys.exit(main())
