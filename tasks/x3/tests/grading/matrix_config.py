"""Canonical coverage for the two X3 grader images. Neither mode samples at run time."""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path

DEFAULT = "single-host-v7"
FULL = "single-host-v7-full"
ALL_SEEDS = (13, 29, 71)
MODES = {DEFAULT: (29,), FULL: ALL_SEEDS}
STATIC = {"X3-BLD-001", "X3-DEL-001"}
DEPLOYMENT_CASE = "clean"
FAMILIES = (DEPLOYMENT_CASE, "tenancy", "adaptive_a", "adaptive_b")


def case_ids(seeds):
    return [f"{family}:{seed}" for family in FAMILIES for seed in seeds]


def seeds_for(profile):
    seeds = MODES.get(profile["profile"])
    if (not seeds or profile["task"] != "X3" or profile["seeds"] != list(seeds)
            or profile["coverage"]["case_ids"] != case_ids(seeds)):
        raise ValueError("X3 profile and case matrix disagree")
    return seeds


def validate(profile, checks):
    seeds = seeds_for(profile)
    gates = {c["id"]: c["gate"] for c in checks}
    if (len(gates) != 36 or len(checks) != 36 or len(profile["checks"]) != 36
            or sum(gates.values()) != 33 or gates != {c["id"]: c["gate"] for c in profile["checks"]}):
        raise ValueError("X3 check identities or gates differ")
    for check in checks:
        if not check["families"] or not set(check["families"]) <= {*FAMILIES, "build", "local", "static"}:
            raise ValueError(f"unplanned case family for {check['id']}")
        expected = [0] if check["id"] in STATIC else list(seeds)
        if check["seeds"] != expected:
            raise ValueError(f"incorrect seeds for {check['id']}")
    return seeds


def check_rows(profile, plan, rows):
    """One PASS, FAIL or INCONCLUSIVE row per declared check. A PASS has to cover every planned seed."""
    seeds = seeds_for(profile)
    planned = [f"{c.get('family')}:{c.get('seed')}" for c in plan.get("cases", [])] == case_ids(seeds)
    result = []
    for check in profile["checks"]:
        matches = [row for row in rows if row.get("id") == check["id"]]
        row = matches[0] | check if len(matches) == 1 else check | {
            "status": "INCONCLUSIVE", "detail": f"{len(matches)} native results for this check"}
        status = row["status"]
        if status == "PASS":
            expected = [(seed, "PASS") for seed in ([0] if check["id"] in STATIC else seeds)]
            if not planned or [(run.get("seed"), run.get("status")) for run in row.get("seeds", [])] != expected:
                row |= {"status": "INCONCLUSIVE", "detail": "the result does not cover the planned seeds"}
        elif status not in ("FAIL", "INCONCLUSIVE"):
            row |= {"status": "INCONCLUSIVE", "native_status": status}
        result.append(row)
    return result


def full_config(raw, checks, release):
    """Make the full matrix from a validated default, without changing a single predicate."""
    if hashlib.sha256(raw).hexdigest() != release["profile_sha256"]:
        raise ValueError("default profile is not bound to its release")
    profile = json.loads(raw)
    validate(profile, checks)
    if profile["profile"] != DEFAULT:
        raise ValueError("expected the default X3 v7 image")
    checks, release = deepcopy((checks, release))
    profile.update(profile=FULL, seeds=list(ALL_SEEDS))
    profile["coverage"]["case_ids"] = case_ids(ALL_SEEDS)
    for check in checks:
        if check["id"] not in STATIC:
            check["seeds"] = list(ALL_SEEDS)
    validate(profile, checks)
    blob = (json.dumps(profile, indent=2) + "\n").encode()
    release["profile_sha256"] = hashlib.sha256(blob).hexdigest()
    return blob, checks, release


def install_full(tests):
    # Build step in a private Docker layer, never invoked inside the scoring process.
    profile_file = tests / "profile.json"
    checks_file = tests / "grading/checks.json"
    release_file = tests / "release.json"
    metadata = tests.parent / "task.toml"
    blob, checks, release = full_config(profile_file.read_bytes(), json.loads(checks_file.read_bytes()),
                                       json.loads(release_file.read_bytes()))
    text = metadata.read_text()
    old = f'profile = "{DEFAULT}"'
    if text.count(old) != 1:
        raise ValueError("default X3 metadata is inconsistent")
    profile_file.write_bytes(blob)
    checks_file.write_text(json.dumps(checks, indent=2, ensure_ascii=False) + "\n")
    release_file.write_text(json.dumps(release, indent=2) + "\n")
    metadata.write_text(text.replace(old, f'profile = "{FULL}"'))


if __name__ == "__main__":
    import sys

    if sys.argv[1:] != ["--install-full"]:
        raise SystemExit("build-time use only: --install-full")
    install_full(Path(__file__).resolve().parents[1])
