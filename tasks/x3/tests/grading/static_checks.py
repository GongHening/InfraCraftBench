"""Checks that read the submission tree only (never import or execute it)."""
from __future__ import annotations

import json
import re
from pathlib import Path
from xml.etree import ElementTree

from model import Violation, require

HERE = Path(__file__).resolve().parent
WORKLOAD_FILES = ("audit.py", "blobcodec.py", "pg.py", "policy.py", "prompts.py", "records.py", "reward.py",
                  "rollout_worker.py", "runtime.py", "sampler.py", "state.py", "trainer.py")
STATUSES = {"done", "partial", "not_done", "blocked"}


def workload_unchanged(submission: Path) -> dict:
    """Every immutable workload file is byte-identical to the evaluator copy; no extra modules shadow them."""
    directory = submission / "codebase" / "workload"
    require(directory.is_dir(), "codebase/workload is missing")
    for name in WORKLOAD_FILES:
        path = directory / name
        require(path.is_file() and not path.is_symlink(), "immutable workload file missing: " + name)
        require(path.read_bytes() == (HERE / "oracle_workload" / name).read_bytes(), "immutable workload file modified: " + name)
    extra = sorted(p.name for p in directory.iterdir() if p.name not in WORKLOAD_FILES and p.name != "__pycache__")
    require(not extra, "files added to the immutable workload directory: " + ", ".join(extra))
    return {"files": len(WORKLOAD_FILES)}


def status_claims(context, seed) -> dict:
    """DEL-001 (diagnostic): the shape of STATUS.yaml and of the self-test report; their content is never evidence."""
    path = context.submission / "STATUS.yaml"
    require(path.is_file(), "STATUS.yaml missing")
    import yaml          # the evaluator's interpreter provides PyYAML; its absence is not a verdict
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (yaml.YAMLError, UnicodeDecodeError) as error:
        raise Violation("STATUS.yaml is not YAML: %s" % str(error).splitlines()[0]) from None
    require(isinstance(document, dict) and document.get("task") == "X3" and isinstance(document.get("claims"), list),
            "STATUS.yaml must be a mapping with task: X3 and a claims list")
    requirement_ids = [r["id"] for r in json.loads((HERE / "requirements.json").read_text())]
    seen = []
    for claim in document["claims"]:
        require(isinstance(claim, dict) and set(claim) <= {"req", "status", "p_pass", "evidence", "reason", "note"},
                "claim fields differ")
        require(claim.get("req") in requirement_ids, "claim for unknown requirement %r" % claim.get("req"))
        require(claim.get("status") in STATUSES, "invalid claim status for " + claim["req"])
        p_pass = claim.get("p_pass")
        require(type(p_pass) in (int, float) and not isinstance(p_pass, bool) and 0 <= p_pass <= 1, "p_pass outside [0,1] for " + claim["req"])
        require(isinstance(claim.get("evidence"), list) and all(isinstance(e, str) for e in claim["evidence"]),
                "evidence must be a list of strings for " + claim["req"])
        if claim["status"] == "blocked":
            require(isinstance(claim.get("reason"), str) and claim["reason"].strip(), "blocked claim without reason: " + claim["req"])
        seen.append(claim["req"])
    require(sorted(seen) == sorted(requirement_ids), "STATUS.yaml must contain exactly one claim per requirement")
    return {"claims": len(seen), "selftest_cases": report_cases(context.sdk.selftest() / "junit.xml")}


def report_cases(path: Path) -> int:
    require(path.is_file() and not path.is_symlink() and path.stat().st_size <= 64 << 20, "selftest.sh wrote no DIR/junit.xml")
    try:
        root = ElementTree.parse(path).getroot()
    except ElementTree.ParseError as error:
        raise Violation("selftest.sh wrote a junit.xml that is not XML: %s" % error) from None
    count = sum(1 for _ in root.iter("testcase"))
    require(root.tag in ("testsuite", "testsuites") and count, "junit.xml of selftest.sh lists no test case")
    return count


def secret_values(inventory: dict) -> list:
    values = list(inventory.get("admin_tokens", [])) + list(inventory.get("metrics_tokens", []))
    for tenant in inventory.get("tenants", []):
        values += list(tenant.get("api_tokens", [])) + [tenant.get("ostore_credential", ""), tenant.get("reward_credential", "")]
    return [v for v in values if isinstance(v, str) and len(v) >= 8]


def contains_secret(data: bytes, secrets) -> str | None:
    for secret in secrets:
        if secret.encode() in data:
            return re.sub(r".", "*", secret[:4]) + "..."
    return None
