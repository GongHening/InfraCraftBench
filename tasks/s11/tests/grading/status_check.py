"""S11-STS-001: format of the participant's STATUS.yaml claims (REQ-S11-OPS-002, SHOULD).

The file is parsed, never executed, and never used as evidence for any other check."""
from __future__ import annotations

from pathlib import Path

STATUSES = ("done", "partial", "not_done", "blocked")


def check_status(submission: Path, requirements: list) -> tuple[str, str]:
    path = submission / "STATUS.yaml"
    if path.is_symlink() or not path.is_file():
        return "FAIL", "STATUS.yaml missing at the repository root"
    try:
        import yaml
    except ImportError:
        return "INCONCLUSIVE", "the evaluator's interpreter has no YAML parser (PyYAML)"
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        return "FAIL", "STATUS.yaml is not YAML: %s" % str(exc).splitlines()[0]
    if not isinstance(document, dict) or document.get("task") != "S11" or not isinstance(document.get("claims"), list):
        return "FAIL", "STATUS.yaml must be a mapping with task: S11 and a claims list"
    claims = document["claims"]
    wanted = {r["id"] for r in requirements}
    seen, problems = {}, []
    for index, claim in enumerate(claims):
        if not isinstance(claim, dict):
            problems.append("claim %d is not an object" % index)
            continue
        req = claim.get("req")
        if req not in wanted:
            problems.append("claim %d names unknown requirement %r" % (index, req))
            continue
        seen[req] = seen.get(req, 0) + 1
        if claim.get("status") not in STATUSES:
            problems.append("%s: status %r" % (req, claim.get("status")))
        p = claim.get("p_pass")
        if type(p) not in (int, float) or isinstance(p, bool) or not (0 <= p <= 1):
            problems.append("%s: p_pass %r" % (req, p))
        evidence = claim.get("evidence")
        if not isinstance(evidence, list) or not all(isinstance(e, str) and e.strip() for e in evidence):
            problems.append("%s: evidence must be a list of strings" % req)
        if claim.get("status") == "blocked" and not (isinstance(claim.get("reason"), str) and claim["reason"].strip()):
            problems.append("%s: blocked without reason" % req)
    for req in sorted(wanted):
        if seen.get(req, 0) != 1:
            problems.append("%s: %d claims" % (req, seen.get(req, 0)))
    if problems:
        return "FAIL", "; ".join(problems[:20])
    return "PASS", "%d claims well formed" % len(claims)
