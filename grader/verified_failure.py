"""Shared validation for supplemental failure evidence.

Only a trusted task adapter can interpret the raw observations. The supervisor
and summarizer both check that its proof is bound to this profile and receipt.
"""
from hashlib import sha256
from pathlib import Path
import re


def validate_failure(profile, checks, proof, coverage, hashes, evidence, containers, *, out=None):
    if (not isinstance(proof, dict) or set(proof) != {"check", "reason", "evidence"}
            or not isinstance(proof["check"], str)
            or not isinstance(proof["reason"], str) or not proof["reason"].strip()):
        raise ValueError("invalid verified failure")
    check = proof["check"]
    required = profile.get("verified_failure_roles", {}).get(check)
    if (not isinstance(required, list) or not required
            or any(role not in profile["roles"] for role in required)
            or len(required) != len(set(required))
            or not any(row["id"] == check and row["gate"] is True for row in profile["checks"])
            or not any(row["id"] == check and row["gate"] is True and row["status"] == "FAIL"
                       for row in checks)):
        raise ValueError("verified failure requires an approved failed mandatory check")

    # Missing cases do not invalidate a proof. Malformed, unexpected or unsealed
    # observations cannot establish even a strict verdict.
    if (not isinstance(coverage, dict) or coverage.get("observations_valid") is not True
            or not isinstance(coverage.get("roles"), dict)
            or not isinstance(coverage.get("issues"), list)
            or coverage.get("attested") is not (not coverage["issues"])
            or coverage.get("unsealed_artifacts")):
        raise ValueError("invalid coverage for verified failure")
    if not isinstance(containers, dict):
        raise ValueError("missing Docker lifecycle records")
    started = set()
    for row in containers.values():
        if not isinstance(row, dict) or not isinstance(row.get("events"), dict):
            raise ValueError("invalid Docker lifecycle record")
        if row["events"].get("start"):
            if (not row["events"].get("destroy") or not isinstance(row.get("image_id"), str)
                    or not re.fullmatch("sha256:[0-9a-f]{64}", row["image_id"])):
                raise ValueError("incomplete Docker lifecycle record")
            if isinstance(row.get("role"), str):
                started.add(row["role"])
    bindings = profile["coverage"]
    for role in required:
        observed = coverage["roles"].get(role)
        if isinstance(observed, dict):
            labels = bindings.get("docker_roles", {}).get(role, [role])
            labels = [labels] if isinstance(labels, str) else labels
            actual = observed.get("docker")
            if actual and actual == sorted(started.intersection(labels)):
                continue
            if observed.get("inner_roles") is True and any(
                    b["outer"] in started for b in bindings.get("inner_roles", [])):
                continue
        raise ValueError(f"missing verified failure role: {role}")

    files = proof["evidence"]
    if (not isinstance(files, list) or not files or not all(isinstance(p, str) for p in files)
            or len(set(files)) != len(files) or not isinstance(hashes, dict) or not isinstance(evidence, list)):
        raise ValueError("invalid verified failure evidence list")
    for name in files:
        path = Path(name)
        digest = hashes.get(name)
        if (path.is_absolute() or not path.parts or ".." in path.parts or path.as_posix() != name
                or path.parts[0] in {".bench", "result.json"} or name not in evidence
                or not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest)
                or digest == sha256(b"").hexdigest()
                or (out is not None and (out / path).resolve() != out / path)):
            raise ValueError(f"missing, empty or invalid verified failure evidence: {name}")
