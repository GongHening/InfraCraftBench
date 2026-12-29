"""Print, as a JSON list, what is wrong with the form of a submission's STATUS.yaml.

    status_yaml.py SUBMISSION REQUIREMENTS

The claims themselves are never used as evidence."""
import json
from pathlib import Path
import sys

import yaml

STATUSES = ("done", "partial", "not_done", "blocked")


def problems(path, requirements):
    if path.is_symlink() or not path.is_file():
        return ["STATUS.yaml missing at the repository root"]
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError, yaml.YAMLError) as error:
        return [f"STATUS.yaml is not YAML: {type(error).__name__}"]
    if not isinstance(document, dict) or document.get("task") != "S2" or not isinstance(document.get("claims"), list):
        return ["STATUS.yaml needs task: S2 and a claims list"]
    claims = [claim for claim in document["claims"] if isinstance(claim, dict)]
    found = []
    if len(claims) != len(document["claims"]):
        found.append("a claim is not a mapping")
    names = [str(claim.get("req")) for claim in claims]
    wanted = [row["id"] for row in requirements]
    found += [f"{name}: {names.count(name)} claims" for name in wanted if names.count(name) != 1]
    found += [f"unknown requirement {name}" for name in names if name not in wanted]
    for name, claim in zip(names, claims):
        if claim.get("status") not in STATUSES:
            found.append(f"{name}: status")
        if type(claim.get("p_pass")) not in (int, float) or not 0 <= claim["p_pass"] <= 1:
            found.append(f"{name}: p_pass")
        if not isinstance(claim.get("evidence"), list):
            found.append(f"{name}: evidence")
        if claim.get("status") == "blocked" and not claim.get("reason"):
            found.append(f"{name}: blocked without a reason")
    return found


if __name__ == "__main__":
    submission, requirements = map(Path, sys.argv[1:])
    print(json.dumps(problems(submission / "STATUS.yaml", json.loads(requirements.read_text()))))
