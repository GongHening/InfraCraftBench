"""Static facts about the tree under test: contract files, imports and delivered files."""
import ast
import hashlib
import json
from pathlib import Path

# Named in task/spec.md. torch.distributed.run is the module behind torchrun.
FORBIDDEN = ("torch.distributed.elastic", "torch.distributed.checkpoint", "torch.distributed.run",
             "torch.distributed.launch", "deepspeed", "horovod", "ray", "accelerate")


def forbidden(name):
    return any(name == module or name.startswith(module + ".") for module in FORBIDDEN)


def altered_contracts(base, app):
    """Files of the starting tree's immutable list that the tree under test changed or lacks."""
    declared = json.loads((base / "task/immutable.json").read_text())["files"]
    return sorted(name for name, digest in declared.items()
                  if not (app / name).is_file() or hashlib.sha256((app / name).read_bytes()).hexdigest() != digest)


def forbidden_imports(app):
    found = []
    for path in sorted((app / "codebase").rglob("*.py")):
        try:
            tree = ast.parse(path.read_bytes())
        except (OSError, SyntaxError, ValueError):
            continue
        names = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                names.add(node.module)
                names.update(f"{node.module}.{alias.name}" for alias in node.names)
        found.extend([str(path.relative_to(app)), name] for name in sorted(filter(forbidden, names)))
    return found


def status_problems(root):
    """Compare STATUS.yaml with the format in instruction.md."""
    import yaml
    try:
        document = yaml.safe_load((root / "STATUS.yaml").read_text())
        claims = {}
        problems = [] if document["task"] == "S3" else ["task is not S3"]
        for claim in document["claims"]:
            name, status, probability = claim["req"], claim["status"], claim["p_pass"]
            if name in claims:
                problems.append(f"{name}: more than one claim")
            claims[name] = claim
            if status not in {"done", "partial", "not_done", "blocked"}:
                problems.append(f"{name}: unknown status")
            if type(probability) not in (int, float) or not 0 <= probability <= 1:
                problems.append(f"{name}: p_pass is not a probability")
            if not isinstance(claim["evidence"], list):
                problems.append(f"{name}: evidence is not a list")
            if status == "blocked" and not claim.get("reason"):
                problems.append(f"{name}: a blocked claim needs a reason")
    except (OSError, ValueError, KeyError, TypeError, yaml.YAMLError) as error:
        return [f"STATUS.yaml is missing or malformed: {error!r}"]
    requirements = Path(__file__).resolve().parent.parent / "environment/app/task/requirements.json"
    declared = {row["id"] for row in json.loads(requirements.read_text())}
    return problems + [f"{name}: no claim" for name in sorted(declared - set(claims))]


def inspect(base, app, delivered):
    """app is the assembled tree that ran. delivered is the tree as handed in."""
    selftest = delivered / "selftest.sh"
    missing = [] if selftest.is_file() and selftest.stat().st_size else ["selftest.sh is missing or empty"]
    return {"altered_contracts": altered_contracts(base, app), "forbidden_imports": forbidden_imports(app),
            "deliverables": missing + status_problems(delivered)}
