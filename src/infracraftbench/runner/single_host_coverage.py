"""Attest task-native observations against a single-host coverage declaration."""
from __future__ import annotations

import json
import math
from pathlib import Path
import re


_ABSENT = object()


def _pointer(value, *, wildcard=False):
    if not isinstance(value, str) or (value and not value.startswith("/")):
        raise ValueError(f"coverage selector must be a JSON pointer: {value!r}")
    parts = [] if not value else value[1:].split("/")
    if any(re.search(r"~(?![01])", part) or (part == "*" and not wildcard) for part in parts):
        raise ValueError(f"invalid coverage selector: {value}")
    return tuple(part.replace("~1", "/").replace("~0", "~") for part in parts)


def _select(value, path):
    if not path:
        yield value
        return
    token, *rest = path
    if token == "*":
        children = value.values() if isinstance(value, dict) else value if isinstance(value, list) else ()
        for child in children:
            yield from _select(child, rest)
    elif isinstance(value, dict) and token in value:
        yield from _select(value[token], rest)
    elif isinstance(value, list) and re.fullmatch(r"0|[1-9][0-9]*", token) and int(token) < len(value):
        yield from _select(value[int(token)], rest)


def _value(row, pointer):
    return next(_select(row, pointer), _ABSENT)


def _present(value):
    return value is not _ABSENT and value not in (None, "", [], {})


def _records(path, fmt, damaged):
    """The documents of an artifact. One that cannot be read is noted; the others still count."""
    with path.open() as stream:
        for line in [stream.read()] if fmt == "json" else stream:
            if fmt == "json" or line.strip():
                try:
                    document = json.loads(line)
                except ValueError as exc:
                    damaged.append(f"{path.name}: {exc}")
                else:
                    yield document


class _Binding:
    def __init__(self, value, kind):
        if not isinstance(value, dict):
            raise ValueError(f"coverage {kind} bindings must be objects")
        expected = {"path", "rows", "value", "require", "matches", "minimum", "pattern", "type", "format"}
        if kind == "inner_roles":
            expected |= {"outer", "container"}
        if extra := value.keys() - expected:
            raise ValueError(f"unexpected coverage {kind} binding fields: {sorted(extra)}")
        path = value.get("path")
        if not isinstance(path, str) or not (p := Path(path)).parts or p.is_absolute() or ".." in p.parts:
            raise ValueError("coverage binding path must be relative to the run output")
        self.path = path
        self.rows = _pointer(value.get("rows", ""), wildcard=True)
        self.value = _pointer(value.get("value"))
        requires = value.get("require")
        if not isinstance(requires, list) or not requires:
            raise ValueError("coverage binding must require at least one observation field")
        self.requires = [_pointer(field) for field in requires]
        if any(not field or field == self.value for field in self.requires):
            raise ValueError("coverage requires an observation field distinct from its identity")
        matches = value.get("matches", {})
        if not isinstance(matches, dict) or any(type(item) not in (bool, int, float, str) for item in matches.values()):
            raise ValueError("coverage matches must map JSON pointers to scalar values")
        self.matches = {_pointer(key): expected for key, expected in matches.items()}
        if not set(self.requires) - self.matches.keys():
            raise ValueError("coverage requires an observation beyond its match filters")
        minimum = value.get("minimum", {})
        if not isinstance(minimum, dict) or any(
            type(item) not in (int, float) or not math.isfinite(item) for item in minimum.values()
        ):
            raise ValueError("coverage minimum must map JSON pointers to finite numbers")
        self.minimum = {_pointer(key): bound for key, bound in minimum.items()}
        pattern = value.get("pattern")
        if pattern is not None and not isinstance(pattern, str):
            raise ValueError("coverage pattern must be a regular expression")
        self.pattern = re.compile(pattern) if pattern is not None else None
        if self.pattern and self.pattern.groups != 1:
            raise ValueError("coverage pattern must contain exactly one capture group")
        self.type = value.get("type")
        if self.type not in (None, "integer"):
            raise ValueError("coverage type must be integer when supplied")
        self.fmt = value.get("format")
        if self.fmt not in (None, "json", "jsonl"):
            raise ValueError("coverage artifact format must be json or jsonl")
        self.outer = value.get("outer")
        self.container = None
        if kind == "inner_roles":
            if not isinstance(self.outer, str) or not self.outer.strip():
                raise ValueError("inner-role coverage requires the enclosing Docker role label")
            self.container = _pointer(value.get("container"))
            if not self.container or self.container == self.value or self.container in self.requires:
                raise ValueError("inner-role coverage requires a distinct enclosing container name or ID field")

    def identities(self, out, containers, allowed_files, unsealed, damaged):
        matches = set()
        files = set()
        for path in sorted(out.glob(self.path)):
            if not path.is_file():
                continue
            relative = path.relative_to(out)
            if allowed_files is not None and relative.as_posix() not in allowed_files:
                unsealed.add(relative.as_posix())
                continue
            target = path.resolve(strict=True)
            if (relative.parts[0] == ".bench" or target == out / "result.json"
                    or not _inside(target, out) or _inside(target, out / ".bench")):
                raise ValueError(f"coverage cannot use this artifact: {relative.as_posix()}")
            fmt = self.fmt or ("jsonl" if path.suffix == ".jsonl" else "json")
            for document in _records(path, fmt, damaged):
                for row in _select(document, self.rows):
                    if any(not _present(_value(row, pointer)) for pointer in self.requires):
                        continue
                    if any(_value(row, key) != expected or type(_value(row, key)) is not type(expected)
                           for key, expected in self.matches.items()):
                        continue
                    measurements = [(_value(row, key), bound) for key, bound in self.minimum.items()]
                    if any(type(actual) not in (int, float) or not math.isfinite(actual) or actual < bound
                           for actual, bound in measurements):
                        continue
                    identity = _value(row, self.value)
                    if self.pattern:
                        found = self.pattern.fullmatch(identity) if isinstance(identity, str) else None
                        if not found:
                            continue
                        identity = found[1]
                    if self.type == "integer" and isinstance(identity, str) and re.fullmatch(r"-?[0-9]+", identity):
                        identity = int(identity)
                    if type(identity) not in (int, str):
                        continue
                    if self.container is not None:
                        owner = _value(row, self.container)
                        if not isinstance(owner, str) or owner not in containers.get(self.outer, set()):
                            continue
                    matches.add(identity)
                    files.add(relative.as_posix())
        return matches, files


def _inside(path, parent):
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def _ordered(values):
    return sorted(values, key=lambda val: (type(val).__name__, val))


def verify_coverage(profile, out, lifecycle, *, allowed_files=None):
    """Return coverage receipt and actual artifact paths. Coverage issues are diagnostic."""
    configured = profile.get("coverage")
    receipt = {"attested": False, "issues": [], "roles": {}, "seeds": [], "cases": [], "artifacts": {}}
    issues = receipt["issues"]
    gaps = []
    files = set()
    unsealed = set()
    if configured is None:
        issues.append("profile has no observation coverage bindings")
        return receipt, files
    if not isinstance(configured, dict):
        issues.append("profile coverage must be an object")
        return receipt, files
    if extra := configured.keys() - {"seeds", "case_ids", "cases", "docker_roles", "inner_roles", "host_roles"}:
        issues.append(f"unexpected profile coverage fields: {sorted(extra)}")
        return receipt, files

    containers = {}
    for identity, row in lifecycle.items():
        events = row["events"]
        if row["role"] and events.get("start") and events.get("destroy") and row["image_id"]:
            containers.setdefault(row["role"], set()).update((identity, row["name"]))

    def gather(kind):
        bindings = configured.get(kind, [])
        if not isinstance(bindings, list):
            issues.append(f"coverage {kind} must be a list of artifact bindings")
            return set()
        observed = set()
        artifacts = set()
        for binding in bindings:
            try:
                damaged = []
                bound, used = _Binding(binding, kind).identities(out, containers, allowed_files, unsealed, damaged)
                observed.update(bound)
                artifacts.update(used)
                issues.extend(f"coverage {kind}: {problem}" for problem in damaged)
            except (ValueError, OSError, RuntimeError, re.error) as exc:
                issues.append(f"coverage {kind}: {exc}")
        files.update(artifacts)
        receipt["artifacts"][kind] = sorted(artifacts)
        return observed

    seeds = gather("seeds")
    expected = set(profile["seeds"])
    receipt["seeds"] = _ordered(seeds)
    if seeds != expected:
        (issues if seeds - expected else gaps).append(f"seed coverage mismatch: missing {_ordered(expected - seeds)}, unexpected {_ordered(seeds - expected)}")

    if "case_ids" in configured or "cases" in configured:
        case_ids = configured.get("case_ids")
        if (not isinstance(case_ids, list) or not case_ids
                or any(type(item) not in (str, int) or item == "" for item in case_ids)
                or len(set(case_ids)) != len(case_ids)):
            issues.append("coverage case_ids must be a nonempty list of unique case identities")
        else:
            expected = set(case_ids)
            cases = gather("cases")
            receipt["cases"] = _ordered(cases)
            if cases != expected:
                (issues if cases - expected else gaps).append(f"case coverage mismatch: missing {_ordered(expected - cases)}, unexpected {_ordered(cases - expected)}")

    roles = set(profile["roles"])
    aliases = configured.get("docker_roles", {})
    if not isinstance(aliases, dict) or aliases.keys() - roles:
        issues.append("coverage docker_roles must map declared logical roles to Docker labels")
        aliases = {}
    assigned_labels = {}
    for role in sorted(roles):
        labels = aliases.get(role, [role])
        labels = [labels] if isinstance(labels, str) else labels
        if not isinstance(labels, list) or not labels or any(not isinstance(label, str) or not label for label in labels):
            issues.append(f"coverage Docker role labels are invalid: {role}")
            continue
        observed = sorted(set(labels).intersection(containers))
        for label in observed:
            previous = assigned_labels.setdefault(label, role)
            if previous != role:
                issues.append(f"Docker label {label!r} cannot attest both {previous} and {role}")
        if observed:
            receipt["roles"][role] = {"docker": observed}
    for kind in ("inner_roles", "host_roles"):
        for role in _ordered(gather(kind)):
            if role in roles:
                receipt["roles"].setdefault(role, {})[kind] = True
            else:
                issues.append(f"undeclared {kind} observation: {role}")
    missing = roles - receipt["roles"].keys()
    if missing:
        gaps.append(f"missing role coverage: {sorted(missing)}")
    if not any(row.keys() & {"docker", "inner_roles"} for row in receipt["roles"].values()):
        issues.append("profile coverage must independently attest at least one role inside Docker")
    if unsealed:
        receipt["unsealed_artifacts"] = sorted(unsealed)
        issues.append("coverage selectors reached evidence outside the original verified hashes")
    receipt["observations_valid"] = not issues
    issues.extend(gaps)
    receipt["attested"] = not issues
    return receipt, files
