# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Job specification files: strict JSON, or the block-mapping subset of YAML that such files use.

Anything this parser does not understand is INVALID_SPEC; a field is never guessed or coerced.
Values are never passed to a shell.
"""
from __future__ import annotations

import json
import re

FIELDS = ("name", "tenant", "team", "script", "args", "world_size", "max_steps", "seed", "checkpoint",
          "on_checkpoint_error", "priority", "data")
INT = re.compile(r"-?(0|[1-9][0-9]*)")


class InvalidSpec(ValueError):
    pass


def _pairs(pairs):
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise InvalidSpec("duplicate key")
    return dict(pairs)


def _constant(name):
    raise InvalidSpec("non-finite number")


def _scalar(text: str):
    text = text.strip()
    if text == "":
        raise InvalidSpec("empty value")
    if text[0] in "[{\"":
        try:
            return json.loads(text, object_pairs_hook=_pairs, parse_constant=_constant)
        except ValueError as error:
            raise InvalidSpec("invalid flow value") from error
    if text[0] == "'":
        if len(text) < 2 or text[-1] != "'" or "'" in text[1:-1]:
            raise InvalidSpec("invalid quoted string")
        return text[1:-1]
    if text in ("null", "~"):
        return None
    if text in ("true", "false"):
        return text == "true"
    if INT.fullmatch(text):
        return int(text)
    if re.fullmatch(r"[A-Za-z0-9_./+-][A-Za-z0-9_ ./+-]*", text) and not re.fullmatch(r"[-+.0-9eE]+", text):
        return text
    raise InvalidSpec("unsupported YAML scalar")


def _yaml(text: str) -> dict:
    """Block mappings of scalars, nested by two-space indentation. No anchors, tags or sequences."""
    root: dict = {}
    stack = [(-1, root)]
    pending = None  # (indent, mapping, key) awaiting a nested block
    for number, raw in enumerate(text.splitlines(), 1):
        if "\t" in raw:
            raise InvalidSpec("tab in YAML")
        line = raw.split(" #", 1)[0].rstrip() if not raw.lstrip().startswith("#") else ""
        if not line.strip() or line.strip() == "---":
            continue
        indent = len(line) - len(line.lstrip(" "))
        match = re.fullmatch(r"( *)([A-Za-z_][A-Za-z0-9_]*):(?: (.*))?", line)
        if match is None:
            raise InvalidSpec(f"unsupported YAML on line {number}")
        key, value = match.group(2), match.group(3)
        if pending is not None:
            parent_indent, parent, parent_key = pending
            if indent > parent_indent:
                child: dict = {}
                parent[parent_key] = child
                stack.append((indent, child))
            else:
                raise InvalidSpec("empty mapping value")
            pending = None
        while stack[-1][0] > indent:
            stack.pop()
        if stack[-1][0] != indent and stack[-1][0] != -1:
            raise InvalidSpec("inconsistent indentation")
        if stack[-1][0] == -1 and indent != 0:
            raise InvalidSpec("unexpected indentation")
        mapping = stack[-1][1]
        if key in mapping:
            raise InvalidSpec("duplicate key")
        if value is None or value.strip() == "":
            mapping[key] = None
            pending = (indent, mapping, key)
        else:
            mapping[key] = _scalar(value)
    if pending is not None:
        raise InvalidSpec("empty mapping value")
    return root


def parse(text: str) -> dict:
    stripped = text.lstrip()
    if stripped.startswith("{"):
        try:
            value = json.loads(text, object_pairs_hook=_pairs, parse_constant=_constant)
        except ValueError as error:
            raise InvalidSpec("invalid JSON: " + str(error)) from error
    else:
        value = _yaml(text)
    validate(value)
    return value


def _integer(value, low, high, name):
    if type(value) is not int or not low <= value <= high:
        raise InvalidSpec(f"{name} must be an integer in [{low}, {high}]")


def validate(job) -> None:
    if type(job) is not dict:
        raise InvalidSpec("job must be a mapping")
    missing = [f for f in FIELDS if f not in job]
    unknown = sorted(set(job) - set(FIELDS))
    if missing or unknown:
        raise InvalidSpec("missing fields %s, unknown fields %s" % (missing, unknown))
    if type(job["name"]) is not str or not 1 <= len(job["name"]) <= 96:
        raise InvalidSpec("name must be a string of 1 to 96 characters")
    for field, constant in (("tenant", "default"), ("team", "default"), ("script", "/opt/idd/train/train.py"),
                            ("data", "corpus-v1")):
        if type(job[field]) is not str or job[field] != constant:
            raise InvalidSpec(f"{field} must be {constant!r}")
    if type(job["args"]) is not list or job["args"]:
        raise InvalidSpec("args must be an empty list")
    if type(job["world_size"]) is not int or job["world_size"] not in (1, 2, 4, 8):
        raise InvalidSpec("world_size must be 1, 2, 4 or 8")
    _integer(job["max_steps"], 1, 10000, "max_steps")
    _integer(job["seed"], 0, 9223372036854775807, "seed")
    _integer(job["priority"], 0, 0, "priority")
    checkpoint = job["checkpoint"]
    if type(checkpoint) is not dict or set(checkpoint) != {"interval_steps", "keep_last"}:
        raise InvalidSpec("checkpoint needs exactly interval_steps and keep_last")
    _integer(checkpoint["interval_steps"], 1, 10000, "checkpoint.interval_steps")
    _integer(checkpoint["keep_last"], 1, 16, "checkpoint.keep_last")
    if job["on_checkpoint_error"] not in ("retry", "fail") or type(job["on_checkpoint_error"]) is not str:
        raise InvalidSpec("on_checkpoint_error must be retry or fail")
