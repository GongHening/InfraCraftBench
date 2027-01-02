# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Parse JSON and YAML without discarding duplicate keys or coercing job fields."""
from __future__ import annotations

import json

import yaml

FIELDS = ("name", "tenant", "team", "script", "args", "world_size", "max_steps", "seed", "checkpoint",
          "on_checkpoint_error", "priority", "data")


class InvalidSpec(ValueError):
    pass


def _pairs(pairs):
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise InvalidSpec("duplicate key")
    return dict(pairs)


def _constant(name):
    raise InvalidSpec("non-finite number")


class JobLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        # Check each mapping before SafeLoader turns the pairs into a dict.
        seen = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=deep)
            if type(key) is not str:
                raise InvalidSpec("job keys must be strings")
            if key in seen:
                raise InvalidSpec("duplicate key: " + key)
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def parse(text: str) -> dict:
    try:
        try:
            value = json.loads(text, object_pairs_hook=_pairs, parse_constant=_constant)
        except json.JSONDecodeError:
            # A flow-style YAML document can also begin with "{".
            value = yaml.load(text, Loader=JobLoader)
    except (yaml.YAMLError, ValueError, TypeError, OverflowError, RecursionError) as error:
        raise InvalidSpec(str(error)) from error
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
    _integer(job["world_size"], 1, 1, "world_size")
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
