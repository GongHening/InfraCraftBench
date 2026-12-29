"""YAML/JSON serialization and diagnostics."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml


def load_yaml(p: Path) -> Any:
    with open(p, "rb") as f:
        return yaml.safe_load(f)


def error_text(exc: BaseException) -> str:
    # YAML's default error includes source lines, which may contain private values.
    if isinstance(exc, yaml.YAMLError):
        mark = getattr(exc, "problem_mark", None)
        return (f"invalid YAML in {mark.name} at line {mark.line + 1}, column {mark.column + 1}"
                if mark else "invalid YAML")
    return str(exc)


class UniqueKeyLoader(yaml.SafeLoader):
    """Do not silently accept misspelled/overwritten configuration fields."""


def unique_mapping(loader: UniqueKeyLoader, node: yaml.MappingNode, deep: bool = False) -> dict:
    loader.flatten_mapping(node)
    result: dict = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        try:
            if key in result:
                raise yaml.constructor.ConstructorError(
                    None, None, f"duplicate key {key!r}", key_node.start_mark)
            result[key] = loader.construct_object(value_node, deep=deep)
        except TypeError as exc:
            raise yaml.constructor.ConstructorError(
                None, None, "unhashable mapping key", key_node.start_mark) from exc
    return result


UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, unique_mapping)


def json_pairs(pairs: list[tuple[str, Any]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def dump(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".json":
        path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    else:
        path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True, width=110))
