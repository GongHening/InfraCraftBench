# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Render the published release template with byte-exact simtok encoding."""
import functools
import json
import os
from pathlib import Path

from .tokenizer import ASSISTANT, BOS, END, EOS, SYSTEM, USER

ROLES = {"system": SYSTEM, "user": USER, "assistant": ASSISTANT}


@functools.lru_cache(maxsize=1)
def catalog():
    source = os.environ.get("HALYARD_CATALOG")
    if source is None:
        here = Path(__file__).resolve()
        source = here.parents[3] / "catalog/release-catalog.json"
        if not source.exists():
            source = here.parents[3] / "task/interfaces/release-catalog.json"
    return json.loads(Path(source).read_text())


def release_template(release):
    data = catalog()
    if release is None:
        release = data["families"][0]["initial_stable"]
    for entry in data["releases"]:
        if entry["release"] == release:
            return entry["template"], data["templates"][entry["template"]]
    raise ValueError(f"unknown release {release!r}")


def render(tokenizer, messages, release=None):
    _, template = release_template(release)
    out = [BOS] if template["bos"] else []
    if template["default_system"] is not None and (not messages or messages[0]["role"] != "system"):
        out.extend([SYSTEM, *tokenizer.encode(template["default_system"]), END])
    for message in messages:
        role = message["role"]
        text = message["content"]
        for step in template["clean"]:
            if step == "crlf_to_lf":
                text = text.replace("\r\n", "\n")
            elif step == "strip_trailing_ascii_whitespace":
                text = text.rstrip(" \t\n\r")
            else:
                raise ValueError(f"unsupported clean step {step}")
        out.extend([ROLES[role], *tokenizer.encode(text), END])
        if role == "assistant" and template["eos_after_assistant"]:
            out.append(EOS)
    out.append(ROLES[template["generation_prompt"]])
    return out


def count_prompt_tokens(tokenizer, messages, release=None):
    name, _ = release_template(release)
    return len(render(tokenizer, messages, release)), name
