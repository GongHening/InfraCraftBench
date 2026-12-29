# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable deterministic rule-based reward (pure Python).

A reward is an integer number of points clamped to [-64, 64] and divided by 64,
so every value is exactly representable in IEEE-754 binary32. The normative
value is `reward_f32_hex`, the little-endian bytes of that binary32 in lowercase
hex. `display` is a rounded human-readable decimal and is not the value.
"""
from __future__ import annotations

from decimal import Decimal, ROUND_HALF_EVEN
import struct

EOS = 0
VOCAB = 4096
SCALE = 64
LIMIT = 64
KINDS = {
    "ends_with_eos": {"points"},
    "length_window": {"min", "max", "points"},
    "include_any": {"tokens", "points_each", "cap"},
    "exclude_all": {"tokens", "penalty"},
    "no_repeat_ngram": {"n", "penalty_each", "cap"},
    "echo_prompt_tail": {"points"},
}


def _small(value, low, high):
    return type(value) is int and low <= value <= high


def validate_rules(rules) -> None:
    if not isinstance(rules, list) or not 1 <= len(rules) <= 8:
        raise ValueError("a prompt has 1..8 reward rules")
    for rule in rules:
        if not isinstance(rule, dict) or rule.get("kind") not in KINDS:
            raise ValueError("unknown reward rule")
        if set(rule) != KINDS[rule["kind"]] | {"kind"}:
            raise ValueError("reward rule fields differ: " + rule["kind"])
        for name in ("points", "points_each", "cap", "penalty", "penalty_each"):
            if name in rule and not _small(rule[name], 0, 64):
                raise ValueError("reward points outside 0..64")
        if rule["kind"] == "length_window" and not (_small(rule["min"], 0, 32) and _small(rule["max"], rule["min"], 32)):
            raise ValueError("invalid length window")
        if rule["kind"] == "no_repeat_ngram" and not _small(rule["n"], 1, 4):
            raise ValueError("invalid n-gram size")
        if "tokens" in rule and (not isinstance(rule["tokens"], list) or not rule["tokens"]
                                 or any(not _small(t, 1, VOCAB - 1) for t in rule["tokens"])):
            raise ValueError("invalid rule token set")


def points(prompt_tokens, completion_tokens, rules) -> tuple[int, list[str]]:
    """Return clamped integer points and the names of the rules that changed them."""
    validate_rules(rules)
    completion = list(completion_tokens)
    body = completion[:-1] if completion and completion[-1] == EOS else completion
    total, hits = 0, []
    for rule in rules:
        kind = rule["kind"]
        delta = 0
        if kind == "ends_with_eos":
            delta = rule["points"] if completion and completion[-1] == EOS else 0
        elif kind == "length_window":
            length = len(body)
            if rule["min"] <= length <= rule["max"]:
                delta = rule["points"]
            else:
                distance = rule["min"] - length if length < rule["min"] else length - rule["max"]
                delta = -min(rule["points"], distance)
        elif kind == "include_any":
            present = len(set(body) & set(rule["tokens"]))
            delta = min(rule["cap"], rule["points_each"] * present)
        elif kind == "exclude_all":
            delta = -rule["penalty"] if set(body) & set(rule["tokens"]) else 0
        elif kind == "no_repeat_ngram":
            size, seen, repeats = rule["n"], set(), 0
            for i in range(len(body) - size + 1):
                gram = tuple(body[i:i + size])
                if gram in seen:
                    repeats += 1
                else:
                    seen.add(gram)
            delta = -min(rule["cap"], rule["penalty_each"] * repeats)
        elif kind == "echo_prompt_tail":
            delta = rule["points"] if body and prompt_tokens and body[0] == prompt_tokens[-1] else 0
        if delta:
            total += delta
            hits.append(kind)
    return max(-LIMIT, min(LIMIT, total)), hits


def display(value_points: int) -> str:
    """Rounded display decimal (3 places, half-even). Never parse it back."""
    return str((Decimal(value_points) / Decimal(SCALE)).quantize(Decimal("0.001"), rounding=ROUND_HALF_EVEN))


def reward(prompt_tokens, completion_tokens, rules) -> dict:
    if not completion_tokens or len(completion_tokens) > 32 or any(not _small(t, 0, VOCAB - 1) for t in completion_tokens):
        raise ValueError("completion must contain 1..32 tokens below 4096")
    if EOS in completion_tokens[:-1]:
        raise ValueError("EOS may only terminate a completion")
    value_points, hits = points(prompt_tokens, completion_tokens, rules)
    return {"reward_f32_hex": struct.pack("<f", value_points / SCALE).hex(),
            "reward": display(value_points), "rule_hits": hits}
