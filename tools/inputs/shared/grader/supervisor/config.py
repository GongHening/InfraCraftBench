"""What a grading run takes from its surroundings: the checkout this package is part of, the command that
reaches the Docker engine, and the time the adapter is given.
"""
from __future__ import annotations

import os
from pathlib import Path
import shlex

GRADE_TIMEOUT_S = 43200


def checkout_root() -> Path:
    """The checkout that holds this package as <checkout>/shared/grader/supervisor."""
    return Path(__file__).resolve().parents[3]


def engine_command(environ=None) -> list:
    """The engine command: the words of CB_DOCKER, or `docker` when the variable is unset or empty."""
    value = (os.environ if environ is None else environ).get("CB_DOCKER", "")
    try:
        return shlex.split(value.strip()) or ["docker"]
    except ValueError as error:
        raise ValueError(f"CB_DOCKER={value!r}: {error}") from None


def grade_timeout(environ=None) -> int:
    """The seconds the adapter may run: CB_GRADE_TIMEOUT_S, or twelve hours when it is unset or empty."""
    value = (os.environ if environ is None else environ).get("CB_GRADE_TIMEOUT_S", "")
    if not value.strip():
        return GRADE_TIMEOUT_S
    try:
        return int(value.strip())
    except ValueError as error:
        raise ValueError(f"CB_GRADE_TIMEOUT_S={value!r}: {error}") from None
