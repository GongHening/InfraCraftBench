"""Parsing of the numbers of a request (simaccel.md section 5).

temperature and top_p are binary32 values of the device. A decimal text is converted ONCE: decimal -> binary64 (correctly
rounded, what strtod does; Python's float() is correctly rounded as well) -> binary32 (round to nearest even, what
struct.pack("<f") does), never decimal -> binary32 in one step. The seed is a decimal int64 whose two's complement is
reinterpreted as uint64 (-1 becomes 2**64 - 1).

The text accepted for a number is the plain decimal grammar and nothing else (no "nan", "inf", hexadecimal floats, digit
separators, white space or non-ASCII digits, which float() or int() would take or strtod would take differently), so that the
oracle and a client that goes through JSON read the same number.
"""
from __future__ import annotations

import math
import re
import struct

from .errors import BadNumberError

MAX_NUMBER_TEXT = 1000                                   # characters; a longer text is not a number worth parsing

_DECIMAL = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_INTEGER = re.compile(r"[+-]?[0-9]+")

INT64_MIN, INT64_MAX = -(1 << 63), (1 << 63) - 1
MASK64 = (1 << 64) - 1


def to_binary32(x: float, what: str = "value") -> float:
    """The binary32 value nearest to the binary64 x (ties to even), as a Python float. A value beyond the binary32 range is
    an error."""
    try:
        return struct.unpack("<f", struct.pack("<f", x))[0]
    except OverflowError:
        raise BadNumberError(f"{what} is out of the range of a binary32 number") from None


def parse_decimal(value, what: str) -> float:
    """A decimal text, an int or a float as a finite binary64 number (a str goes through strtod semantics)."""
    if isinstance(value, bool):
        raise BadNumberError(f"{what} must be a number, not a boolean")
    if isinstance(value, str):
        if len(value) > MAX_NUMBER_TEXT or _DECIMAL.fullmatch(value) is None:
            raise BadNumberError(f"{what} {_show(value)} is not a decimal number")
        x = float(value)                                 # correctly rounded decimal -> binary64; overflow gives inf
    elif isinstance(value, int):
        try:
            x = float(value)
        except OverflowError:
            raise BadNumberError(f"{what} is out of range") from None
    elif isinstance(value, float):
        x = value
    else:
        raise BadNumberError(f"{what} must be a decimal text, an int or a float, not {type(value).__name__}")
    if not math.isfinite(x):
        raise BadNumberError(f"{what} {_show(value)} is not a finite number")
    return x


def parse_temperature(value) -> float:
    """The device's binary32 temperature, as a float; in [0, 2]."""
    t = to_binary32(parse_decimal(value, "temperature"), "temperature")
    if not 0.0 <= t <= 2.0:
        raise BadNumberError(f"temperature {_show(value)} is outside [0, 2]")
    return t


def parse_top_p(value) -> float:
    """The device's binary32 top_p, as a float; in [0, 1]."""
    p = to_binary32(parse_decimal(value, "top-p"), "top-p")
    if not 0.0 <= p <= 1.0:
        raise BadNumberError(f"top-p {_show(value)} is outside [0, 1]")
    return p


def parse_integer(value, what: str) -> int:
    """A decimal integer text or an int, any size."""
    if isinstance(value, bool):
        raise BadNumberError(f"{what} must be an integer, not a boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        if len(value) > MAX_NUMBER_TEXT or _INTEGER.fullmatch(value) is None:
            raise BadNumberError(f"{what} {_show(value)} is not a decimal integer")
        digits = value.lstrip("+-").lstrip("0")
        if len(digits) > 40:                             # far outside any range: no need to convert (and no digit limit trouble)
            return (-1 if value.startswith("-") else 1) * (1 << 200)
        return int(value)
    raise BadNumberError(f"{what} must be a decimal integer text or an int, not {type(value).__name__}")


def parse_seed(value) -> int:
    """The seed as the uint64 the device takes: an int64 (decimal text or int) reinterpreted in two's complement."""
    s = parse_integer(value, "seed")
    if not INT64_MIN <= s <= INT64_MAX:
        raise BadNumberError(f"seed {_show(value)} is outside the int64 range")
    return s & MASK64


def parse_max_tokens(value) -> int:
    n = parse_integer(value, "max-tokens")
    if n < 1:
        raise BadNumberError(f"max-tokens {_show(value)} must be at least 1")
    return n


def _show(value) -> str:
    text = repr(value)
    return text if len(text) <= 60 else text[:57] + "..."
