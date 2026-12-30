"""Stand-ins for the F2-D3 evaluator, accelerator and HTTP service."""
import json
from pathlib import Path
from types import SimpleNamespace
import unittest

from native_grader.context import TestFailure
from native_grader.f2 import wire

HERE = Path(__file__).resolve().parent
HIDDEN = json.loads((HERE / "package/tests/params.json").read_text())
MODEL = HIDDEN["params"]["model"]["id"]
MS = 1_000_000
SECOND = 1000 * MS


def fake(**members):
    """A check context whose collaborators are the given members."""
    ctx = SimpleNamespace(**{"depth": 3, "params": HIDDEN["params"], "cal": HIDDEN["calibration"], "notes": {}, "faults": [],
                             "check": wire.require, "quick": False, "seed": 1, "sleep": lambda seconds: None,
                             "pkg": HERE / "package", **members})
    ctx.note = ctx.notes.__setitem__
    return ctx


class Clock:
    """The time of a check without its waiting: sleep() only moves the clock on."""

    def __init__(self):
        self.now = 1000 * SECOND

    def monotonic_ns(self):
        return self.now

    def monotonic(self):
        return self.now / 1e9

    def sleep(self, seconds):
        self.now += round(seconds * 1e9)


def refusal(sent=0, took=0, **changes):
    """A 503 of the contract, `took` ns after the request was sent."""
    error = {"error": {"message": "", "type": "overloaded", "param": None, "code": None}}
    return wire.Response(**{"status": 503, "headers": {"retry-after": "1"}, "raw": json.dumps(error).encode(), "sent_ns": sent,
                            "body_sent_ns": sent, "header_ns": sent + took, "ended_ns": sent + took, **changes})


class Judged(unittest.TestCase):
    def rejects(self, function, *args, **kwargs):
        with self.assertRaises(TestFailure):
            function(*args, **kwargs)
