# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Is there an order of the operations on one key, with its expiry, that explains every response?

This is linearizability (REQ-F1-SEM-001) with a clock: the expiry of a key is one more event of its history, which
takes effect once, for every operation (REQ-F1-SEM-012), at some moment within the bounds of kvp.md Section 1.5."""

from __future__ import annotations

from math import inf
from typing import NamedTuple

RETENTION_S = 60.0                  # kvp.md Section 1.2: earliest optional reclamation
EARLY_S, LATE_S = 0.050, 0.100     # kvp.md Section 1.5: the key is there until t - 50 ms, and gone from t + 100 ms


class Op(NamedTuple):
    """An operation as its client saw it. An entry of a SCAN is a read of its key."""
    start: float                    # when the request was sent
    end: float                      # when the response had arrived
    kind: str                       # GET, SCAN, PUT or DELETE
    status: str                     # OK, NOT_FOUND or VERSION_MISMATCH
    version: int = 0                # of the response, if OK
    value: bytes = b""              # read or written
    expected: int | None = None     # ExpectedVersion of a conditional write
    ttl_s: float | None = None


class State(NamedTuple):
    live: bool = False
    version: int = 0                # of a tombstone too; 0 if the key was never written
    value: bytes = b""
    expires: tuple[float, float] | None = None     # the bounds of the moment at which it does
    reclaim_at: float | None = None                # earliest possible time to forget this tombstone


def after(op: Op, state: State, earliest: float) -> State | None:
    """The state that op leaves behind, or None if its response is wrong in this state."""
    match_version = state.version if state.live else 0
    mismatch = op.expected is not None and op.expected != match_version
    if op.status == "VERSION_MISMATCH":
        return state if mismatch else None
    if mismatch:
        return None
    if op.status == "NOT_FOUND":
        return state if not state.live and op.kind != "PUT" else None
    if op.kind in ("GET", "SCAN"):
        return state if state.live and (op.version, op.value) == (state.version, state.value) else None
    if op.version != state.version + 1 or (op.kind == "DELETE" and not state.live):
        return None
    if op.kind == "DELETE":
        return State(version=op.version, reclaim_at=earliest + RETENTION_S)
    expires = None if op.ttl_s is None else (op.start + op.ttl_s - EARLY_S, op.end + op.ttl_s + LATE_S)
    return State(True, op.version, op.value, expires)


def explained(ops, state: State = State()) -> bool:
    """Whether the operations can take effect one after the other, each between its request and its response, so that
    every response is the right one. The first of them finds the key in the given state."""
    return _explained(sorted(ops, key=lambda op: op.start), state, -inf)


def _explained(rest: list[Op], state: State, earliest: float) -> bool:
    while True:
        first_end = min((op.end for op in rest), default=inf)
        # What has to happen first: an operation that is over, or the expiry.
        limit = first_end if state.expires is None else min(first_end, state.expires[1])
        # An operation that fits and changes nothing can take effect at once: it is in no other operation's way.
        left = []
        for op in rest:
            if op.start > limit or after(op, state, max(earliest, op.start)) != state:
                left.append(op)
            else:
                earliest = max(earliest, op.start)
        if len(left) == len(rest):
            break
        rest = left
    if not rest:
        return True
    for i, op in enumerate(rest):
        if op.start > limit:
            break
        at = max(earliest, op.start)
        changed = after(op, state, at)
        if changed is not None and _explained(rest[:i] + rest[i + 1:], changed, at):
            return True
    if state.expires is not None and state.expires[0] <= first_end:
        # The expiry follows all reads that still saw this version alive.
        at = max(earliest, state.expires[0])
        return _explained(rest, State(version=state.version, reclaim_at=at + RETENTION_S), at)
    # Reclamation is optional. Keeping the tombstone was tried above.
    return (state.reclaim_at is not None and state.reclaim_at <= first_end
            and _explained(rest, State(), max(earliest, state.reclaim_at)))


def describe(ops) -> str:
    """The history for a message, with times in ms from its first request."""
    ops = sorted(ops, key=lambda op: op.start)
    lines = []
    for op in ops:
        what = op.kind if op.expected is None else f"{op.kind} if version {op.expected}"
        if op.ttl_s is not None:
            what += f" with TTL {1000 * op.ttl_s:.0f}"
        answer = f"{op.status} version {op.version}" if op.status == "OK" else op.status
        lines.append(f"{1000 * (op.start - ops[0].start):.2f}-{1000 * (op.end - ops[0].start):.2f} {what}: {answer}")
    return "; ".join(lines)
