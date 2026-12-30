"""Bounded virtual-volume ENOSPC for the three all-member durability checks."""

from contextlib import contextmanager
import time

from native_grader.context import InfraError

FAULT = {"attempts": 1024, "duration_ms": 60_000}
CLEAR = {"attempts": 0, "duration_ms": 0}


def switch(ctx, members, armed):
    setting = FAULT if armed else CLEAR
    replies = {name: ctx.cluster.fs(ctx.cluster.node(name), "POST", "/space-error", setting)
               for name in members}
    finished = time.monotonic()
    ctx.note("virtual_space_error_arm" if armed else "virtual_space_error_clear",
             {"members": replies, "completed_s": finished})
    if not replies or any(value != setting for value in replies.values()):
        raise InfraError(f"virtual storage fault setting not confirmed for every member: {replies}")
    return finished


def counters(ctx, members):
    result = {}
    for name in members:
        stats = ctx.cluster.fs(ctx.cluster.node(name), "GET", "/stats")
        if not isinstance(stats, dict) or type(stats.get("enospc")) is not int:
            raise InfraError(f"no ENOSPC counter on {name}")
        result[name] = stats["enospc"]
    return result


@contextmanager
def full_volumes(ctx, members):
    """Use the same confirmed set throughout, including cleanup on a partial arm."""
    before = counters(ctx, members)
    deadline = time.monotonic() + FAULT["duration_ms"] / 1000
    window = {"deadline": deadline}
    try:
        window["armed"] = switch(ctx, members, True)
        yield window
    finally:
        try:
            during = counters(ctx, members)
            observed = time.monotonic()
        finally:
            window["freed"] = switch(ctx, members, False)
        failed = {name: during[name] - before[name] for name in members}
        ctx.note("space_error_window", {**window, "enospc_by_member": failed})
        # Reserved extents may absorb every write. Only the control acknowledgments
        # are mandatory. If the bounded fault expired, all-member coverage is unknown.
        if observed >= deadline or any(n < 0 or n >= FAULT["attempts"] for n in failed.values()):
            raise InfraError("cannot confirm the full observation stayed inside every volume's fault budget")
