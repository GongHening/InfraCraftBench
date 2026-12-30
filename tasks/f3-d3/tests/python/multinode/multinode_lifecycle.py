"""Reconcile polling intervals with independently bounded native rank exits."""
from __future__ import annotations

from bisect import bisect_right
from itertools import combinations
import os
import re
import time

from .multinode_trace import clock_ns


TERMINAL = re.compile(r"(\d+\.\d{6}) \+\+\+ (?:exited with \d+|killed by SIG[A-Z0-9]+(?: \(core dumped\))?) \+\+\+")


def terminal_wait(path):
    """Only the leader's complete native termination record can establish an exit."""
    terminal = None
    with path.open() as stream:
        for line, text in enumerate(stream, 1):
            match = TERMINAL.fullmatch(text.rstrip("\n"))
            if match:
                if terminal is not None:
                    return None
                terminal = {"wall_ns": clock_ns(match[1]), "line": line, "trace": path.name}
    return terminal if terminal is not None and terminal["line"] == line else None


def process_birth_clock():
    offsets = []
    for _ in range(8):
        mono = time.monotonic_ns()
        offsets.append(time.clock_gettime_ns(time.CLOCK_BOOTTIME) - mono)
    return {"ticks_per_second": os.sysconf("SC_CLK_TCK"), "boot_offset_upper_ns": max(offsets)}


def terminal_upper(wait, anchors):
    wall = wait["wall_ns"]
    walls = [entry["wall_ns"] for entry in anchors]
    monos = [entry["mono_ns"] for entry in anchors]
    if walls != sorted(set(walls)) or monos != sorted(set(monos)):
        return None
    index = bisect_right(walls, wall)
    if not 0 < index < len(anchors):
        return None
    neighbors = anchors[index - 1:index + 1]
    bounds = []
    for anchor in neighbors:
        offset = anchor["mono_ns"] - anchor["wall_ns"]
        if anchor["uncertainty_ns"] < 0:
            return None
        uncertainty = (anchor["uncertainty_ns"] + 1) // 2
        bounds.append((offset - uncertainty, offset + uncertainty))
    if max(bound[0] for bound in bounds) > min(bound[1] for bound in bounds):
        return None
    return wall + 1000 + max(bound[1] for bound in bounds), neighbors


def task_separation(tasks, trace_file, old, new, exit_upper_ns, birth_lower_ns):
    """Bound the old leader's death and new leader's pre-runnable creation on tracefs mono."""
    if not trace_file or old["pid"] == new["pid"]:
        return None
    exits, births = [], []
    for line, event, tid, when, fields in tasks:
        if event == "sched_process_exit" and tid == old["pid"]:
            match = re.fullmatch(r"comm=.* pid=(\d+) prio=-?\d+", fields.strip())
            if not match or int(match[1]) != tid:
                return None
            exits.append((line, tid, when))
        elif event == "task_newtask":
            match = re.fullmatch(r"pid=(\d+) comm=.* clone_flags=([0-9a-fA-F]+) oom_score_adj=-?\d+",
                                 fields.strip())
            if match and int(match[1]) == new["pid"]:
                births.append((line, tid, when, int(match[2], 16)))
    if len(exits) != 1 or len(births) != 1:
        return None
    (exit_line, exit_tid, exit_ns), = exits
    (birth_line, parent_tid, birth_ns, flags), = births
    # Trace text only resolves microseconds. Require a strict gap even
    # allowing one microsecond on either side of the kernel observations.
    if (flags & 0x10000 or parent_tid <= 0 or parent_tid == new["pid"]
            or not 0 < exit_line < birth_line
            or not old["start_ns"] <= exit_ns <= old["end_ns"]
            or not birth_lower_ns <= birth_ns <= new["start_ns"]
            or max(exit_upper_ns, exit_ns + 1000) >= birth_ns - 1000):
        return None
    return {"file": trace_file, "old_exit_line": exit_line, "old_exit_tid": exit_tid,
            "old_exit_ns": exit_ns, "new_task_line": birth_line, "new_parent_tid": parent_tid,
            "new_task_pid": new["pid"], "new_task_ns": birth_ns, "clone_flags": flags}


def worker_intervals(attempts, wait_for, anchors, birth_clock, *, tasks=(), trace_file=None):
    """Keep ambiguous poll overlaps unless independent native bounds are strictly disjoint."""
    overlaps, separated = [], []
    for old, new in combinations(sorted(attempts, key=lambda actor: actor["start_ns"]), 2):
        if old["attempt_id"] == new["attempt_id"] or old["end_ns"] <= new["start_ns"]:
            continue
        pair = {"old_pid": old["pid"], "new_pid": new["pid"], "start_ns": new["start_ns"],
                "end_ns": min(old["end_ns"], new["end_ns"])}
        tick_ns = 1_000_000_000 // birth_clock["ticks_per_second"]
        birth_lower_ns = (new["start_time_ticks"] * 1_000_000_000 // birth_clock["ticks_per_second"]
                          - birth_clock["boot_offset_upper_ns"])
        proof = {**pair, "new_start_time_ticks": new["start_time_ticks"], "birth_clock": birth_clock,
                 "new_birth_lower_ns": birth_lower_ns, "new_birth_tick_ns": tick_ns}
        wait = wait_for(old)
        if (wait is None or any(wait.get(key) != old[key] for key in ("pid", "start_time_ticks", "attempt_id"))
                or not isinstance(wait.get("attached_ns"), int) or not isinstance(wait.get("wall_ns"), int)):
            # A rank that ended before its own observer had attached. The kernel's task events still order the two.
            task_trace = task_separation(tasks, trace_file, old, new, 0, birth_lower_ns)
            if task_trace is None:
                overlaps.append({**pair, "classification": "polling_without_native_wait"})
            else:
                separated.append({**proof, "classification": "native_task_order", "task_trace": task_trace})
            continue
        terminal = terminal_upper(wait, anchors)
        if terminal is None:
            overlaps.append({**pair, "classification": "ambiguous_terminal_clock"})
            continue
        exit_upper_ns, samples = terminal
        proof.update(native_wait=wait, clock_anchors=samples, old_exit_upper_ns=exit_upper_ns)
        traced = old["start_ns"] <= wait["attached_ns"] <= exit_upper_ns <= old["end_ns"]
        if traced and exit_upper_ns < birth_lower_ns:
            separated.append({**proof, "classification": "native_separation"})
            continue
        task_trace = task_separation(tasks, trace_file, old, new, exit_upper_ns, birth_lower_ns) if traced else None
        if task_trace is not None:
            separated.append({**proof, "classification": "native_task_separation", "task_trace": task_trace})
        else:
            overlaps.append({**proof, "classification": "ambiguous_native_intervals"})
    return overlaps, separated
