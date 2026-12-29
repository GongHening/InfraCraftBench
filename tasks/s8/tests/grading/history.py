"""Linearizability (strict serializability) checker for namespace histories.

Each cell is an independent object: a small subtree touched only by its own
clients. The search is the Wing-Gong/Lowe algorithm with memoization of
(linearized set, model state). Ambiguous mutations ("info") may take effect at
any instant after their invocation, or never. A search that exceeds its budget
raises Unknown; it is never reported as a pass.
"""
import math

import nsmodel

MAX_CELL_OPS = 400
MAX_AMBIGUOUS = 8
MUTATIONS = {"mkdir", "create", "unlink", "rmdir", "rename", "link"}


class Unknown(Exception):
    pass


class Op:
    """One recorded operation of a cell history."""

    __slots__ = ("index", "client", "op", "args", "invoke", "ret", "outcome", "payload")

    def __init__(self, index, client, op, args, invoke, ret, outcome, payload):
        self.index = index
        self.client = client
        self.op = op
        self.args = tuple(args)
        self.invoke = float(invoke)
        self.ret = math.inf if outcome == "info" else float(ret)
        self.outcome = outcome
        self.payload = payload

    def __repr__(self):
        return f"Op({self.client}:{self.op}{self.args} -> {self.outcome} {self.payload!r} [{self.invoke:.3f},{self.ret:.3f}])"


def prepare(records):
    """Turn raw records into Op objects; drop ambiguous reads; validate intervals."""
    ops = []
    for record in records:
        if record["outcome"] == "info" and record["op"] not in MUTATIONS:
            continue
        if record["outcome"] != "info" and record["return"] < record["invoke"]:
            raise Unknown("negative operation interval in recorded history")
        ops.append(Op(len(ops), record["client"], record["op"], record["args"], record["invoke"],
                      record.get("return"), record["outcome"], record.get("payload")))
    ops.sort(key=lambda o: o.invoke)
    for i, op in enumerate(ops):
        op.index = i
    return ops


def check_cell(records, root_ino, budget):
    """True when a legal linearization exists, False when none exists."""
    ops = prepare(records)
    if len(ops) > MAX_CELL_OPS:
        raise Unknown(f"cell history has {len(ops)} operations (> {MAX_CELL_OPS})")
    ambiguous = sum(1 for o in ops if o.outcome == "info")
    if ambiguous > MAX_AMBIGUOUS:
        raise Unknown(f"cell history has {ambiguous} ambiguous mutations (> {MAX_AMBIGUOUS})")
    n = len(ops)
    completed = 0
    for o in ops:
        if o.outcome != "info":
            completed |= 1 << o.index
    stack = [(0, nsmodel.State.initial(root_ino))]
    seen = set()
    nodes = 0
    while stack:
        done, state = stack.pop()
        if done & completed == completed:
            return True
        key = (done, state.key())
        if key in seen:
            continue
        seen.add(key)
        nodes += 1
        if nodes > budget:
            raise Unknown(f"linearizability search exceeded {budget} states")
        horizon = math.inf
        for o in ops:
            if not (done >> o.index) & 1 and o.ret < horizon:
                horizon = o.ret
        for o in ops:
            if o.invoke > horizon:
                break
            if (done >> o.index) & 1:
                continue
            for nxt in nsmodel.step(state, o.op, o.args, o.outcome, o.payload, o.index):
                stack.append((done | (1 << o.index), nxt))
    return False


def check_cells(cells, budget=200_000):
    """cells: {cell_id: {"root_ino": int, "records": [...]}}.

    Returns a summary; raises Unknown when any cell stays undecided after a
    retry with ten times the budget. The first failing cell is reported with its
    operations so the failure can be audited.
    """
    decided = 0
    total = 0
    for cell_id in sorted(cells):
        cell = cells[cell_id]
        try:
            ok = check_cell(cell["records"], cell["root_ino"], budget)
        except Unknown:
            ok = check_cell(cell["records"], cell["root_ino"], budget * 10)
        total += len(cell["records"])
        if not ok:
            return {"linearizable": False, "cell": cell_id,
                    "operations": [repr(o) for o in prepare(cell["records"])][:200]}
        decided += 1
    return {"linearizable": True, "cells": decided, "operations": total}
