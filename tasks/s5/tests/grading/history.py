"""Linearizability of per-key version visibility (put/delete/get histories).

Versions are unique per key and totally ordered, so a history is linearizable iff an
order exists that places every write v at slot (v, 0), every read of v at slot (v, 1)
and respects real time. That holds iff no pair a, b with a.return < b.invoke has
slot(a) > slot(b) (and writes are strictly ordered). Ambiguous writes have an unbounded
interval; they enter the order only if some read observed their object.
"""
from __future__ import annotations

import bisect
import math

from common import Violation


def check_key(key, ops):
    writes = {}   # version -> (kind, object_id or None, op)
    reads = []    # (version, object_id or None, op)
    ambiguous = {}  # object_id -> op (puts whose outcome is unknown)
    for op in ops:
        kind = op["op"]
        if kind in ("put", "delete"):
            if op["status"] == "ok":
                version = int(op["version"])
                if version in writes:
                    raise Violation(f"key {key!r}: version {version} acknowledged twice")
                writes[version] = (kind, op.get("object_id") if kind == "put" else None, op)
            elif op["status"] == "info" and kind == "put" and op.get("upload_object_id"):
                ambiguous[op["upload_object_id"]] = op
        elif kind in ("get", "range"):
            if op["status"] == "ok":
                reads.append((int(op["version"]), op["object_id"], op))
            elif op["status"] == "error" and op.get("code") == "NOT_FOUND":
                reads.append((int(op["version"]), None, op))
    for version, object_id, op in reads:
        if version == 0:
            if object_id is not None:
                raise Violation(f"key {key!r}: read {op['id']} returned an object at version 0")
            continue
        if version not in writes:
            if object_id is not None and object_id in ambiguous:
                writes[version] = ("put", object_id, dict(ambiguous[object_id], **{"return": math.inf}))
            elif object_id is None and any(o["op"] == "delete" and o["status"] == "info" for o in ops):
                # An unacknowledged delete may have produced this tombstone version.
                pending = [o for o in ops if o["op"] == "delete" and o["status"] == "info"]
                writes[version] = ("delete", None, dict(min(pending, key=lambda o: o["invoke"]), **{"return": math.inf}))
            else:
                raise Violation(f"key {key!r}: read {op['id']} observed version {version} that no write produced")
        kind, written_object, _ = writes[version]
        if kind == "delete" and object_id is not None:
            raise Violation(f"key {key!r}: read {op['id']} returned an object for tombstone version {version}")
        if kind == "put" and object_id != written_object:
            raise Violation(f"key {key!r}: read {op['id']} version {version} returned object {object_id}, written {written_object}")
    events = []
    for version, (_, _, op) in writes.items():
        events.append((op["invoke"], op.get("return", math.inf), (version, 0), op["id"]))
    for version, _, op in reads:
        events.append((op["invoke"], op["return"], (version, 1), op["id"]))
    by_return = sorted((e for e in events if e[1] != math.inf), key=lambda e: e[1])
    returns = [e[1] for e in by_return]
    prefix = []
    best = (-1, -1)
    best_id = None
    for e in by_return:
        if e[2] > best:
            best, best_id = e[2], e[3]
        prefix.append((best, best_id))
    for invoke, _, slot, op_id in events:
        k = bisect.bisect_left(returns, invoke)
        if k == 0:
            continue
        earlier, earlier_id = prefix[k - 1]
        if earlier > slot or (earlier == slot and slot[1] == 0 and earlier_id != op_id):
            raise Violation(f"key {key!r}: operation {op_id} (slot {slot}) follows {earlier_id} (slot {earlier}) in real time")
    return {"writes": len(writes), "reads": len(reads)}


def check_history(ops):
    by_key = {}
    for op in ops:
        by_key.setdefault(op["key"], []).append(op)
    totals = {"keys": len(by_key), "writes": 0, "reads": 0}
    for key, key_ops in by_key.items():
        detail = check_key(key, key_ops)
        totals["writes"] += detail["writes"]
        totals["reads"] += detail["reads"]
    return totals
