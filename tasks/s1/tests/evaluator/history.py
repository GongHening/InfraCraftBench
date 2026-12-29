"""Bounded exact linearizability search, including uncertain session outcomes.

No timeout is accepted as success. Production admission still requires independent
comparison against the benchmark's reference model and calibrated unknown rates.
"""
import re
import time


class Unknown(Exception):
    pass


class SearchTimeout(Unknown):
    pass


def step(state, event):
    value, version, deleted, saved = state
    sessions = dict(saved)
    op = event["op"].removeprefix("object_")
    status, code = event["status"], event.get("code")
    if status == "info" or (status == "error" and not event["definite"]):
        yield state
        if op == "get":
            return
        # An ambiguous mutation may have committed. Validate its possible effect
        # using the same transition without constraining the absent response.
        possible = dict(event, status="ok", version=None)
        yield from step(state, possible)
        return
    if op == "get":
        if status == "ok" and not deleted and event.get("value_hash") == value and int(event["version"]) == version:
            yield state
        elif status == "error" and code == "NOT_FOUND" and deleted:
            yield state
        elif status == "error" and event["definite"] and code in {"UNAVAILABLE", "NOT_LEADER", "INVALID_REQUEST"}:
            yield state
        return
    token = (event["session"], event["sequence"])
    fingerprint = (event["key"], event["op"], event["args_hash"])
    if token in sessions:
        old_fingerprint, old_version = sessions[token]
        if old_fingerprint != fingerprint:
            if status == "error" and code == "SESSION_CONFLICT":
                yield state
        elif status == "ok" and (event.get("version") is None or int(event["version"]) == old_version):
            yield state
        return
    expected = event.get("expected_version")
    if expected is not None and int(expected) != version:
        if status == "error" and code == "CONFLICT":
            yield state
        return
    if status == "error":
        if event["definite"] and code in {"UNAVAILABLE", "NOT_LEADER", "INVALID_REQUEST"}:
            yield state
        return
    if status != "ok" or (event.get("version") is not None and int(event["version"]) != version + 1):
        return
    sessions[token] = (fingerprint, version + 1)
    yield (event.get("write_hash") if op == "put" else None, version + 1, op == "delete", tuple(sorted(sessions.items())))


def group_linearizable(events, initial, timeout):
    deadline = time.monotonic() + timeout
    count = len(events)
    predecessors = []
    for i, event in enumerate(events):
        mask = 0
        for j, other in enumerate(events):
            if i != j and other["return"] <= event["invoke"]:
                mask |= 1 << j
        predecessors.append(mask)
    keys = sorted({event["key"] for event in events})
    positions = {key: index for index, key in enumerate(keys)}
    start = tuple((initial[key].get("value_hash"), int(initial[key].get("version", "0")),
                   initial[key].get("deleted", True)) for key in keys)
    failed = set()

    def visit(remaining, records, sessions):
        if time.monotonic() > deadline:
            raise SearchTimeout("linearizability search timeout")
        if remaining == 0:
            return True
        cache = (remaining, records, sessions)
        if cache in failed:
            return False
        for index, event in enumerate(events):
            if not remaining & (1 << index) or predecessors[index] & remaining:
                continue
            position = positions[event["key"]]
            for next_state in step((*records[position], sessions), event):
                next_records = records[:position] + (next_state[:3],) + records[position+1:]
                if visit(remaining ^ (1 << index), next_records, next_state[3]):
                    return True
        failed.add(cache)
        return False

    return visit((1 << count) - 1, start, ())


def check_history(events, initial):
    parents = {}
    tokens = {}
    ids = set()

    def root(key):
        parents.setdefault(key, key)
        while parents[key] != key:
            parents[key] = parents[parents[key]]
            key = parents[key]
        return key

    for event in events:
        if event["id"] in ids:
            raise Unknown("duplicate operation ID in complete history")
        ids.add(event["id"])
        if event["return"] < event["invoke"]:
            raise Unknown("negative operation interval")
        if event["status"] == "ok" and (not isinstance(event.get("version"), str)
                or re.fullmatch(r"0|[1-9][0-9]*", event["version"]) is None):
            raise Unknown("successful operation lacks a canonical decimal version")
        key = event["key"]
        if key not in initial:
            raise Unknown("missing independently preloaded initial state")
        root(key)
        if event["op"] in {"put", "delete", "object_put", "object_delete"}:
            token = (event["session"], event["sequence"])
            if token in tokens:
                parents[root(key)] = root(tokens[token])
            else:
                tokens[token] = key
    if not parents:
        raise Unknown("empty history")
    # A token can connect otherwise independent keys, including KV/object
    # namespaces. Its receipt and ambiguous commit choices must remain shared.
    partitions = {}
    for event in events:
        partitions.setdefault(root(event["key"]), []).append(event)
    for operations in partitions.values():
        keys = sorted({event["key"] for event in operations})
        if len(operations) > 800:
            raise Unknown("session-connected history exceeds authored exact-search bound")
        try:
            result = group_linearizable(operations, initial, 2)
        except Unknown:
            result = group_linearizable(operations, initial, 20)
        if not result:
            return False, {"reason": "no legal linearization", "keys": keys, "operations": operations}
    return True, {"keys": len(parents), "session_components": len(partitions), "operations": len(events)}
