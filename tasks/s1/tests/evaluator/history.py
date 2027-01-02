"""Bounded exact linearizability search under the KV-session model.

An unanswered mutation can outlive its caller. After a power loss its effect must
already be present or absent when the history resumes. An explicit retry is a new
invocation of the same token. A search that runs out of time gives no verdict.
"""
import re
import time


class Unknown(Exception):
    pass


class SearchTimeout(Unknown):
    pass


def uncertain(event):
    """Whether the caller never learned the outcome."""
    return event["status"] == "info" or event["status"] == "error" and not event["definite"]


def step(state, event):
    """The states that one operation can leave behind. For an uncertain mutation, only those of its effect."""
    value, version, deleted, saved = state
    sessions = dict(saved)
    op = event["op"].removeprefix("object_")
    status, code = event["status"], event.get("code")
    if uncertain(event):
        event, status = dict(event, version=None), "ok"
    if (status == "error" and event["definite"] is True and event.get("retryable") is True
            and code in {"UNAVAILABLE", "NOT_LEADER"}):
        # Refusal before admission observes neither the receipt nor the current version.
        yield state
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


def group_linearizable(events, initial, timeout, crashes=()):
    deadline = time.monotonic() + timeout
    # An unanswered read observed nothing and changed nothing.
    events = [event for event in events
              if not (uncertain(event) and event["op"].removeprefix("object_") == "get")]
    answered = sum(1 << index for index, event in enumerate(events) if not uncertain(event))
    # A live, unanswered call can still finish later. Once we choose a post-crash
    # operation, any pre-crash call whose effect we have not chosen is lost.
    expired = {cut:sum(1 << j for j, other in enumerate(events)
                       if not answered >> j & 1 and other["invoke"] < cut) for cut in crashes}
    discard = [expired.get(max((cut for cut in crashes if cut <= event["invoke"]), default=None), 0)
               for event in events]
    predecessors = []
    for i, event in enumerate(events):
        mask = 0
        for j, other in enumerate(events):
            # Only an answer ends a call. What was not answered can still take effect later.
            if i != j and answered >> j & 1 and other["return"] <= event["invoke"]:
                mask |= 1 << j
        predecessors.append(mask)
    order = sorted(range(len(events)), key=lambda index: (not answered >> index & 1, events[index]["return"]))
    keys = sorted({event["key"] for event in events})
    positions = {key: index for index, key in enumerate(keys)}
    start = tuple((initial[key].get("value_hash"), int(initial[key].get("version", "0")),
                   initial[key].get("deleted", True)) for key in keys)
    failed = set()

    def visit(remaining, records, sessions):
        if time.monotonic() > deadline:
            raise SearchTimeout("linearizability search timeout")
        if not remaining & answered:
            return True     # whatever is left was never answered and need not have happened
        cache = (remaining, records, sessions)
        if cache in failed:
            return False
        for index in order:
            if not remaining & (1 << index) or predecessors[index] & remaining:
                continue
            position = positions[events[index]["key"]]
            state = (*records[position], sessions)
            for next_state in step(state, events[index]):
                if next_state == state and not answered >> index & 1:
                    continue    # an unanswered call matters only through its effect
                next_records = records[:position] + (next_state[:3],) + records[position+1:]
                if visit(remaining & ~((1 << index) | discard[index]), next_records, next_state[3]):
                    return True
        failed.add(cache)
        return False

    return visit((1 << len(events)) - 1, start, ())


def check_history(events, initial, *, crashes=()):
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
            result = group_linearizable(operations, initial, 2, crashes)
        except Unknown:
            result = group_linearizable(operations, initial, 20, crashes)
        if not result:
            return False, {"reason": "no legal linearization", "keys": keys, "operations": operations}
    return True, {"keys": len(parents), "session_components": len(partitions), "operations": len(events)}
