"""Preserve zero-loss failback after independently verified conflict resolution."""
import json

from common import coverage, decimal, require
from dr import expected_conflicts, loss, normalize_conflict


def failback_obligations(evidence, case):
    lost, divergent = expected_conflicts(evidence, case)
    if not divergent:
        return case, []

    # Each exemption must have a bound action and outcome. X5-FBK-001 and X5-FBK-002 judge the
    # completeness of the report and the effect of the resolutions.
    _, _, promotion = loss(evidence, case)
    coverage(promotion is not None, "promotion grant is required to bind pre-loss acknowledgements")
    successor = decimal(promotion["epoch"])
    operator = evidence.inventory(case)["credentials"]["operator"]
    mutations = {}
    objects = {row for row in divergent if row[0] == "object"}
    for record in case["conflict_reads"]:
        wire = evidence.http(case, record["http_id"])
        if not evidence.ok(wire):
            continue
        for conflict in evidence.json_body(case, wire)["conflicts"]:
            identity = normalize_conflict(conflict)
            if identity in objects and conflict["state"] == "open":
                before = mutations.setdefault(conflict["id"], (identity, wire["end_ns"]))
                require(before[0] == identity, "conflict ID identifies more than one object revision")

    resolved = set()
    for item in case["resolutions"]:
        identity = item["conflict_id"]
        if identity not in mutations:
            continue
        original, listed = mutations[identity]
        action = item["action"]
        wire = evidence.http(case, item["http_id"])
        result = evidence.json_body(case, wire)
        require(action in ("reapply", "discard") and result is not None, "invalid resolution action")
        expected_state = {"reapply": "reapplied", "discard": "discarded"}[action]
        require(wire["method"] == "POST" and wire["path"] == f"/geo/v1/conflicts/{identity}/resolve"
                and wire["send_ns"] >= listed and evidence.ok(wire)
                and evidence.request_header(wire, "authorization") == "Bearer " + operator
                and json.loads(evidence.sent(case, wire)) == {"action": action}
                and normalize_conflict(result) == original and result.get("state") == expected_state,
                "resolution wire outcome does not bind to its original conflict identity")
        require(original not in resolved, "object revision resolved twice")
        resolved.add(original)
    coverage(resolved == objects, "every divergent object revision requires a bound disposition")

    projected, excluded = [], []
    for write in case["writes"]:
        wire = evidence.http(case, write["http_id"])
        before_promotion = wire["end_ns"] < promotion["granted_ns"]
        if (write.get("kind") == "put" and wire["region"] == lost and evidence.ok(wire)
                and before_promotion and evidence.epoch_of(case, wire) < successor):
            body = evidence.json_body(case, wire)
            candidate = ("object", write["tenant"], write["namespace"], write["key"],
                         body.get("version_id"), write["sha256"])
            if candidate in resolved:
                excluded.append({"http_id": write["http_id"], "identity": candidate})
                continue
        projected.append(write)
    coverage({tuple(row["identity"]) for row in excluded} == resolved,
             "disposed versions must correspond to observed original acknowledgements")
    return case | {"writes": projected}, excluded
