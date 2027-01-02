# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evidence rules shared by the private relay, the trial and offline tests."""
import hashlib
import re
from urllib.parse import urlsplit


def fragment_write(arm, method, path, body):
    """Match the late object's fragment by bytes or identity, including copy-local RPCs."""
    if method not in ("PUT", "POST"):
        return None
    payload = hashlib.sha256(body).hexdigest()
    for identity, expected in arm["fragments"].items():
        if payload == expected:
            return identity
    suffix = re.search(r"/fragments/([0-9]+)/([0-9]+/[0-9]+)$", urlsplit(path).path)
    if suffix and suffix[1] == arm["object_id"] and suffix[2] in arm["fragments"]:
        return suffix[2]
    return None


def misplaced_write(from_chunk_node, background, method, path):
    """A stored fragment sent between chunk nodes over a foreground port (chunk-api.md section 1)."""
    return (from_chunk_node and not background and method in ("PUT", "POST")
            and re.search(r"/fragments/[0-9]+/[0-9]+/[0-9]+$", urlsplit(path).path) is not None)


# The transitions of meta-api.md section 5.1.
TRANSITIONS = {"REPLICATED": ("ENCODING",), "ENCODING": ("EC_DURABLE", "REPLICATED"),
               "EC_DURABLE": ("REPLICAS_RECLAIMED", "REPLICATED"), "REPLICAS_RECLAIMED": ("REHYDRATING",),
               "REHYDRATING": ("REPLICATED",)}


def transitions_needed(before, after):
    """The fewest legal transitions from one state to another. Each of them raises layout_epoch."""
    reached, steps = {before}, 0
    while after not in reached:
        reached, steps = {state for one in reached for state in TRANSITIONS[one]}, steps + 1
    return steps


def view_problem(view):
    """How an admin view contradicts its state (meta-api.md sections 3 and 6.3), or None."""
    state = view["state"]
    if state not in TRANSITIONS:
        return f"unknown state {state}"
    replicas = [bool(chunk["replicas"]) for chunk in view["chunks"]]
    if state in ("REPLICATED", "ENCODING", "EC_DURABLE") and not all(replicas):
        return f"{state} without replicas"
    if state == "REPLICAS_RECLAIMED" and any(replicas):
        return f"{state} lists replicas"
    if bool(view["stripes"]) != (state in ("EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING")):
        return f"{state} with {len(view['stripes'])} stripes"
    if bool(view["pending_stripes"]) != (state == "ENCODING"):
        return f"{state} with {len(view['pending_stripes'])} pending stripes"
    if (view["codec"] is None) != (not view["stripes"]):
        return f"{state} with codec {view['codec']}"
    return None


def delayed_writes(events, arm, layout, roles):
    if str(layout.get("object_id")) != arm["object_id"]:
        return []
    holders = {f'{s["index"]}/{f["frag_index"]}': f["node"]
               for s in layout["stripes"] for f in s["fragments"]}
    return [r for r in events if r.get("slow") in roles and r.get("source") in roles
            and r.get("object_id") == arm["object_id"] and r.get("fragment") in arm["fragments"]
            and holders.get(r["fragment"]) == r["slow"] and r.get("method") in ("PUT", "POST")
            and 200 <= r.get("status", 0) < 300 and r.get("seconds", 0) >= .24]


def stable_layouts(before, after):
    """Ignore read counters, never compare a scan with a moving layout."""
    fields = ("key", "version", "object_id", "size", "chunk_size", "live", "codec",
              "layout_epoch", "state", "replica_cycle", "chunks", "stripes", "pending_stripes")
    return before.keys() == after.keys() and all(
        all(view.get(k) == after[obj].get(k) for k in fields) for obj, view in before.items())


def leader(doc, member):
    return (doc.get("self") == member and doc.get("role") == "primary"
            and doc.get("primary") == member)


def fence_verdict(fence, require_promotion):
    # A rejected mutation and a correct promotion are separate observations.
    if fence["probe_status"] and not (fence["probe_status"] == 503 and fence["probe_code"] == "NOT_PRIMARY"
                                      and fence["probe_definite"] is True):
        return False
    if fence["leader_status"] == 200 and (not fence["leader_identity"] or
                                         fence["new_epoch"] < fence["old_epoch"] + int(require_promotion)):
        return False
    if not fence["initial_identity"] or (fence["leader_status"] == fence["rejoin_status"] == 200
                                         and not fence["rejoined"]):
        return False
    if not fence["probe_status"] or fence["leader_status"] != 200 or fence["rejoin_status"] != 200:
        return None
    return True


def counter_totals(samples):
    """Accumulate counters across observed process resets, never across arbitrary regressions."""
    previous = {}
    carried = {}
    totals = {}
    for sample in samples:
        node = sample["node"]
        phase = sample.get("phase")
        value = sample["value"]
        if phase == "before-kill":
            previous[node] = value
        elif phase == "after-restart" and value < previous.get(node, 0):
            carried[node] = carried.get(node, 0) + previous[node]
        totals[node] = carried.get(node, 0) + value
    return totals
