"""Take instances off the network, follow the topology report, and ask replicas for whole documents."""
from contextlib import contextmanager, ExitStack
import time

from common import need, require
import chunker


STATES = ("serving", "catching_up", "down")


@contextmanager
def disconnected(cluster, roles):
    owned = [(cluster.names[role], role) for role in roles]
    with ExitStack() as restore:
        for name, role in owned:
            cluster.dc("network", "disconnect", cluster.network, name)
            restore.callback(cluster.dc,"network","connect","--alias",role,cluster.network,name)
        # Docker state is the admission receipt that the target really lost this network.
        need(all(cluster.network not in cluster.inspect(name)["NetworkSettings"]["Networks"] for name, _ in owned),
             "partition not confirmed by Docker")
        yield


def check_report(report, plan):
    """The topology report names the instances of the plan on their workers. Returns {shard instance: state}."""
    actual = {name:(spec[3], spec[2]) for name,spec in plan.items() if spec[1] == "shard"}
    replicas = [(int(shard["shard"]), replica) for shard in report["shards"] for replica in shard["replicas"]]
    reported = {replica["pod"]:(shard, replica["worker"]) for shard,replica in replicas}
    require(len(replicas) == len(reported) and reported == actual, f"reported replicas {reported} differ from {actual}")
    states = {replica["pod"]:replica["state"] for _,replica in replicas}
    require(set(states.values()) <= set(STATES), f"unknown replica state in {states}")
    appliers = report["appliers"]
    require(appliers and all(row["pod"] in plan and plan[row["pod"]][2] == row["worker"] for row in appliers),
            f"reported appliers {appliers} differ from the running instances")
    return states


def follow_topology(work, isolated):
    """Poll until exactly the isolated replicas are reported as not serving. The limit is 30 s after the change."""
    changed = time.monotonic()
    while True:
        asked = time.monotonic() - changed
        states = check_report(work.ok(work.admin("topology","topology"),"topology report"), work.cluster.plan)
        if {pod for pod,state in states.items() if state != "serving"} == set(isolated):
            return asked
        require(asked < 30, f"30 s after the change the report still says {states}, isolated: {sorted(isolated)}")
        time.sleep(.5)


def replica_sets(work):
    """Two sets of replicas. Each has one of every shard, so the other set can serve alone."""
    return [[f"shard-{shard}-{(shard + work.seed + turn) % 2}" for shard in range(work.config["index"]["shards"])]
            for turn in (0, 1)]


def retrieve_documents(work, docs, purpose, *, isolated=None):
    """Retrieve all chunks of each document. Within 10 s after the time at which replicas have been isolated a
    response may still be partial or an error. It is then asked for again."""
    def ask(doc):
        while True:
            asked = time.monotonic()
            reply = work.query(work.first(doc), doc.tenant, purpose, doc=doc, k=50, condition={"doc_id_prefix":doc.doc_id})
            if isolated is None or asked >= isolated + 10 or reply[0] == 200 and work.body(reply).get("partial") is False:
                return reply
            time.sleep(.2)
    return work.parallel(ask, docs)


def ask_without(work, roles, docs, purpose):
    """Retrieve documents while these replicas are isolated, so that the other ones of their shards answer alone."""
    with disconnected(work.cluster, roles):
        isolated = time.monotonic()
        follow_topology(work, roles)
        return retrieve_documents(work, docs, purpose, isolated=isolated)


def check_documents(work, expected, replies, context):
    """Each response has exactly the chunks of the live version. `expected`: (document, its version or None)."""
    limits = work.config["chunk"]
    require(len(expected) == len(replies), f"{context}: {len(replies)} of {len(expected)} retrievals were made")
    for (doc, version), reply in zip(expected, replies):
        body = work.ok(reply, f"{context}: retrieval of {doc.doc_id}", (200,))
        count = len(chunker.chunk(doc.text.encode(), limits["max_bytes"], limits["overlap_bytes"])) if version else 0
        wanted = sorted(f"{doc.doc_id}~{version}~{number}" for number in range(count))
        found = sorted(row["chunk_id"] for row in body["results"])
        require(body["partial"] is False and found == wanted,
                f"{context}: {doc.doc_id} has {len(found)} chunks {found[:2]}, expected {count} of version {version}")


def check_probes(ctx, purpose, count):
    """The same for retrievals of single documents whose state follows from the recorded writes. Returns how many
    documents have a known state: one with a write of unknown outcome is not judged."""
    analyses = ctx.analyses(route="retrieve", purpose=purpose)
    require(len(analyses) == count, f"{purpose}: {count - len(analyses)} of {count} retrievals failed")
    require(not any(analysis.partial for analysis in analyses), f"{purpose}: partial retrieval")
    bad = [detail for analysis in analyses for _,detail in analysis.violations]
    require(not bad, f"{purpose}: " + "; ".join(bad[:3]))
    return sum(not analysis.allowed_present for analysis in analyses)
