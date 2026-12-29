# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Read-only namespace and physical replica checks."""
import json
import sys
from collections import Counter, defaultdict, deque

from .clients import SHARDS, AdminError, MetaAdmin, chunk_clients, load_inventory, meta_endpoints


def _records(meta, prefix, shards=range(SHARDS)):
    for shard in shards:
        for item in meta.scan_all(shard, prefix):
            yield item["key"], json.loads(item["value"])


def _paths(children, roots, inodes):
    paths = dict(roots)
    pending = deque(roots)
    while pending:
        parent = pending.popleft()
        for name, entry in children[parent]:
            ino = entry["ino"]
            if ino in paths:
                continue
            paths[ino] = paths[parent] + "/" + name
            if ino in inodes and inodes[ino]["type"] == "d":
                pending.append(ino)
    return paths


def _cycles(children, inodes):
    visited = set()
    for ino, node in inodes.items():
        if node["type"] != "d" or ino in visited:
            continue
        pending = [(ino, False)]
        path = set()
        while pending:
            current, exiting = pending.pop()
            if exiting:
                path.remove(current)
                visited.add(current)
            elif current in path:
                yield current
            elif current not in visited:
                path.add(current)
                pending.append((current, True))
                for _, entry in children[current]:
                    child = entry["ino"]
                    if child in inodes and inodes[child]["type"] == "d":
                        pending.append((child, False))


def _namespace(meta, checked, violations):
    nodes = {inode["ino"]: inode for _, inode in _records(meta, "i/")}
    children = defaultdict(list)
    links = Counter()
    directories = Counter()
    roots = {1: ""}
    for key, stage in _records(meta, "stage/", [0]):
        if not stage.get("Token"):
            roots[stage["Ino"]] = "/.lattice/stage/" + key.split("/", 1)[1]
    pending_chunks = {intent["id"] for _, intent in _records(meta, "intent/")}
    retired_chunks = {
        ref["id"] for _, tomb in _records(meta, "g/") for ref in (tomb.get("chunks") or [])
    }
    for key, entry in _records(meta, "d/"):
        parent, name = int(key[2:18], 16), key[19:]
        children[parent].append((name, entry))
        links[entry["ino"]] += 1
        if entry["type"] == "d":
            directories[parent] += 1
        checked["dentries"] += 1
    paths = _paths(children, roots, nodes)
    for parent, items in children.items():
        for name, entry in items:
            if entry["ino"] not in nodes:
                path = paths.get(parent, f"/<unreachable-{parent}>") + "/" + name
                violations.append({"kind": "dangling_dentry", "path": path})
    for ino in set(_cycles(children, nodes)):
        violations.append({"kind": "directory_cycle", "ino": str(ino)})
    committed = {}
    for ino, inode in nodes.items():
        count = links[ino]
        if inode["type"] == "d":
            count = 2 + directories[ino]
            if ino not in paths:
                violations.append({"kind": "unreachable_directory", "ino": str(ino)})
        elif not count and not inode.get("open_count"):
            violations.append({"kind": "orphan_inode", "ino": str(ino)})
        if inode["nlink"] != count:
            violations.append({"kind": "nlink_mismatch", "ino": str(ino), "expected": count, "actual": inode["nlink"]})
        for ref in inode.get("chunks") or []:
            # A reflink shares one immutable chunk. Prefer a reachable path
            # when a retained inode is another owner of the same chunk.
            if ref["id"] not in committed or ino in paths:
                committed[ref["id"]] = paths.get(ino, f"/<retained-{ino}>"), ref
    checked["chunks"] = len(committed)
    checked["inodes"] = len(nodes)
    return committed, pending_chunks | retired_chunks


def _replicas(inventory, deep, committed, exempt, checked, violations):
    valid = Counter()
    for node, client in chunk_clients(inventory).items():
        for chunk_id, _, _, _ in client.list_all():
            checked["replicas"] += 1
            if chunk_id not in committed:
                if chunk_id not in exempt:
                    violations.append({"kind": "orphan_replica", "chunk": chunk_id, "node": node})
                continue
            _, ref = committed[chunk_id]
            actual_length, actual_crc = client.inspect(chunk_id, deep)
            if actual_length == ref["len"] and (not deep or actual_crc == ref["crc"]):
                valid[chunk_id] += 1
            else:
                violations.append({"kind": "corrupt_replica", "chunk": chunk_id, "node": node})
    for chunk_id, (path, _) in committed.items():
        count = valid[chunk_id]
        if count == 0:
            violations.append({"kind": "missing_chunk", "chunk": chunk_id, "path": path})
        elif count < 2:
            violations.append({"kind": "under_replicated", "chunk": chunk_id, "path": path, "replicas": count})


def run(inventory_path, out_path, deep=False):
    checked = dict(inodes=0, dentries=0, chunks=0, replicas=0)
    violations = []
    report = {"schema": "lattice-fsck-v1", "complete": False, "checked": checked, "violations": violations}
    try:
        inventory = load_inventory(inventory_path)
        meta = MetaAdmin(meta_endpoints(inventory))
        committed, exempt = _namespace(meta, checked, violations)
        _replicas(inventory, deep, committed, exempt, checked, violations)
        report["complete"] = True
    except (AdminError, OSError, ValueError, KeyError) as exc:
        print(f"latgc fsck: scan failed: {exc}", file=sys.stderr)
    with open(out_path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)
        handle.write("\n")
    print(f"latgc fsck: {checked['inodes']} inodes, {checked['dentries']} entries, {len(violations)} findings")
    return int(bool(violations)) if report["complete"] else 2
