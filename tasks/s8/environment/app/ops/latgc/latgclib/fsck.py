# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Namespace consistency report."""
import json
import sys
from collections import Counter

from .clients import SHARDS, AdminError, MetaAdmin, load_inventory, meta_endpoints


def _paths(dentries):
    """Absolute paths of directories reachable from the root."""
    children = {}
    for parent, name, entry in dentries:
        if entry.get("type") == "d":
            children.setdefault(parent, []).append((name, entry["ino"]))
    paths = {1: ""}
    frontier = [1]
    while frontier:
        nxt = []
        for ino in frontier:
            for name, child in children.get(ino, []):
                if child not in paths:
                    paths[child] = paths[ino] + "/" + name
                    nxt.append(child)
        frontier = nxt
    return paths


def run(inventory_path, out_path, deep=False):
    inventory = load_inventory(inventory_path)
    meta = MetaAdmin(meta_endpoints(inventory))
    inodes = {}
    dentries = []
    try:
        for shard in range(SHARDS):
            for item in meta.scan_all(shard, "i/"):
                node = json.loads(item["value"])
                inodes[node["ino"]] = node
            for item in meta.scan_all(shard, "d/"):
                key = item["key"]
                dentries.append((int(key[2:18], 16), key[19:], json.loads(item["value"])))
    except (AdminError, ValueError, KeyError) as exc:
        print(f"latgc fsck: scan failed: {exc}", file=sys.stderr)
        return 2
    dirs = _paths(dentries)
    violations = []
    for parent, name, entry in dentries:
        if entry["ino"] not in inodes:
            violations.append({"kind": "dangling_dentry", "path": dirs.get(parent, f"<{parent}>") + "/" + name})
    links = Counter(entry["ino"] for _, _, entry in dentries if entry.get("type") == "f")
    chunks = 0
    for ino, node in inodes.items():
        if node.get("type") != "f":
            continue  # directory link counts are advisory in Lattice
        if node.get("nlink") != links.get(ino, 0):
            violations.append({"kind": "nlink_mismatch", "ino": str(ino), "expected": links.get(ino, 0),
                               "actual": node.get("nlink")})
        refs = node.get("chunks") or []
        chunks += len(refs)
        chunk_bytes = int(node.get("chunk_kib", 4096)) * 1000
        allowed = -(-int(node.get("size", 0)) // chunk_bytes)
        if len(refs) > allowed:
            violations.append({"kind": "stale_chunk_refs", "ino": str(ino), "refs": len(refs), "allowed": allowed})
    report = {"schema": "lattice-fsck-v0", "inodes": len(inodes), "dentries": len(dentries), "chunks": chunks,
              "deep": bool(deep), "violations": violations}
    with open(out_path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)
        handle.write("\n")
    print(f"latgc fsck: {len(inodes)} inodes, {len(dentries)} entries, {len(violations)} findings")
    return 0
