"""Independent capacity and durability reconciliation.

Raw chunk volumes are read by the evaluator directly (volume-layout.md); replica
files are attributed to (token, chunk) by the content tags written by the
evaluator's own workloads. Nothing here trusts SUT metadata or metrics.
"""
import hashlib
from pathlib import Path
import re

import content
from common import MiB, Violation, require

REPLICA = re.compile(r"chunks/([0-9a-f]{2})/([0-9a-f]{32})")


def scan_volume(root):
    """{"bytes": physical, "files": [...], "symlinks": n} for one chunk volume."""
    root = Path(root)
    files = []
    total = 0
    symlinks = 0
    if not root.exists():
        return {"bytes": 0, "files": [], "symlinks": 0}
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            symlinks += 1
            continue
        if not path.is_file():
            continue
        try:
            size = path.stat().st_size
        except FileNotFoundError:
            continue
        total += size
        relative = path.relative_to(root).as_posix()
        entry = {"path": relative, "size": size}
        match = REPLICA.fullmatch(relative)
        if match and match.group(2).startswith(match.group(1)):
            entry["chunk"] = match.group(2)
            try:
                with open(path, "rb") as handle:
                    head = handle.read(content.TAG_LEN)
                    entry["head"] = head.hex()
                    if content.parse_tag_prefix(head) is not None:
                        digest = hashlib.sha256(head)
                        for block in iter(lambda: handle.read(1 << 20), b""):
                            digest.update(block)
                        entry["sha256"] = digest.hexdigest()
            except FileNotFoundError:
                continue
        files.append(entry)
    return {"bytes": total, "files": files, "symlinks": symlinks}


def scan_all(volumes):
    return {node: scan_volume(path) for node, path in volumes.items()}


def physical(scans):
    return sum(scan["bytes"] for scan in scans.values())


class Attribution:
    """Replica files grouped by the (token, chunk) their tag names."""

    def __init__(self, scans, live):
        # live: token -> size of the live file carrying that token
        self.live = dict(live)
        self.replicas = {}
        self.unknown = []
        for node, scan in scans.items():
            for entry in scan["files"]:
                if "chunk" not in entry:
                    continue
                tag = content.parse_tag_prefix(bytes.fromhex(entry.get("head", "")))
                if tag is None:
                    self.unknown.append((node, entry["chunk"], entry["size"]))
                    continue
                token, index = tag
                size = self.live.get(token)
                valid = (size is not None and entry["size"] == content.chunk_length(size, index)
                         and entry.get("sha256") == content.chunk_sha256(token, index, size))
                self.replicas.setdefault((token, index), []).append(
                    {"node": node, "chunk": entry["chunk"], "valid": valid, "size": entry["size"]})

    def canonical(self, token, index):
        """The chunk id holding the most valid replicas of (token, index), with those replicas."""
        by_id = {}
        for replica in self.replicas.get((token, index), []):
            if replica["valid"]:
                by_id.setdefault(replica["chunk"], []).append(replica)
        if not by_id:
            return None, []
        chunk_id = max(by_id, key=lambda cid: (len(by_id[cid]), cid))
        return chunk_id, by_id[chunk_id]

    def live_chunk_report(self):
        """(missing, under) lists for every chunk of every live file."""
        missing, under = [], []
        for token, size in self.live.items():
            for index in content.chunks_of(size):
                _, valid = self.canonical(token, index)
                if not valid:
                    missing.append((token, index))
                elif len({r["node"] for r in valid}) < 2:
                    under.append((token, index))
        return missing, under

    def orphan_files(self):
        """Replica-pattern files that are not a valid replica under a live chunk's canonical id."""
        keep = set()
        for token, size in self.live.items():
            for index in content.chunks_of(size):
                chunk_id, valid = self.canonical(token, index)
                for replica in valid:
                    keep.add((replica["node"], replica["chunk"]))
        orphans = [(node, chunk, size) for node, chunk, size in self.unknown]
        for replicas in self.replicas.values():
            for r in replicas:
                if (r["node"], r["chunk"]) not in keep:
                    orphans.append((r["node"], r["chunk"], r["size"]))
        return orphans


def check_bound(scans, live_bytes, retained_bytes=0):
    total = physical(scans)
    limit = 3.03 * (live_bytes + retained_bytes) + 32 * MiB
    require(total <= limit, f"physical {total} bytes exceeds 3.03*L+32MiB = {int(limit)} (L={live_bytes + retained_bytes})")
    return {"physical": total, "limit": int(limit), "live": live_bytes, "retained": retained_bytes}


def tokens_present(scans, tokens):
    """Replica files still carrying a tag of any token in `tokens`."""
    wanted = set(tokens)
    found = []
    for node, scan in scans.items():
        for entry in scan["files"]:
            tag = content.parse_tag_prefix(bytes.fromhex(entry.get("head", ""))) if "head" in entry else None
            if tag is not None and tag[0] in wanted:
                found.append((node, entry["path"], tag))
    return found


def require_live_durable(attribution):
    missing, under = attribution.live_chunk_report()
    require(not missing, f"live chunks without a valid replica: {missing[:8]}")
    require(not under, f"live chunks with fewer than two valid replicas: {under[:8]}")
    return {"live_files": len(attribution.live)}


def assert_no_violation(condition, message):
    if not condition:
        raise Violation(message)
