# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""File data evidence from the idfs volume, on the same clock as the proxies."""
from collections import defaultdict
import hashlib

from common import CHUNK, check, need


def publication(operations, root):
    """Follow open handles, links and renames to the files of the first publication."""
    paths, handles, history = {}, {}, []
    target = "/releases/" + root
    for row in operations:
        op, path = row["op"], row["path"]
        if op in ("open", "create"):
            # The first handle is a stable identity even if a removed inode number is reused.
            if op == "create" or path not in paths:
                paths[path] = row["h"]
            handles[row["h"]] = paths[path], row["sync"]
        elif op in ("write", "fsync"):
            need(row["h"] in handles, "file operation without its open handle")
            history.append((row, *handles[row["h"]]))
        elif op == "unlink":
            paths.pop(path, None)
        elif op == "link" and path in paths:
            paths[row["to"]] = paths[path]
        elif op == "rename":
            dest = row["to"]
            moves = [p for p in paths if p == path or p.startswith(path + "/")]
            for p in moves:
                paths[dest + p[len(path):]] = paths.pop(p)
            if dest == target:
                return history, {p[len(target)+1:]: h for p, h in paths.items() if p.startswith(target + "/")}
    return history, {}


def identify_writes(operations, release):
    """Mark exact ranges of fresh release data while the independent corpus is available."""
    history, files = publication(operations, release.root)
    names = {h: name for name, h in files.items() if name in release.files}
    for row, handle, _ in history:
        if row["op"] != "write" or handle not in names:
            continue
        data, start = release.files[names[handle]], row["off"]
        end = start + row["len"]
        # A preallocation write of zeros is not received progress.
        row["payload"] = end <= len(data) and hashlib.sha256(memoryview(data)[start:end]).hexdigest() == row["sha256"]


def add_range(ranges, start, end):
    """Merge a byte range and return the number of previously unseen bytes."""
    added = end - start
    for left, right in list(ranges):
        if right < start or end < left:
            continue
        added -= min(end, right) - max(start, left)
        start, end = min(start, left), max(end, right)
        ranges.remove((left, right))
    ranges.append((start, end))
    return added


def sync_progress(release, run, limit):
    """Prove a lower bound on unsynced progress without counting socket buffers as verified data."""
    crash = run["crash"]
    ops = crash["final_cut"].get("file_ops")
    need(ops, "missing write and fsync records for the power-loss volume")
    history, files = publication(ops, release["root"])
    need(set(files) == {"MANIFEST.json", *release["files"]}, "incomplete file history at publication")
    weights = {h: name for name, h in files.items() if name != "MANIFEST.json"}
    node = crash["power_loss"]
    cut = next((c for c in crash["cuts"] if c["node"] == node and "cut" in c), None)
    need(cut, "no mid-download power loss")
    armed, killed = cut["cut"]["t_armed"], cut["t"]
    received = defaultdict(list)
    # Both the proxy history and idfs log include the earlier warmup release.
    # Its file writes must never buy sync credit for the measured release.
    posted = run["rollout"]["t_post"]
    for r in run["origin_requests"] + run["fabric_requests"]:
        if r["src"] == node and r["t0"] >= posted and r.get("body_bytes", 0) and r["status"] in (200, 206):
            received[r.get("digest")].append(r.get("t_first") or r["t0"])
    need(received, "no data-plane deliveries to the power-loss node")
    first = min(t for times in received.values() for t in times)
    durable, dirty = set(), set()
    ranges, pending, private = defaultdict(list), defaultdict(int), defaultdict(int)
    credit = peak = raw_peak = matched = 0
    interrupted = False
    for row, handle, synchronous in history:
        t = row["t"]
        if not interrupted and t >= armed:
            # The evaluator deliberately blocks a sync until it discards the volatile cache.
            interrupted = True
            ranges.clear()
            pending.clear()
            private.clear()
            credit = 0
        if row["op"] == "fsync":
            durable.add(handle)
            dirty.discard(handle)
            pending.pop(handle, None)
            credit += private.pop(handle, 0)
            continue
        if synchronous:
            durable.add(handle)
        else:
            dirty.add(handle)
        if t < first or armed <= t <= killed:
            continue
        if handle not in weights:
            # A daemon may first sync into a private chunk store or journal. Credit
            # even unidentified data there, up to the bytes it actually synced.
            if handle != files["MANIFEST.json"]:
                if synchronous:
                    credit += row["len"]
                else:
                    private[handle] += row["len"]
            continue
        if not row.get("payload"):
            continue
        matched += 1
        start, end = row["off"], row["off"] + row["len"]
        while start < end:
            index = start // CHUNK
            stop = min(end, (index + 1) * CHUNK)
            digest = release["files"][weights[handle]]["chunks"][index]
            # A matching disk write establishes consumption. Merely forwarding
            # the response to the client's TCP buffer would not establish it.
            arrivals = received.get(digest, ()) or received.get(None, ())
            if any((not interrupted or stamp > killed) and stamp <= t for stamp in arrivals):
                count = add_range(ranges[handle], start, stop)
                if not synchronous:
                    pending[handle] += count
            start = stop
        raw_peak = max(raw_peak, sum(pending.values()))
        peak = max(peak, sum(pending.values()) - credit)
        check(peak <= limit, f"{node}: at least {peak} newly received bytes without a file sync")
    for name, handle in files.items():
        check(handle in durable and handle not in dirty, f"{node}: {name} not synced before publication")
    need(matched, "no release payload writes identified on the power-loss volume")
    return {"max_unsynced_bytes_lower_bound": peak, "max_pending_weight_bytes": raw_peak, "matched_writes": matched}
