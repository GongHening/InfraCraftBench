# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Manifest-order deduplication, plan identity and document lineage."""
import bisect
import hashlib
import json
import re
import struct
from pathlib import Path

from .fallback import MAX_DOC_TOKENS, MIN_TAIL, SAMPLE_TOKENS, Tokenizer
from .shardio import read_records


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


REVISION_ROOT = Path("/run/wren/revision")


def verify_plan(plan, manifest_digest):
    """Raise ValueError unless this is a complete plan of the dataset with exactly the keepers that its id covers."""
    try:
        summary = plan["plan"]
        if (summary["dataset_manifest_sha256"] != manifest_digest
                or hashlib.sha256(canonical(summary)).hexdigest() != plan["plan_id"]):
            raise ValueError("plan identity mismatch")
        for source, groups in zip(summary["sources"], plan["keepers"], strict=True):
            for shard, ids in zip(source["shards"], groups, strict=True):
                encoded = b"".join(struct.pack("<I", d) for d in ids)
                if len(ids) != shard["keepers"] or hashlib.sha256(encoded).hexdigest() != shard["keeper_digest"]:
                    raise ValueError("keeper digest mismatch")
    except (LookupError, TypeError, struct.error) as error:
        raise ValueError("malformed plan") from error


def validate_revision(spec):
    if (not isinstance(spec, dict) or set(spec) != {"from_step", "manifest_sha256"}
            or type(spec["from_step"]) is not int or not 0 <= spec["from_step"] < 100000
            or not isinstance(spec["manifest_sha256"], str)
            or not re.fullmatch("[0-9a-f]{64}", spec["manifest_sha256"])):
        raise ValueError("invalid revision descriptor")


def _revision_path(root, relative):
    path = root / relative
    if Path(relative).is_absolute() or not path.resolve().is_relative_to(root.resolve()):
        raise ValueError("path outside revision")
    return path


def revision_manifest(root, spec, base):
    raw = (root / "dataset.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != spec["manifest_sha256"]:
        raise ValueError("revision manifest digest mismatch")
    manifest = json.loads(raw)
    if (any(canonical(manifest[key]) != canonical(base[key]) for key in ("format", "tokenizer", "eval"))
            or len(manifest["sources"]) != len(base["sources"])):
        raise ValueError("incompatible corpus revision")
    _revision_path(root, manifest["tokenizer"]["vocab"])
    # Only the immutable trainer reads held-out tokens. Check the pinned
    # declaration above and the split's file size without opening it.
    evaluation = manifest["eval"]
    expected_size = 2 * evaluation["sample_tokens"] * evaluation["samples"]
    if _revision_path(root, evaluation["path"]).stat().st_size != expected_size:
        raise ValueError("revision evaluation split has wrong size")
    for old, new in zip(base["sources"], manifest["sources"]):
        shards = new["shards"]
        prefix = len(old["shards"])
        if (old["name"] != new["name"] or canonical(shards[:prefix]) != canonical(old["shards"])
                or len(shards) >= 1 << 24 or len({h["name"] for h in shards}) != len(shards)):
            raise ValueError("revision must preserve original source and shard order")
        for shard in shards[prefix:]:
            if (not re.fullmatch("[a-z0-9][a-z0-9._-]{0,63}", shard["name"])
                    or type(shard["bytes"]) is not int or type(shard["records"]) is not int):
                raise ValueError("invalid appended shard")
    return manifest


def _candidates(tokenizer, records, seen):
    for d, raw in enumerate(records):
        normalized = tokenizer.normalize(raw)
        if not normalized:
            yield d, None, None
        else:
            key = hashlib.sha256(normalized).hexdigest()
            if key not in seen:
                yield d, key, len(tokenizer.encode_normalized(normalized, MAX_DOC_TOKENS)) + 1


def build(root, progress=None, *, previous=None):
    root = Path(root)
    manifest_bytes = (root / "dataset.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    tokenizer = Tokenizer.from_dataset(root)
    summary = {"format": "wren-plan-v1", "dataset_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
               "vocab_sha256": tokenizer.vocab_sha256, "normalization": tokenizer.normalization, "sources": []}
    seen, keepers, lineage = set(), [], []
    complete = 0
    for i, source in enumerate(manifest["sources"]):
        shards = []
        summary["sources"].append({"name": source["name"], "shards": shards})
        keepers.append([])
        lineage.append([])
        for h, shard in enumerate(source["shards"]):
            path = root / shard["path"]
            if previous is not None:
                path = _revision_path(root, shard["path"])
                if (path.stat().st_size != shard["bytes"]
                        or hashlib.sha256(path.read_bytes()).hexdigest() != shard["sha256"]):
                    raise ValueError("revision shard digest mismatch")
            selected, spans, tokens, empty = [], [], 0, 0
            if previous is not None and h < len(previous[1][i]):
                # Appends cannot promote an old duplicate. Replay old keepers in
                # manifest order, since a new earlier shard can still displace one.
                old = previous[0]["plan"]["sources"][i]["shards"][h]
                count, empty = old["documents"], old["empty"]
                candidates = ((d, digest, length) for _, d, length, digest in previous[1][i][h])
            else:
                records = read_records(path)
                count = len(records)
                candidates = _candidates(tokenizer, records, seen)
            if count != shard["records"]:
                raise ValueError("incorrect shard record count")
            for d, key, length in candidates:
                if key is None:
                    empty += 1
                    continue
                if key in seen:
                    continue
                seen.add(key)
                selected.append(d)
                spans.append([tokens, d, length, key])
                tokens += length
            full, tail = divmod(tokens, SAMPLE_TOKENS)
            shards.append({"name": shard["name"], "documents": count, "keepers": len(selected),
                           "duplicates": count - len(selected) - empty, "empty": empty,
                           "samples": full + int(tail >= MIN_TAIL),
                           "keeper_digest": hashlib.sha256(b"".join(struct.pack("<I", d) for d in selected)).hexdigest()})
            keepers[-1].append(selected)
            lineage[-1].append(spans)
            complete += 1
            if progress:
                progress(complete)
    return {"plan": summary, "plan_id": hashlib.sha256(canonical(summary)).hexdigest(), "keepers": keepers}, lineage


def documents(plan, lineage, sid):
    i, h, k = sid >> 48, (sid >> 24) & 0xFFFFFF, sid & 0xFFFFFF
    if sid < 0 or k >= plan["plan"]["sources"][i]["shards"][h]["samples"]:
        raise IndexError("unknown sample")
    docs = lineage[i][h]
    start, stop = 129 * k, 129 * (k + 1)
    first = max(0, bisect.bisect_right(docs, start, key=lambda doc: doc[0]) - 1)
    spans, used = [], 0
    for begin, d, length, digest in docs[first:]:
        if begin >= stop:
            break
        offset = max(0, start - begin)
        count = min(stop, begin + length) - (begin + offset)
        spans.append({"source": i, "shard": h, "record": d, "token_offset": offset, "token_count": count,
                      "doc_sha256": digest})
        used += count
    return {"sid": sid, "spans": spans, "padding": 129 - used}
