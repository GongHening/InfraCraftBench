"""Independent creation and offline reads of data volumes in the v0 format."""
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys

import generate
from preload import Rocks, placement, records
from traffic import binary, canonical, sha256

KEYS = 4096
OBJECT_SIZE = 1 << 20
REPAIR_MISSING = 64
REPAIR_NEWER = 4


def repair_manifest(seed, source, target):
    output = []
    for index in range(10_000):
        key = hashlib.sha256(f"s1-repair:{seed}:{index}".encode()).hexdigest()
        if {source, target} <= placement(f"obj/{key}".encode()):
            missing = len(output) < REPAIR_MISSING
            version = 1 if missing else 2
            data = repair_data(seed, index, version)
            output.append(dict(key=f"obj/{key}", index=index, missing=missing,
                               version=str(version), value_hash=sha256(data)))
            if len(output) == REPAIR_MISSING + REPAIR_NEWER:
                return output
    raise RuntimeError("could not generate colocated repair keys")


def repair_data(seed, index, version):
    return hashlib.shake_256(f"s1-sh-repair:{seed}:{index}:{version}".encode()).digest(OBJECT_SIZE)


def prepare(root, seed, source, target):
    manifest = repair_manifest(seed, source, target)
    def member(node):
        dbpath = root / node
        with Rocks(dbpath, read_only=False) as db:
            total = 0
            for index, key, value, digest, encoded in records(generate, seed, node, KEYS):
                db.append(key, encoded)
                total += 1
                if total % 256 == 0:
                    db.flush_batch()
            db.flush_batch()
            for row in manifest:
                if node != source and (node != target or row["missing"]):
                    continue
                version = 1 if node == source else int(row["version"])
                data = repair_data(seed, row["index"], version)
                key = row["key"]
                record = {"key":key, "value":binary(data), "version":version, "deleted":False,
                          "session_key":"", "digest":sha256(data),
                          "response":{"status":"ok","definite":True,"retryable":False,"version":str(version)}}
                db.append(key.encode(), canonical(record))
                db.flush_batch()
        return node, total
    with ThreadPoolExecutor(max_workers=5) as pool:
        counts = dict(pool.map(member, [f"d{i}" for i in range(1,6)]))
    print(json.dumps({"repair":manifest, "preloaded":counts}))


def audit(root, node, seed, manifest, mode):
    if mode == "before":
        keys = [row["key"] for row in manifest]
        target = node
    else:
        keys = [f"kv/{generate.key(i).hex()}" for i in range(2048, KEYS)
                if node in placement(f"kv/{generate.key(i).hex()}".encode())][:512]
        target = node
    from preload import snapshot
    print(json.dumps(list(snapshot(root/target, keys, include_missing=True))))


if __name__ == "__main__":
    action, root, seed, source, target = sys.argv[1:]
    if action == "prepare":
        prepare(Path(root), int(seed), source, target)
    elif action == "store":
        for node, rows in json.loads(Path("/record-rows.json").read_text()).items():
            with Rocks(Path(root)/node, read_only=False) as db:
                for key, row in rows.items():
                    db.append(key.encode(), canonical(row))
                db.flush_batch()
    elif action == "records":
        # A missing receipt and a corrupt receipt are different observations.
        rows = {}
        with Rocks(Path(root)/target, read_only=True) as db:
            for key in json.loads(Path("/record-keys.json").read_text()):
                raw = db.read(key.encode())
                if raw is None:
                    rows[key] = None
                    continue
                try:
                    row = json.loads(raw)
                    rows[key] = row if isinstance(row, dict) else {"invalid": True}
                except (ValueError, UnicodeError):
                    rows[key] = {"invalid": True}
        print(json.dumps(rows))
    elif action == "ledger":
        from preload import snapshot
        receipts = json.loads(Path("/ledger-keys.json").read_text())
        keys = [key for key in receipts if target in placement(key.encode())]
        print(json.dumps(list(snapshot(Path(root)/target, keys, include_missing=True, receipts=receipts))))
    else:
        audit(Path(root), target, int(seed), repair_manifest(int(seed), source, target),
              "retained" if action == "retained" else "before")
