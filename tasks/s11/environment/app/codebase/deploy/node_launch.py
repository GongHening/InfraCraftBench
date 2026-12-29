#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Engine launcher on an engine node: fetch sim-7b-v1 from the BlobStore, then exec the engine.

Weights are kept below $IDD_DATA_DIR/weights/sim-7b-v1 and verified against MANIFEST.json on every
start (a restarted engine reuses files whose size and SHA-256 still match).
"""
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

RELEASE = "sim-7b-v1"


def fetch(url, token, target, expected=None, attempts=5):
    for attempt in range(1, attempts + 1):
        partial = target.with_name(target.name + ".part")
        digest, size = hashlib.sha256(), 0
        try:
            request = urllib.request.Request(url, headers={"Authorization": "Bearer " + token})
            with urllib.request.urlopen(request, timeout=120) as response, partial.open("wb") as out:
                while True:
                    block = response.read(1 << 20)
                    if not block:
                        break
                    digest.update(block)
                    size += len(block)
                    out.write(block)
                out.flush()
                os.fsync(out.fileno())
            if expected and (size != expected["bytes"] or digest.hexdigest() != expected["sha256"]):
                raise ValueError("size or digest mismatch for " + target.name)
            partial.replace(target)
            return
        except (OSError, ValueError) as exc:
            print("node: download %s failed (%d/%d): %s" % (target.name, attempt, attempts, exc), file=sys.stderr)
            try:
                partial.unlink()
            except OSError:
                pass
            time.sleep(min(2 ** attempt, 10))
    raise SystemExit("node: cannot download " + url)


def valid(path, item):
    if not path.is_file() or path.is_symlink() or path.stat().st_size != item["bytes"]:
        return False
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest() == item["sha256"]


def main():
    data_dir = Path(os.environ["IDD_DATA_DIR"])
    store = json.loads(os.environ["FENNEL_BLOBSTORE"])
    weights = data_dir / "weights" / RELEASE
    weights.mkdir(parents=True, exist_ok=True)
    prefix = store["url"].rstrip("/") + "/models/" + RELEASE + "/"
    fetch(prefix + "MANIFEST.json", store["token"], weights / "MANIFEST.json")
    manifest = json.loads((weights / "MANIFEST.json").read_text())
    if manifest.get("release") != RELEASE:
        raise SystemExit("node: manifest of another release")
    for item in manifest["files"]:
        name = item["name"]
        if Path(name).name != name or name in ("", ".", "..", "MANIFEST.json"):
            raise SystemExit("node: unsafe file name in manifest: %r" % name)
        if not valid(weights / name, item):
            fetch(prefix + name, store["token"], weights / name, item)
    env = dict(os.environ, FENNEL_WEIGHTS_DIR=str(weights))
    binary = Path(os.environ.get("IDD_APP_DIR", ".")) / ".fennel-build" / "bin" / "fennel-engine"
    os.execve(str(binary), [str(binary)], env)


if __name__ == "__main__":
    main()
