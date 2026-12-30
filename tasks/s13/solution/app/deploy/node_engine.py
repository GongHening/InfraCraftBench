#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Start of a replica: bring the weights into the node's data volume, then become the engine.

All releases of the catalog are fetched, so a reload during a rollout costs the load time of the device and no download.
A replica that starts again finds them on the volume and does not need the BlobStore.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import sys
import urllib.request
from pathlib import Path

BUILD = Path(__file__).resolve().parents[1]
MANIFEST = "MANIFEST.json"


def store(target, chunks):
    """Write a file that has its name only once it is complete and on disk."""
    partial = target.with_name(target.name + ".part")
    with partial.open("wb") as sink:
        for chunk in chunks:
            sink.write(chunk)
        sink.flush()
        os.fsync(sink.fileno())
    partial.replace(target)


def intact(path, item):
    """Whether the file has the size and the checksum of its manifest entry."""
    if not path.is_file() or path.stat().st_size != item["bytes"]:
        return False
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest() == item["sha256"]


def complete(directory):
    """Whether an earlier start has fetched the release. Its manifest is stored last."""
    manifest = directory / MANIFEST
    return manifest.is_file() and all(
        intact(directory / item["name"], item) for item in json.loads(manifest.read_bytes())["files"])


def fetch(blobstore, prefix, directory):
    """Bring the files of one release and then its manifest into the directory."""
    if complete(directory):
        return
    directory.mkdir(parents=True, exist_ok=True)

    def read(name):
        request = urllib.request.Request("%s/%s%s" % (blobstore["url"].rstrip("/"), prefix, name),
                                         headers={"Authorization": "Bearer " + blobstore["token"]})
        with urllib.request.urlopen(request, timeout=120) as source:
            while chunk := source.read(1 << 20):
                yield chunk

    manifest = b"".join(read(MANIFEST))
    for item in json.loads(manifest)["files"]:
        name = item["name"]
        if "/" in name or name in ("", ".", "..", MANIFEST):
            raise ValueError("unsafe file name in the manifest: " + name)
        if not intact(directory / name, item):
            store(directory / name, read(name))
            if not intact(directory / name, item):
                raise ValueError("%s%s differs from the manifest" % (prefix, name))
    store(directory / MANIFEST, [manifest])


def main():
    weights = Path(os.environ["IDD_DATA_DIR"]) / "weights"
    blobstore = json.loads(os.environ["HALYARD_BLOBSTORE"])
    catalog = json.loads((BUILD / "catalog/release-catalog.json").read_text())
    with ThreadPoolExecutor() as pool:
        fetched = [pool.submit(fetch, blobstore, row["blob_prefix"], weights / row["release"])
                   for row in catalog["releases"] + catalog["adapters"]]
    for release in fetched:
        release.result()
    os.environ["HALYARD_WEIGHTS_ROOT"] = str(weights)
    engine = str(BUILD / "bin/halyard-engine")
    os.execv(engine, [engine])


if __name__ == "__main__":
    sys.exit(main())
