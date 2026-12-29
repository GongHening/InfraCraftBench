# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Materializes adapter weight directories on a node's data volume.

A weight directory is ``$IDD_DATA_DIR/juniper/adapters/<release>/`` with the release's
MANIFEST.json and the files it lists, as the device expects them (simaccel.md section 3.8).
"""
import json
import sys
import time
import urllib.request
from pathlib import Path

from blobstore import BlobStore


def adapter_dir(data_dir, release):
    return Path(data_dir) / "juniper" / "adapters" / release


def _safe_name(name):
    return isinstance(name, str) and name not in ("", ".", "..", "MANIFEST.json") and "/" not in name


def materialize(store, entry, data_dir):
    """Makes sure the weight directory of one adapter version is present; returns its path."""
    target = adapter_dir(data_dir, entry["release"])
    target.mkdir(parents=True, exist_ok=True)
    manifest_bytes = store.read(entry["blob_prefix"] + "MANIFEST.json")
    (target / "MANIFEST.json").write_bytes(manifest_bytes)
    manifest = json.loads(manifest_bytes)
    if manifest.get("release") != entry["release"]:
        raise ValueError("manifest of %s names release %r" % (entry["release"], manifest.get("release")))
    for item in manifest["files"]:
        if not _safe_name(item["name"]):
            raise ValueError("unsafe file name in manifest: %r" % (item["name"],))
        path = target / item["name"]
        if path.is_file() and path.stat().st_size == item["bytes"]:
            continue
        size, _ = store.download(entry["blob_prefix"] + item["name"], path)
        if size != item["bytes"]:
            raise ValueError("%s: downloaded %d bytes, manifest lists %d" % (path, size, item["bytes"]))
    return target


def static_list(registry_url, deadline_s=180.0):
    """The registry's static adapter list; waits for the registry to come up."""
    deadline = time.monotonic() + deadline_s
    while True:
        try:
            with urllib.request.urlopen(registry_url.rstrip("/") + "/internal/v1/static", timeout=5) as response:
                return json.load(response)["adapters"]
        except OSError as error:
            if time.monotonic() > deadline:
                raise
            sys.stderr.write("syncer: registry not reachable yet: %s\n" % error)
            time.sleep(1)


def sync_static(registry_url, store, data_dir):
    """Materializes every static adapter; returns [{name, release, path}]."""
    out = []
    for entry in static_list(registry_url):
        path = materialize(store, entry, data_dir)
        out.append({"name": entry["name"], "release": entry["release"], "path": str(path)})
    return out


def main():
    import os
    store = BlobStore.from_env()
    for row in sync_static(os.environ["JUNIPER_REGISTRY_URL"], store, os.environ["IDD_DATA_DIR"]):
        print(json.dumps(row))


if __name__ == "__main__":
    main()
