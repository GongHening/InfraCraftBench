# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Materializes adapter weight directories on a node's data volume.

A weight directory is ``$IDD_DATA_DIR/juniper/adapters/<release>/`` with the release's
MANIFEST.json and the files it lists, as the device expects them (simaccel.md section 3.8).
"""
import fcntl
import hashlib
import json
import os
import re
import shutil
import tempfile
import sys
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path

from blobstore import BlobStore, file_sha256


CACHE_LIMIT = 2 << 30
KEEP_SECONDS = 125


@contextmanager
def cache_lock(data_dir):
    state = Path(data_dir) / "juniper" / "state"
    state.mkdir(parents=True, exist_ok=True)
    with (state / "cache.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def adapter_dir(data_dir, release):
    return Path(data_dir) / "juniper" / "adapters" / release


def validated_manifest(store, entry):
    raw = store.read(entry["blob_prefix"] + "MANIFEST.json")
    expected = entry.get("manifest_sha256")
    if expected and hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("adapter manifest digest mismatch")
    manifest = json.loads(raw)
    if (manifest.get("release") != entry["release"] or manifest.get("kind") != "adapter"
            or manifest.get("base") != "sim-7b-v1" or manifest.get("total_bytes") != 16 << 20):
        raise ValueError("invalid adapter manifest identity or total size")
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError("adapter manifest has no files")
    seen = set()
    total = 0
    for item in files:
        name, size, digest = item.get("name"), item.get("bytes"), item.get("sha256")
        if (not isinstance(name, str) or not re.fullmatch(r"adapter-[0-9]{4}\.bin", name)
                or name in seen or type(size) is not int or size <= 0
                or not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)):
            raise ValueError("invalid adapter manifest file")
        seen.add(name)
        total += size
    if total != manifest["total_bytes"]:
        raise ValueError("adapter manifest file lengths disagree")
    return raw, files


def correct(target, raw, files):
    try:
        return ((target / "MANIFEST.json").read_bytes() == raw
                and all((target / item["name"]).stat().st_size == item["bytes"]
                        and file_sha256(target / item["name"]) == item["sha256"] for item in files))
    except FileNotFoundError:
        return False


def reserve_cache(target, stage, planned):
    folders = [*target.parent.iterdir(), *stage.iterdir()]
    folders = [p for p in folders if p.is_dir()]
    size = {folder: sum(path.stat().st_size for path in folder.rglob("*") if path.is_file())
            for folder in folders}
    used = sum(size.values())
    threshold = time.time() - KEEP_SECONDS
    candidates = sorted((folder for folder in size if folder.parent == target.parent and folder != target
                         and folder.stat().st_mtime < threshold), key=lambda folder: folder.stat().st_mtime)
    for folder in candidates:
        if used + planned <= CACHE_LIMIT:
            break
        shutil.rmtree(folder)
        used -= size[folder]
    if used + planned > CACHE_LIMIT:
        raise OSError("the adapter cache has no reclaimable space")


def materialize(store, entry, data_dir, confirm=None):
    """Publish a complete adapter directory only after verifying every artifact byte."""
    target = adapter_dir(data_dir, entry["release"])
    raw, files = validated_manifest(store, entry)
    with cache_lock(data_dir):
        if correct(target, raw, files):
            if confirm is not None:
                confirm()
            os.utime(target, None)
            return target
        target.parent.mkdir(parents=True, exist_ok=True)
        stage = Path(data_dir) / "juniper" / "staging"
        stage.mkdir(parents=True, exist_ok=True)
        if target.is_dir():
            shutil.rmtree(target)
        reserve_cache(target, stage, len(raw) + sum(item["bytes"] for item in files))
        with tempfile.TemporaryDirectory(prefix="adapter-", dir=stage) as scratch:
            pending = Path(scratch) / "complete"
            pending.mkdir()
            for item in files:
                path = pending / item["name"]
                size, digest = store.download(entry["blob_prefix"] + item["name"], path)
                if (size, digest) != (item["bytes"], item["sha256"]):
                    raise ValueError("downloaded adapter file differs from its manifest")
                with path.open("rb") as stream:
                    os.fsync(stream.fileno())
            with (pending / "MANIFEST.json").open("wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            if confirm is not None:
                confirm()
            os.replace(pending, target)
            fd = os.open(target.parent, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    return target


def clean_staging(data_dir):
    stage = Path(data_dir) / "juniper" / "staging"
    with cache_lock(data_dir):
        if stage.is_dir():
            for child in stage.iterdir():
                if child.is_dir():
                    shutil.rmtree(child)


def fetch_version(tenant, name, version, release):
    address = os.environ["JUNIPER_REGISTRY_URL"].rstrip("/")
    request = urllib.request.Request(
        f"{address}/internal/v2/adapters/{name}/versions/{version}/artifact",
        headers={"X-Juniper-Tenant": tenant})
    def current():
        with urllib.request.urlopen(request, timeout=5) as response:
            entry = json.load(response)
        if entry["release"] != release:
            raise ValueError("registry artifact differs from the admitted release")
        return entry

    return materialize(BlobStore.from_env(), current(), os.environ["IDD_DATA_DIR"], confirm=current)


def scrub():
    data_dir = os.environ["IDD_DATA_DIR"]
    root = Path(data_dir) / "juniper" / "adapters"
    if not root.is_dir():
        return
    address = os.environ["JUNIPER_REGISTRY_URL"].rstrip("/")
    request = urllib.request.Request(address + "/internal/v2/engine-inventory",
        headers={"Authorization": "Bearer " + os.environ["JUNIPER_USAGE_TOKEN"]})
    with urllib.request.urlopen(request, timeout=5) as response:
        catalog = {row["release"]: row for row in json.load(response)}
    for directory in root.iterdir():
        row = catalog.get(directory.name)
        if not directory.is_dir() or row is None:
            continue
        if row["deleted"]:
            with cache_lock(data_dir):
                if directory.is_dir():
                    shutil.rmtree(directory)
            continue
        try:
            manifest = directory / "MANIFEST.json"
            modified = manifest.stat().st_mtime_ns
            files = json.loads(manifest.read_bytes())["files"]
            if all((path := directory / f["name"]).stat().st_mtime_ns <= modified
                   and path.stat().st_size == f["bytes"] for f in files):
                continue
            fetch_version(row["tenant"], row["name"], row["version"], row["release"])
        except (OSError, ValueError, KeyError) as error:
            sys.stderr.write(f"syncer: scrub of {row['release']}: {error}\n")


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
    if len(sys.argv) == 2 and sys.argv[1] == "scrub":
        return scrub()
    if len(sys.argv) == 6 and sys.argv[1] == "fetch":
        print(fetch_version(*sys.argv[2:]))
        return
    store = BlobStore.from_env()
    for row in sync_static(os.environ["JUNIPER_REGISTRY_URL"], store, os.environ["IDD_DATA_DIR"]):
        print(json.dumps(row))


if __name__ == "__main__":
    main()
