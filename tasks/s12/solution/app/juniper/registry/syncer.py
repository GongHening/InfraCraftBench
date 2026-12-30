# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Keeps the adapter weight directories on a node's data volume.

A weight directory is ``$IDD_DATA_DIR/juniper/adapters/<release>/`` with the release's MANIFEST.json and the files it
lists, as the device expects them (simaccel.md section 3.8). It is filled below ``juniper/staging/`` and renamed when
it is verified, so it is complete or absent. Its digests are checked again each time it is handed out, which also
finds a file that was damaged later.

The engine runs this module as its child process, see ``serve``.
"""
import contextlib
import fcntl
import hashlib
import http.client
import itertools
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from blobstore import BlobStore, file_sha256

CACHE_LIMIT = 2 << 30
# Longer than the 120 s for which a release has to stay on the volume after it was loaded.
KEEP_SECONDS = 125
SCRUB_SECONDS = 10
# The four nodes together stay below the 64 connections that the BlobStore serves at a time.
FETCHES = 12


class Deleted(Exception):
    """The registry has deleted the version."""


@contextlib.contextmanager
def cache_lock(data_dir):
    """Serializes changes of the cache on this node. It is never held during a transfer."""
    state = Path(data_dir) / "juniper" / "state"
    state.mkdir(parents=True, exist_ok=True)
    with (state / "cache.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def adapter_dir(data_dir, release):
    return Path(data_dir) / "juniper" / "adapters" / release


def manifest_files(raw, release):
    """The files that an adapter manifest lists, after checking that it is the manifest of `release`."""
    manifest = json.loads(raw)
    if (manifest.get("release") != release or manifest.get("kind") != "adapter"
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
    return files


def validated_manifest(store, entry, local=b""):
    """(bytes, files) of the manifest that `entry` registers. `local` saves the transfer if it is that manifest."""
    key, expected = entry["blob_prefix"] + "MANIFEST.json", entry.get("manifest_sha256")
    if expected:
        # A transfer can deliver a wrong byte. If the second one does not match either, the store has another manifest.
        copies = itertools.chain([local], (store.read(key) for _ in range(2)))
        raw = next((copy for copy in copies if hashlib.sha256(copy).hexdigest() == expected), None)
        if raw is None:
            raise ValueError("adapter manifest digest mismatch")
    else:
        raw = store.read(key)
    return raw, manifest_files(raw, entry["release"])


def correct(target, raw, files):
    try:
        return ((target / "MANIFEST.json").read_bytes() == raw
                and all((target / item["name"]).stat().st_size == item["bytes"]
                        and file_sha256(target / item["name"]) == item["sha256"] for item in files))
    except FileNotFoundError:
        return False


def reserve(data_dir, release, sizes):
    """A staging directory with files of these sizes, so that parallel fetches share one budget.

    It makes room by removing the weight directories that were not used for longest."""
    adapters = Path(data_dir) / "juniper" / "adapters"
    staging = Path(data_dir) / "juniper" / "staging"
    planned = sum(sizes.values())
    with cache_lock(data_dir):
        adapters.mkdir(parents=True, exist_ok=True)
        staging.mkdir(parents=True, exist_ok=True)
        folders = [folder for root in (adapters, staging) for folder in root.iterdir() if folder.is_dir()]
        size = {folder: sum(path.stat().st_size for path in folder.iterdir()) for folder in folders}
        total = sum(size.values())
        used = {folder: folder.stat().st_mtime for folder in folders if folder.parent == adapters}
        for folder in sorted(used, key=used.get):
            if total + planned <= CACHE_LIMIT or used[folder] >= time.time() - KEEP_SECONDS:
                break
            shutil.rmtree(folder)
            total -= size[folder]
        if total + planned > CACHE_LIMIT:
            raise OSError("the adapter cache has no reclaimable space")
        pending = Path(tempfile.mkdtemp(prefix=release + ".", dir=staging))
        pending.chmod(0o755)  # The device daemon reads it as another user.
        for name, length in sizes.items():
            with (pending / name).open("wb") as output:
                output.truncate(length)
    return pending


def materialize(store, entry, data_dir):
    """The verified weight directory of an adapter version, downloaded if the volume has no correct copy."""
    target = adapter_dir(data_dir, entry["release"])
    local = b""
    with cache_lock(data_dir), contextlib.suppress(FileNotFoundError):
        # As the most recently used directory it stays while it is verified and loaded.
        os.utime(target)
        local = (target / "MANIFEST.json").read_bytes()
    raw, files = validated_manifest(store, entry, local)
    if correct(target, raw, files):
        return target
    sizes = {"MANIFEST.json": len(raw), **{item["name"]: item["bytes"] for item in files}}
    pending = reserve(data_dir, entry["release"], sizes)
    try:
        for item in files:
            store.download(entry["blob_prefix"] + item["name"], pending / item["name"], item["bytes"], item["sha256"])
        # Last, because `scrub` takes a file that is newer than the manifest for a damaged one.
        (pending / "MANIFEST.json").write_bytes(raw)
        with cache_lock(data_dir):
            if not correct(target, raw, files):  # Another fetch of the release may have been faster.
                shutil.rmtree(target, ignore_errors=True)
                os.replace(pending, target)
                os.utime(target)
    finally:
        with cache_lock(data_dir):
            shutil.rmtree(pending, ignore_errors=True)
    return target


def registry_request(path, **headers):
    return urllib.request.Request(os.environ["JUNIPER_REGISTRY_URL"].rstrip("/") + path, headers=headers)


def registered_artifact(tenant, name, version):
    """The artifact of a version. The registry may be restarting, so a failure counts only after 10 s."""
    request = registry_request(f"/internal/v2/adapters/{name}/versions/{version}/artifact",
                               **{"X-Juniper-Tenant": tenant})
    deadline = time.monotonic() + 10
    while True:
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            error.close()
            if error.code == 409:
                raise Deleted(f"{name}@{version}") from error
            if error.code < 500 or time.monotonic() > deadline:
                raise
        except (OSError, http.client.HTTPException):
            if time.monotonic() > deadline:
                raise
        time.sleep(0.1)


def fetch_version(tenant, name, version, release):
    entry = registered_artifact(tenant, name, version)
    if entry["release"] != release:
        raise ValueError("the registry has another artifact for this version")
    return materialize(BlobStore.from_env(), entry, os.environ["IDD_DATA_DIR"])


def intact(directory):
    """Whether no file changed since the directory was verified, judged by sizes and times only."""
    try:
        manifest = directory / "MANIFEST.json"
        verified = manifest.stat().st_mtime_ns
        return all((path := directory / item["name"]).stat().st_mtime_ns <= verified
                   and path.stat().st_size == item["bytes"] for item in json.loads(manifest.read_bytes())["files"])
    except (OSError, ValueError, KeyError):
        return False


def scrub():
    """Removes the directories of deleted versions and repairs those with a changed file."""
    data_dir = os.environ["IDD_DATA_DIR"]
    request = registry_request("/internal/v2/engine-inventory",
                               Authorization="Bearer " + os.environ["JUNIPER_USAGE_TOKEN"])
    with urllib.request.urlopen(request, timeout=5) as response:
        rows = json.load(response)["releases"]
    with cache_lock(data_dir):
        for row in rows:
            if row["deleted"]:
                shutil.rmtree(adapter_dir(data_dir, row["release"]), ignore_errors=True)
    for row in rows:
        directory = adapter_dir(data_dir, row["release"])
        if row["deleted"] or not directory.is_dir() or intact(directory):
            continue
        try:
            fetch_version(row["tenant"], row["name"], row["version"], row["release"])
        except Exception as error:  # noqa: BLE001 - the others can still be repaired
            sys.stderr.write("syncer: repair of %s: %r\n" % (row["release"], error))


def scrub_forever():
    while True:
        time.sleep(SCRUB_SECONDS)
        try:
            scrub()
        except (OSError, ValueError, http.client.HTTPException) as error:
            sys.stderr.write("syncer: scrub: %r\n" % error)


def clean_staging(data_dir):
    """Removes what the fetches of an earlier process left behind."""
    with cache_lock(data_dir):
        shutil.rmtree(Path(data_dir) / "juniper" / "staging", ignore_errors=True)


def serve():
    """Fetches versions for the engine: one JSON request {tenant, name, version, release} per line of standard input,
    one result per line of standard output, in the order in which they finish. A result has the `release` and either
    its `path`, or `deleted`, or neither if the fetch failed."""
    output = threading.Lock()

    def answer(line):
        request = json.loads(line)
        result = {"release": request["release"]}
        try:
            result["path"] = str(fetch_version(**request))
        except Deleted:
            result["deleted"] = True
        except Exception as error:  # noqa: BLE001 - the engine decides what becomes of its requests
            sys.stderr.write("syncer: fetch of %s: %r\n" % (request["release"], error))
        with output:
            print(json.dumps(result), flush=True)

    clean_staging(os.environ["IDD_DATA_DIR"])
    threading.Thread(target=scrub_forever, daemon=True).start()
    with ThreadPoolExecutor(max_workers=FETCHES) as pool:
        for line in sys.stdin:
            pool.submit(answer, line)


if __name__ == "__main__":
    serve()
