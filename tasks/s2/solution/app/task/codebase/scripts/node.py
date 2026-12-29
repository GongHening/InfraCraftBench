#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Node-agent child: materialize real model weights and exec the native engine."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import urllib.request
import subprocess
import sys


def download(url, token, path, expected=None):
    request = urllib.request.Request(url, headers={"Authorization": "Bearer " + token})
    temp = path.with_suffix(path.suffix + ".part")
    digest, count = hashlib.sha256(), 0
    with urllib.request.urlopen(request, timeout=120) as source, temp.open("wb") as output:
        while block := source.read(1024*1024):
            digest.update(block)
            count += len(block)
            output.write(block)
        output.flush()
        os.fsync(output.fileno())
    if expected and (count != expected["bytes"] or digest.hexdigest() != expected["sha256"]):
        temp.unlink()
        raise ValueError("weight hash/size mismatch: " + path.name)
    temp.replace(path)


def fetch_locked(version):
    root = Path(os.environ["IDD_DATA_DIR"]) / "weights"
    root.mkdir(exist_ok=True, parents=True)
    with (root / (version + ".lock")).open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        return fetch(version)


def identity(path):
    stat = path.stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def fetch(version):
    root = Path(os.environ["IDD_DATA_DIR"]) / "weights"
    release = "sim-7b-" + version
    path = root / release
    path.mkdir(parents=True, exist_ok=True)
    store = json.loads(os.environ["S2_BLOBSTORE"])
    prefix = store["url"].rstrip("/") + "/models/" + release + "/"
    # Download the manifest on each start: another run's cached weights are invalid.
    download(prefix + "MANIFEST.json", store["token"], path / "MANIFEST.json")
    raw_manifest = (path / "MANIFEST.json").read_bytes()
    manifest = json.loads(raw_manifest)
    receipt = root / (release + ".verified.json")
    manifest_hash = hashlib.sha256(raw_manifest).hexdigest()
    try:
        prior = json.loads(receipt.read_bytes())
    except (OSError, ValueError):
        prior = {}
    if not isinstance(prior, dict) or not isinstance(prior.get("files"), dict):
        prior = {}
    verified = {}
    for item in manifest["files"]:
        name = item["name"]
        if Path(name).name != name or name in ("", ".", ".."):
            raise ValueError("unsafe manifest name")
        target = path / name
        valid = False
        if target.is_file() and target.stat().st_size == item["bytes"]:
            original = identity(target)
            valid = prior.get("manifest") == manifest_hash and prior.get("files", {}).get(name) == original
            if not valid:
                digest = hashlib.sha256()
                with target.open("rb") as stream:
                    while block := stream.read(1024 * 1024):
                        digest.update(block)
                valid = digest.hexdigest() == item["sha256"] and identity(target) == original
        if not valid:
            download(prefix + name, store["token"], target, item)
        verified[name] = identity(target)
    temporary = receipt.with_suffix(".tmp")
    temporary.write_text(json.dumps({"manifest": manifest_hash, "files": verified}))
    temporary.replace(receipt)
    return path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fetch", choices=("v1", "v2"))
    args = parser.parse_args()
    version = args.fetch or os.environ.get("S2_RELEASE", "v1")
    if not args.fetch:
        try:
            retained = (Path(os.environ["IDD_DATA_DIR"]) / "engine-release").read_text()
        except OSError:
            retained = ""
        if retained in ("v1", "v2"):
            version = retained
    path = fetch_locked(version)
    if args.fetch:
        return
    if version == "v1":
        subprocess.Popen([sys.executable, __file__, "--fetch", "v2"], close_fds=True)
    os.environ["S2_RELEASE"] = version
    os.environ["S2_WEIGHTS"] = str(path)
    binary = Path(os.environ["IDD_APP_DIR"]) / ".idd-build/bin/engine"
    os.execv(binary, [str(binary)])


if __name__ == "__main__":
    main()
