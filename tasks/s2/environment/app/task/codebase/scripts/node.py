#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Node-agent child: materialize real model weights and exec the native engine."""
import hashlib
import json
import os
from pathlib import Path
import urllib.request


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


def main():
    root = Path(os.environ["IDD_DATA_DIR"]) / "weights"
    release = "sim-7b-" + os.environ.get("S2_RELEASE", "v1")
    path = root / release
    path.mkdir(parents=True, exist_ok=True)
    store = json.loads(os.environ["S2_BLOBSTORE"])
    prefix = store["url"].rstrip("/") + "/models/" + release + "/"
    # Download the manifest on each start: another run's cached weights are invalid.
    download(prefix + "MANIFEST.json", store["token"], path / "MANIFEST.json")
    manifest = json.loads((path / "MANIFEST.json").read_text())
    for item in manifest["files"]:
        name = item["name"]
        if Path(name).name != name or name in ("", ".", ".."):
            raise ValueError("unsafe manifest name")
        target = path / name
        valid = False
        if target.is_file() and target.stat().st_size == item["bytes"]:
            with target.open("rb") as stream:
                valid = hashlib.file_digest(stream, "sha256").hexdigest() == item["sha256"]
        if not valid:
            download(prefix + name, store["token"], target, item)
    os.environ["S2_WEIGHTS"] = str(path)
    binary = Path(os.environ["IDD_APP_DIR"]) / ".idd-build/bin/engine"
    os.execv(binary, [str(binary)])


if __name__ == "__main__":
    main()
