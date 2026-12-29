#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Node-agent child on a device node: fetch the base model and the static adapters, then exec the
engine with their directories."""
import json
import os
import sys
from pathlib import Path

APP = Path(os.environ.get("IDD_APP_DIR") or Path(__file__).resolve().parents[3])
sys.path.insert(0, str(APP / ".idd-build" / "services" / "registry"))

from blobstore import BlobStore, file_sha256  # noqa: E402
import syncer  # noqa: E402


def fetch_model(store, data_dir, release):
    """Downloads and verifies the base model; MANIFEST.json is written last."""
    target = Path(data_dir) / "juniper" / "models" / release
    target.mkdir(parents=True, exist_ok=True)
    manifest_bytes = store.read("models/%s/MANIFEST.json" % release)
    manifest = json.loads(manifest_bytes)
    for item in manifest["files"]:
        if "/" in item["name"] or item["name"] in ("", ".", "..", "MANIFEST.json"):
            raise ValueError("unsafe file name in model manifest")
        path = target / item["name"]
        if path.is_file() and path.stat().st_size == item["bytes"] and file_sha256(path) == item["sha256"]:
            continue
        partial = path.with_name(path.name + ".part")
        size, digest = store.download("models/%s/%s" % (release, item["name"]), partial)
        if size != item["bytes"] or digest != item["sha256"]:
            partial.unlink()
            raise ValueError("model file %s does not match its manifest" % item["name"])
        with open(partial, "rb") as stream:
            os.fsync(stream.fileno())
        os.replace(partial, path)
    (target / "MANIFEST.json").write_bytes(manifest_bytes)
    return target


def main():
    data_dir = os.environ["IDD_DATA_DIR"]
    store = BlobStore.from_env()
    release = os.environ.get("JUNIPER_MODEL", "sim-7b-v1")
    model_dir = fetch_model(store, data_dir, release)
    syncer.clean_staging(data_dir)
    adapters = syncer.sync_static(os.environ["JUNIPER_REGISTRY_URL"], store, data_dir)
    os.environ["JUNIPER_FETCH_ADAPTER"] = str(APP / ".idd-build/services/registry/syncer.py")
    os.environ["JUNIPER_MODEL_DIR"] = str(model_dir)
    os.environ["JUNIPER_MODEL_VERSION"] = release.rpartition("-")[2]
    os.environ["JUNIPER_STATIC_ADAPTERS"] = ";".join(
        "%s=%s=%s" % (a["name"], a["release"], a["path"]) for a in adapters)
    binary = APP / ".idd-build" / "bin" / "engine"
    sys.stderr.write("node-engine: %d static adapters ready, starting %s\n" % (len(adapters), binary))
    sys.stderr.flush()
    os.execv(str(binary), [str(binary)])


if __name__ == "__main__":
    main()
