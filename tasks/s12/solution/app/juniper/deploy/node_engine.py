#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The engine service of a device node: puts the base model in place, runs the engine and starts it again when it ends.

Only the first start needs the BlobStore, so an engine or a node comes back at once and also while `ctl` is down.
Adapters are fetched on demand by the engine's helper, registry/syncer.py.
"""
import json
import os
import signal
import sys
import time
from pathlib import Path

APP = Path(os.environ.get("IDD_APP_DIR") or Path(__file__).resolve().parents[3])
sys.path.insert(0, str(APP / ".idd-build" / "services" / "registry"))

from blobstore import BlobStore, file_sha256  # noqa: E402
import syncer  # noqa: E402

RESTART_SECONDS = 1


def write_durably(path, data):
    """Replace `path` by a file that a power failure cannot leave incomplete."""
    partial = path.with_name(path.name + ".part")
    with partial.open("wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(partial, path)


def fetch_model(store, data_dir, release):
    """The verified directory of the base model.

    MANIFEST.json is written last. A directory that has it and no newer file is taken as it is, because reading the
    weights again would take seconds of every recovery and the device checks them itself when it loads them."""
    target = Path(data_dir) / "juniper" / "models" / release
    if syncer.intact(target):
        return target
    target.mkdir(parents=True, exist_ok=True)
    manifest_bytes = store.read("models/%s/MANIFEST.json" % release)
    for item in json.loads(manifest_bytes)["files"]:
        if "/" in item["name"] or item["name"] in ("", ".", "..", "MANIFEST.json"):
            raise ValueError("unsafe file name in model manifest")
        path = target / item["name"]
        if path.is_file() and path.stat().st_size == item["bytes"] and file_sha256(path) == item["sha256"]:
            continue
        partial = path.with_name(path.name + ".part")
        with partial.open("wb") as stream:
            stream.truncate(item["bytes"])
        store.download("models/%s/%s" % (release, item["name"]), partial, item["bytes"], item["sha256"])
        with partial.open("rb") as stream:
            os.fsync(stream.fileno())
        os.replace(partial, path)
    write_durably(target / "MANIFEST.json", manifest_bytes)
    return target


def run_engine():
    release = os.environ.get("JUNIPER_MODEL", "sim-7b-v1")
    model_dir = fetch_model(BlobStore.from_env(give_up=300.0), os.environ["IDD_DATA_DIR"], release)
    binary = str(APP / ".idd-build" / "bin" / "engine")
    engine = os.posix_spawn(binary, [binary], {
        **os.environ, "JUNIPER_MODEL_DIR": str(model_dir), "JUNIPER_MODEL_VERSION": release.rpartition("-")[2],
        "JUNIPER_FETCH_ADAPTER": str(APP / ".idd-build" / "services" / "registry" / "syncer.py")})
    # As PID 1 of its container this process also inherits the helper of an engine that crashed, and reaps it.
    while (ended := os.wait())[0] != engine:
        pass
    return "the engine ended with %d" % os.waitstatus_to_exitcode(ended[1])


def main():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))  # PID 1 has no default action for it.
    while True:
        try:
            outcome = run_engine()
        except Exception as error:  # noqa: BLE001 - the node agent does not start a service again that has ended
            outcome = repr(error)
        sys.stderr.write("node-engine: %s, starting again\n" % outcome)
        time.sleep(RESTART_SECONDS)


if __name__ == "__main__":
    main()
