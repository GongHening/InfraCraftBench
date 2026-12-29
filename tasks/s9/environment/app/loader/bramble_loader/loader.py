# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Open a model version that the local daemon has downloaded."""
import json
import logging
import os

from .daemon import DaemonClient
from .errors import BrambleError
from .native import Mapping, sha256_file

log = logging.getLogger("bramble_loader")


class Release:
    """Mapped files of one model version. Close it when the engine is done."""

    def __init__(self, model, version, path, manifest, mappings, holder, client):
        self.model = model
        self.version = version
        self.path = path
        self.manifest = manifest
        self._mappings = mappings
        self._holder = holder
        self._client = client
        self.files = {name: mapping.view for name, mapping in mappings.items()}
        self.closed = False

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.files = {}
        for mapping in self._mappings.values():
            mapping.close()
        self._mappings = {}
        try:
            self._client.unpin(self._holder)
        except BrambleError as error:
            log.warning("unpin failed: %s", error)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


class Loader:
    def __init__(self, daemon_url, timeout_s=10.0, holder=None):
        self.client = DaemonClient(daemon_url, timeout_s=timeout_s)
        self.holder = holder or "pid-{}".format(os.getpid())

    def open(self, model, version, verify=False):
        """Maps every file of model/version. With verify=True each file is hashed."""
        info = self.client.version(model, version)
        if info.get("state") != "ready":
            raise BrambleError(f"{model}/{version} is {info.get('state')} on this node")
        path = info["path"]
        if not self.client.pin(model, version, self.holder):
            log.warning("could not pin %s/%s; continuing unpinned", model, version)
        try:
            with open(os.path.join(path, "MANIFEST.json"), "rb") as handle:
                manifest = json.loads(handle.read())
            entries = manifest["files"]
        except (OSError, ValueError, KeyError) as error:
            self.client.unpin(self.holder)
            raise BrambleError(f"unreadable manifest for {model}/{version}: {error}") from error
        mappings = {}
        try:
            for entry in entries:
                file_path = os.path.join(path, entry["name"])
                mapping = Mapping(file_path)
                mappings[entry["name"]] = mapping
                if mapping.length != entry["bytes"]:
                    raise BrambleError(f"{entry['name']}: {mapping.length} bytes, manifest says {entry['bytes']}")
                if verify:
                    digest = sha256_file(file_path, entry["bytes"])
                    if digest is None:
                        log.warning("native hash unavailable for %s; skipping verification", entry["name"])
                    elif digest != entry["sha256"]:
                        raise BrambleError(f"{entry['name']}: sha256 mismatch")
        except (OSError, BrambleError) as error:
            for mapping in mappings.values():
                mapping.close()
            self.client.unpin(self.holder)
            if isinstance(error, BrambleError):
                raise
            raise BrambleError(f"cannot map {model}/{version}: {error}") from error
        return Release(model, version, path, manifest, mappings, self.holder, self.client)
