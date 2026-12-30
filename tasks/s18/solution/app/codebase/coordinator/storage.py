# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checkpoints on the shared volume. Ranks publish them. They are validated and deleted here."""
from functools import wraps
import logging
from pathlib import Path
import re
import secrets
import shutil
import time

from osprey_format import shards
from osprey_format.common import Invalid, check, manifest_at, sync_directory
from osprey_format.legacy import Legacy

LOG = logging.getLogger("osprey.storage")
STEP = re.compile(r"step-(\d{8})")


def repeated(operation):
    """The volume can fail for a moment. Everything in this module can be done again from the start."""
    @wraps(operation)
    def run(*arguments):
        for pause in (0.1, 0.5, 2):
            try:
                return operation(*arguments)
            except OSError as error:
                LOG.warning("%s is tried again: %s", operation.__name__, error)
                time.sleep(pause)
        return operation(*arguments)
    return run


class JobDirectory:
    def __init__(self, root, job_id):
        self.path = Path(root) / job_id

    def step(self, step):
        return self.path / f"step-{step:08d}"

    @repeated
    def create(self):
        self.path.mkdir(parents=True, exist_ok=True)
        sync_directory(self.path.parent)

    @repeated
    def published(self):
        """The steps whose directory holds a manifest, in ascending order."""
        steps = [int(name[1]) for entry in self.path.iterdir() if (name := STEP.fullmatch(entry.name))]
        return sorted(step for step in steps if (self.step(step) / "manifest.json").exists())

    @repeated
    def validate(self, step):
        """Read the whole checkpoint. Raises Invalid with the code of the first failure."""
        directory = self.step(step)
        shards.inspect(directory, manifest_at(directory), detailed=False)

    @repeated
    def finish_commit(self, step):
        """Make a published checkpoint durable, whatever became of its writer. Returns the manifest."""
        directory = self.step(step)
        sync_directory(directory)
        manifest = manifest_at(directory)
        shards.metadata(directory, manifest)
        return manifest

    @repeated
    def transaction(self, step):
        try:
            return manifest_at(self.step(step)).get("transaction_id")
        except Invalid:
            return None

    @repeated
    def quarantine(self, step):
        """Move a rejected checkpoint out of the way of a new save of the same step, then delete it."""
        if self.step(step).exists():
            self.step(step).rename(self.path / f".quarantine-{step:08d}-{secrets.token_hex(4)}")
        sync_directory(self.path)
        for directory in self.path.glob(".quarantine-*"):
            self.remove(directory)

    @repeated
    def remove(self, directory):
        """Delete a checkpoint. A crash at any point must not leave a manifest that names a missing file."""
        if directory.exists():
            (directory / "manifest.json").unlink(missing_ok=True)
            sync_directory(directory)
            shutil.rmtree(directory)

    @repeated
    def sweep(self, keep):
        """Delete everything but the checkpoints of these steps. No rank of the job may be running."""
        kept = {self.step(step) for step in keep}
        for entry in list(self.path.iterdir()):
            if entry.is_dir() and entry not in kept:
                self.remove(entry)
            elif not entry.is_dir():
                entry.unlink()


@repeated
def validate_import(spec):
    """Validate the checkpoint that a job starts from and compare it with the job. Returns its step."""
    source = spec["init_from"]
    directory = Path(source["path"])
    manifest = manifest_at(directory)
    check(manifest.get("format") == source["format"], "invalid_manifest", "the manifest names another format")
    if source["format"] == "osprey-ckpt-v1":
        origin = Legacy(directory, manifest).meta
    else:
        _, origin = shards.metadata(directory, manifest)
        shards.verify_files(directory, manifest)
    for name in ("seed", "max_steps", "model"):
        check(origin.get(name) == spec[name], "job_state_invalid", f"the import has another {name}")
    check(manifest["step"] + 1 < spec["max_steps"], "job_state_invalid", "the import has no step left to train")
    return manifest["step"]
