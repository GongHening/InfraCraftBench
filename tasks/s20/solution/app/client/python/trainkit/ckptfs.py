# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checkpoint directory layout, validation, publication and retention (torch-free)."""
from __future__ import annotations

from collections.abc import Collection
import hashlib
import json
import os
from pathlib import Path
import re
import shutil

FORMAT = "s20-checkpoint-v1"
FILES = ("model.safetensors", "optim.safetensors", "extra.json")


def job_dir(root: str | Path, job_name: str) -> Path:
    return Path(root) / job_name


def fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_file(path: Path) -> None:
    with open(path, "rb") as stream:
        os.fsync(stream.fileno())


def valid(directory: Path, job: str | None = None) -> dict | None:
    """Returns the manifest of an undamaged checkpoint of `job` (of any job when None), else None.

    An I/O error is no damage. It is raised, because a checkpoint that cannot be read right now must be neither
    skipped nor deleted.
    """
    try:
        manifest = json.loads((directory / "manifest.json").read_bytes())
        listed = {entry["path"]: (entry["bytes"], entry["sha256"]) for entry in manifest["files"]}
        if (manifest["format"] != FORMAT or type(manifest["step"]) is not int
                or type(manifest["world_size"]) is not int or manifest["world_size"] not in (1, 2, 4, 8)
                or type(manifest["attempt_id"]) is not str
                or len(manifest["files"]) != len(FILES) or set(listed) != set(FILES)):
            return None
        if str(manifest["step"]) != directory.name or job not in (None, manifest["job"]):
            return None
        for name, identity in listed.items():
            data = (directory / name).read_bytes()
            if (len(data), hashlib.sha256(data).hexdigest()) != identity:
                return None
            if name == "extra.json":
                # The manifest itself has no digest. Compare it to the writing ranks, even on a rescale.
                extra = json.loads(data)
                if (type(extra["world_size"]) is not int or extra["world_size"] != manifest["world_size"]
                        or not isinstance(extra["rank_states"], list)
                        or len(extra["rank_states"]) != manifest["world_size"]):
                    return None
        return manifest
    except (FileNotFoundError, NotADirectoryError, IsADirectoryError, ValueError, LookupError, TypeError):
        return None  # A damaged manifest can have any content.


def committed(root: Path) -> list[int]:
    """Steps of published checkpoint directories, ascending (not yet validated)."""
    if not root.is_dir():
        return []
    return sorted(int(p.name) for p in root.iterdir() if re.fullmatch("0|[1-9][0-9]*", p.name) and p.is_dir())


def latest_valid(root: Path, job: str | None = None) -> tuple[int, dict] | None:
    for step in reversed(committed(root)):
        manifest = valid(root / str(step), job)
        if manifest is not None:
            return step, manifest
    return None


def _discard(directory: Path) -> None:
    """Deletes a published directory. It loses its name first, so a crash cannot leave a half deleted checkpoint."""
    remains = directory.with_name(f".staging-discarded-{directory.name}")
    shutil.rmtree(remains, ignore_errors=True)
    os.rename(directory, remains)
    shutil.rmtree(remains, ignore_errors=True)  # The next retention takes what is left.


def publish(staging: Path, root: Path, step: int, manifest: dict) -> Path:
    """Writes the manifest last, flushes everything and renames into place."""
    (staging / "manifest.json").write_text(json.dumps(manifest, sort_keys=True))
    for name in (*FILES, "manifest.json"):
        fsync_file(staging / name)
    fsync_dir(staging)
    final = root / str(step)
    if final.exists():
        # The job went on from its newest undamaged checkpoint, so what a later step has already is damaged.
        _discard(final)
    os.rename(staging, final)
    fsync_dir(root)
    return final


def retain(root: Path, keep_last: int, job: str | None = None, trusted: Collection[int] = ()) -> list[int]:
    """Deletes all but the newest keep_last undamaged checkpoints, and staging directories. Returns the deleted steps.

    A damaged directory does not count, or it would displace a checkpoint that can still be restored. The steps in
    `trusted` are not read again: the caller has written or validated them itself.
    """
    kept, removed = 0, []
    for step in reversed(committed(root)):
        directory = root / str(step)
        if kept < keep_last and (step in trusted or valid(directory, job) is not None):
            kept += 1
        else:
            _discard(directory)
            removed.append(step)
    for stale in root.glob(".staging-*"):
        shutil.rmtree(stale, ignore_errors=True)
    return removed[::-1]
