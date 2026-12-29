# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checkpoint directory layout, validation, publication and retention (torch-free)."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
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


def valid(directory: Path) -> dict | None:
    """Returns the manifest when every listed file exists with its digest."""
    try:
        manifest = json.loads((directory / "manifest.json").read_text())
    except (OSError, ValueError):
        return None
    if manifest.get("format") != FORMAT or str(manifest.get("step")) != directory.name:
        return None
    names = sorted(entry.get("path") for entry in manifest.get("files", []))
    if names != sorted(FILES):
        return None
    for entry in manifest["files"]:
        path = directory / entry["path"]
        try:
            data = path.read_bytes()
        except OSError:
            return None
        if len(data) != entry["bytes"] or hashlib.sha256(data).hexdigest() != entry["sha256"]:
            return None
    return manifest


def committed(root: Path) -> list[int]:
    """Steps of published checkpoint directories, ascending (not yet validated)."""
    if not root.is_dir():
        return []
    return sorted(int(p.name) for p in root.iterdir() if p.is_dir() and p.name.isdigit())


def latest_valid(root: Path) -> tuple[int, dict] | None:
    for step in reversed(committed(root)):
        manifest = valid(root / str(step))
        if manifest is not None:
            return step, manifest
    return None


def publish(staging: Path, root: Path, step: int, manifest: dict) -> Path:
    """Writes the manifest last, flushes everything and renames into place."""
    (staging / "manifest.json").write_text(json.dumps(manifest, sort_keys=True))
    for name in (*FILES, "manifest.json"):
        fsync_file(staging / name)
    fsync_dir(staging)
    final = root / str(step)
    if final.exists():
        shutil.rmtree(final)
    os.rename(staging, final)
    fsync_dir(root)
    return final


def retain(root: Path, keep_last: int) -> list[int]:
    """Deletes all but the newest keep_last checkpoints and stale staging dirs."""
    steps = committed(root)
    removed = steps[:-keep_last] if keep_last > 0 else steps
    for step in removed:
        shutil.rmtree(root / str(step), ignore_errors=True)
    for stale in root.glob(".staging-*"):
        shutil.rmtree(stale, ignore_errors=True)
    return removed
