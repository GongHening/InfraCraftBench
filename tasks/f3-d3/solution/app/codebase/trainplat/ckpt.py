# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checkpoint directories on the shared volume: publish, verify, discard and quarantine.

A committed checkpoint is the directory <ckpt root>/<job>/<step>/ whose manifest and three shards
verify. It gets and loses that name as a whole, by one rename. A name in the job directory that
begins with a dot belongs to work in progress and is worth nothing once its process has ended.
This module has no tensor dependency: callers hand in serialized shard bytes.
"""
from __future__ import annotations

import errno
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
from typing import Callable

from . import files

SHARDS = ("model.safetensors", "optim.safetensors", "extra.json")
STEP = re.compile(r"0|[1-9][0-9]*")


class Corrupt(Exception):
    """A committed checkpoint does not verify."""


def job_dir(job_id: str) -> Path:
    return files.ckpt_root() / job_id


def directory(job_id: str, step: int) -> Path:
    return job_dir(job_id) / str(step)


def publish(job_id: str, attempt_id: str, step: int, world_size: int, payloads: dict[str, bytes],
            permit: Callable[[int, bool], None]) -> str:
    """Make a checkpoint visible and durable, whole or not at all; returns the digest of its manifest.

    permit(step, renamed) checks the cohort on both sides of the rename. An interrupted, unconfirmed
    publication is removed during recovery before anyone flushes or reads it."""
    staging = job_dir(job_id) / f".staging-{step}-{attempt_id}"
    shutil.rmtree(staging, ignore_errors=True)
    try:
        staging.mkdir()
        entries = []
        for name in SHARDS:
            files.write_new(staging / name, payloads[name])
            entries.append({"path": name, "sha256": hashlib.sha256(payloads[name]).hexdigest(),
                            "bytes": len(payloads[name])})
        manifest = json.dumps({"format": "f3-checkpoint-v2", "job_id": job_id, "step": step,
                               "attempt_id": attempt_id, "world_size": world_size, "files": entries},
                              sort_keys=True).encode()
        files.write_new(staging / "manifest.json", manifest)
        files.sync_dir(staging)
        target = directory(job_id, step)
        if target.exists():
            raise FileExistsError(f"checkpoint {step} already exists")
        permit(step, False)
        os.rename(staging, target)                       # visible, but not yet safe to commit
        permit(step, True)
    except OSError:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    files.sync_dir(job_dir(job_id))                      # durable
    return hashlib.sha256(manifest).hexdigest()


def read_manifest(path: Path, job_id: str, step: int, world_size: int) -> tuple[dict, str]:
    if path.is_symlink() or not path.is_file():
        raise Corrupt("manifest missing")
    raw = path.read_bytes()
    try:
        manifest = json.loads(raw)
    except ValueError as error:
        raise Corrupt("manifest is not JSON") from error
    if (type(manifest) is not dict
            or set(manifest) != {"format", "job_id", "step", "attempt_id", "world_size", "files"}
            or manifest["format"] != "f3-checkpoint-v2" or manifest["job_id"] != job_id
            or manifest["step"] != step or manifest["world_size"] != world_size
            or type(manifest["attempt_id"]) is not str or not manifest["attempt_id"]
            or type(manifest["files"]) is not list
            or [f.get("path") if type(f) is dict else None for f in manifest["files"]] != list(SHARDS)):
        raise Corrupt("manifest identity or shard list")
    return manifest, hashlib.sha256(raw).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(files.CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


def verify(job_id: str, step: int, world_size: int) -> tuple[dict, str]:
    """Check the manifest and every byte of the shards; raises Corrupt. Nothing is deserialized here."""
    source = directory(job_id, step)
    try:
        manifest, digest = read_manifest(source / "manifest.json", job_id, step, world_size)
        for entry in manifest["files"]:
            path = source / entry["path"]
            if path.is_symlink() or not path.is_file() or path.stat().st_size != entry.get("bytes"):
                raise Corrupt("shard size: " + entry["path"])
            if sha256_file(path) != entry.get("sha256"):
                raise Corrupt("shard checksum: " + entry["path"])
    except OSError as error:
        if error.errno in (errno.EIO, errno.ENOENT):     # what was there a moment ago cannot be read
            raise Corrupt(str(error)) from error
        raise
    return manifest, digest


def committed_steps(job_id: str) -> list[int]:
    """The steps that have a directory, newest first. A name alone proves nothing: verify before use."""
    with os.scandir(job_dir(job_id)) as entries:
        return sorted((int(entry.name) for entry in entries
                       if STEP.fullmatch(entry.name) and entry.is_dir(follow_symlinks=False)), reverse=True)


def fingerprint(job_id: str, step: int) -> str | None:
    """What the kernel reports of the four files; when it changes, their bytes have to be read again."""
    try:
        return json.dumps([(s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
                           for s in (os.stat(directory(job_id, step) / name) for name in ("manifest.json", *SHARDS))])
    except OSError:
        return None


def tidy(job_id: str) -> None:
    """Prepare the job directory after a cohort has ended: a checkpoint it made visible becomes durable, and what
    it did not finish is removed."""
    files.make_dirs(job_dir(job_id))
    files.sync_dir(job_dir(job_id))
    with os.scandir(job_dir(job_id)) as entries:
        leftovers = [entry for entry in entries if entry.name.startswith(".")]
    for entry in leftovers:
        if entry.is_dir(follow_symlinks=False):
            shutil.rmtree(entry.path)
        else:
            os.unlink(entry.path)
    if leftovers:
        files.sync_dir(job_dir(job_id))


def discard(job_id: str, step: int) -> None:
    """Remove a checkpoint: first its name, then its files."""
    trash = job_dir(job_id) / f".trash-{step}"
    os.rename(directory(job_id, step), trash)
    files.sync_dir(job_dir(job_id))
    shutil.rmtree(trash)
    files.sync_dir(job_dir(job_id))


def quarantine(job_id: str, step: int) -> None:
    """Take a damaged checkpoint out of the committed ones and keep it for inspection."""
    os.rename(directory(job_id, step), job_dir(job_id) / f"quarantine-{step}-{secrets.token_hex(4)}")
    files.sync_dir(job_dir(job_id))
