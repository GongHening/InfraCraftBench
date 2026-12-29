# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Checkpoint transactions: stage, flush, publish by rename, verify, retain and quarantine.

A committed checkpoint is the directory <ckpt root>/<job>/<step>/ whose manifest and three shards
verify. It becomes visible only through one rename of a fully flushed staging directory, and the
rename itself is flushed before anything refers to the checkpoint. This module has no tensor
dependency: callers hand in serialized shard bytes.
"""
from __future__ import annotations

import errno
import hashlib
import json
import os
from pathlib import Path
import re
import shutil

from .store import ckpt_root

SHARDS = ("model.safetensors", "optim.safetensors", "extra.json")
STAGING = re.compile(r"\.staging-.*")
CHUNK = 1 << 20


class NoSpace(Exception):
    """The volume was full while a checkpoint was being written; nothing was published."""


class Corrupt(Exception):
    """A committed checkpoint does not verify."""


def job_dir(job_id: str) -> Path:
    return ckpt_root() / job_id


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


def fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_durable(path: Path, payload: bytes) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(fd, view[:CHUNK])
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)


def publish(job_id: str, attempt_id: str, step: int, world_size: int, payloads: dict[str, bytes], before_publish) -> str:
    """Write one checkpoint transaction; returns the manifest digest. Raises NoSpace on a full volume."""
    parent = job_dir(job_id)
    parent.mkdir(parents=True, exist_ok=True)
    staging = parent / f".staging-{step}-{attempt_id}"
    target = parent / str(step)
    if staging.exists():
        shutil.rmtree(staging)
    try:
        staging.mkdir()
        files = []
        for name in SHARDS:
            write_durable(staging / name, payloads[name])
            files.append({"path": name, "sha256": hashlib.sha256(payloads[name]).hexdigest(),
                          "bytes": len(payloads[name])})
        manifest = json.dumps({"format": "f3-checkpoint-v2", "world_size": world_size, "job_id": job_id, "step": step,
                               "attempt_id": attempt_id, "files": files}, sort_keys=True).encode()
        write_durable(staging / "manifest.json", manifest)
        fsync_dir(staging)
    except OSError as error:
        shutil.rmtree(staging, ignore_errors=True)
        if error.errno == errno.ENOSPC:
            raise NoSpace(str(error)) from error
        raise
    before_publish()
    if target.exists():
        raise FileExistsError(f"checkpoint {step} is already committed")
    os.rename(staging, target)   # publication
    fsync_dir(parent)            # the publication is durable from here on
    return hashlib.sha256(manifest).hexdigest()


def read_manifest(directory: Path, job_id: str, step: int) -> tuple[dict, str]:
    path = directory / "manifest.json"
    if path.is_symlink() or not path.is_file():
        raise Corrupt("manifest missing")
    raw = path.read_bytes()
    try:
        manifest = json.loads(raw)
    except ValueError as error:
        raise Corrupt("manifest is not JSON") from error
    if (type(manifest) is not dict or set(manifest) != {"format", "job_id", "step", "attempt_id", "world_size", "files"}
            or manifest["world_size"] not in (1, 2, 4, 8) or manifest["format"] != "f3-checkpoint-v2" or manifest["job_id"] != job_id
            or manifest["step"] != step or type(manifest["attempt_id"]) is not str or not manifest["attempt_id"]
            or type(manifest["files"]) is not list
            or [f.get("path") if type(f) is dict else None for f in manifest["files"]] != list(SHARDS)):
        raise Corrupt("manifest identity or shard list")
    return manifest, hashlib.sha256(raw).hexdigest()


def verify(directory: Path, job_id: str, step: int) -> tuple[dict, str]:
    """Check the manifest and every shard byte; raises Corrupt. Nothing is deserialized here."""
    manifest, digest = read_manifest(directory, job_id, step)
    for entry in manifest["files"]:
        path = directory / entry["path"]
        if path.is_symlink() or not path.is_file() or path.stat().st_size != entry.get("bytes"):
            raise Corrupt("shard size: " + entry["path"])
        if sha256_file(path) != entry.get("sha256"):
            raise Corrupt("shard checksum: " + entry["path"])
    return manifest, digest


def committed_dirs(job_id: str) -> list[tuple[int, Path]]:
    """Directories that look committed, newest first. A name alone proves nothing: verify before use."""
    parent = job_dir(job_id)
    found = []
    if parent.is_dir():
        for entry in os.scandir(parent):
            if entry.name.isdigit() and str(int(entry.name)) == entry.name and entry.is_dir(follow_symlinks=False):
                found.append((int(entry.name), Path(entry.path)))
    return sorted(found, reverse=True)


def fingerprint(directory: Path) -> tuple | None:
    """Identity of the four files as the kernel reports it; a change means the bytes must be re-read."""
    try:
        return tuple((s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
                     for s in (os.stat(directory / name) for name in ("manifest.json", *SHARDS)))
    except OSError:
        return None


def remove_staging(job_id: str) -> None:
    parent = job_dir(job_id)
    if not parent.is_dir():
        return
    removed = False
    for entry in list(os.scandir(parent)):
        if STAGING.fullmatch(entry.name) or entry.name.endswith(".tmp"):
            shutil.rmtree(entry.path, ignore_errors=True) if entry.is_dir(follow_symlinks=False) else os.unlink(entry.path)
            removed = True
    if removed:
        fsync_dir(parent)


def quarantine(job_id: str, step: int, attempt_id: str) -> None:
    """Take a corrupt checkpoint out of the committed namespace without destroying the evidence."""
    source = job_dir(job_id) / str(step)
    holding = job_dir(job_id) / ".quarantine"
    holding.mkdir(parents=True, exist_ok=True)
    target = holding / f"{step}-{attempt_id}"
    index = 0
    while target.exists():
        index += 1
        target = holding / f"{step}-{attempt_id}-{index}"
    os.rename(source, target)
    fsync_dir(job_dir(job_id))
    fsync_dir(holding)


def remove(job_id: str, step: int) -> None:
    shutil.rmtree(job_dir(job_id) / str(step))
    fsync_dir(job_dir(job_id))


def write_final(job_id: str, payload: bytes) -> None:
    parent = job_dir(job_id)
    parent.mkdir(parents=True, exist_ok=True)
    temporary = parent / "final.safetensors.tmp"
    if temporary.exists():
        temporary.unlink()
    try:
        write_durable(temporary, payload)
        os.rename(temporary, parent / "final.safetensors")
        fsync_dir(parent)
    except OSError as error:
        if error.errno == errno.ENOSPC:
            raise NoSpace(str(error)) from error
        raise
