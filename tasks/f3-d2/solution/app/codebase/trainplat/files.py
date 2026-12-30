# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Where the platform keeps its files, and file operations that survive a loss of power once they return."""
from __future__ import annotations

import os
from pathlib import Path

CHUNK = 1 << 20


def data_dir() -> Path:
    return Path(os.environ.get("IDD_DATA_DIR", "/data"))


def ckpt_root() -> Path:
    return Path(os.environ.get("IDD_CKPT_ROOT", str(data_dir() / "ckpt")))


def tmp_dir() -> Path:
    return Path(os.environ.get("IDD_TMP_DIR", "/tmp"))


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def make_dirs(path: Path) -> None:
    """Create a directory and its missing parents. The entry that names it is flushed even when it was there
    already: whoever created it may have died before the flush."""
    if not path.parent.is_dir():
        make_dirs(path.parent)
    path.mkdir(exist_ok=True)
    sync_dir(path.parent)


def write_new(path: Path, payload: bytes) -> None:
    """Write a new file and flush its bytes; its name is durable once the directory is flushed too."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(fd, view[:CHUNK])
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)


def replace(path: Path, payload: bytes) -> None:
    """Give a file new contents. Whatever interrupts this, the file has its old contents or all of the new."""
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.unlink(missing_ok=True)
    try:
        write_new(temporary, payload)
        os.rename(temporary, path)
    except OSError:
        temporary.unlink(missing_ok=True)
        raise
    sync_dir(path.parent)
