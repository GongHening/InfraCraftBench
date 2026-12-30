# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What is true only while the platform runs on this node: who its supervisor and its runner are, and where the
runner answers. The runner of the controller node is the controller, that of a worker node is its agent.

It is kept in $IDD_TMP_DIR, where it disappears together with the processes when the node loses
power. Nothing here is needed to go on with a job.
"""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path

from . import files, processes


def run_dir() -> Path:
    path = files.tmp_dir() / "f3-runner"
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return path


def read(role: str) -> dict:
    """What the process in a role has written about itself; empty if there is nothing."""
    try:
        return json.loads((run_dir() / f"{role}.json").read_text())
    except (OSError, ValueError):
        return {}


def announce(role: str, **about) -> None:
    """Say that the calling process has a role, and what others need to know about it."""
    temporary = run_dir() / f".{role}.{os.getpid()}"
    with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as stream:
        json.dump({"process": processes.name_of(os.getpid()), **about}, stream)
    os.rename(temporary, run_dir() / f"{role}.json")


def withdraw(role: str) -> None:
    (run_dir() / f"{role}.json").unlink(missing_ok=True)


def take(role: str, *, wait: bool) -> bool:
    """Become the only process in a role, until this process ends. While another one has it, wait for its end or
    return False."""
    fd = os.open(run_dir() / f"{role}.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return False
    return True                      # the descriptor stays open on purpose; no child inherits it
