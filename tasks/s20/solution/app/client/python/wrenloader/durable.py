# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Durable JSON files that a crash cannot tear."""
import os

from .dataplan import canonical


def save(path, value):
    """Replace the file by `value`. A crash at any moment leaves the old or the new content, never a part of it."""
    pending = path.with_name(path.name + ".tmp")
    with pending.open("wb") as stream:
        stream.write(canonical(value))
        stream.flush()
        os.fsync(stream.fileno())
    pending.replace(path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
