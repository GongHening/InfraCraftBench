"""Read a consistent file inventory from evaluator-only device data mounts."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat as statlib
import time


def fingerprint(entry):
    return [entry.st_dev, entry.st_ino, entry.st_mode, entry.st_size, entry.st_mtime_ns, entry.st_ctime_ns]


def verified_digest(stream, entry, cached):
    identity = fingerprint(entry)
    if cached is None or cached[0] != identity:
        digest = hashlib.sha256()
        while data := stream.read(1024 * 1024):
            digest.update(data)
        cached = [identity, digest.hexdigest()]
    if fingerprint(os.fstat(stream.fileno())) != identity:
        return None
    return cached


def read_file(directory, name, entry, cached):
    for _ in range(2):
        child = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(child, "rb") as stream:
            entry = os.fstat(stream.fileno())
            if not statlib.S_ISREG(entry.st_mode):
                return entry, None
            verified = verified_digest(stream, entry, cached)
            current = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if verified is not None and fingerprint(current) == verified[0]:
                return current, verified
            entry = current
            if not statlib.S_ISREG(entry.st_mode):
                break
    return entry, None


def volume_files(root, previous, current):
    nofollow = os.O_DIRECTORY | os.O_NOFOLLOW
    files = []
    visited = 0

    def walk(directory, relative):
        nonlocal visited
        with os.scandir(directory) as entries:
            names = sorted(entry.name for entry in entries)
        for name in names:
            visited += 1
            if visited > 10000:
                raise RuntimeError("trial volume exceeds the collector's file-count limit")
            path = relative + "/" + os.fsencode(name).decode(errors="replace")
            try:
                entry = os.stat(name, dir_fd=directory, follow_symlinks=False)
                if statlib.S_ISDIR(entry.st_mode):
                    child = os.open(name, nofollow, dir_fd=directory)
                    try:
                        walk(child, path)
                    finally:
                        os.close(child)
                elif statlib.S_ISREG(entry.st_mode):
                    hashed = None
                    if path.startswith("juniper/adapters/"):
                        identity = root.name + "/" + path
                        entry, verified = read_file(directory, name, entry, previous.get(identity))
                        if not statlib.S_ISREG(entry.st_mode):
                            continue
                        if verified is not None:
                            current[identity] = verified
                            hashed = verified[1]
                    files.append({"path": path, "bytes": entry.st_size, "sha256": hashed})
            except (FileNotFoundError, NotADirectoryError):
                continue

    directory = os.open(root, nofollow)
    try:
        try:
            juniper = os.open("juniper", nofollow, dir_fd=directory)
        except (FileNotFoundError, NotADirectoryError):
            return files
        try:
            walk(juniper, "juniper")
        finally:
            os.close(juniper)
    finally:
        os.close(directory)
    return files


def main():
    directory = Path("/tmp/volume-fingerprints")
    directory.mkdir(exist_ok=True, mode=0o700)
    cache_file = directory / "current.json"
    with (directory / "snapshot.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous = json.loads(cache_file.read_text()) if cache_file.is_file() else {}
        current, results = {}, {}
        for entry in sorted(Path("/volumes").iterdir()):
            started = time.monotonic_ns()
            files = volume_files(entry, previous, current)
            results[entry.name] = {"started_ns": started, "ended_ns": time.monotonic_ns(), "files": files}
        temporary = directory / "next.json"
        temporary.write_text(json.dumps(current, separators=(",", ":")))
        temporary.replace(cache_file)
    print(json.dumps(results, separators=(",", ":"), ensure_ascii=False))


if __name__ == "__main__":
    main()
