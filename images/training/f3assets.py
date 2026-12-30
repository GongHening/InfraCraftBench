"""Evaluator-owned assets of the F3 development runtime: what they are and how they are identified.

The runtime directory holds

    bin/proot, bin/idfs      path namespace and fault volume (sandbox.py)
    venv/                    the frozen interpreter with torch, numpy and safetensors
    wheels/                  the wheels the venv was installed from

There is no container image on a host without root, so the lock's `image_digest` is the digest of
the interpreter tree itself: every regular file below the venv and below the interpreter
installation it points to, by relative path and content. The driver recomputes it before a run.
"""
from __future__ import annotations

import base64
import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import zipfile

DISTRIBUTIONS = ("torch", "numpy", "safetensors")
X86_64_V3 = ("avx", "avx2", "bmi1", "bmi2", "f16c", "fma", "abm", "movbe", "xsave")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def interpreter(runtime: Path) -> Path:
    return runtime / "venv/bin/python"


def tree_digest(roots: list[tuple[str, Path]]) -> str:
    """Digest of regular files and symlinks below the roots; bytecode caches are not part of it."""
    digest = hashlib.sha256()
    for label, root in roots:
        for path in sorted(root.rglob("*")):
            if "__pycache__" in path.parts:
                continue
            name = (label + "/" + path.relative_to(root).as_posix()).encode()
            if path.is_symlink():
                payload = b"link:" + os.readlink(path).encode()
            elif path.is_file():
                payload = b"file:" + bytes.fromhex(sha256_file(path))
            else:
                continue
            digest.update(len(name).to_bytes(8, "little") + name + len(payload).to_bytes(8, "little") + payload)
    return digest.hexdigest()


def image_digest(runtime: Path) -> str:
    venv = runtime / "venv"
    installation = interpreter(runtime).resolve().parent.parent
    return "sha256:" + tree_digest([("venv", venv), ("python", installation)])


def cpu_is_x86_64_v3() -> bool:
    try:
        flags = next(line for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("flags"))
    except (OSError, StopIteration):
        return False
    return set(X86_64_V3) <= set(flags.split(":", 1)[1].split())


def installed_wheels(runtime: Path) -> dict[str, str | None]:
    """For each distribution, the digest of the wheel whose RECORD matches every installed file."""
    site = next((runtime / "venv/lib").glob("python*/site-packages"))
    result: dict[str, str | None] = {}
    for name in DISTRIBUTIONS:
        result[name] = None
        for wheel in sorted((runtime / "wheels").glob(f"{name}-*.whl")):
            with zipfile.ZipFile(wheel) as archive:
                record = next(n for n in archive.namelist() if n.endswith(".dist-info/RECORD"))
                rows = list(csv.reader(archive.read(record).decode().splitlines()))
            for path, digest, _size in rows:
                if not digest or path.endswith(".dist-info/RECORD"):
                    continue
                target = site / path
                algorithm, expected = digest.split("=", 1)
                if not target.is_file():
                    break
                actual = base64.urlsafe_b64encode(hashlib.new(algorithm, target.read_bytes()).digest()).rstrip(b"=")
                if actual.decode() != expected:
                    break
            else:
                result[name] = sha256_file(wheel)
                break
    return result


def versions(runtime: Path) -> dict[str, str]:
    code = ("import importlib.metadata as m, json, platform; print(json.dumps({'python_version': "
            "platform.python_version(), **{n + '_version': m.version(n) for n in ('torch', 'numpy', 'safetensors')}}))")
    done = subprocess.run([str(interpreter(runtime)), "-I", "-c", code], capture_output=True, text=True, timeout=300)
    if done.returncode != 0:
        raise RuntimeError("frozen interpreter cannot report its versions: " + done.stderr[-300:])
    return json.loads(done.stdout)


def make_lock(runtime: Path, corpus: Path) -> dict:
    """The f3-runtime-v1 lock of this runtime directory and corpus; raises when either is unusable."""
    if not cpu_is_x86_64_v3():
        raise RuntimeError("host CPU is not x86-64-v3")
    wheels = installed_wheels(runtime)
    missing = [name for name, digest in wheels.items() if digest is None]
    if missing:
        raise RuntimeError("installed files do not match any wheel in wheels/: " + ", ".join(missing))
    manifest = json.loads((corpus / "manifest.json").read_text())
    for name, digest in manifest["files"].items():
        if sha256_file(corpus / name) != digest:
            raise RuntimeError("corpus file does not match its manifest: " + name)
    return {"format": "f3-runtime-v1", **versions(runtime), "image_digest": image_digest(runtime),
            "wheel_sha256": wheels, "dataset_manifest_sha256": sha256_file(corpus / "manifest.json"),
            "cpu_isa": "x86-64-v3"}


def verify_lock(runtime: Path, corpus: Path, lock: dict) -> list[str]:
    """Differences between the lock and what is installed; empty when the lock describes this host."""
    problems = []
    if not cpu_is_x86_64_v3():
        problems.append("host CPU is not x86-64-v3")
    if lock.get("image_digest") != image_digest(runtime):
        problems.append("interpreter tree differs from the lock's image_digest")
    if lock.get("wheel_sha256") != installed_wheels(runtime):
        problems.append("installed distributions differ from the locked wheels")
    try:
        if lock.get("dataset_manifest_sha256") != sha256_file(corpus / "manifest.json"):
            problems.append("corpus manifest differs from the lock")
    except OSError as error:
        problems.append("corpus manifest unreadable: " + str(error))
    return problems
