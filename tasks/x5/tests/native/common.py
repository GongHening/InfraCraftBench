"""Verifier primitives shared by the X5 checkers. Standard library only.

Incomplete means the evidence cannot decide a predicate (INCONCLUSIVE); Violation means the submission
demonstrably broke it (FAIL). Never use bare assert for predicates: python -O would remove it.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import signal
import subprocess
from pathlib import Path

NS = 1_000_000_000
MS = 1_000_000
REGIONS = ("east", "west")
OBSERVATION_TOLERANCE_NS = 100 * MS
DECIMAL = re.compile(r"(0|[1-9][0-9]*)")
SIGNED_DECIMAL = re.compile(r"(0|-?[1-9][0-9]*)")
IGNORED_SOURCE_PARTS = {".git", ".twl-build", "__pycache__", "node_modules", ".pytest_cache"}


class Incomplete(Exception):
    """Evidence is missing, unbound or insufficient: the predicate is undecided."""


class Violation(AssertionError):
    """The submission violated the predicate."""


def require(condition, message: str) -> None:
    if not condition:
        raise Violation(message)


def need(value, key: str):
    if not isinstance(value, dict) or key not in value:
        raise Incomplete("missing raw evidence field: " + key)
    return value[key]


def rows(value, key: str, minimum: int = 1) -> list:
    result = need(value, key)
    if not isinstance(result, list) or len(result) < minimum:
        raise Incomplete("insufficient raw observations: %s (need at least %d)" % (key, minimum))
    return result


def coverage(condition, message: str) -> None:
    """A coverage shortfall is not a participant failure unless a deadline made it one."""
    if not condition:
        raise Incomplete("coverage: " + message)


def other(region: str) -> str:
    return "west" if region == "east" else "east"


def decimal(text, signed: bool = False) -> int:
    pattern = SIGNED_DECIMAL if signed else DECIMAL
    if not isinstance(text, str) or not pattern.fullmatch(text):
        raise Violation("not a canonical decimal string: %r" % (text,))
    return int(text)


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def percentile(values, fraction: float) -> float:
    """Nearest-rank percentile."""
    ordered = sorted(values)
    if not ordered:
        raise Incomplete("percentile of no observations")
    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


def verdict(states) -> str:
    states = list(states)
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


class InvalidSubmission(ValueError):
    """The source tree itself is invalid (symlink or special file): a confirmed submission failure."""


def source_digest(root: Path) -> str:
    """Digest of the clean source tree. Rejects special files and links that leave the tree or dangle."""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED_SOURCE_PARTS for part in relative.parts):
            continue
        if path.is_symlink():
            if not path.exists() or not path.resolve().is_relative_to(root.resolve()):
                raise InvalidSubmission("source symlink: " + relative.as_posix())
            link = b"%s -> %s" % (os.fsencode(relative), os.fsencode(os.readlink(path)))
            digest.update(len(link).to_bytes(8, "little") + link)
            continue
        if path.is_dir():
            continue
        if not path.is_file():
            raise InvalidSubmission("source special file: " + relative.as_posix())
        name = relative.as_posix().encode()
        digest.update(len(name).to_bytes(8, "little") + name + bytes.fromhex(sha_file(path)))
    return digest.hexdigest()


def tree_digest(root: Path, ignore=("__pycache__",)) -> str:
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in ignore for part in relative.parts) or path.suffix == ".pyc":
            continue
        if path.is_symlink():
            raise ValueError("symlink in evaluator tree: " + relative.as_posix())
        if path.is_file():
            name = relative.as_posix().encode()
            digest.update(len(name).to_bytes(8, "little") + name + bytes.fromhex(sha_file(path)))
    return digest.hexdigest()


def scrubbed_environment(work: Path, extra: dict | None = None) -> dict:
    """Environment for submitted processes: no evaluator variables, offline toolchains, private HOME and TMPDIR."""
    keep = ("PATH", "LANG", "LC_ALL", "GOROOT")
    env = {key: os.environ[key] for key in keep if key in os.environ}
    for name in ("home", "tmp", "go-cache", "go-path"):
        (work / name).mkdir(parents=True, exist_ok=True)
    env.update(HOME=str(work / "home"), TMPDIR=str(work / "tmp"), GOCACHE=str(work / "go-cache"),
               GOPATH=str(work / "go-path"), GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local",
               GOFLAGS="-mod=mod", npm_config_offline="true", PYTHONDONTWRITEBYTECODE="1",
               LANG=env.get("LANG", "C.UTF-8"))
    if extra:
        env.update(extra)
    return env


def run_logged(argv, cwd: Path, env: dict, log: Path, timeout: float) -> int:
    """Run a submitted command, distinguishing a watchdog timeout from an actual exit code."""
    with log.open("wb") as stream:
        process = subprocess.Popen(argv, cwd=str(cwd), env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            kill_group(process)
            raise Incomplete("command watchdog expired: %s" % argv[0])
        finally:
            if process.poll() is None:
                kill_group(process)


def kill_group(process) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass


def run_capture(argv, cwd: Path, env: dict, timeout: float, stdin: bytes | None = None):
    """Capture (exit code, stdout, stderr, elapsed seconds) of a completed command."""
    import time
    started = time.monotonic()
    process = subprocess.Popen(argv, cwd=str(cwd), env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, start_new_session=True)
    try:
        out, err = process.communicate(stdin, timeout=timeout)
        return process.returncode, out, err, time.monotonic() - started
    except subprocess.TimeoutExpired:
        kill_group(process)
        raise Incomplete("capture watchdog expired: %s" % argv[0])
