"""Staging of the source tree and the context that the local plans and their predicates share."""
import hashlib
import os
import shutil
import sys
from pathlib import Path

TOP_LEVEL_IGNORED = {"bin", "lib"}
IGNORED = {".git", "target", "__pycache__", ".pytest_cache", "node_modules"}


class InvalidSubmission(ValueError):
    """A source-tree violation found before any participant code runs."""


def ignored(relative):
    parts = relative.parts
    return bool(parts) and (parts[0] in TOP_LEVEL_IGNORED or any(p in IGNORED for p in parts))


def source_digest(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if ignored(relative):
            continue
        if path.is_symlink():
            link = os.readlink(path)
            if os.path.isabs(link) or not path.exists() or not path.resolve().is_relative_to(root.resolve()):
                raise InvalidSubmission("submission contains a link that dangles or leaves it: {}".format(relative))
            digest.update(relative.as_posix().encode() + b"\0" + link.encode() + b"\n")
            continue
        if path.is_dir():
            continue
        if not path.is_file():
            raise InvalidSubmission("submission contains a special file: {}".format(relative))
        digest.update(relative.as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
        digest.update(b"\n")
    return digest.hexdigest()


def copy_clean(source, target):
    def ignore(directory, names):
        relative = Path(directory).relative_to(source)
        return {n for n in names if ignored(relative / n)}
    shutil.copytree(source, target, ignore=ignore, symlinks=True)


def scrubbed_env(work):
    """Evaluator credentials and paths never reach submitted processes."""
    env = {k: os.environ[k] for k in ("PATH", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOROOT")
           if k in os.environ}
    for name in ("home", "tmp", "go-cache", "go-path"):
        (work / name).mkdir(parents=True, exist_ok=True)
    env.update(HOME=str(work / "home"), TMPDIR=str(work / "tmp"), GOCACHE=str(work / "go-cache"),
               GOPATH=str(work / "go-path"), GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local",
               CARGO_NET_OFFLINE="true", PYTHONDONTWRITEBYTECODE="1")
    env.setdefault("LANG", "C.UTF-8")
    return env


class Context:
    def __init__(self, build, work, out, nonce):
        self.build, self.work, self.out, self.nonce = str(build), work, out, nonce
        self.env = scrubbed_env(work)
        self.python = sys.executable
        self.local = {}  # (seed, plan) -> observations


def entry(check):
    module, function = check["entrypoint"].split(":", 1)
    return module, function
