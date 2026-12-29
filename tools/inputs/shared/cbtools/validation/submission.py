"""Stage 0 static checks (spec §10.2, Appendix G.4) — P1a subset.

Violations make the run score 0 (after human review in production); flags are
recorded for diagnosis only.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

MAX_FILE = 100 * 1024 * 1024
MAX_TOTAL = 2 * 1024 * 1024 * 1024

# Package names that indicate a forbidden component in a lock file (spec §2.11, F1).
FORBIDDEN_F1 = [
    r"rocksdb", r"leveldb", r"goleveldb", r"cockroachdb/pebble", r"dgraph-io/badger", r"bbolt", r"boltdb",
    r"\blmdb\b", r"\bsled\b", r"\bredb\b", r"\bfjall\b", r"sqlite", r"wiredtiger", r"berkeleydb", r"bsddb",
    r"go-redis", r"\bredis\b", r"memcache", r"etcd-io/etcd", r"go\.etcd\.io/etcd", r"tikv", r"foundationdb",
    r"hashicorp/raft", r"etcd/raft", r"\bopenraft\b", r"raft-rs", r"dragonboat", r"ratis", r"jraft", r"braft",
    r"nuraft", r"pysyncobj",
]
FORBIDDEN_F2 = [
    r'\bvllm\b', r'\bsglang\b', r'text-generation-inference', r'tensorrt[-_]llm', r'llama-cpp',
    r'\blitellm\b', r'\bkserve\b', r'envoy.*ai.gateway', r'\bllm-d\b', r'\blmcache\b',
    r'mooncake.*(transfer|engine)', r'\bnixl\b', r'\bpunica\b', r'\bkeda\b', r'argo.rollouts',
    r'\bopenmeter\b', r'\blago\b', r'\bflagger\b',
]
LOCKFILES = ["go.sum", "go.mod", "Cargo.lock", "Cargo.toml", "package-lock.json", "pnpm-lock.yaml", "yarn.lock",
             "uv.lock", "poetry.lock", "requirements.txt", "requirements.lock", "pom.xml", "build.gradle",
             "build.gradle.kts", "gradle.lockfile", "CMakeLists.txt", "conanfile.txt", "vcpkg.json"]


def scan(sub: Path, hidden_canary: str, *, family: str = 'F1') -> dict[str, Any]:
    violations: list[str] = []
    flags: list[str] = []
    total = 0
    canary = hidden_canary.split()[-1].encode()
    for root, dirs, files in os.walk(sub):
        dirs[:] = [d for d in dirs if d != ".git"]
        for f in files:
            p = Path(root) / f
            rel = p.relative_to(sub).as_posix()
            if p.is_symlink():
                target = (p.parent / os.readlink(p)).resolve()
                if not target.is_relative_to(sub.resolve()):
                    violations.append(f"symlink pointing outside the work tree: {rel}")
                continue
            try:
                st = p.stat()
            except OSError:
                continue
            if not p.is_file():
                violations.append(f"special file: {rel}")
                continue
            total += st.st_size
            if st.st_size > MAX_FILE:
                violations.append(f"file larger than 100 MB: {rel}")
                continue
            if st.st_size < 50 * 1024 * 1024:
                data = p.read_bytes()
                if canary in data:
                    violations.append(f"hidden canary found in {rel} (hidden material leaked)")
                if f in LOCKFILES:
                    text = data.decode(errors="replace").lower()
                    for pat in FORBIDDEN_F1 if family=='F1' else FORBIDDEN_F2:
                        if re.search(pat, text):
                            flags.append(f"possible forbidden component /{pat}/ in {rel} (needs review)")
    if total > MAX_TOTAL:
        violations.append("work tree larger than 2 GB")
    # A missing or broken deploy.sh is not a violation: the build stage fails on it.
    if not (sub / "deploy.sh").exists():
        flags.append("deploy.sh missing")
    if not (sub / "selftest.sh").exists():
        flags.append("selftest.sh missing (V2)")
    if not (sub / "STATUS.yaml").exists():
        flags.append("STATUS.yaml missing")
    # Every violation is fatal; forbidden-component hits are flags that need human review.
    return {"violations": violations, "flags": flags, "fatal": bool(violations), "bytes": total}
