"""Checks executed by the grader itself: immutable files and the sandboxed offline SDK build.

Submitted scripts run only in subprocesses of a copied tree, with a scrubbed environment, a
timeout and process-group kill. The grader never imports submission code.
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import time
from pathlib import Path

from common import HERE, IGNORED_SOURCE_PARTS, Incomplete, InfraError, NS, load_json, need, require, sha_file

TOOLS = ("bash", "make", "cc", "ar", "python3", "node", "tsc", "go")
TESTEES = {lang: Path(".quarry-build/sdk") / lang / "sdk-testee" for lang in ("python", "typescript", "go")}
BUILD_TIMEOUT_S = 2700


def immutable_files(rt, seed):
    lock_path = HERE / "immutable.json"
    if not lock_path.is_file():
        raise RuntimeError("grading/immutable.json is missing: the evaluator lock was not generated")
    entries = load_json(lock_path)["participant_files"]
    require(entries, "empty immutable lock")
    changed = []
    for relative, expected in sorted(entries.items()):
        path = rt.submission / relative
        if path.is_symlink() or not path.is_file() or sha_file(path) != expected:
            changed.append(relative)
    require(not changed, "immutable files changed or missing: %s" % ", ".join(changed[:6]))
    return {"files": len(entries)}


def child_environment(work):
    keep = ("PATH", "LANG", "LC_ALL", "JAVA_HOME", "RUSTUP_HOME", "CARGO_HOME", "LD_LIBRARY_PATH", "NODE_PATH")
    env = {k: os.environ[k] for k in keep if k in os.environ}
    for name in ("home", "tmp", "go-cache", "go-path"):
        (work / name).mkdir(parents=True, exist_ok=True)
    env.update(HOME=str(work / "home"), TMPDIR=str(work / "tmp"), GOCACHE=str(work / "go-cache"), GOPATH=str(work / "go-path"),
               GOFLAGS="-mod=mod", GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local", CARGO_NET_OFFLINE="true",
               npm_config_offline="true", PYTHONDONTWRITEBYTECODE="1", LANG=env.get("LANG", "C.UTF-8"))
    return env


def command(argv, cwd, env, log, timeout):
    with log.open("wb") as stream:
        process = subprocess.Popen(argv, cwd=str(cwd), env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            return None
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass


def run_local_build(rt):
    """Copy the clean tree and run build.sh --target sdk. Records rt.local_build:
    {"state": "ok" | "failed" | "unavailable", "detail": ..., "testees": {...}}."""
    missing = [tool for tool in TOOLS if shutil.which(tool) is None]
    if missing:
        rt.local_build = {"state": "unavailable", "detail": "unprovisioned build toolchains: " + ", ".join(missing)}
        return
    work = rt.out / "work"
    clean = work / "submission"
    shutil.copytree(rt.submission, clean, ignore=shutil.ignore_patterns(*IGNORED_SOURCE_PARTS), symlinks=True)
    env = child_environment(work)
    started = time.monotonic()
    code = command(["bash", "build.sh", "--target", "sdk"], clean, env, rt.out / "build-sdk.log", BUILD_TIMEOUT_S)
    elapsed = time.monotonic() - started
    detail = {"exit_code": code, "seconds": round(elapsed, 1), "log": "build-sdk.log"}
    problems = []
    manifest_path = clean / ".quarry-build" / "manifest.json"
    if code is None:
        rt.local_build = {"state": "unavailable", "detail": dict(detail, reason="SDK build watchdog expired")}
        return
    if code != 0:
        problems.append("build.sh --target sdk exited %d" % code)
    elif not manifest_path.is_file():
        problems.append(".quarry-build/manifest.json missing")
    else:
        try:
            manifest = json.loads(manifest_path.read_text())
            artifacts = manifest["artifacts"]
        except (ValueError, KeyError, TypeError):
            artifacts = None
            problems.append("manifest.json is malformed")
        for relative, digest in (artifacts or {}).items():
            path = clean / ".quarry-build" / relative
            if path.is_symlink() or not path.is_file() or sha_file(path) != digest:
                problems.append("manifest entry %s missing or different" % relative)
        for lang, relative in TESTEES.items():
            path = clean / relative
            if not path.is_file() or not os.access(path, os.X_OK):
                problems.append("testee for %s missing" % lang)
            elif artifacts is not None and str(relative.relative_to(".quarry-build")) not in artifacts:
                problems.append("testee for %s not listed in the manifest" % lang)
    if problems:
        rt.local_build = {"state": "failed", "detail": dict(detail, problems=problems[:10])}
        return
    rt.local_build = {"state": "ok", "detail": detail}
    rt.testees = {lang: clean / relative for lang, relative in TESTEES.items()}
    rt.child_env = env


def offline_build(rt, seed):
    local = rt.local_build or {"state": "unavailable", "detail": "not run"}
    if local["state"] == "failed":
        raise AssertionError("offline SDK build failed: %s" % local["detail"])
    if local["state"] != "ok":
        raise Incomplete(str(local["detail"]))
    if rt.evidence is None:
        raise Incomplete("driver build record unavailable: " + str(rt.driver_state))
    build = rt.evidence.environment.get("build")
    need(isinstance(build, dict), "driver did not record the full build")
    rt.evidence.artifact(build["log"])
    need(not build.get("timed_out") and not build.get("timeout_expired"), "full build watchdog expired")
    require(build.get("exit_code") == 0, "full offline build exited %s" % build.get("exit_code"))
    need(type(build.get("duration_ns")) is int and build["duration_ns"] > 0, "invalid full build duration")
    manifest = rt.evidence.json(build["manifest"])
    artifacts = manifest.get("artifacts") or {}
    for image in ("images/quarry-v1.tar", "images/quarry-v2.tar"):
        require(image in artifacts, "full build did not produce " + image)
    if artifacts.get("images/quarry-v1.tar") == artifacts.get("images/quarry-v2.tar"):
        raise AssertionError("version 1 and version 2 image archives are identical")
    if not build.get("network_denied"):
        raise InfraError("driver could not attest that the build ran without network")
    return {"sdk_build_s": local["detail"]["seconds"], "full_build_s": build["duration_ns"] / NS, "build_s": build["duration_ns"] / NS}
