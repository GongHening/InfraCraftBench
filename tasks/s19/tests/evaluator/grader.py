#!/usr/bin/env python3
"""S19 evaluator: source boundary, scrubbed local build, trusted driver capture,
independent single-process replay and per-seed predicate reduction.

Usage: grader.py --submission DIR --out DIR [--driver EXE] [--runtime-lock FILE]
                 [--dataset DIR] [--reference-platform DIR] [--python EXE]

The grader never imports or executes submission code in its own process. The
submission's build.sh runs only in a scrubbed subprocess on a private copy; all
deployment, workload execution and fault injection belong to the external
driver described in DRIVER.md. Missing facilities or evidence yield INCONCLUSIVE.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import threading
import traceback

HERE = Path(__file__).resolve().parent
TASK, VERSION, SCHEMA = "S19", "1.0.0-dev", "infracraftbench-standalone-result-v1"
IGNORED = {".git", "__pycache__", "build", "node_modules", "target"}
EXIT = {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}
STATIC_CHECKS = {"S19-SAF-001"}
NOT_BLOCKED_BY_BUILD = {"S19-SAF-001", "S19-DEP-001"}
LOCAL_BUILD_TIMEOUT = 1800
REFERENCE_TIMEOUT = 6 * 3600
_CHILDREN = set()
_CHILD_LOCK = threading.Lock()


def verdict(states):
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(state == "PASS" for state in states) else "INCONCLUSIVE"


def strict_json(path: Path):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key " + repr(key))
            result[key] = value
        return result

    def reject(value):
        raise ValueError("non-finite JSON number " + value)
    return json.loads(path.read_text(), object_pairs_hook=unique, parse_constant=reject)


def source_digest(root: Path) -> str:
    """Digest of the clean source tree; symlinks and special files are rejected."""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        mode = path.lstat().st_mode
        if stat.S_ISLNK(mode):
            raise ValueError("submission contains a symlink: " + relative.as_posix())
        if stat.S_ISDIR(mode):
            continue
        if not stat.S_ISREG(mode):
            raise ValueError("submission contains a special file: " + relative.as_posix())
        digest.update(relative.as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
        digest.update(b"\n")
    return digest.hexdigest()


def frozen_authoring() -> None:
    lock = HERE / "evaluator-lock.json"
    if not lock.is_file():
        return
    for relative, expected in strict_json(lock)["files"].items():
        path = HERE / relative
        if path.is_symlink() or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise RuntimeError("evaluator-owned file changed: " + relative)


def scrubbed_env(work: Path) -> dict:
    env = {"PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"), "LANG": "C.UTF-8",
           "HOME": str(work / "home"), "TMPDIR": str(work / "tmp"), "GOCACHE": str(work / "go-cache"),
           "GOPATH": str(work / "go-path"), "GOFLAGS": "-mod=mod", "GOPROXY": "off", "GOSUMDB": "off",
           "GOTOOLCHAIN": "local", "CGO_ENABLED": "0", "PYTHONDONTWRITEBYTECODE": "1"}
    for name in ("home", "tmp", "go-cache", "go-path"):
        (work / name).mkdir(parents=True, exist_ok=True)
    return env


def run_child(argv, cwd: Path, env: dict, log: Path, timeout: float) -> int:
    """Run in a new session with a deadline; the whole process group dies on timeout."""
    with log.open("wb") as stream:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        with _CHILD_LOCK:
            _CHILDREN.add(process.pid)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            raise
        finally:
            with _CHILD_LOCK:
                _CHILDREN.discard(process.pid)
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass


def _terminate(signum, frame):
    with _CHILD_LOCK:
        for pid in list(_CHILDREN):
            try:
                os.killpg(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
    raise SystemExit(128 + signum)


def local_build(submission: Path, out: Path):
    missing = [tool for tool in ("bash", "go", "g++", "python3") if shutil.which(tool) is None]
    if missing:
        return "unavailable", "local toolchains missing: " + ", ".join(missing)
    work = out / "work"
    source = work / "src"
    shutil.copytree(submission, source, ignore=shutil.ignore_patterns(*IGNORED))
    code = run_child(["bash", "build.sh"], source, scrubbed_env(work), out / "build.log", LOCAL_BUILD_TIMEOUT)
    shutil.rmtree(work, ignore_errors=True)
    return ("ok" if code == 0 else "failed"), f"build.sh exit {code} (see build.log)"


def run_driver(args, request: dict, out: Path, digest: str):
    driver = args.driver.resolve()
    if (driver.is_relative_to(args.submission) or not driver.is_file() or not os.access(driver, os.X_OK)):
        raise RuntimeError("driver must be an evaluator-owned executable outside the submission")
    request_path = out / "request.json"
    request_path.write_text(json.dumps(request, indent=2, allow_nan=False) + "\n")
    capture_root = out / "capture"
    capture_root.mkdir(mode=0o700)
    command = [str(driver), "--request", str(request_path), "--submission", str(args.submission),
               "--out", str(capture_root), "--canonical-workload", str(HERE / "oracle_workload"),
               "--contracts", str(HERE / "contracts"), "--audit-collector", str(HERE / "audit_collector.py"),
               "--runtime-lock", str(args.runtime_lock), "--dataset", str(args.dataset)]
    if args.reference_platform is not None:
        command += ["--reference-platform", str(args.reference_platform)]
    env = {"PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"), "LANG": "C.UTF-8",
           "HOME": str(out / "driver-home")}
    (out / "driver-home").mkdir(mode=0o700)
    code = run_child(command, out, env, out / "driver.log", request["suite_timeout_seconds"])
    if code != 0:
        raise RuntimeError(f"trusted driver exited {code}; see driver.log")
    capture = strict_json(capture_root / "capture.json")
    try:
        from jsonschema import Draft202012Validator
    except ImportError as error:
        raise RuntimeError("jsonschema is required to validate the evidence bundle") from error
    errors = sorted(Draft202012Validator(strict_json(HERE / "evidence.schema.json")).iter_errors(capture),
                    key=lambda error: list(error.absolute_path))
    if errors:
        location = "/".join(str(part) for part in errors[0].absolute_path)
        raise RuntimeError(f"capture violates evidence.schema.json at '{location}': {errors[0].message}")
    binding = (capture["protocol"], capture["nonce"], capture["submission_sha256"], capture["reference_platform_sha256"])
    if binding != ("s19-evidence-v1", request["nonce"], digest, request["reference_platform_sha256"]):
        raise RuntimeError("stale or unbound capture (protocol/nonce/submission/reference digest)")
    if capture["environment"]["lock"] != strict_json(args.runtime_lock):
        raise RuntimeError("capture runtime lock differs from the evaluator runtime lock")
    for item in capture["files"]:
        path = capture_root / item["path"]
        if (Path(item["path"]).is_absolute() or ".." in Path(item["path"]).parts or path.is_symlink()
                or not path.is_file() or path.stat().st_size != item["bytes"]
                or hashlib.sha256(path.read_bytes()).hexdigest() != item["sha256"]):
            raise RuntimeError("capture file inventory mismatch: " + item["path"])
    return capture_root, capture


def needed_references(plan_module, request: dict, capture: dict) -> set:
    planned = {row["id"]: row for row in request["cases"]}
    keys = set()
    for case in capture["cases"]:
        if case.get("outcome") == "collected" and case.get("id") in planned:
            spec = plan_module.normalized(planned[case["id"]]["spec"])
            keys.add((spec["seed"], spec["micro_batches"], spec["seq_len"], spec["max_steps"]))
    return keys


def run_reference(args, key, out: Path):
    from replay import ENV
    seed, micro_batches, seq_len, steps = key
    directory = out / "references"
    directory.mkdir(exist_ok=True)
    name = f"ref-{seed}-m{micro_batches}-l{seq_len}-s{steps}"
    target = directory / (name + ".json")
    command = [str(args.python), "-I", "-B", str(HERE / "replay.py"), "--seed", str(seed), "--micro-batches",
               str(micro_batches), "--seq-len", str(seq_len), "--steps", str(steps), "--dataset", str(args.dataset),
               "--lock", str(args.runtime_lock), "--out", str(target)]
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", **ENV}
    code = run_child(command, HERE, env, directory / (name + ".log"), REFERENCE_TIMEOUT)
    if code != 0:
        raise RuntimeError(f"replay exited {code} (see references/{name}.log)")
    reference = strict_json(target)
    if ((reference.get("format"), reference.get("seed"), reference.get("micro_batches"), reference.get("seq_len"),
         reference.get("max_steps")) != ("s19-reference-v1", seed, micro_batches, seq_len, steps)
            or len(reference.get("steps", [])) != steps):
        raise RuntimeError("replay output does not describe " + name)
    return reference


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--submission", type=Path, required=True, help="participant repository (read only)")
    parser.add_argument("--out", type=Path, required=True, help="fresh evaluator-owned output directory")
    parser.add_argument("--driver", type=Path, default=os.environ.get("INFRACRAFTBENCH_S19_DRIVER"),
                        help="trusted s19-driver-v1 executable (DRIVER.md)")
    parser.add_argument("--runtime-lock", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_RUNTIME_LOCK"),
                        help="frozen f3-runtime-v1 lock file")
    parser.add_argument("--dataset", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_DATASET"),
                        help="licensed corpus-v1 directory")
    parser.add_argument("--reference-platform", type=Path, default=os.environ.get("INFRACRAFTBENCH_S19_REFERENCE"),
                        help="evaluator-owned reference pipeline platform source tree")
    parser.add_argument("--python", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_PYTHON"),
                        help="frozen interpreter used for the single-process reference replay")
    args = parser.parse_args(argv)
    args.submission = args.submission.resolve()
    out = args.out.resolve()
    if not args.submission.is_dir():
        parser.error("--submission must be a directory")
    if out.is_relative_to(args.submission) or args.submission.is_relative_to(out):
        parser.error("--out must be outside and disjoint from the submission")
    if out.exists() and any(out.iterdir()):
        parser.error("--out must be absent or empty")
    for name in ("driver", "runtime_lock", "dataset", "reference_platform"):
        value = getattr(args, name)
        if value is not None:
            setattr(args, name, value.resolve())
            if getattr(args, name).is_relative_to(args.submission):
                parser.error(f"--{name.replace('_', '-')} cannot live inside the submission")
    if args.python is not None:
        args.python = Path(os.path.abspath(args.python))
        if args.python.is_relative_to(args.submission) or args.python.resolve().is_relative_to(args.submission):
            parser.error("--python cannot live inside the submission")
    out.mkdir(parents=True, exist_ok=True, mode=0o700)
    signal.signal(signal.SIGTERM, _terminate)

    checks = strict_json(HERE / "checks.json")
    requirements = strict_json(HERE / "requirements.json")
    rows = {c["id"]: {"id": c["id"], "requirements": list(c["requirements"]), "gate": c["gate"],
                      "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
    decided = set()
    stage = {"integrity": "not_run", "source": "not_run", "local_build": "not_run", "capture": "not_run",
             "references": "not_run", "predicates": "not_run"}
    infrastructure = []
    source_hash = None
    e = None

    def decide(check_id, status, detail):
        rows[check_id].update(status=status, detail=detail)
        decided.add(check_id)

    def flush():
        partial = [rows[c["id"]] for c in checks if c["id"] in decided]
        temporary = out / "partial-results.json.tmp"
        temporary.write_text(json.dumps(partial, indent=2, allow_nan=False) + "\n")
        temporary.replace(out / "partial-results.json")

    def finish():
        ordered = [rows[c["id"]] for c in checks]
        overall = verdict([row["status"] for row in ordered if row["gate"]])
        by_id = {row["id"]: row["status"] for row in ordered}
        req_rows = [{"id": r["id"], "level": r["level"], "checks": list(r["checks"]),
                     "status": verdict([by_id.get(c, "INCONCLUSIVE") for c in r["checks"]])} for r in requirements]
        result = {"schema": SCHEMA, "task": TASK, "version": VERSION, "status": overall,
                  "success": overall == "PASS", "release_eligible": False, "source_sha256": source_hash,
                  "stage": stage, "checks": ordered, "requirements": req_rows, "infrastructure": infrastructure,
                  "performance_metrics": e.performance_metrics if e is not None else {},
                  "gate_counts": {s: sum(r["status"] == s for r in ordered if r["gate"])
                                  for s in ("PASS", "FAIL", "BLOCKED", "INCONCLUSIVE", "ERROR_INFRA", "VERIFIER_BUG")},
                  "evidence_origin": "fresh trusted driver capture and evaluator replay; participant claims, logs "
                                     "and STATUS.yaml are never evidence",
                  "limitations": ["Performance comparison requires the supervisor's matched reference run.",
                                  "Same-process audit forgery remains a residual risk mitigated by replay, "
                                  "artifact and link observations."]}
        (out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
        flush()
        print(json.dumps({"task": TASK, "status": overall, "result": str(out / "result.json")}))
        return EXIT[overall]

    flush()
    try:
        frozen_authoring()
        stage["integrity"] = "ok"
    except Exception as error:
        stage["integrity"] = "failed"
        infrastructure.append("evaluator integrity check failed: " + str(error))
        for check in checks:
            decide(check["id"], "ERROR_INFRA", "evaluator package integrity failure; nothing executed")
        return finish()

    sys.path.insert(0, str(HERE))
    import checks_ckpt
    import checks_core
    import checks_ft
    import checks_local
    import checks_obs
    import checks_pipeline
    import evidence
    import plan
    modules = {"checks_core": checks_core, "checks_pipeline": checks_pipeline, "checks_ckpt": checks_ckpt,
               "checks_ft": checks_ft, "checks_obs": checks_obs, "checks_local": checks_local}

    try:
        source_hash = source_digest(args.submission)
        stage["source"] = "ok"
    except ValueError as error:
        stage["source"] = "rejected"
        decide("S19-SAF-001", "FAIL", str(error))
        for check in checks:
            if check["id"] != "S19-SAF-001":
                decide(check["id"], "BLOCKED", "submission tree rejected: " + str(error))
        return finish()
    except OSError as error:
        stage["source"] = "infrastructure_unavailable"
        infrastructure.append("cannot read submission: " + str(error))
        return finish()

    build_failed = False
    try:
        stage["local_build"], note = local_build(args.submission, out)
    except (OSError, shutil.Error, subprocess.SubprocessError) as error:
        stage["local_build"], note = "infrastructure_unavailable", str(error)
    if stage["local_build"] == "infrastructure_unavailable":
        infrastructure.append("local build incomplete: " + note)
        return finish()
    if stage["local_build"] == "failed":
        build_failed = True
        decide("S19-DEP-001", "FAIL", "scrubbed offline build failed: " + note)

    request = plan.request()
    request.update(nonce=secrets.token_hex(32), submission_sha256=source_hash, reference_platform_sha256=None)
    capture_root, capture = None, None
    if not build_failed:
        if args.driver and args.runtime_lock and args.dataset:
            try:
                if args.reference_platform is not None:
                    if not args.reference_platform.is_dir():
                        raise RuntimeError("--reference-platform is not a directory")
                    request["reference_platform_sha256"] = source_digest(args.reference_platform)
                capture_root, capture = run_driver(args, request, out, source_hash)
                stage["capture"] = "ok"
            except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
                stage["capture"] = "error"
                infrastructure.append("driver capture unavailable: " + str(error))
                capture_root, capture = None, None
        else:
            stage["capture"] = "unavailable"
            infrastructure.append("supply --driver, --runtime-lock and --dataset (grading/DRIVER.md)")
        if args.reference_platform is None:
            infrastructure.append("no --reference-platform: the paired throughput gate cannot be decided")
    if capture is not None and capture["build"]["exit_code"] != 0:
        build_failed = True
        decide("S19-DEP-001", "FAIL", f"driver clean build exited {capture['build']['exit_code']}")

    references, reference_errors = {}, {}
    if capture is not None and not build_failed:
        keys = sorted(needed_references(plan, request, capture))
        if args.python is None or args.runtime_lock is None or args.dataset is None:
            stage["references"] = "unavailable"
            infrastructure.append("supply --python (frozen interpreter) for the single-process reference")
            reference_errors = {key: "no frozen interpreter" for key in keys}
        else:
            workers = max(1, min(4, (os.cpu_count() or 2) // 2))
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {pool.submit(run_reference, args, key, out): key for key in keys}
                for future in concurrent.futures.as_completed(futures):
                    key = futures[future]
                    try:
                        references[key] = future.result()
                    except Exception as error:
                        reference_errors[key] = f"{type(error).__name__}: {error}"
            stage["references"] = "ok" if not reference_errors else "partial"
            if reference_errors:
                infrastructure.append(f"{len(reference_errors)} of {len(keys)} reference replays failed")

    e = evidence.Evidence(request, capture_root, capture, references, reference_errors,
                          local_build=stage["local_build"])
    e.submission = args.submission
    stage["predicates"] = "running"
    with (out / "verifier-bugs.log").open("w") as bug_log:
        for check in checks:
            check_id = check["id"]
            if check_id in decided:
                continue
            if build_failed and check_id not in NOT_BLOCKED_BY_BUILD:
                decide(check_id, "BLOCKED", "prerequisite failed: clean offline build")
                flush()
                continue
            if capture is None and check_id not in STATIC_CHECKS:
                decide(check_id, "INCONCLUSIVE", "no trusted driver capture: " + "; ".join(infrastructure))
                flush()
                continue
            module_name, function_name = check["entrypoint"].split(":", 1)
            predicate = getattr(modules[module_name], function_name)
            seeds = []
            for seed in check["seeds"]:
                try:
                    detail = str(predicate(e, seed))
                    status = "PASS"
                except evidence.Failure as error:
                    status, detail = "FAIL", str(error)
                except evidence.Missing as error:
                    status, detail = "INCONCLUSIVE", str(error)
                except Exception as error:
                    status, detail = "VERIFIER_BUG", f"{type(error).__name__}: {error}"
                    bug_log.write(f"{check_id} seed {seed}\n{traceback.format_exc()}\n")
                seeds.append({"seed": seed, "status": status, "detail": detail[:2000]})
            rows[check_id]["seeds"] = seeds
            states = [row["status"] for row in seeds]
            worst = next((row for row in seeds if row["status"] == "FAIL"), None) or next(
                (row for row in seeds if row["status"] != "PASS"), seeds[0])
            decide(check_id, verdict(states), worst["detail"])
            flush()
    stage["predicates"] = "done"
    return finish()


if __name__ == "__main__":
    raise SystemExit(main())
