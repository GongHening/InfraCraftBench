#!/usr/bin/env python3
"""F3-D2 grader: trusted fault capture + independent numerical/file verification."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys

HERE = Path(__file__).resolve().parent


def tree_digest(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if ".git" in relative.parts or "__pycache__" in relative.parts:
            continue
        if path.is_symlink():
            raise ValueError("submission symlink not allowed: " + str(relative))
        if not path.is_file():
            continue
        name = relative.as_posix().encode()
        payload = path.read_bytes()
        digest.update(len(name).to_bytes(8, "little")); digest.update(name)
        digest.update(len(payload).to_bytes(8, "little")); digest.update(payload)
    return digest.hexdigest()


def frozen_authoring():
    manifest = json.loads((HERE / "evaluator-lock.json").read_text())
    for relative, expected in manifest["files"].items():
        path = HERE / relative
        if path.is_symlink() or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise RuntimeError("evaluator-owned oracle/contracts changed: " + relative)


def reference_key(lock_path, seed, steps):
    """Everything a replay result depends on: the oracle sources, the runtime lock and the job."""
    digest = hashlib.sha256()
    for path in [HERE / "replay.py", *sorted((HERE / "oracle_workload").glob("*.py"))]:
        digest.update(path.name.encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    digest.update(hashlib.sha256(lock_path.read_bytes()).digest())
    digest.update(f"{seed}/{steps}".encode())
    return digest.hexdigest()


def reference_for(args, seed, steps):
    """One independent reference trajectory; returns (reference or None, how it was obtained)."""
    cached = args.reference_cache / (reference_key(args.runtime_lock, seed, steps) + ".json") if args.reference_cache else None
    if cached is not None and cached.is_file():
        try:
            value = json.loads(cached.read_text())
            if (value["format"], value["seed"], value["max_steps"], len(value["steps"])) == ("f3-reference-v1", seed, steps, steps):
                return value, "cached"
        except (ValueError, KeyError, TypeError):
            pass
    path = args.out / f"reference-{seed}-{steps}.json"
    command = [str(args.python), "-I", str(HERE / "replay.py"), "--dataset", str(args.dataset.resolve()),
               "--lock", str(args.runtime_lock.resolve()), "--seed", str(seed), "--steps", str(steps),
               "--out", str(path)]
    from replay import ENV
    # Oracle cannot see participant imports; -I also excludes PYTHONPATH and user site.
    with (args.out / f"reference-{seed}-{steps}.log").open("wb") as log:
        for _ in range(2):
            try:
                outcome = subprocess.run(command, cwd=HERE, env={**os.environ, **ENV}, stdout=log,
                                         stderr=subprocess.STDOUT, timeout=1800, check=False).returncode
            except subprocess.TimeoutExpired:
                outcome = "timeout"
            if outcome == 0:
                break
    if outcome != 0:
        return None, f"exit {outcome}"
    if cached is not None:
        cached.parent.mkdir(parents=True, exist_ok=True)
        temporary = cached.with_name(cached.name + f".{os.getpid()}.tmp")
        temporary.write_bytes(path.read_bytes())
        temporary.replace(cached)
    return json.loads(path.read_text()), "computed"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="fresh evaluator-owned output directory")
    parser.add_argument("--driver", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_D2_DRIVER"))
    parser.add_argument("--runtime-lock", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_RUNTIME_LOCK"))
    parser.add_argument("--dataset", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_DATASET"))
    parser.add_argument("--python", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_PYTHON", sys.executable))
    parser.add_argument("--reference-cache", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_REFERENCE_CACHE"),
                        help="evaluator-owned directory that keeps replay results between runs; a result is "
                             "reused only for the same oracle sources, runtime lock and job")
    parser.add_argument("--throughput-trial", action="store_true", help="isolated single cases, no grading result")
    args = parser.parse_args()
    if args.throughput_trial:
        sys.path.insert(0, str(HERE.parents[3] / "grader"))
        import f3_throughput as trial
    # Keep the venv launcher symlink while making it independent of replay's cwd.
    args.python = Path(os.path.abspath(args.python))
    args.submission, args.out = args.submission.resolve(), args.out.resolve()
    if args.reference_cache is not None:
        args.reference_cache = args.reference_cache.resolve()
        if args.reference_cache.is_relative_to(args.submission) or args.submission.is_relative_to(args.reference_cache):
            parser.error("--reference-cache must be outside the submission")
    if not args.submission.is_dir():
        parser.error("--submission must be a directory")
    if args.out.is_relative_to(args.submission) or args.submission.is_relative_to(args.out):
        parser.error("--out must be outside and disjoint from the submission")
    if args.out.exists() and any(args.out.iterdir()):
        parser.error("--out must be absent or empty; stale capture is never reused")
    args.out.mkdir(parents=True, exist_ok=True, mode=0o700)
    from plan import request
    from replay import ENV
    os.environ.update(ENV)
    # Do not import or run any module from --submission.
    import verify
    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "contracts/task/requirements.json").read_text())
    capture, references, infrastructure = None, {}, []
    try:
        digest = tree_digest(args.submission)
    except Exception as error:
        infrastructure.append(str(error))
        digest = None
    if digest and args.driver and args.runtime_lock and args.dataset:
        driver = args.driver.resolve()
        if driver.is_relative_to(args.submission) or not driver.is_file() or not os.access(driver, os.X_OK):
            infrastructure.append("driver must be an executable evaluator-owned file outside the submission")
        else:
            run_request = request()
            if args.throughput_trial:
                run_request["cases"] = trial.single_cases(run_request)
            run_request.update({"nonce": secrets.token_hex(32), "submission_sha256": digest})
            request_path = args.out / "request.json"
            request_path.write_text(json.dumps(run_request, indent=2) + "\n")
            evidence_dir = args.out / "capture"
            evidence_dir.mkdir(mode=0o700)
            command = [str(driver), "--request", str(request_path), "--submission", str(args.submission),
                       "--out", str(evidence_dir), "--canonical-workload", str(HERE / "oracle_workload"),
                       "--runtime-lock", str(args.runtime_lock.resolve()), "--dataset", str(args.dataset.resolve())]
            try:
                # No limit here: the driver bounds every stage of every case itself.
                with (args.out / "driver.log").open("wb") as log:
                    completed = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False)
                if completed.returncode != 0:
                    raise RuntimeError("trusted driver failed (see driver.log), exit " + str(completed.returncode))
                candidate = json.loads((evidence_dir / "capture.json").read_text())
                from jsonschema import Draft202012Validator
                schema = Draft202012Validator(json.loads((HERE / "evidence.schema.json").read_text()))
                # A field the driver left out is missing evidence for the checks that read it.
                infrastructure += ["capture: " + error.message[:300] for error in schema.iter_errors(candidate)]
                if (candidate["protocol"], candidate["nonce"], candidate["submission_sha256"]) != (
                    "f3-d2-evidence-v1", run_request["nonce"], digest):
                    raise RuntimeError("unbound/stale evidence capture")
                capture = candidate
                # Only collected cases are ever compared with a replay.
                planned = {c["id"]: (c["job"]["seed"], c["job"]["max_steps"]) for c in run_request["cases"]}
                pairs = sorted({planned[c["id"]] for c in candidate["cases"]
                                if c.get("outcome") == "collected" and c.get("id") in planned})
                # Replays are independent single-threaded processes.
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=max(1, min(len(pairs), (os.cpu_count() or 2) // 2))) as pool:
                    replays = list(pool.map(lambda pair: reference_for(args, *pair), pairs))
                origins = {}
                for (seed, steps), (value, origin) in zip(pairs, replays):
                    origins[f"{seed}/{steps}"] = origin
                    if value is None:
                        infrastructure.append(f"reference replay {seed}/{steps} unavailable: {origin}")
                    else:
                        references[(seed, steps)] = value
                (args.out / "references.json").write_text(json.dumps(origins, indent=2, sort_keys=True) + "\n")
            except Exception as error:
                infrastructure.append(type(error).__name__ + ": " + str(error))
    else:
        infrastructure.append("supply --driver, --runtime-lock and --dataset; integration contract: grading/DRIVER.md")
    evidence = verify.Evidence(args.submission, HERE / "contracts", args.out / "capture", capture, references, args.dataset)
    if args.throughput_trial:
        return trial.collect(evidence, verify, args.out, infrastructure)
    results = []
    for check in checks:
        name = check["entrypoint"].split(":", 1)[1]
        try:
            getattr(verify, name)(evidence)
            status, detail = "PASS", "All executable predicates passed for the required cases."
        except verify.Failure as error:
            status, detail = "FAIL", str(error)
        except verify.MissingEvidence as error:
            status, detail = "INCONCLUSIVE", str(error)
        except Exception as error:
            # Missing packages, malformed driver evidence, and verifier bugs never become PASS.
            status, detail = "INCONCLUSIVE", type(error).__name__ + ": " + str(error)
        results.append({"id": check["id"], "gate": check["gate"], "status": status, "detail": detail})
    by_id = {row["id"]: row["status"] for row in results}
    req_results = []
    for req in requirements:
        states = [by_id[c] for c in req["checks"]]
        status = "FAIL" if "FAIL" in states else "PASS" if states and all(s == "PASS" for s in states) else \
            "INCONCLUSIVE"
        req_results.append({"id": req["id"], "level": req["level"], "status": status})
    states = [row["status"] for row in results if row["gate"]]
    overall = "FAIL" if "FAIL" in states else "PASS" if all(s == "PASS" for s in states) else "INCONCLUSIVE"
    result = {"task": "F3-D2", "version": "1.0.0-dev", "status": overall,
              "success": 1 if overall == "PASS" else 0 if overall == "FAIL" else None,
              "checks": results, "requirements": req_results, "infrastructure": infrastructure,
              "diagnostics": {"strict_check_pass_fraction": sum(s == "PASS" for s in states) / len(states)},
              "evidence_origin": "fresh evaluator driver capture; submission stdout/claims never establish pass"}
    (args.out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps({"status": overall, "result": str(args.out / "result.json")}))
    return 0 if overall == "PASS" else 1 if overall == "FAIL" else 2


if __name__ == "__main__":
    raise SystemExit(main())
