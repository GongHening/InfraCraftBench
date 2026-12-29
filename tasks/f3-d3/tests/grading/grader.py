#!/usr/bin/env python3
"""F3-D3 grader: trusted fault capture + independent numerical/file verification."""
from __future__ import annotations
import argparse
import hashlib
import fcntl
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
        if path.is_dir():
            continue
        if not path.is_file():
            raise ValueError("submission special file not allowed: " + str(relative))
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


def replay_key(runtime_lock, seed, steps, world):
    basis = {
        "runtime": hashlib.sha256(runtime_lock.read_bytes()).hexdigest(),
        "workload": tree_digest(HERE / "oracle_workload"),
        "replay": hashlib.sha256((HERE / "replay.py").read_bytes()).hexdigest(),
        "seed": seed, "steps": steps, "world_size": world,
    }
    return hashlib.sha256(json.dumps(basis, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def read_replay(path, seed, steps, world):
    result = json.loads(path.read_text())
    if (result["seed"], result["max_steps"], result["world_size"], len(result["steps"])) != (seed, steps, world, steps):
        raise ValueError("independent reference output has a different experiment identity")
    return result


def observe_replay(args, seed, steps, world, environment):
    path = args.out / f"reference-{seed}-{steps}-w{world}.json"
    log_path = path.with_suffix(".log")
    command = [str(args.python), "-I", str(HERE / "replay.py"), "--dataset", str(args.dataset.resolve()),
               "--lock", str(args.runtime_lock.resolve()), "--seed", str(seed), "--steps", str(steps),
               "--out", str(path), "--world-size", str(world)]

    # The participant nodes are gone by now. One rank per core of their set-up pool keeps a wide replay
    # from sharing the two evaluator cores.
    if os.environ.get("CB_F3_D3_CPUSET"):
        command = ["taskset", "-c", os.environ["CB_F3_D3_CPUSET"], *command]

    def solve():
        # The replay is deterministic and nothing of the submission takes part in it, so a second
        # attempt can only make up for a disturbance of the host.
        for attempt in (1, 2):
            path.unlink(missing_ok=True)
            with log_path.open("ab") as log:
                try:
                    result = subprocess.run(command, cwd=HERE, env={**os.environ, **environment}, stdout=log,
                                            stderr=subprocess.STDOUT, timeout=900, check=True)
                    return read_replay(path, seed, steps, world)
                except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
                    failure = error
                    log.write(f"attempt {attempt}: {type(error).__name__}: {error}\n".encode())
        raise RuntimeError(f"reference replay {seed}/{steps}/w{world} unavailable: {failure}") from failure

    if args.reference_cache is None:
        return solve()
    key = replay_key(args.runtime_lock, seed, steps, world)
    target = args.reference_cache / (key + ".json")
    with (args.reference_cache / (key + ".lock")).open("a") as exclusive:
        fcntl.flock(exclusive.fileno(), fcntl.LOCK_EX)
        if target.is_file() and not target.is_symlink():
            try:
                result = read_replay(target, seed, steps, world)
            except (OSError, ValueError, KeyError, TypeError):
                pass
            else:
                path.write_bytes(target.read_bytes())
                log_path.write_text(f"reused independently generated evaluator replay {key}\n")
                return result
        result = solve()
        temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        temporary.write_bytes(path.read_bytes())
        temporary.replace(target)
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="fresh evaluator-owned output directory")
    parser.add_argument("--driver", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_D3_DRIVER"))
    parser.add_argument("--runtime-lock", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_RUNTIME_LOCK"))
    parser.add_argument("--dataset", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_DATASET"))
    parser.add_argument("--python", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_PYTHON", sys.executable))
    parser.add_argument("--reference-cache", type=Path, default=os.environ.get("INFRACRAFTBENCH_F3_D3_REFERENCE_CACHE"))
    parser.add_argument("--throughput-trial", action="store_true", help="isolated single cases, no grading result")
    args = parser.parse_args()
    if args.throughput_trial:
        sys.path.insert(0, str(HERE.parents[3] / "grader"))
        import f3_throughput as trial
    # Keep the venv launcher symlink while making it independent of replay's cwd.
    args.python = Path(os.path.abspath(args.python))
    args.submission, args.out = args.submission.resolve(), args.out.resolve()
    if args.reference_cache:
        args.reference_cache = args.reference_cache.resolve()
        protected = (args.submission, args.out)
        if any(args.reference_cache.is_relative_to(path) or path.is_relative_to(args.reference_cache) for path in protected):
            parser.error("--reference-cache must be disjoint from submission and output")
        args.reference_cache.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not args.submission.is_dir():
        parser.error("--submission must be a directory")
    if args.out.is_relative_to(args.submission) or args.submission.is_relative_to(args.out):
        parser.error("--out must be outside and disjoint from the submission")
    if args.out.exists() and any(args.out.iterdir()):
        parser.error("--out must be absent or empty; stale capture is never reused")
    args.out.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Verify every evaluator dependency before importing it or reading its contracts.
    try:
        frozen_authoring()
    except Exception as error:
        result = {"task": "F3-D3", "version": "1.0.0-dev", "status": "INCONCLUSIVE",
                  "success": None, "checks": [], "requirements": [], "diagnostics": {},
                  "infrastructure": ["evaluator integrity check failed: " + type(error).__name__ + ": " + str(error)],
                  "evidence_origin": "evaluator integrity unavailable; no checks executed"}
        (args.out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
        print(json.dumps({"status": "INCONCLUSIVE", "result": str(args.out / "result.json")}))
        return 2
    from plan import request
    from replay import ENV
    os.environ.update(ENV)
    # Do not import or run any module from --submission.
    import verify
    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "contracts/task/requirements.json").read_text())
    capture, references, infrastructure = None, {}, []
    rejected = None
    try:
        digest = tree_digest(args.submission)
    except (OSError, ValueError) as error:
        rejected, digest = str(error), None
    if digest and args.driver and args.runtime_lock and args.dataset:
        driver = args.driver.resolve()
        if driver.is_relative_to(args.submission) or not driver.is_file() or not os.access(driver, os.X_OK):
            infrastructure.append("driver must be an executable evaluator-owned file outside the submission")
        else:
            run_request = request()
            if args.throughput_trial:
                run_request["cases"] = trial.single_cases(run_request)
                # A nonempty selection also disables the probe deployment's recovery job and loader jobs.
                os.environ["CB_F3_D3_CASES"] = ",".join(row["id"] for row in run_request["cases"])
            run_request.update({"nonce": secrets.token_hex(32), "submission_sha256": digest})
            request_path = args.out / "request.json"
            request_path.write_text(json.dumps(run_request, indent=2) + "\n")
            evidence_dir = args.out / "capture"
            evidence_dir.mkdir(mode=0o700)
            command = [str(driver), "--request", str(request_path), "--submission", str(args.submission),
                       "--out", str(evidence_dir), "--canonical-workload", str(HERE / "oracle_workload"),
                       "--runtime-lock", str(args.runtime_lock.resolve()), "--dataset", str(args.dataset.resolve())]
            try:
                # Driver owns bounded per-case timeouts. A full suite can exceed a single case's limit.
                with (args.out / "driver.log").open("wb") as log:
                    completed = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False,
                                               timeout=1800 + len(run_request["cases"]) * (
                                                   run_request["case_timeout_seconds"]
                                                   + run_request["extra_seconds_per_fault"] + 180))
                if completed.returncode != 0:
                    raise RuntimeError("driver failed (see driver.log), exit " + str(completed.returncode))
                candidate = json.loads((evidence_dir / "capture.json").read_text())
                from jsonschema import Draft202012Validator
                Draft202012Validator(json.loads((HERE / "evidence.schema.json").read_text())).validate(candidate)
                if (candidate["protocol"], candidate["nonce"], candidate["submission_sha256"]) != (
                    "f3-d3-evidence-v1", run_request["nonce"], digest):
                    raise RuntimeError("unbound/stale evidence capture")
                capture = candidate
                # Only a successfully observed training case needs an expensive numerical replay.
                # A missing case still makes its predicates inconclusive in verify.py.
                collected = {case["id"] for case in capture["cases"] if case["outcome"] == "collected"}
                pairs = {(case["job"]["seed"], case["job"]["max_steps"], case["job"]["world_size"])
                         for case in run_request["cases"] if case["id"] in collected
                         and case.get("expected_terminal") != "FAILED"}
                if "partition" in capture["recovery_trials"]:
                    trial = run_request["recovery_trials"]["job"]
                    pairs.add((trial["seed"], trial["max_steps"], trial["world_size"]))
                for seed, steps, world_size in sorted(pairs):
                    try:
                        references[(seed, steps, world_size)] = observe_replay(args, seed, steps, world_size, ENV)
                    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
                        infrastructure.append(str(error))
            except Exception as error:
                infrastructure.append(type(error).__name__ + ": " + str(error))
    elif not rejected:
        infrastructure.append("supply --driver, --runtime-lock and --dataset; integration contract: grading/DRIVER.md")
    evidence = verify.Evidence(args.submission, HERE / "contracts", args.out / "capture", capture, references, args.dataset)
    if args.throughput_trial:
        return trial.collect(evidence, verify, args.out, infrastructure or ([rejected] if rejected else []))
    results = []
    for check in checks:
        name = check["entrypoint"].split(":", 1)[1]
        evidence.failed, evidence.missing = [], []
        try:
            if rejected:
                raise verify.Failure(rejected)
            getattr(verify, name)(evidence)
            if evidence.missing:
                raise verify.MissingEvidence(evidence.missing[0])
            status, detail = "PASS", "All executable predicates passed for the required cases."
        except verify.Failure as error:
            status, detail = "FAIL", str(error)
        except verify.MissingEvidence as error:
            status, detail = "INCONCLUSIVE", str(error)
        except Exception as error:
            # Missing packages, malformed driver evidence, and verifier bugs never become PASS.
            status, detail = "INCONCLUSIVE", type(error).__name__ + ": " + str(error)
        if evidence.failed and status != "FAIL":
            status, detail = "FAIL", evidence.failed[0]
        results.append({"id": check["id"], "gate": check["gate"], "status": status, "detail": detail})
    by_id = {row["id"]: row["status"] for row in results}
    req_results = []
    for req in requirements:
        states = [by_id[c] for c in req["checks"]]
        status = "FAIL" if "FAIL" in states else "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"
        req_results.append({"id": req["id"], "level": req["level"], "status": status})
    states = [row["status"] for row in results if row["gate"]]
    overall = "FAIL" if "FAIL" in states else "PASS" if all(s == "PASS" for s in states) else "INCONCLUSIVE"
    result = {"task": "F3-D3", "version": "1.0.0-dev", "status": overall,
              "success": 1 if overall == "PASS" else 0 if overall == "FAIL" else None,
              "checks": results, "requirements": req_results, "infrastructure": infrastructure,
              "diagnostics": {"strict_check_pass_fraction": sum(s == "PASS" for s in states) / len(states)},
              "evidence_origin": "fresh evaluator driver capture; submission stdout/claims never establish pass"}
    (args.out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps({"status": overall, "result": str(args.out / "result.json")}))
    return 0 if overall == "PASS" else 1 if overall == "FAIL" else 2


if __name__ == "__main__":
    raise SystemExit(main())
