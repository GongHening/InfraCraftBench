#!/usr/bin/env python3
"""S20 (Wren) standalone grader: static checks, reference oracle, trusted driver evidence, Gloo replay.

  grader.py --submission DIR --out DIR [--driver EXE --runtime-lock FILE --dataset DIR] [--python EXE]

Never imports or executes submission code in this process. Submitted programs run
only inside the external driver's isolated topology. Missing facilities, evidence
or toolchains yield INCONCLUSIVE; evaluator faults yield ERROR_INFRA rows.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from common import Blocked, Failure, InfraError, Missing, verdict  # noqa: E402
from context import Context  # noqa: E402

TASK, VERSION, SCHEMA = "S20", "1.0.0-dev", "infracraftbench-standalone-result-v1"
IGNORED = {".git", "build", "target", "__pycache__", ".pytest_cache"}
STATIC_MODULES = {"static_checks"}
REPLAY_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
              "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
_children: list[subprocess.Popen] = []
_interrupted = False


class InvalidSubmission(ValueError):
    """Source tree violation detected before any submitted program runs."""


def source_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if path.is_symlink():
            raise InvalidSubmission("submission contains a symlink: " + relative.as_posix())
        if path.is_dir():
            continue
        if not path.is_file():
            raise InvalidSubmission("submission contains a special file: " + relative.as_posix())
        digest.update(relative.as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
        digest.update(b"\n")
    return digest.hexdigest()


def scrubbed_env(out: Path, extra: dict | None = None) -> dict:
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "LC_ALL") if k in os.environ}
    tmp = out / "tmp"
    tmp.mkdir(exist_ok=True)
    env["TMPDIR"] = str(tmp)
    env.update(extra or {})
    return env


def run_child(argv: list[str], log: Path, env: dict, timeout: float, cwd: Path) -> int:
    with log.open("wb") as stream:
        child = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        _children.append(child)
        try:
            return child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()
            return 124
        finally:
            _children.remove(child)


def on_signal(signum, frame):
    global _interrupted
    _interrupted = True
    for child in list(_children):
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    raise KeyboardInterrupt


def outside(path: Path, root: Path) -> bool:
    path, root = path.resolve(), root.resolve()
    return not path.is_relative_to(root) and not root.is_relative_to(path)


class Rows:
    def __init__(self, checks: list[dict], out: Path):
        self.checks, self.out = checks, out
        self.rows = {c["id"]: {"id": c["id"], "requirements": list(c["requirements"]), "gate": c["gate"],
                               "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
        self.done: list[str] = []

    def set(self, check_id: str, status: str, detail, seeds: list[dict] | None = None) -> None:
        row = self.rows[check_id]
        row.update(status=status, detail=detail)
        if seeds is not None:
            row["seeds"] = seeds
            row["status"] = verdict([s["status"] for s in seeds])
        if check_id not in self.done:
            self.done.append(check_id)
        self.flush()

    def flush(self) -> None:
        partial = [self.rows[c] for c in self.done]
        temporary = self.out / "partial-results.json.tmp"
        temporary.write_text(json.dumps(partial, indent=2, allow_nan=False) + "\n")
        temporary.replace(self.out / "partial-results.json")

    def ordered(self) -> list[dict]:
        return [self.rows[c["id"]] for c in self.checks]


def evaluate(function, ctx, seed) -> tuple[str, str]:
    try:
        return "PASS", str(function(ctx, seed))
    except Failure as error:
        return "FAIL", str(error)
    except Missing as error:
        return "INCONCLUSIVE", str(error)
    except InfraError as error:
        return "ERROR_INFRA", str(error)
    except Blocked as error:
        return "BLOCKED", str(error)
    except KeyboardInterrupt:
        raise
    except Exception as error:  # an evaluator defect must never become PASS or FAIL
        return "VERIFIER_BUG", f"{type(error).__name__}: {error}"


def run_check(rows: Rows, check: dict, ctx) -> None:
    module_name, function_name = check["entrypoint"].split(":", 1)
    try:
        function = getattr(importlib.import_module(module_name), function_name)
    except (ImportError, AttributeError) as error:
        rows.set(check["id"], "VERIFIER_BUG", f"checker unavailable: {error}")
        return
    seeds = []
    for seed in check["seeds"]:
        status, detail = evaluate(function, ctx, seed)
        seeds.append({"seed": seed, "status": status, "detail": detail})
    rows.set(check["id"], None, {"per_seed": [f"{s['seed']}: {s['status']}: {s['detail']}" for s in seeds]},
             [{"seed": s["seed"], "status": s["status"]} for s in seeds])


def load_oracle(ctx: Context, dataset: Path, lock: dict | None, stage: dict, infrastructure: list) -> None:
    from oracle.dataplan import Plan
    from oracle.shards import Dataset
    started = time.monotonic()
    try:
        data = Dataset(dataset)
        if lock is not None and lock.get("dataset_manifest_sha256") != data.manifest_sha256:
            raise InfraError("dataset manifest digest differs from the runtime lock")
        ctx.plan = Plan(data)
        stage["oracle"] = f"ok ({time.monotonic() - started:.0f} s, plan {ctx.plan.plan_id[:16]})"
    except InfraError as error:
        ctx.plan_problem = error
        stage["oracle"] = "infrastructure_error"
        infrastructure.append(str(error))
    except Exception as error:  # an unusable evaluator dataset is an evaluator-side fault
        ctx.plan_problem = InfraError(f"reference plan unavailable: {type(error).__name__}: {error}")
        stage["oracle"] = "infrastructure_error"
        infrastructure.append(str(ctx.plan_problem))


def collect_evidence(ctx: Context, args, source_hash: str, lock: dict, stage: dict, infrastructure: list) -> None:
    import plan as suite
    from evidence import Bundle
    request = suite.request(ctx.plan, ctx.reference, ctx.revised_plan)
    request.update(nonce=secrets.token_hex(32), submission_sha256=source_hash)
    request_path = args.out / "request.json"
    request_bytes = (json.dumps(request, indent=1, sort_keys=True) + "\n").encode()
    request_path.write_bytes(request_bytes)
    ctx.request = request
    capture = args.out / "capture"
    capture.mkdir(mode=0o700)
    argv = [str(args.driver), "--request", str(request_path), "--submission", str(args.submission),
            "--out", str(capture), "--canonical-workload", str(HERE / "oracle_workload"),
            "--contracts", str(HERE / "contracts"), "--runtime-lock", str(args.runtime_lock),
            "--dataset", str(args.dataset)]
    stage["driver"] = "running"
    code = run_child(argv, args.out / "driver.log", scrubbed_env(args.out), request["suite_timeout_seconds"], args.out)
    if code != 0:
        stage["driver"] = f"failed (exit {code})"
        ctx.bundle_problem = InfraError(f"trusted driver failed with exit {code}; see driver.log")
        infrastructure.append(str(ctx.bundle_problem))
        return
    stage["driver"] = "ok"
    try:
        raw = json.loads((capture / "capture.json").read_text())
        ctx.bundle = Bundle(capture, raw, request, request["nonce"], source_hash,
                            hashlib.sha256(request_bytes).hexdigest(), lock)
        stage["evidence"] = f"ok ({len(raw['cases'])} cases, {len(raw['files'])} files)"
    except (Missing, InfraError) as error:
        ctx.bundle_problem = error
        stage["evidence"] = "rejected: " + str(error)
        infrastructure.append("evidence rejected: " + str(error))
    except (OSError, ValueError, KeyError, TypeError) as error:
        ctx.bundle_problem = InfraError(f"capture unreadable: {type(error).__name__}: {error}")
        stage["evidence"] = "unreadable"
        infrastructure.append(str(ctx.bundle_problem))


def run_replays(ctx: Context, args, lock: dict, stage: dict, infrastructure: list) -> None:
    import plan as suite
    from verify_train import replay_segments, revision_segments
    python = str(args.python)
    probe = subprocess.run([python, "-I", "-c", "import importlib.metadata as m, json, platform, numpy, torch; "
                            "print(json.dumps({'python_version': platform.python_version(), 'torch_version': "
                            "torch.__version__, 'numpy_version': numpy.__version__, 'safetensors_version': "
                            "m.version('safetensors')}))"], capture_output=True, text=True, timeout=300,
                           env=scrubbed_env(args.out, REPLAY_ENV))
    problem = None
    if probe.returncode != 0:
        problem = Missing("replay interpreter lacks torch/numpy/safetensors: " + probe.stderr.strip()[-300:])
    else:
        versions = json.loads(probe.stdout.strip().splitlines()[-1])
        if any(lock.get(k) != v for k, v in versions.items()):
            problem = Missing(f"replay interpreter {versions} differs from the runtime lock")
    if problem is not None:
        stage["replay"] = "unavailable"
        for seed in suite.SEEDS:
            for label in ("w4", "rescale", "revision"):
                ctx.replay_problems[(seed, label)] = problem
        infrastructure.append(str(problem))
        return
    store = args.out / "samples.store"
    ctx.plan.write_store(store)
    done = 0
    for seed in suite.SEEDS:
        try:
            plans = replay_segments(ctx, seed)
        except Exception as error:
            for label in ("w4", "rescale"):
                ctx.replay_problems[(seed, label)] = error
            plans = {}
        try:
            plans["revision"] = revision_segments(ctx, seed)
        except Exception as error:
            ctx.replay_problems[(seed, "revision")] = error
        for label, replay_plan in plans.items():
            plan_path = args.out / f"replay-{label}-{seed}.json"
            plan_path.write_text(json.dumps(replay_plan))
            output = args.out / f"reference-{label}-{seed}.json"
            code = run_child([python, "-I", str(HERE / "replay.py"), "--plan", str(plan_path), "--store", str(store),
                              "--lock", str(args.runtime_lock), "--dataset", str(args.dataset), "--out", str(output)],
                             args.out / f"replay-{label}-{seed}.log", scrubbed_env(args.out, REPLAY_ENV), 6 * 3600,
                             HERE)
            if code != 0:
                ctx.replay_problems[(seed, label)] = InfraError(f"replay {label}/{seed} failed (exit {code})")
                infrastructure.append(str(ctx.replay_problems[(seed, label)]))
                continue
            ctx.replays[(seed, label)] = json.loads(output.read_text())
            done += 1
    stage["replay"] = f"{done} replays"


def main() -> int:
    if not __debug__:
        raise SystemExit("python -O is unsupported")
    parser = argparse.ArgumentParser(description="S20 Wren grader")
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--driver", type=Path, default=os.environ.get("INFRACRAFTBENCH_S20_DRIVER"))
    parser.add_argument("--runtime-lock", type=Path, default=os.environ.get("INFRACRAFTBENCH_S20_RUNTIME_LOCK"))
    parser.add_argument("--dataset", type=Path, default=os.environ.get("INFRACRAFTBENCH_S20_DATASET"))
    parser.add_argument("--python", type=Path, default=Path(sys.executable),
                        help="frozen interpreter used for the numerical replay (kept unresolved)")
    args = parser.parse_args()
    args.submission = args.submission.resolve()
    args.out = Path(os.path.abspath(args.out))
    args.python = Path(os.path.abspath(args.python))
    if not args.submission.is_dir():
        parser.error("--submission must be a directory")
    if not outside(args.out, args.submission):
        parser.error("--out must be outside and disjoint from the submission")
    if args.out.exists() and any(args.out.iterdir()):
        parser.error("--out must be absent or empty")
    for name in ("driver", "runtime_lock", "dataset", "python"):
        value = getattr(args, name)
        if value is not None and not outside(value, args.submission):
            parser.error(f"--{name.replace('_', '-')} must be evaluator-owned, outside the submission")
    args.out.mkdir(parents=True, exist_ok=True, mode=0o700)
    signal.signal(signal.SIGTERM, on_signal)
    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "requirements.json").read_text())
    rows = Rows(checks, args.out)
    rows.flush()
    stage = {"source": "not_run", "static": "not_run", "oracle": "not_run", "driver": "not_run",
             "evidence": "not_run", "replay": "not_run"}
    infrastructure: list[str] = []
    started = time.monotonic()
    ctx = Context(args.submission, args.out)
    source_hash = None
    try:
        try:
            source_hash = source_digest(args.submission)
            stage["source"] = "ok"
        except InvalidSubmission as error:
            stage["source"] = "rejected"
            for check in checks:
                if check["id"] == "S20-IMM-001":
                    rows.set(check["id"], "FAIL", str(error))
                else:
                    rows.set(check["id"], "BLOCKED", "invalid submission tree: " + str(error))
            raise StopIteration
        static = [c for c in checks if c["entrypoint"].split(":")[0] in STATIC_MODULES]
        for check in static:
            run_check(rows, check, ctx)
        stage["static"] = "ok"
        lock = None
        if args.runtime_lock is not None:
            try:
                lock = json.loads(args.runtime_lock.read_text())
                from jsonschema import Draft202012Validator
                schema = json.loads((HERE / "contracts/task/interfaces/runtime-lock.schema.json").read_text())
                Draft202012Validator(schema).validate(lock)
            except ImportError:
                lock = None
                infrastructure.append("jsonschema unavailable; runtime lock and evidence cannot be validated")
            except Exception as error:
                lock = None
                infrastructure.append(f"runtime lock unusable: {type(error).__name__}: {error}")
        if args.dataset is not None:
            load_oracle(ctx, args.dataset, lock, stage, infrastructure)
        missing = [flag for flag, value in (("--driver", args.driver), ("--runtime-lock", lock),
                                            ("--dataset", args.dataset)) if value is None]
        if missing:
            note = "supply " + ", ".join(missing)
            ctx.bundle_problem = Missing(note)
            infrastructure.append(note)
        elif ctx.plan is None:
            ctx.bundle_problem = ctx.plan_problem
        elif not (args.driver.is_file() and os.access(args.driver, os.X_OK)):
            ctx.bundle_problem = InfraError("driver is not an executable file")
            infrastructure.append(str(ctx.bundle_problem))
        else:
            collect_evidence(ctx, args, source_hash, lock, stage, infrastructure)
        build = next(c for c in checks if c["id"] == "S20-BLD-001")
        if ctx.bundle is not None:
            run_check(rows, build, ctx)
            build_failed = rows.rows["S20-BLD-001"]["status"] == "FAIL"
            if not build_failed:
                run_replays(ctx, args, lock, stage, infrastructure)
        else:
            build_failed = False
        for check in checks:
            if check in static or check is build and ctx.bundle is not None:
                continue
            if ctx.bundle is None:
                problem = ctx.bundle_problem
                status = "ERROR_INFRA" if isinstance(problem, InfraError) else "INCONCLUSIVE"
                rows.set(check["id"], status, str(problem))
            elif build_failed:
                rows.set(check["id"], "BLOCKED", "offline build failed (S20-BLD-001)")
            else:
                run_check(rows, check, ctx)
    except StopIteration:
        pass
    except KeyboardInterrupt:
        infrastructure.append("grader interrupted; unfinished checks are INCONCLUSIVE")
    gates = [row["status"] for row in rows.ordered() if row["gate"]]
    status = verdict(gates)
    requirement_rows = []
    for requirement in requirements:
        states = [rows.rows[c]["status"] for c in requirement["checks"]]
        requirement_rows.append({"id": requirement["id"], "level": requirement["level"],
                                 "checks": list(requirement["checks"]), "status": verdict(states)})
    result = {"schema": SCHEMA, "task": TASK, "version": VERSION, "status": status, "success": status == "PASS",
              "release_eligible": False, "source_sha256": source_hash, "stage": stage,
              "elapsed_s": round(time.monotonic() - started, 3),
              "performance_metrics": ctx.performance_metrics,
              "gate_summary": {s: gates.count(s) for s in sorted(set(gates))},
              "checks": rows.ordered(), "requirements": requirement_rows, "infrastructure": infrastructure,
              "evidence_origin": "fresh evaluator driver capture, reference oracle and Gloo replay; submission "
                                 "STATUS, logs and self-reported metrics are never evidence"}
    (args.out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps({"task": TASK, "status": status, "result": str(args.out / "result.json")}))
    return {"PASS": 0, "FAIL": 1}.get(status, 2)


if __name__ == "__main__":
    sys.exit(main())
