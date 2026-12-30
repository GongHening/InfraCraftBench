"""S20 (Wren): source digest, reference plan, Gloo replay and the result row of every check.

Never imports or executes submission code. Missing evidence yields INCONCLUSIVE,
evaluator faults yield ERROR_INFRA or VERIFIER_BUG rows.
"""
from __future__ import annotations

import hashlib
import importlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time

from common import Blocked, Failure, InfraError, Missing, verdict
from context import Context

HERE = Path(__file__).resolve().parent
IGNORED = {".git", "build", "target", "__pycache__", ".pytest_cache"}
REPLAY_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
              "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}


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
        try:
            return child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()
            return 124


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
