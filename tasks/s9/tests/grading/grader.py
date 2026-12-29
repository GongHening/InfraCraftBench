#!/usr/bin/env python3
"""S9 (Bramble) development evaluator. Run only inside a disposable evaluator sandbox.

  python3 grader.py --submission DIR --out DIR [--topology-evidence FILE --evidence-key-file FILE]

Builds a clean copy of the submission, runs the local behavioral plans against
evaluator-owned proxies, reduces the signed 24-node evidence when provided, and
writes OUT/result.json (infracraftbench-standalone-result-v1). Exit 0/1/2 = PASS/FAIL/INCONCLUSIVE.
"""
import argparse
import hashlib
import json
import os
import secrets
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import evidence  # noqa: E402
import local_checks  # noqa: E402
import performance  # noqa: E402
import scenarios  # noqa: E402
import topology_checks  # noqa: E402
from common import InfraError, Missing, reduce, run_predicate  # noqa: E402

TOP_LEVEL_IGNORED = {"bin", "lib"}
IGNORED = {".git", "target", "__pycache__", ".pytest_cache", "node_modules"}
TOOLS = ("bash", "go", "cargo", "rustc", "cc", "python3")
ARTIFACTS = ("bin/bramble-origin", "bin/bramble-controller", "bin/brambled")
VERSION = "1.0.0-dev"


class InvalidSubmission(ValueError):
    """A source-tree violation found before any participant code runs."""


class Interrupted(BaseException):
    pass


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


def build_stage(ctx):
    """S9-BLD-001: offline build of a clean copy. Returns (status, detail)."""
    copy_clean(ctx.submission, ctx.build)
    log = ctx.out / "build.log"
    with log.open("wb") as stream:
        process = subprocess.Popen(["bash", "build.sh"], cwd=ctx.build, env=ctx.env, stdin=subprocess.DEVNULL,
                                   stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            rc = process.wait(timeout=1800)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            return "INCONCLUSIVE", {"watchdog_expired": True, "log": "build.log"}
    missing = [a for a in ARTIFACTS if not os.access(ctx.build / a, os.X_OK)]
    if not (ctx.build / "lib/libbramble_native.so").is_file():
        missing.append("lib/libbramble_native.so")
    if not (ctx.build / "loader/bramble_loader/__init__.py").is_file():
        missing.append("loader/bramble_loader")
    status = "PASS" if rc == 0 and not missing else "FAIL"
    return status, {"exit_code": rc, "missing_artifacts": missing, "log": "build.log"}


class Context:
    def __init__(self, submission, out, nonce):
        self.submission = submission
        self.out = out
        self.work = out / "work"
        self.build = self.work / "submission"
        self.env = scrubbed_env(self.work)
        self.nonce = nonce
        self.python = sys.executable
        self.local = {}


def entry(check):
    module, function = check["entrypoint"].split(":", 1)
    return module, function


def main():
    if not __debug__:
        raise SystemExit("python -O is unsupported: assertions are evaluator predicates")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--topology-evidence", type=Path)
    parser.add_argument("--evidence-key-file", type=Path)
    args = parser.parse_args()
    source = args.submission.resolve()
    out = args.out.resolve()
    if not source.is_dir():
        parser.error("--submission must be a directory")
    if out == source or source in out.parents or out in source.parents:
        parser.error("--out and --submission must be disjoint")
    for external in (args.topology_evidence, args.evidence_key_file):
        if external is not None:
            resolved = external.resolve()
            if resolved == source or source in resolved.parents:
                parser.error("evaluator evidence and keys must not come from the submission")
    if out.exists() and any(out.iterdir()):
        parser.error("--out must be absent or empty")
    out.mkdir(parents=True, exist_ok=True)
    out.chmod(0o700)

    def interrupt(signum, frame):
        raise Interrupted()
    signal.signal(signal.SIGTERM, interrupt)

    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "requirements.json").read_text())
    definitions = {c["id"]: c for c in checks}
    rows, partial, infrastructure = {}, [], []
    stage = {"source": "not_run", "build": "not_run", "local": "not_run", "topology": "not_run"}
    started = time.monotonic()
    source_hash = None
    nonce = secrets.token_bytes(32)

    def finalize(row):
        rows[row["id"]] = row
        partial.append(row)
        tmp = out / "partial-results.json.tmp"
        tmp.write_text(json.dumps(partial, indent=1, default=str))
        tmp.replace(out / "partial-results.json")

    def plain(check_id, status, detail):
        c = definitions[check_id]
        finalize({"id": check_id, "requirements": c["requirements"], "gate": c["gate"], "status": status, "detail": detail})

    def with_seeds(check_id, per_seed):
        c = definitions[check_id]
        seeds = [{"seed": s, "status": per_seed[s][0], "detail": per_seed[s][1]} for s in c["seeds"]]
        finalize({"id": check_id, "requirements": c["requirements"], "gate": c["gate"],
                  "status": reduce([s["status"] for s in seeds]), "detail": "per-seed results", "seeds": seeds})

    def settle_rest(status, detail):
        for c in checks:
            if c["id"] not in rows:
                plain(c["id"], status, detail)

    interrupted = False
    try:
        try:
            source_hash = source_digest(source)
            stage["source"] = "ok"
        except InvalidSubmission as exc:
            stage["source"] = "invalid"
            plain("S9-BLD-001", "FAIL", str(exc))
            settle_rest("BLOCKED", "invalid submission source tree")
        if stage["source"] == "ok":
            missing = [t for t in TOOLS if shutil.which(t) is None]
            if sys.version_info < (3, 11):
                missing.append("python>=3.11 for the engine host")
            if missing:
                stage["build"] = "toolchain_unavailable"
                infrastructure.append("evaluator toolchain missing: " + ", ".join(missing))
                settle_rest("INCONCLUSIVE", "evaluator toolchain missing: " + ", ".join(missing))
        if stage["source"] == "ok" and not rows:
            ctx = Context(source, out, nonce)
            try:
                status, detail = build_stage(ctx)
            except (OSError, shutil.Error) as exc:
                status, detail = "ERROR_INFRA", "build could not be started: {}".format(exc)
                infrastructure.append(detail)
            stage["build"] = {"PASS": "ok", "FAIL": "failed"}.get(status, "infrastructure_unavailable")
            row = {"id": "S9-BLD-001", "requirements": definitions["S9-BLD-001"]["requirements"], "gate": True,
                   "status": status if status in ("PASS", "FAIL") else "INCONCLUSIVE", "detail": detail}
            if status in ("PASS", "FAIL"):
                row["seeds"] = [{"seed": s, "status": status} for s in definitions["S9-BLD-001"]["seeds"]]
            finalize(row)
            if status == "FAIL":
                settle_rest("BLOCKED", "offline build failed")
            elif status != "PASS":
                settle_rest("INCONCLUSIVE", "build stage unavailable")
            else:
                run_local(ctx, checks, with_seeds, stage)
                run_topology(args, source_hash, checks, definitions, plain, with_seeds, stage, infrastructure)
    except Interrupted:
        interrupted = True
        settle_rest("INCONCLUSIVE", "evaluation interrupted")
    except Exception as exc:  # noqa: BLE001 - the grader must always write a result
        infrastructure.append("grader failure: {}: {}".format(type(exc).__name__, exc))
        settle_rest("VERIFIER_BUG", "grader failure: {}: {}".format(type(exc).__name__, exc))

    ordered = [rows[c["id"]] for c in checks]
    overall = reduce([r["status"] for r in ordered if r["gate"]])
    req_rows = []
    for requirement in requirements:
        states = [rows[cid]["status"] for cid in requirement["checks"]]
        req_rows.append({"id": requirement["id"], "level": requirement["level"], "checks": requirement["checks"],
                         "status": reduce(states)})
    result = {"schema": "infracraftbench-standalone-result-v1", "task": "S9", "version": VERSION, "status": overall,
              "success": overall == "PASS", "release_eligible": False, "source_sha256": source_hash,
              "stage": stage, "interrupted": interrupted, "elapsed_s": time.monotonic() - started,
              "checks": ordered, "requirements": req_rows, "infrastructure": infrastructure,
              "performance_metrics": performance.collect(
                  rows, definitions["S9-ROL-001"]["seeds"], json.loads((HERE.parent / "performance.json").read_text())),
              "limitations": ["Relative performance comparison is handled by the supervisor.",
                              "24-node checks require the external driver's signed evidence bundle."]}
    (out / "result.json").write_text(json.dumps(result, indent=1, default=str, allow_nan=False) + "\n")
    print(json.dumps({"task": "S9", "status": overall, "result": str(out / "result.json")}))
    return {"PASS": 0, "FAIL": 1}.get(overall, 2)


def run_local(ctx, checks, with_seeds, stage):
    local = [c for c in checks if entry(c)[0] == "local_checks"]
    seeds = sorted({s for c in local for s in c["seeds"]})
    for seed in seeds:
        for plan in scenarios.PLANS:
            ctx.local[(seed, plan)] = scenarios.execute(ctx, seed, plan)
            progress = ctx.out / "local-progress.json"
            progress.write_text(json.dumps(sorted("{}:{}".format(*k) for k in ctx.local)))
    stage["local"] = "ok"
    for c in local:
        function = getattr(local_checks, entry(c)[1])
        per_seed = {seed: run_predicate(function, ctx, seed) for seed in c["seeds"]}
        with_seeds(c["id"], per_seed)


def run_topology(args, source_hash, checks, definitions, plain, with_seeds, stage, infrastructure):
    topo = [c for c in checks if entry(c)[0] == "topology_checks"]
    seeds = sorted({s for c in topo for s in c["seeds"]})
    try:
        payload, runs = evidence.load(args.topology_evidence, args.evidence_key_file, source_hash, seeds)
    except (Missing, InfraError) as exc:
        stage["topology"] = "unavailable"
        status = "ERROR_INFRA" if isinstance(exc, InfraError) else "INCONCLUSIVE"
        if status == "ERROR_INFRA":
            infrastructure.append(str(exc))
        for c in topo:
            plain(c["id"], status, "topology evidence unavailable: {}".format(exc))
        return
    release = payload["release"]
    validity = {key: run_predicate(evidence.validate, run, release) for key, run in runs.items()}
    stage["topology"] = "ok"
    for c in topo:
        plans = topology_checks.PLANS_FOR[c["id"]]
        function = topology_checks.FUNCTIONS[c["id"]]
        trials = {}
        for plan in plans:
            for seed in c["seeds"]:
                valid = validity[(plan, seed)]
                if valid[0] != "PASS":
                    trials[(plan, seed)] = ("INCONCLUSIVE" if valid[0] == "FAIL" else valid[0],
                                            "invalid trial: {}".format(valid[1]))
                else:
                    trials[(plan, seed)] = run_predicate(function, release, runs[(plan, seed)])
        if c["id"] == "S9-ROL-001":
            plain(c["id"], reduce([v[0] for v in trials.values()]),
                  {"trials": {f"{p}:{s}": {"status": state, "detail": detail}
                              for (p, s), (state, detail) in trials.items()}})
        else:
            per_seed = {}
            for seed in c["seeds"]:
                states = [trials[(plan, seed)][0] for plan in plans]
                per_seed[seed] = (reduce(states), {plan: trials[(plan, seed)] for plan in plans})
            with_seeds(c["id"], per_seed)


if __name__ == "__main__":
    sys.exit(main())
