"""Generate arbitrary-seed oracle requests and evaluate captures in an offline evaluator container."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import secrets
import sys
import time

sys.path.insert(0, "/evaluator")
from common import InfraError, Missing
from context import Context
from evidence import Bundle
from grader import Rows, load_oracle, run_check, run_replays

DATASET = Path("/datasets/wren-corpus-v1")
SUBMISSION = Path("/submission")
LOCK = Path("/runtime-lock.json")
WORK = Path("/observations")
GRADER = Path("/evaluator")


class CheckpointBundle(Bundle):
    def path(self, relative):
        if relative in self.files:
            return super().path(relative)
        # A step that was committed again has the number of its commit after the step.
        parts = Path(relative).parts
        if len(parts) != 3 or parts[1] != "checkpoints" or not re.fullmatch(r"[0-9]+(-[0-9]+)?", parts[2]):
            raise Missing(f"unlisted evidence {relative}")
        files = ("manifest.json", "model.safetensors", "optim.safetensors", "extra.json")
        paths = [super(CheckpointBundle, self).path(f"{relative}/{name}") for name in files]
        return paths[0].parent


def prepare(args):
    import plan
    stage, failures = {}, []
    context = Context(SUBMISSION, WORK)
    load_oracle(context, DATASET, json.loads(LOCK.read_text()), stage, failures)
    if failures:
        raise RuntimeError(failures)
    cases = plan.request(context.plan, context.reference, context.revised_plan)
    for case in cases["cases"]:
        if case["kind"] != "conformance":
            continue
        documents = {}
        actions = []
        for action in case["actions"]:
            identity = action.get("id", "")
            if identity.startswith("docs-"):
                if identity in documents:
                    if documents[identity] != action:
                        raise ValueError(f"lineage probe identity collision for distinct requests: {identity}")
                    continue
                documents[identity] = action
            actions.append(action)
        case["actions"] = actions
    if args.cases:
        names = set(args.cases.split(","))
        cases["cases"] = [c for c in cases["cases"] if c["id"] in names]
        if len(cases["cases"]) != len(names):
            raise ValueError(f"unknown bootstrap case: {names}")
    cases.update(nonce=secrets.token_hex(32))
    (WORK / "request.json").write_text(json.dumps(cases, indent=1) + "\n")


def replay_clean_bootstrap(context, args):
    from grader import REPLAY_ENV, run_child, scrubbed_env
    from verify_train import Run, _compare_artifacts, _compare_numerics
    clean = [case for case in context.request["cases"] if case["kind"] == "clean"]
    if not clean:
        return
    store = args.out / "samples.store"
    context.plan.write_store(store)
    receipts = []
    for case in clean:
        seed, job = case["seed"], case["job"]
        end = job["max_steps"] - 1
        interval = job["checkpoint"]["interval_steps"]
        saved = sorted(set(range(interval - 1, end + 1, interval)) | {end})
        segment = dict(world_size=4, start_step=0, end_step=end, restore=None, save_steps=saved)
        stream = context.stream(seed, job["data"]["mixture"], 32 * job["max_steps"])
        plan = args.out / f"bootstrap-replay-{seed}.json"
        plan.write_text(json.dumps(dict(job=job, stream=stream, segments=[segment])))
        output = args.out / f"bootstrap-reference-{seed}.json"
        code = run_child([str(args.python), "-I", str(GRADER / "replay.py"), "--plan", str(plan), "--store", str(store),
                          "--lock", str(LOCK), "--dataset", str(DATASET), "--out", str(output)],
                         args.out / f"bootstrap-replay-{seed}.log", scrubbed_env(args.out, REPLAY_ENV), 14400, GRADER)
        if code:
            raise RuntimeError(f"bootstrap replay exited {code}")
        raw = json.loads(output.read_text())
        rows = {(row["step"], row["world_size"]): row for row in raw["rows"]}
        run = Run(context, "clean", seed)
        numerics = _compare_numerics(run, rows, f"bootstrap-{seed}")
        commits = _compare_artifacts(context, run, rows, raw["final_model"])
        receipts.append(dict(seed=seed, exact_steps=run.check_exact(), numerical_rows=numerics, commits=commits,
                             final_model=raw["final_model"]))
    (args.out / "bootstrap-replay-receipt.json").write_text(json.dumps(receipts, indent=2) + "\n")


def evaluate(args):
    lock = json.loads(LOCK.read_text())
    native = WORK / "native"
    native.mkdir()
    context = Context(SUBMISSION, native)
    args.out, args.python = native, Path("/opt/s20/bin/python3")
    args.dataset, args.runtime_lock = DATASET, LOCK
    stage, failures = {}, []
    load_oracle(context, DATASET, lock, stage, failures)
    request = (WORK / "request.json").read_bytes()
    context.request = json.loads(request)
    context.lock = lock
    capture = WORK / "capture"
    digest = context.request["submission_sha256"]
    # Without a usable capture or replay only the checks that need it stay open.
    try:
        context.bundle = CheckpointBundle(capture, json.loads((capture / "capture.json").read_bytes()), context.request,
                                context.request["nonce"], digest, hashlib.sha256(request).hexdigest(), lock)
        stage["capture"] = len(context.bundle.cases)
    except Exception as error:
        context.bundle_problem = InfraError(f"capture unusable: {type(error).__name__}: {error}")
        failures.append(str(context.bundle_problem))
    if not args.cases and context.bundle is not None and context.bundle.capture["build"]["exit_code"] == 0:
        try:
            run_replays(context, args, lock, stage, failures)
        except Exception as error:
            failures.append(f"replay failed: {type(error).__name__}: {error}")
    write_results(context, native, digest, stage, failures, submission_run=args.submission_run and not args.cases)
    if args.cases:
        replay_clean_bootstrap(context, args)


def verified_failure(context, result):
    """Only provide supplemental proof for an incomplete run without evaluator errors."""
    from verify_data import packing_crc_proof

    rows = result["checks"]
    statuses = {item["status"] for row in rows for item in [row, *row.get("seeds", [])]}
    if result["infrastructure"] or "INCONCLUSIVE" not in statuses or statuses - {"PASS", "FAIL", "INCONCLUSIVE"}:
        return None
    gate = next((row for row in rows if row["id"] == "S20-PCK-001" and row["gate"]), None)
    if not gate or gate["status"] != "FAIL" or any(s["status"] not in ("PASS", "FAIL") for s in gate["seeds"]):
        return None
    if any(case.raw["outcome"] == "infra_error" for case in context.need_bundle().cases.values()):
        return None
    for seed in gate["seeds"]:
        if seed["status"] == "FAIL":
            try:
                proof = packing_crc_proof(context, seed["seed"])
            except Missing:
                continue
            if proof:
                return proof
    return None


def write_results(context, native, digest, stage, failures, *, submission_run=False):
    checks = json.loads((GRADER / "checks.json").read_text())
    rows = Rows(checks, native)
    start = time.monotonic()
    for check in checks:
        run_check(rows, check, context)
    result = dict(task="S20", source_sha256=digest, elapsed_s=time.monotonic() - start,
                  stage=stage, infrastructure=failures, checks=rows.ordered(),
                  performance_metrics=context.performance_metrics,
                  performance_diagnostics=dict(context.performance_diagnostics, observed_costs=context.observed_costs))
    if submission_run and (proof := verified_failure(context, result)):
        result["verified_failure"] = proof
    (native / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("prepare", "evaluate"))
    parser.add_argument("--cases")
    parser.add_argument("--submission-run", action="store_true")
    options = parser.parse_args()
    (prepare if options.mode == "prepare" else evaluate)(options)
