"""Run independent topology collectors and reduce the profile's authored checks."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tarfile
import time
from types import SimpleNamespace
import traceback

import evidence
import grader
import observe
import predicates
from cbtools.runtime.blobstore import create_weights
from cluster import docker, install_shutdown_handlers, labels
from preflight import PHYSICAL_CORES, physical_cores
from seal_evidence import main as seal_main

HERE = Path(__file__).resolve().parent     # tasks/s11/tests
TASK = HERE.parent                         # tasks/s11
BUILD_TIMEOUT_S = 1800


def dump(path, value):
    path.write_text(json.dumps(grader.plain(value), indent=2) + "\n")


def topology_config(args, scratch, sim):
    cpu_by_core = physical_cores()
    selected = [cpu_by_core[key] for key in sorted(cpu_by_core)][:PHYSICAL_CORES]
    nodes = {
        "gw": selected[:4], "n1": selected[4:6], "n2": selected[7:9],
        "n3": selected[10:12], "n4": selected[13:15],
    }
    return {
        "inner_role_owner": os.environ.get("CB_S11_EVALUATOR"),
        "inner_role_receipt": str(args.out / "inner-roles.jsonl"),
        "native": str(sim), "weights": str(scratch / "weights"),
        "vocab": os.environ["SIMACCEL_VOCAB"], "idnode": str(scratch / "runtime/idnode"),
        "build_image": args.build_image, "node_image": args.node_image,
        "work_dir": str(scratch / "w"), "audit_resources": True,
        "client_cpus": selected[18:20], "grader_cpus": [selected[i] for i in (6, 9, 12, 15, 16, 17)],
        "nodes_cpus": nodes, "physical_cores": [{"package": p, "core": c, "cpu": cpu_by_core[p,c]}
                                                 for p,c in sorted(cpu_by_core)[:PHYSICAL_CORES]],
        "runtime_lib_mounts": runtime_mounts(sim),
    }


def runtime_mounts(sim):
    return [
        (str(sim / "client/build/libsimaccel.so"), "/opt/infracraftbench/lib/libsimaccel.so"),
        (os.environ["SIMTOK_LIB"], "/opt/infracraftbench/lib/libsimtok.so"),
        (os.environ["SIMACCEL_VOCAB"], "/opt/infracraftbench/share/simtok-v0.merges"),
    ]


def pack_file(path):
    if not path.is_file():
        return
    target = path.with_suffix(path.suffix + ".gz")
    with path.open("rb") as reader, gzip.open(target, "wb", compresslevel=3) as writer:
        shutil.copyfileobj(reader, writer)
    path.unlink()


def archive_arm(directory, raw_id):
    raw = directory / "raw" / raw_id
    if raw.is_dir():
        compressed = directory / f"{raw_id}-raw.tar.gz"
        with tarfile.open(compressed, "w:gz", compresslevel=3) as bundle:
            bundle.add(raw, arcname=raw_id)
        shutil.rmtree(raw)


def copy_submission(source, destination):
    """Copy the tree without symbolic links: the links of a gradable tree stay inside it."""
    try:
        shutil.copytree(source, destination, ignore=shutil.ignore_patterns(*grader.IGNORED))
    except (OSError, shutil.Error) as exc:
        raise grader.InvalidSubmission("the source tree cannot be copied: " + str(exc)[:2000]) from exc


def prepare_application(source, destination, uid, gid):
    shutil.copytree(source, destination)
    for parent, directories, files in os.walk(destination):
        os.chown(parent, uid, gid)
        for name in directories + files:
            os.chown(Path(parent) / name, uid, gid)


def build_application(args, role, app, sim):
    log = args.out / f"{role}.build.log"
    started = time.monotonic()
    mounts = [value for host, guest in runtime_mounts(sim) for value in ("-v", f"{host}:{guest}:ro")]
    name = f"s11-{role}-{secrets.token_hex(4)}"
    detail = {"log": log.name}
    try:
        with log.open("wb") as stream:
            detail["exit_code"] = docker(
                "run", "--rm", "--network", "none", *labels("build"),
                "--name", name, "--user", f"{args.uid}:{args.gid}",
                "--cap-drop=ALL", "--security-opt=no-new-privileges", "--pids-limit", "512", "--cpus", "4", "--memory", "8g",
                "-e", "GOCACHE=/tmp/go-cache", "-v", f"{app}:/app", *mounts, "-w", "/app",
                args.build_image, "bash", "build.sh", check=False, stdout=stream, stderr=subprocess.STDOUT, timeout=BUILD_TIMEOUT_S,
            ).returncode
    except subprocess.TimeoutExpired:
        docker("rm", "-f", name, check=False, capture_output=True)
        detail.update(exit_code=None, problem=f"the build did not finish within {BUILD_TIMEOUT_S} s")
    detail["missing_artifacts"] = [name for name in grader.ARTIFACTS
                                   if not ((app / name).is_file() and os.access(app / name, os.X_OK))]
    detail["elapsed_s"] = round(time.monotonic() - started, 3)
    return "PASS" if detail["exit_code"] == 0 and not detail["missing_artifacts"] else "FAIL", detail


def run_sdk(rec, args, checks, status, app, infra):
    name = "s11-sdk-" + secrets.token_hex(5)
    env = grader.child_environment(args.scratch / "sdk")
    try:
        docker("network", "create", "--internal", *labels(), name, capture_output=True)
        addr = docker("network", "inspect", "--format", "{{(index .IPAM.Config 0).Gateway}}",
                      name, capture_output=True, text=True).stdout.strip()
        os.environ.update(CB_S11_SDK_NETWORK=name, CB_S11_SDK_ADDRESS=addr, CB_S11_SDK_IMAGE=args.node_image)
        grader.sdk_phase(rec, checks, status, app, env, args.out, infra)
    finally:
        docker("network", "rm", name, check=False, capture_output=True)


def record_arm(output, file, document):
    """Bind the observed wire and topology summary to the archived capture."""
    capture = file.with_suffix(file.suffix + ".gz")
    calls = document["calls"]
    if not calls:
        return
    seed = document["seed"]
    case = f"{document['plan']}/{seed}"
    sent = min(call["sent_ms"] for call in calls)
    ended = max(call["ended_ms"] for call in calls)
    with capture.open("rb") as reader:
        digest = hashlib.sha256()
        for block in iter(lambda: reader.read(1024 * 1024), b""):
            digest.update(block)
    row = {
        "case": case, "seed": seed, "capture": str(capture.relative_to(output)),
        "wire_calls": len(calls), "responded": sum(call["status"] > 0 for call in calls),
        "first_send_ms": sent, "last_end_ms": ended, "wire_span_ms": ended - sent,
        "simulated_devices": sum(node["device"] is not None for node in document["topology"]["nodes"]),
        "capture_sha256": digest.hexdigest(),
    }
    with (output / "arm-observations.jsonl").open("a") as stream:
        stream.write(json.dumps(row) + "\n")


def attempt(infra, stage, step, *args, **kwargs):
    """Run one stage of the evaluator. A failure is recorded and leaves only the checks of the stage unobserved."""
    try:
        return step(*args, **kwargs)
    except Exception as exc:
        traceback.print_exc()
        infra.append({"stage": stage, "problem": f"{type(exc).__name__}: {exc}"})
        return None


def native_arm(function, args, archive, raw_id, file, infra):
    archive.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    document = attempt(infra, raw_id, function, args)
    for problem in (document or {}).get("problems", {}).items():
        infra.append({"stage": raw_id, "problem": ": ".join(problem)})
    attempt(infra, raw_id + " capture", pack_file, file)
    if document is not None:
        attempt(infra, raw_id + " receipt", record_arm, archive.parent, file, document)
    attempt(infra, raw_id + " archive", archive_arm, archive, raw_id)
    print(f"{archive.name}/{raw_id} {'observed' if document else 'not observed'} {time.monotonic() - started:.1f}s", flush=True)


def pacing_receipts(out, sends_on, control_on):
    """Report the CPU placement and the observed send times of the mixed captures."""
    rows = []
    arms = [f"mixed-{seed}" for seed in evidence.SEEDS]
    for name in arms:
        path = out / "evidence" / f"{name}-raw.tar.gz"
        if not path.is_file():
            continue
        with tarfile.open(path) as raw:
            controls = {item.name.removeprefix(f"{name}/pacing-control-").removesuffix(".json"):
                        json.load(raw.extractfile(item))
                        for item in raw.getmembers() if item.name.startswith(f"{name}/pacing-control-")}
            try:
                contacts = json.load(raw.extractfile(f"{name}/network-contacts.json"))
            except KeyError:
                contacts = {}
        timing_fields = ("scheduled_ms", "armed_ms", "clock_woke_ms", "wire_sent_ms", "wire_send_cpu")
        # A request that the service refused or never answered enters no latency.
        answered = [row for row in contacts.values() if "headers_received_ms" in row]
        timing = [row for row in answered if all(key in row for key in timing_fields)]
        cpu_ids = sorted({row["wire_send_cpu"] for row in timing})
        row = {
            "capture": f"evidence/{name}", "control": controls, "wire_cpu_ids": cpu_ids,
            "clock_samples": len(timing),
            "max_arm_lateness_ms": max((row["armed_ms"] - row["scheduled_ms"] for row in timing), default=None),
            "max_wake_lateness_ms": max((row["clock_woke_ms"] - row["scheduled_ms"] for row in timing), default=None),
            "max_send_lateness_ms": max((row["wire_sent_ms"] - row["scheduled_ms"] for row in timing), default=None),
            "max_wake_to_sent_ms": max((row["wire_sent_ms"] - row["clock_woke_ms"] for row in timing), default=None),
            "placement_valid": cpu_ids == [sends_on] and bool(controls) and len(timing) == len(answered)
                               and all(row["cpu_affinity"] == [control_on] for row in controls.values()),
        }
        rows.append(row)
    return rows


def pacing_problem(rows):
    """Why the paced sends of the mixed plan cannot support its latency measurements."""
    if len(rows) != len(evidence.SEEDS):
        return "the send clock of the paced plan was not observed"
    if not all(row["placement_valid"] for row in rows):
        return "paced sends or their controls did not run on their own CPU"
    return None


def performance_floor(directory):
    """Report the earliest-production bound using the run's actual device constants."""
    report = {}
    for seed in evidence.SEEDS:
        name = f"mixed-{seed}"
        capture = directory / "runs" / f"{name}.json.gz"
        archive = directory / f"{name}-raw.tar.gz"
        if not capture.is_file() or not archive.is_file():
            continue
        constants = []
        with tarfile.open(archive, "r:gz") as raw:
            for node in evidence.ENGINE_NODES:
                with raw.extractfile(f"{name}/{node}-device-info.json") as stream:
                    info = json.load(stream)
                model = next(m for m in info["loaded"] if (m["model_id"], m["version"]) == ("sim-7b", "v1"))
                constants.append(model["latency"])
        with gzip.open(capture, "rt", encoding="utf-8") as reader:
            run = json.load(reader)
        start = next(p["start_ms"] for p in run["phases"] if p["name"] == "disagg")
        eligible = predicates._population(run["calls"], "disagg", start)
        floors = []
        for call in eligible:
            oracle = call["oracle"]
            if oracle is None or len(oracle["token_ids"]) < 16:
                continue
            prompt = oracle["prompt_tokens"]
            # Ignore context growth, batching and other positive charges.
            floors.append(min(c["c0_ns"] + c["c3_ns_per_seq"] + c["c4_ns_per_ctx"] * prompt
                              for c in constants) / 1e6)
        if not floors:
            continue
        floor = predicates.quantile(floors, 0.9)
        result = {"eligible_streams": len(eligible), "streams_with_at_least_16_tokens": len(floors),
                  "optimistic_p90_ms": floor}
        report[seed] = result
    return report


def prepare_source(scratch, submission):
    """The tree to grade and its digest."""
    source = scratch / "source"
    if submission is not None:
        copy_submission(submission, source)
    else:
        shutil.copytree(TASK / "environment/app", source, symlinks=True)
        subprocess.run([str(TASK / "solution/solve.sh"), str(source)], check=True)
    return source, grader.source_digest(source)


def collect_plans(args, app, config, config_path, infra):
    """Run every plan on its own deployment. Returns {(plan, seed): {channel: problem}} beside the captures."""
    import paced_observe

    directory = args.out / "evidence"
    private = args.scratch / "grading/pair-seed"
    pair = private.read_bytes() if private.exists() else secrets.token_bytes(32)
    private.unlink(missing_ok=True)
    for plan in evidence.PLANS:
        collector = paced_observe if plan == "mixed" else observe
        for seed in evidence.SEEDS:
            run_id = f"{plan}-{seed}"
            salt = hashlib.sha256(f"S11:{plan}:{seed}:".encode() + pair).digest()[:16]
            native_arm(collector.measure, SimpleNamespace(app=app, config=config_path, out=directory,
                                                         plan=plan, seed=seed, salt=salt),
                       directory, run_id, directory / "runs" / f"{run_id}.json", infra)
    pacing = attempt(infra, "pacing", pacing_receipts, args.out, *config["client_cpus"]) or []
    dump(args.out / "pacing-observations.json", pacing)
    dump(args.out / "device-floor.json", attempt(infra, "device floor", performance_floor, directory) or {})
    problem = pacing_problem(pacing)
    return {("mixed", seed): {"pacing": problem} for seed in evidence.SEEDS} if problem else {}


def reduce_evidence(args, recorder, checks, source_hash, problems, infra):
    directory = args.out / "evidence"
    key = args.scratch / "evidence.key"
    with open(key, "xb", opener=lambda path, flags: os.open(path, flags, 0o600)) as stream:
        stream.write(secrets.token_bytes(32))
    meta = args.out / "bundle-meta.json"
    profile = json.loads((HERE / "profile.json").read_text())["profile"]
    dump(meta, {"run_id": os.environ["CB_SINGLE_HOST_RUN"], "collector_version": profile,
                "source_sha256": source_hash,
                "created_utc": datetime.now(timezone.utc).isoformat()})
    seal_main(["--dir", str(directory), "--key-file", str(key), "--meta", str(meta)])
    grader.topology_phase(recorder, checks, SimpleNamespace(topology_evidence=directory, evidence_key_file=key,
                                                            problems=problems), source_hash, infra)


def evaluate(args, recorder, checks, infra):
    by_id = {check["id"]: check for check in checks}

    def local(check_id, status, detail, seed_detail=None):
        recorder.finish(check_id, status, detail, seeds=grader.per_seed(by_id[check_id], status, seed_detail or detail))

    config_path = args.out / "cluster-config.json"
    try:
        original, source_hash = prepare_source(args.scratch, args.submission)
    except grader.InvalidSubmission as exc:
        local("S11-BLD-001", "FAIL", str(exc))
        recorder.finish_all("BLOCKED", "invalid submission source tree")
        return
    sim = args.scratch / "runtime/simaccel"
    config = topology_config(args, args.scratch, sim)
    dump(config_path, config)
    create_weights(Path(config["weights"]), {"platform": {"base_models": [{"id": "sim-7b-v1", "files": [256]*6+[192]}],
                                                          "adapters": {"names": []}}}, 1)
    shutil.copyfile(Path(config["weights"]) / "manifests.jsonl", args.out / "weights.jsonl")
    os.sched_setaffinity(0, config["client_cpus"])
    dump(args.out / "source-identities.json", {
        "reference_or_submission": source_hash,
        "pacing_sha256": hashlib.sha256(Path(os.environ["CB_S11_DEADLINE_SEND"]).read_bytes()).hexdigest(),
        "oracle": evidence.oracle_digest(),
    })
    requirements = json.loads((HERE / "grading/requirements.json").read_text())
    claims = attempt(infra, "STATUS.yaml", grader.status_check.check_status, original, requirements)
    if claims is not None:
        local("S11-STS-001", *claims)
    app = args.scratch / "participant"
    prepare_application(original, app, args.uid, args.gid)
    build_status, build_detail = build_application(args, "participant", app, sim)
    local("S11-BLD-001", build_status, build_detail, "offline Docker build")
    if build_status != "PASS":
        recorder.finish_all("BLOCKED", "participant build failed")
        return
    attempt(infra, "SDK", run_sdk, recorder, args, checks, build_status, app, infra)
    problems = collect_plans(args, app, config, config_path, infra)
    attempt(infra, "evidence", reduce_evidence, args, recorder, checks, source_hash, problems, infra)


def fault_evidence(rows, metrics, reference):
    """Expose the observed fault populations and prefill readiness without scoring either."""
    diagnostics = {}
    result = {"performance_diagnostics": diagnostics}
    for row in rows:
        if row["id"] not in {"S11-FLT-002", "S11-FLT-003"} or row["status"] != "PASS":
            continue
        seeds = row.get("seeds", [])
        if not seeds or [s["seed"] for s in seeds] != list(evidence.SEEDS) or any(s["status"] != "PASS" for s in seeds):
            continue
        details = [s["detail"]["fault-recovery"] for s in seeds]
        diagnostics[row["id"]] = {str(s["seed"]): s["detail"] for s in seeds}
        metric = "decode_resume_max_ms"
        if reference and row["id"] == "S11-FLT-002" and metric not in metrics and all(
                detail.get(metric, "missing") is None and _all_content_before_faults(detail.get("faults"))
                for detail in details):
            result["performance_exemptions"] = {metric: "All affected streams delivered every token before each decode fault."}
    return result


def _all_content_before_faults(faults):
    return (isinstance(faults, list) and len(faults) == 2
            and {f.get("kind") for f in faults} == {"DEVICE_ERROR", "ENGINE_KILL"}
            and all(type(f.get("streams")) is int and f["streams"] >= 3
                    and type(f.get("complete_before_fault")) is int and f["complete_before_fault"] == f["streams"]
                    for f in faults))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("out", "scratch", "submission"):
        parser.add_argument("--" + name, type=Path, required=name != "submission")
    for name in ("build-image", "node-image"):
        parser.add_argument("--" + name, required=True)
    for name in ("uid", "gid"):
        parser.add_argument("--" + name, type=int, required=True)
    args = parser.parse_args()
    started = time.monotonic()
    checks = json.loads((HERE / "grading/checks.json").read_text())
    recorder, infra = grader.Recorder(checks, args.out), []
    attempt(infra, "evaluation", evaluate, args, recorder, checks, infra)
    rows = recorder.ordered()
    status = grader.verdict([r["status"] for r in rows if r["gate"]])
    metrics = attempt(infra, "metrics", grader.performance_metrics, rows)
    observations = attempt(infra, "fault observations", fault_evidence, rows, metrics or {},
                           args.submission is None and status == "PASS" and metrics is not None) or {}
    dump(args.out / "native.json", {"status": status, "checks": rows,
                                   "performance_metrics": metrics or {}, **observations,
                                   "infrastructure": infra, "elapsed_s": round(time.monotonic() - started, 3)})
    return {"PASS": 0, "FAIL": 1}.get(status, 2)


if __name__ == "__main__":
    install_shutdown_handlers()
    raise SystemExit(main())
