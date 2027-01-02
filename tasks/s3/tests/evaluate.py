"""Run compact Juniper cases and retain independent single-host observations."""
import argparse
import concurrent.futures
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import traceback
import uuid

from ack_window import ManifestWindow
from cluster import Cluster, DETERMINISM, PY_ROOT, bind, build, discard, docker
from compact_plan import case_matrix, invalid_matrix, stop_case
from control import ControlCluster
from observations import CatalogSampler, Sampler, generation_inventory, verify_processing
from observe import PhaseObserver, tensor_hash
import deliverables
from prepare import HERE, IMAGE, TASK, install, prepare, runtime, sha


def read_lines(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def capture_final(cluster):
    local = cluster.shared / "ckpt" / cluster.job / "final.safetensors"
    mirror = cluster.blob.objects / cluster.job / "final.safetensors"
    if not local.is_file() or not mirror.is_file():
        return None
    return {"local": sha(local), "remote": sha(mirror), "tensor": tensor_hash(local)}


def capture_retained(cluster):
    local = cluster.shared / "ckpt" / cluster.job
    remote = cluster.blob.objects / cluster.job
    captured = {}
    if not local.is_dir():
        return captured
    for generation in local.iterdir():
        if not generation.is_dir() or not generation.name.isdecimal():
            continue
        rows = {}
        for file in generation.rglob("*"):
            if file.is_file():
                relative = file.relative_to(generation)
                other = remote / generation.name / relative
                rows[str(relative)] = [sha(file), sha(other) if other.is_file() else None]
        captured[generation.name] = rows
    return captured


def run_case(work, out, interpreter, args, case, cpus):
    mode, kind = case["role"], case["kind"]
    cluster_type = Cluster if mode == "sut" else ControlCluster
    result = {"case": case, "provisioned": False, "failures": {}, "observer_errors": [], "audit_rejected": []}
    cluster = cluster_type(work, out / "cases" / case["id"], interpreter, args.assets, args.run_id, args.image, cpus)
    if mode != "sut":
        cluster.control = "baseline_idtrain.py" if mode == "baseline" else "comparison_idtrain.py"
    observer = None
    sampler = None
    catalog_sampler = None

    def keep(name, observation):
        """Store one observation. If it fails, only the checks that read it are affected."""
        try:
            result[name] = observation()
        except Exception as error:
            result["failures"][name] = repr(error)

    def inventory():
        return {**generation_inventory(cluster), "at_ns": time.monotonic_ns()}

    def shutdown_inventory():
        # The services have stopped, so nothing changes the retained generations any more.
        keep("shutdown_inventory", inventory)
        keep("retained", lambda: capture_retained(cluster))

    try:
        observer = cluster.observer = PhaseObserver(cluster, case["faults"], case["job"]["seed"])
        cluster.provision()
        result["provisioned"] = True
        if mode == "sut":
            cluster.start()
            if case["expected_terminal"] != "COMPLETED":
                cluster.blob.on_manifest_install = observer.capture_installation
        for fault in case["faults"]:
            if fault["kind"] == "manifest_ack":
                cluster.blob.manifest_window = ManifestWindow(observer, fault)
        sampler = Sampler(cluster)
        if kind == "stop_running":
            cluster.submit(case["job"])
            cluster.await_training(case["timeout_seconds"])
            result["training"] = True
            # A live controller could start a new cohort on a node that is already stopping.
            cluster.deploy("controller", "stop")
        elif mode == "sut":
            if kind == "clean":
                keep("deploy_health", cluster.verify_deploy)
            if case["id"] == "sut-clean-31":
                keep("route_probes", cluster.probe_routes)
                keep("invalid_probes", lambda: [
                    {"id": probe["id"], "reply": cluster.call("/api/v1/jobs", probe["body"])} for probe in invalid_matrix()])
            if kind == "cancel":
                cluster.submit_cli(case["job"])
            else:
                cluster.submit(case["job"], case.get("fallback_name"))
            catalog_sampler = CatalogSampler(cluster)
            for fault in case["faults"]:
                if fault["kind"] == "blob_503":
                    cluster.blob.arm_first_shard_503(fault["trigger_step"], fault["duration_seconds"])
            keep("terminal", lambda: cluster.wait(case["timeout_seconds"]))
            # A job that cannot be queried any more still leaves its storage, audit and process evidence.
            terminal = result.setdefault("terminal", {"state": "UNAVAILABLE"})
            result["submitted_ns"] = cluster.submitted_ns
            result["terminal_ns"] = cluster.terminal_ns = time.monotonic_ns()
            if terminal["state"] == "COMPLETED":
                result["completion"] = cluster.completion
            observer.settle()
            keep("processing", lambda: verify_processing(cluster, terminal))
            keep("final", lambda: capture_final(cluster))
            if kind == "io_fail":
                keep("retained_integrity", lambda: capture_retained(cluster))
            for index, duration in enumerate((0, 1, case["cleanup_observation_seconds"] - 1)):
                time.sleep(duration)
                keep(f"inventory_{index}", inventory)
            base = f"/api/v1/jobs/{cluster.job}"
            keep("catalog", lambda: cluster.call(base + "/checkpoints"))
            keep("events", lambda: cluster.call(base + "/events"))
            if kind in {"clean", "cancel"}:
                keep("cli_pairs", lambda: {action: {"api": cluster.call(base if action == "status" else f"{base}/{action}"),
                                                    "cli": cluster.cli(action)}
                                           for action in ("status", "checkpoints", "metrics", "events")})
            if kind == "cancel":
                keep("repeated_cancel", lambda: [cluster.cli("cancel"), cluster.call(base)[1]["state"]])
            if kind == "clean":
                keep("stopped_status", cluster.cycle_io)
                keep("restart_final", lambda: capture_final(cluster))
        else:
            terminal = result["terminal"] = cluster.run_control(case)
            result["submitted_ns"], result["terminal_ns"] = cluster.submitted_ns, cluster.terminal_ns
        if kind not in {"warmup", "stop_running"}:
            observed = [record for _, _, record in cluster.audit.rows]
            cluster.trace.record(op="measured_case_terminal", identity=case["id"], terminal=terminal["state"],
                                 submission_clock_ns=cluster.submitted_ns, terminal_clock_ns=cluster.terminal_ns,
                                 audit_events=len(observed), audited_ranks=sorted({record["rank"] for record in observed}))
    except Exception:
        result["error"] = traceback.format_exc()
    finally:
        errors = []
        for service in (sampler, catalog_sampler):
            if service is not None:
                try:
                    service.close()
                except Exception as error:
                    errors.append(f"{type(service).__name__}.close: {error!r}")
        # Recheck physical cleanup after the last service has relinquished its files.
        errors.extend(cluster.close(on_stopped=shutdown_inventory if mode == "sut" and "terminal" in result else None))
    if observer:
        result.update(observed_faults=observer.fired, commits=observer.commits, shard_fsyncs=observer.shards)
        errors = observer.errors + errors
    result["observer_errors"] = errors
    result["audit_rejected"] = cluster.audit.rejected if cluster.audit else []
    result["audit_count"] = len(cluster.audit.rows) if cluster.audit else 0
    (cluster.out / "case.json").write_text(json.dumps(result, indent=2) + "\n")
    print(case["id"], result.get("terminal", {}).get("state"), result.get("error", "").strip(), flush=True)
    return result


def observe_case(work, out, interpreter, args, case, cpus):
    """Run a case. Set-up failures and timing controls involve no submitted code and are repeated once."""
    path = out / "cases" / case["id"]
    for attempt in range(2):
        try:
            result = run_case(work, out, interpreter, args, case, cpus)
        except Exception:
            result = {"case": case, "provisioned": False, "error": traceback.format_exc()}
            path.mkdir(parents=True, exist_ok=True)
            (path / "case.json").write_text(json.dumps(result, indent=2) + "\n")
        control_failed = case["role"] != "sut" and result.get("terminal", {}).get("state") != "COMPLETED"
        if attempt or result["provisioned"] and not control_failed:
            return result
        path.rename(path.with_name(case["id"] + "-first"))


def launch_replay(work, out, interpreter, args, seed, steps, cpus):
    name = f"s3-replay-{uuid.uuid4().hex[:12]}"
    command = ["run", "--rm", "--name", name, "--network", "none", "--cpuset-cpus", ",".join(map(str, cpus)),
               "--label", f"org.infracraftbench.run={args.run_id}",
               "--label", "org.infracraftbench.role=oracle", "--user", "65534:65534", "--read-only",
               "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--tmpfs", "/tmp:rw,nosuid,nodev,size=128m",
               *bind(work / "oracle", "/opt/oracle"), *bind(interpreter, PY_ROOT),
               *bind(args.assets / "corpus-v1", "/datasets/corpus-v1"), *bind(args.assets / "runtime-lock.json", "/opt/runtime-lock.json"),
               *bind(out, "/out", False),
               *[part for key, value in DETERMINISM.items() for part in ("--env", f"{key}={value}")],
               args.image, PY_ROOT + "/bin/python", "-I", "/opt/oracle/replay.py",
               "--dataset", "/datasets/corpus-v1", "--lock", "/opt/runtime-lock.json", "--seed", str(seed),
               "--steps", str(steps), "--world-size", "4", "--out", f"/out/{seed}-{steps}.json"]
    try:
        result = docker(*command, check=False, timeout=600)
        status, output = result.returncode, result.stdout + result.stderr
    except subprocess.TimeoutExpired as error:
        discard(name)
        status, output = None, repr(error)
    with (out / f"{seed}-{steps}.log").open("a") as log:
        log.write(output)
    return status


def host_problem(args):
    """Why this host cannot run the task, or None."""
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        return "cgroup v2 is not mounted at /sys/fs/cgroup"
    os.close(os.pidfd_open(os.getpid()))
    if shutil.which("tcpdump") is None:
        return "tcpdump is not installed"
    flags = next(line for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("flags")).split()
    if not {"avx2", "bmi2", "fma"} <= set(flags):
        return "the CPU does not provide x86-64-v3"
    for directory, gibibytes in ((Path("/dev/shm"), 2 * args.lanes), (args.out, 3)):
        if shutil.disk_usage(directory).free < gibibytes << 30:
            return f"{directory} has less than {gibibytes} GiB free"
    docker("image", "inspect", args.image)
    return None


def assign_cpus(seeds):
    host_cpus = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        sibling_set = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text()
        host_cpus.setdefault(sibling_set, cpu)
    physical_cpus = list(host_cpus.values())
    lane_cores = 6 if len(physical_cpus) >= 6 * seeds + 2 else 5
    if len(physical_cpus) < lane_cores * seeds:
        raise RuntimeError("single-host replay needs at least five physical cores per concurrent seed")
    return [physical_cpus[lane_cores*index:lane_cores*(index+1)] for index in range(seeds)], physical_cpus[lane_cores*seeds:]


def build_submission(work, args):
    """Install and build the tree under test. Return why it cannot run, or None."""
    output, failure = "", None
    try:
        install(work, args.submission)
        built = build(work / "app", args.run_id, args.image)
        output = built.stdout + built.stderr
        if built.returncode:
            failure = f"deploy.sh build exited with status {built.returncode}"
    except subprocess.TimeoutExpired as error:
        output = "".join(part.decode(errors="replace") for part in (error.stdout, error.stderr) if isinstance(part, bytes))
        failure = "deploy.sh build exceeded 240 seconds"
    except Exception as error:
        failure = f"the submitted tree cannot be installed: {error!r}"
    (args.out / "build.log").write_text(f"image={args.image}\n{output}\n{failure or 'built'}\n", encoding="utf-8")
    return failure


def write_verdict(out, status, reason):
    """The same row for every check, for a run without a single evaluated case."""
    profile = json.loads((HERE / "profile.json").read_text())
    failed = status == "FAIL"
    result = {"task": profile["task"], "profile": profile["profile"], "seeds": profile["seeds"],
              "checks": [{**row, "status": status, "detail": reason} for row in profile["checks"]],
              "status": status, "complete": failed, "score_valid": failed, "success": False if failed else None,
              "evidence": ["build.log"], "performance_metrics": {}}
    (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    return 1 if failed else 2


def reduce_evidence(args):
    """Score in an isolated container. One repetition covers a container that did not run."""
    log = ""
    for _ in range(2):
        name = f"s3-score-{uuid.uuid4().hex[:12]}"
        try:
            result = docker("run", "--rm", "--name", name, "--network", "none", "--read-only",
                            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                            "--label", f"org.infracraftbench.run={args.run_id}", "--label", "org.infracraftbench.role=evaluator",
                            *bind(HERE, "/opt/evaluator"), *bind(args.out, "/out"),
                            "--env", "PYTHONPATH=/opt/evaluator", args.image, "python3", "-B", "-c",
                            "import sys; from pathlib import Path; from score import score; raise SystemExit(score(Path('/out'), result_stream=sys.stdout))",
                            check=False, timeout=600)
            log += result.stderr
            verdict = json.loads(result.stdout)
            break
        except (subprocess.TimeoutExpired, ValueError) as error:
            discard(name)
            log += repr(error) + "\n"
    else:
        verdict = None
    (args.out / "reduction.log").write_text(log)
    if verdict is None:
        return write_verdict(args.out, "INCONCLUSIVE", "The scoring container produced no verdict: " + log[-2000:])
    (args.out / "result.json").write_text(json.dumps(verdict, indent=2) + "\n")
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[verdict["status"]]


def main():
    parser = argparse.ArgumentParser()
    # The supervisor always passes the checkout. The task's files are found relative to this program.
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--image", default=IMAGE)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--lanes", type=int, default=3)
    parser.add_argument("--development-case", action="append")
    args = parser.parse_args()
    args.run_id = os.environ.get("CB_SINGLE_HOST_RUN") or "s3-development-" + uuid.uuid4().hex
    matrix = case_matrix()
    if args.development_case:
        matrix = [case for case in matrix if case["id"] in args.development_case]
    seeds = sorted({case["job"]["seed"] for case in matrix})
    work, oracle_out = args.out / "work", args.out / "oracle"
    try:
        # Everything here concerns the host and the grader's own files. Status 3 means that nothing was graded.
        import yaml  # noqa: F401
        args.out.mkdir(parents=True, exist_ok=True)
        problem = host_problem(args)
        if problem:
            raise RuntimeError(problem)
        lane_cpus, service_cpus = assign_cpus(len(seeds))
        interpreter = runtime(args.assets)
        work.mkdir()
        prepare(work)
        oracle_out.mkdir()
        oracle_out.chmod(0o777)
    except Exception as error:
        print(f"S3 cannot be graded here: {error}", flush=True)
        return 3
    failure = build_submission(work, args)
    if failure:
        return write_verdict(args.out, "FAIL", failure)
    try:
        facts = deliverables.inspect(TASK / "environment/app", work / "app", args.submission or work / "app")
        (args.out / "deliverables.json").write_text(json.dumps(facts, indent=2) + "\n")
        provenance = {
            "reference_commit": None,
            "reference_overlay": ({str(p.relative_to(TASK)): sha(p) for p in (TASK / "solution").rglob("*") if p.is_file()}
                                  if args.submission is None else None),
            "workload": {p.name: sha(p) for p in (work / "workload").glob("*.py")},
            "app": {str(p.relative_to(work / "app")): sha(p) for p in (work / "app").rglob("*")
                    if p.is_file() and not p.is_symlink()},
            "runtime_lock": sha(args.assets / "runtime-lock.json"), "image": args.image,
        }
        (args.out / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")
    except Exception:
        # The two checks that read these facts report them as missing.
        traceback.print_exc()
    if len(service_cpus) >= 2:
        os.sched_setaffinity(0, service_cpus)

    def seed_lane(index_seed):
        index, seed = index_seed
        cpus = lane_cpus[index]
        rows = [case for case in matrix if case["job"]["seed"] == seed]
        exits = []
        for count in sorted({case["job"]["max_steps"] for case in rows}):
            status = launch_replay(work, oracle_out, interpreter, args, seed, count, cpus)
            if status != 0:
                status = launch_replay(work, oracle_out, interpreter, args, seed, count, cpus)
            exits.append(status)
        warmups = []
        if not args.development_case and rows:
            warm = deepcopy(rows[0])
            warm.update(id=f"warmup-{seed}", kind="warmup", role="baseline", faults=[], timeout_seconds=120)
            warm["job"].update(max_steps=20, checkpoint={"interval_steps": 10, "keep_last": 2})
            run = observe_case(work, args.out, interpreter, args, warm, cpus)
            warmups.append({"id": warm["id"], "terminal": run.get("terminal", {}).get("state")})
        if index % 2 and len(rows) >= 2 and rows[0]["kind"] == rows[1]["kind"] == "clean":
            rows[0], rows[1] = rows[1], rows[0]
        if not args.development_case and index == 0:
            rows.append(stop_case())
        results = [observe_case(work, args.out, interpreter, args, case, cpus) for case in rows]
        return results, exits, warmups

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.lanes) as pool:
        groups = list(pool.map(seed_lane, enumerate(seeds)))
    manifest = {"cases": [record["case"]["id"] for group, _, _ in groups for record in group],
                "oracle_exit": [code for _, exits, _ in groups for code in exits],
                "discarded_warmups": [record for _, _, rows in groups for record in rows]}
    (args.out / "observed.json").write_text(json.dumps(manifest, indent=2) + "\n")
    if args.development_case:
        return 0
    return reduce_evidence(args)


if __name__ == "__main__":
    raise SystemExit(main())
