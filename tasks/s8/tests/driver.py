#!/usr/bin/env python3
"""S8 single-host collector, evidence archiver and native reduction."""
import argparse
from hashlib import sha256
import gzip
import json
import os
from pathlib import Path
import secrets
import signal
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from urllib.request import ProxyHandler, build_opener

sys.dont_write_bytecode = True

HERE = Path(__file__).resolve().parent
DRIVER = HERE / "driver"
PROFILE = json.loads((HERE / "profile.json").read_text())
DOCKER = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
RUN = os.environ.get("CB_SINGLE_HOST_RUN", f"s8-{secrets.token_hex(6)}")
IMAGE = os.environ.get("CB_S8_IMAGE", "infracraftbench-toolchain:dev")
LABEL = f"org.infracraftbench.run={RUN}"
PLANS = {
    "clock-skew": ("clock_trial.py",),
    "power-loss": ("power_trial.py",),
    "perf-baseline": ("perf_trial.py", "perf-baseline"),
    "perf-failover": ("perf_trial.py", "perf-failover"),
    **{f"topology-{fault}": ("topology_trial.py", fault)
       for fault in ("kv-kill", "kv-partition", "meta-kill", "chunk-kill", "client-kill", "gc-pause")},
}


# The build, six plans, the seal and the native checks together stay below the 43200 s the supervisor allows.
BUILD_TIMEOUT_S = 1800
PLAN_TIMEOUT_S = 2400
NATIVE_TIMEOUT_S = 14400


class Unfit(Exception):
    """This host cannot grade S8. Raised only before the submission is touched."""


def docker(*args, **kwargs):
    return subprocess.run([*DOCKER, *args], check=True, **kwargs)


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def output_command(command, path, **kwargs):
    with path.open("wb") as stream:
        return subprocess.run(command, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT, **kwargs)


def build_image(work, submission, digest, grading, out, cpus):
    import harness
    machine = work / "machine"
    machine.mkdir(mode=0o755)
    build = machine / "submission"
    harness.copy_clean(submission, build)
    (machine / "source.sha256").write_text(digest + "\n")
    for path in (build, *build.rglob("*")):
        os.chown(path, 23005, 23005)
    shutil.copyfile(DRIVER / "guest.py", machine / "guest.py")
    shutil.copyfile(DRIVER / "clock.c", machine / "clock.c")
    shutil.copyfile(DRIVER / "durable.c", machine / "durable.c")
    shutil.copyfile(DRIVER / "wall-probe.go", machine / "wall-probe.go")
    client = machine / "client"
    client.mkdir()
    shutil.copyfile(DRIVER / "perf_worker.py", client / "perf_worker.py")
    shutil.copyfile(grading / "ltp.py", client / "ltp.py")
    shutil.copyfile(grading / "common.py", client / "common.py")
    for path in (machine / "guest.py", machine / "clock.c", machine / "durable.c", machine / "wall-probe.go", client, *client.iterdir()):
        path.chmod(0o700 if path.is_dir() else 0o644)
    build_args = [*DOCKER, "run", "--rm", "--pull=never", "--network=none", "--read-only", "--cap-drop=ALL",
                  "--security-opt=no-new-privileges", "--user", "23005:23005", "--cpuset-cpus", cpus,
                  "--label", LABEL, "--label", "org.infracraftbench.role=build", "--tmpfs", "/tmp:rw,exec,mode=1777,size=4g",
                  "-e", "HOME=/tmp", "-e", "GOCACHE=/tmp/go-cache",
                  "-v", f"{build}:/work", "--workdir", "/work", "-v", f"{DRIVER / 'go-wall-overlay.py'}:/s8-go-wall.py:ro",
                  IMAGE, "bash", "-ec",
                  'python3 -B /s8-go-wall.py\n'
                  '/tmp/s8-go/go env GOROOT\n'
                  'PATH=/tmp/s8-go:$PATH exec bash ./build.sh']
    built = output_command(build_args, out / "build.log", timeout=BUILD_TIMEOUT_S)
    if built.returncode == 125:  # Docker did not start the container, so build.sh has not run yet.
        built = output_command(build_args, out / "build.log", timeout=BUILD_TIMEOUT_S)
    built.check_returncode()
    machine.chmod(0o777)
    try:
        docker("run", "--rm", "--pull=never", "--network=none", "--read-only", "--cap-drop=ALL",
               "--security-opt=no-new-privileges", "--user", "23005:23005", "--label", LABEL,
               "--label", "org.infracraftbench.role=build", "--tmpfs", "/tmp:rw,exec,mode=1777,size=512m",
               "-e", "HOME=/tmp", "-e", "GOCACHE=/tmp/go-cache",
               "-v", f"{machine}:/work", "-v", f"{DRIVER / 'go-wall-overlay.py'}:/s8-go-wall.py:ro", IMAGE, "bash", "-ec",
               'for shim in clock durable; do cc -O2 -Wall -shared -fPIC "/work/$shim.c" -o "/work/$shim.so"; done\n'
               'python3 -B /s8-go-wall.py\n'
               '/tmp/s8-go/go build -trimpath -o /work/wall-probe /work/wall-probe.go')
    finally:
        machine.chmod(0o755)
    return machine


def prepare_grading(work, grading, base):
    """Copy the grading sources and the published test suite where only the evaluator can read them."""
    private = work / "private"
    private.mkdir(mode=0o700)
    portable = private / "grading"
    shutil.copytree(grading, portable)
    shutil.copyfile(base / "tests/public_test.py", portable / "public_test.py")
    portable.chmod(0o700)
    return portable


def seal_payload(work, submission, grading, raw, out):
    key = work / "key"
    key.write_bytes(secrets.token_bytes(32))
    sealed = work / "sealed"
    sealed.mkdir(mode=0o700)
    docker("run", "--rm", "--pull=never", "--network=none", "--read-only", "--cap-drop=ALL",
           "--cap-add=DAC_OVERRIDE", "--security-opt=no-new-privileges", "--label", LABEL,
           "--label", "org.infracraftbench.role=evidence", "-v", f"{grading}:/grading:ro",
           "-v", f"{submission}:/submission:ro", "-v", f"{raw}:/payload.json:ro",
           "-v", f"{sealed}:/sealed", "-v", f"{key}:/key:ro", IMAGE,
           "python3", "-B", "/grading/seal_evidence.py", "--submission", "/submission",
           "--payload", "/payload.json", "--key-file", "/key", "--out", "/sealed/topology_evidence",
           timeout=1800)
    bundle = out / "topology_evidence"
    shutil.copyfile(sealed / "topology_evidence", bundle)
    return bundle, key


def native(work, submission, grading, out, cpus, evidence=None, key=None, development=False):
    from cb_sandbox import participant
    private = grading.parent
    candidate = work / "native-source"
    import harness
    harness.copy_clean(submission, candidate)
    archive = work / "native"
    archive.mkdir(mode=0o755)
    archive.chmod(0o711)
    exchange = work / "native-work"
    exchange.mkdir()
    exchange.chmod(0o755)
    native_out = archive / "checks"
    if evidence is not None:
        shutil.copyfile(evidence, private / "evidence.json")
        shutil.copyfile(key, private / "key")
    error = None
    for _ in range(2):
        try:
            with participant(DOCKER, IMAGE, LABEL, "native-participant", exchange=exchange,
                             options=["--cpuset-cpus", cpus]) as control:
                command = [*DOCKER, "run", "--rm", "--pull=never", *control, "--read-only", "--cap-drop=ALL",
                           "--cap-add=CHOWN", "--cap-add=FOWNER",
                           "--cap-add=DAC_OVERRIDE", "--security-opt=no-new-privileges", "--cpuset-cpus", cpus,
                           "--label", LABEL, "--label", "org.infracraftbench.role=native-checks",
                           "--tmpfs", "/tmp:rw,mode=1777,size=1g", "-v", f"{private}:/s8:ro",
                           "-v", f"{DRIVER / 'native.py'}:/native.py:ro", "-v", f"{candidate}:/submission:ro",
                           "-v", f"{archive}:/result", IMAGE, "python3", "-B", "/native.py",
                           "--submission", "/submission", "--out", "/result/checks"]
                if evidence is not None:
                    command.extend(["--topology-evidence", "/s8/evidence.json", "--evidence-key-file", "/s8/key"])
                if development:
                    command.extend(["--only-check", "S8-REG-001", "--only-check", "S8-SDK-002", "--only-seed", "8101"])
                collect_plan(command, work, out / "native.log", out / "native-usage.json", timeout=NATIVE_TIMEOUT_S)
            error = None
        except Exception as exc:  # the archived rows below still count
            error = exc
        if native_out.is_dir():  # Otherwise the evaluator never started and no submission code has run.
            break
    keep = out / "native"
    keep.mkdir()
    if native_out.is_dir():
        for path in native_out.iterdir():
            if path.is_file() and not path.is_symlink():
                shutil.copyfile(path, keep / path.name)
        for scene in (exchange / "work").glob("*"):
            if scene.is_symlink() or not scene.is_dir() or not (scene / "events.json").exists():
                continue
            target = keep / scene.name
            target.mkdir()
            for item in scene.iterdir():
                if item.suffix in (".json", ".jsonl", ".log") and item.is_file() and not item.is_symlink():
                    shutil.copyfile(item, target / item.name)
            for name in ("logs", "candidate-reports"):
                directory = scene / name
                if directory.is_dir() and not directory.is_symlink():
                    for path in directory.iterdir():
                        if not path.is_symlink() and path.is_file() and path.suffix in (".log", ".xml", ".json"):
                            shutil.copyfile(path, target / path.name)
    if error is not None:
        raise error


def owned_resources():
    resources = {}
    for kind in ("container", "network"):
        options = ["-a"] if kind == "container" else []
        listed = docker(kind, "ls", "-q", *options, "--filter", f"label={LABEL}", capture_output=True, text=True)
        resources[kind] = listed.stdout.split()
    return resources


def scrub():
    for left in (2, 1, 0):
        try:
            for kind, identifiers in owned_resources().items():
                if identifiers:
                    options = ["-f"] if kind == "container" else []
                    docker(kind, "rm", *options, *identifiers, stdout=subprocess.DEVNULL)
            return
        except subprocess.CalledProcessError:
            if not left:
                raise
            time.sleep(2)


def archive_plan(source, destination):
    destination.mkdir()
    for path in source.rglob("*"):
        relative = path.relative_to(source)
        if "data" in relative.parts or path.is_symlink() or not path.is_file():
            continue
        target = destination / relative
        target.parent.mkdir(exist_ok=True, parents=True)
        if path.name.endswith("-ops.jsonl"):
            with path.open("rb") as stream, gzip.open(str(target) + ".gz", "wb") as compressed:
                shutil.copyfileobj(stream, compressed)
        elif path.name not in ("observed-payload.json", "payload.json", "trial.json"):
            shutil.copyfile(path, target)


def perf_control(grading, work, out, cpus):
    backing = work / "sync-control"
    backing.mkdir()
    docker("run", "--rm", "--pull=never", "--network=none", "--read-only", "--cap-drop=ALL",
           "--security-opt=no-new-privileges", "--label", LABEL, "--label", "org.infracraftbench.role=evidence",
           "--cpuset-cpus", cpus, "--tmpfs", "/data:rw,mode=0755,size=1g",
           "-v", f"{DRIVER}:/driver:ro", "-v", f"{grading}:/grading:ro", "-v", f"{backing}:/data-ssd",
           IMAGE, "python3", "-B", "/driver/perf_control.py", "200", "2000",
           stdout=out, timeout=180)


def placement():
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        physical = tuple((topology / name).read_text().strip() for name in ("physical_package_id", "core_id"))
        cores.setdefault(physical, []).append(cpu)
    if len(cores) >= 23:
        selected = [group[0] for group in list(cores.values())[:23]]
    else:
        # Keep distinct SUT cores and reserve whole SMT sibling groups for clients.
        groups = sorted(cores.values(), key=len)
        if len(groups) < 15:
            raise Unfit("15 physical cores are needed for the system under test")
        sut = [group[0] for group in groups[:15]]
        clients = [cpu for group in groups[15:] for cpu in group]
        if len(clients) < 8:
            raise Unfit("8 more logical CPUs are needed for the clients on other physical cores")
        selected = [*sut, *clients[:8]]
    spare = [cpu for group in cores.values() if set(group).isdisjoint(selected) for cpu in group]
    return selected, spare


def collect_plan(command, capture, log, receipt, timeout=PLAN_TIMEOUT_S):
    limit = 32 << 30
    reserve = 12 << 30
    maximum = 0
    started = time.monotonic()
    role_high_water = {}
    stop = None
    with log.open("wb") as stream:
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        try:
            while process.poll() is None:
                if capture.is_dir():
                    used = subprocess.run(["du", "-sB1", str(capture)], capture_output=True, text=True)
                    if used.stdout:
                        maximum = max(maximum, int(used.stdout.split()[0]))
                    if maximum > limit or shutil.disk_usage(capture.parent).free < reserve:
                        stop = "storage budget reached"
                    for manifest in capture.glob("*/volume-budgets.json"):
                        for node, allowance in json.loads(manifest.read_text()).items():
                            volume = manifest.parent / node / "data"
                            if not volume.is_dir():
                                continue
                            used = subprocess.run(["du", "-sB1", str(volume)], capture_output=True, text=True)
                            if used.stdout:
                                size = int(used.stdout.split()[0])
                                role_high_water[node] = max(role_high_water.get(node, 0), size)
                                if size > allowance:
                                    stop = f"{node} volume budget reached"
                if time.monotonic() - started > timeout:
                    stop = "trial plan timed out"
                if stop:
                    os.killpg(process.pid, signal.SIGTERM)
                    break
                time.sleep(1)
            try:
                exit_code = process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                exit_code = None
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
            dump(receipt, {"allocated_high_water_bytes": maximum, "allocated_budget_bytes": limit,
                           "filesystem_free_floor_bytes": reserve, "per_role_high_water_bytes": role_high_water,
                           "interrupt": stop})
    return exit_code


def preflight(work, grading):
    """Everything the host must offer, checked with evaluator code only. Returns the image ID."""
    import harness
    inspected = subprocess.run([*DOCKER, "image", "inspect", IMAGE], capture_output=True, text=True)
    if inspected.returncode:
        raise Unfit(f"image {IMAGE} is missing or Docker does not answer: {inspected.stderr.strip()}")
    if shutil.disk_usage(work).free < (48 << 30):
        raise Unfit("48 GiB of free space are needed in the work filesystem")
    probe = work / "probe"
    probe.mkdir()
    (probe / "seen").write_text("s8")
    try:
        os.setxattr(probe / "seen", "user.infracraftbench.storage-probe", b"s8")
        os.close(os.pidfd_open(os.getpid()))
    except OSError as exc:
        raise Unfit(f"the work filesystem must keep user extended attributes and the kernel must offer pidfd: {exc}") from exc
    name = f"s8-{RUN}-preflight"
    check = (f"import shutil; from jsonschema import Draft202012Validator; missing = [t for t in {harness.TOOLCHAINS!r} if not shutil.which(t)]; "
             "assert not missing, missing; assert open('/probe/seen').read() == 's8'")
    try:
        docker("network", "create", "--internal", "--subnet", "192.0.2.0/24", "--label", LABEL, name,
               capture_output=True, text=True)
        docker("run", "-d", "--pull=never", "--name", name, "--label", LABEL,
               "--label", "org.infracraftbench.role=preflight", "--user", "0:0", "--network", name, "--ip", "192.0.2.10",
               "-v", f"{probe}:/probe:ro", "--workdir", "/probe", IMAGE, "python3", "-B", "-m", "http.server", "8000",
               capture_output=True, text=True)
        docker("exec", name, "python3", "-B", "-c", check, capture_output=True, text=True)
        state = json.loads(docker("inspect", name, capture_output=True, text=True).stdout)[0]
        os.close(os.pidfd_open(state["State"]["Pid"]))
        opener = build_opener(ProxyHandler({}))
        for left in range(50, -1, -1):
            try:
                opener.open("http://192.0.2.10:8000/seen", timeout=1).close()
                break
            except OSError:
                if not left:
                    raise
                time.sleep(0.2)
    except subprocess.CalledProcessError as exc:
        raise Unfit("the preflight container or the network 192.0.2.0/24 failed: "
                    + " ".join((exc.stderr or str(exc)).split())) from exc
    except OSError as exc:
        raise Unfit(f"the adapter cannot reach a container's process or address: {exc}") from exc
    finally:
        subprocess.run([*DOCKER, "rm", "-f", name], capture_output=True)
        subprocess.run([*DOCKER, "network", "rm", name], capture_output=True)
    shutil.rmtree(probe)
    return json.loads(inspected.stdout)[0]["Id"]


def assemble_reference(work, base, solution):
    """The bundled reference is the starting tree with the solution applied."""
    submission = work / "reference"
    shutil.copytree(base, submission, symlinks=True)
    applied = subprocess.run([str(solution / "solve.sh"), str(submission)], stdin=subprocess.DEVNULL,
                             capture_output=True, text=True)
    if applied.returncode:
        raise Unfit(f"solve.sh failed: {' '.join(applied.stderr.split())}")
    return submission


def merge(payload, observed, plan, digest):
    """Append the trials of one plan. A receipt of another run, plan or topology raises ValueError."""
    if observed["submission_sha256"] != digest:
        raise ValueError("the receipt names another source")
    trials = observed["trials"]
    sub_plan = plan.removeprefix("topology-") if plan.startswith("topology-") else None
    trial_plan = "topology-faults" if sub_plan else plan
    seeds = [trial["seed"] for trial in trials]
    if (len(seeds) != len(set(seeds)) or set(seeds) - set(PROFILE["seeds"])
            or any(trial["plan"] != trial_plan or trial.get("sub_plan") != sub_plan for trial in trials)):
        raise ValueError("unexpected plan or seed in the receipt")
    if payload is None:
        payload = {**observed, "driver_version": "s8-single-host-v1", "trials": []}
    elif payload["topology"] != observed["topology"]:
        raise ValueError("the topology differs from the earlier plans")
    payload["trials"].extend({**trial, "case_id": f"{plan}-{trial['seed']}"} for trial in trials)
    return payload


def collect_external(work, submission, digest, grading, machine, plans, out, cpus, development):
    """Run the external plans one after the other. A plan that fails only loses its own trials."""
    from common import OFFERED_RATE
    status, payload = {}, None
    selected_plan = "perf-baseline" if development in ("perf-tmpfs", "perf-scaled") else development
    for plan, (script, *extra) in plans.items():
        if selected_plan and selected_plan != plan:
            continue
        capture = work / plan
        began = time.monotonic()
        state = status[plan] = {"exit": None, "trials": 0}
        command = [sys.executable, "-B", str(DRIVER / script), *extra, "--machine", str(machine),
                   "--submission", str(submission), "--work", str(capture), "--cpus", cpus]
        if development:
            command.extend(["--only-seed", "8101"])
        os.environ["S8_CLOCK_ENABLED"] = "1" if plan == "clock-skew" else ""
        os.environ["S8_POWER_ENABLED"] = "1" if plan == "power-loss" else ""
        os.environ["S8_SHORT_PERF_FIXTURE"] = "1" if selected_plan == "perf-baseline" else ""
        os.environ["S8_RATE_PER_SITE"] = "100" if development == "perf-scaled" else str(OFFERED_RATE // 2)
        os.environ["S8_TIMING_STORAGE"] = "tmpfs" if development in ("perf-tmpfs", "perf-scaled") else "bind"
        os.environ["S8_PERF_PIPE_SIZE"] = str(8 << 20) if plan.startswith("perf-") else ""
        try:
            state["exit"] = collect_plan(command, capture, out / f"{plan}.log", out / f"{plan}-usage.json")
            receipt = capture / "observed-payload.json"
            if receipt.exists():
                before = len(payload["trials"]) if payload else 0
                payload = merge(payload, json.loads(receipt.read_text()), plan, digest)
                state["trials"] = len(payload["trials"]) - before
        except Exception:
            state["error"] = traceback.format_exc()
        try:
            scrub()
            if capture.is_dir():
                archive_plan(capture, out / plan)
        except Exception:
            state["cleanup_error"] = traceback.format_exc()
        shutil.rmtree(capture, ignore_errors=True)
        state["wall_s"] = time.monotonic() - began
        dump(out / "plans.json", status)
    return payload


def native_result(out):
    """The native result, or the rows it had finished when it stopped early."""
    for name in ("result.json", "partial-results.json"):
        try:
            data = json.loads((out / "native" / name).read_text())
        except (OSError, ValueError):
            continue
        return data if name == "result.json" else {"checks": data}
    return {"checks": []}


def reduce_result(native, rejected=None):
    """The PROFILE rows with their status, the overall status and the performance metrics."""
    found = {row["id"]: row for row in native["checks"]}
    rows = []
    for check in PROFILE["checks"]:
        row = {**found.get(check["id"], {"status": "INCONCLUSIVE", "detail": "the native checks ended before this one"}),
               **check}
        if rejected is not None:
            row.update(status="FAIL", detail=f"the submission tree is not acceptable: {rejected}")
        elif row["status"] not in ("PASS", "FAIL", "INCONCLUSIVE"):
            row.update(native_status=row["status"], status="INCONCLUSIVE")
        rows.append(row)
    gates = {row["status"] for row in rows if row["gate"]}
    verdict = "FAIL" if "FAIL" in gates else "PASS" if gates == {"PASS"} else "INCONCLUSIVE"
    decided = "INCONCLUSIVE" not in gates
    return {**PROFILE, "checks": rows, "status": verdict, "complete": decided, "score_valid": decided,
            "success": None if verdict == "INCONCLUSIVE" else verdict == "PASS",
            "performance_metrics": native.get("performance_metrics", {}),
            "performance_diagnostics": native.get("performance_diagnostics", {})}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--submission", type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(args.repo.resolve() / "src/infracraftbench/runner"))
    development = os.environ.get("CB_S8_DEVELOPMENT")
    if os.geteuid() != 0:
        if shutil.which("sudo") is None or subprocess.run(["sudo", "-n", "true"], capture_output=True).returncode:
            print("S8 cannot be graded here: the adapter needs root or passwordless sudo", file=sys.stderr)
            return 3
        command = ["sudo", "-n", "env", f"CB_DOCKER={shlex.join(DOCKER)}", f"CB_SINGLE_HOST_RUN={RUN}",
                   f"S8_OWNER={os.getuid()}:{os.getgid()}"]
        for name in ("CB_S8_IMAGE", "CB_S8_STORAGE", "CB_S8_DEVELOPMENT"):
            if name in os.environ:
                command.append(f"{name}={os.environ[name]}")
        os.execvp(command[0], [*command, sys.executable, __file__, *sys.argv[1:]])
    os.umask(0o027)
    grading = HERE / "grading"
    base = HERE.parent / "environment/app"
    solution = HERE.parent / "solution"
    sys.path.insert(0, str(grading))
    import harness
    from common import GRADED_TOPOLOGY_SUBPLANS

    plans = {name: command for name, command in PLANS.items()
             if development or not name.startswith("topology-") or command[-1] in GRADED_TOPOLOGY_SUBPLANS}
    out = args.out.resolve()
    for directory in (grading, solution, base, args.submission):
        if directory is not None and (out == directory.resolve() or out.is_relative_to(directory.resolve())):
            parser.error("output overlaps a source or evaluator tree")
    started = time.monotonic()
    work = None
    try:
        out.mkdir(exist_ok=True, parents=True)
        root = Path(os.environ.get("CB_S8_STORAGE", str(out.parent / ".s8-work"))).resolve()
        root.mkdir(exist_ok=True, parents=True)
        work = Path(tempfile.mkdtemp(prefix="s8-", dir=root))
        grading = prepare_grading(work, grading, base)
        selected, spare = placement()
        cpus = ",".join(map(str, selected))
        image = preflight(work, grading)
        reference = None if args.submission else assemble_reference(work, base, solution)
    except (Unfit, OSError) as exc:
        if work is not None:
            shutil.rmtree(work, ignore_errors=True)
        print(f"S8 cannot be graded here: {exc}", file=sys.stderr)
        return 3

    # From here on the run always ends with a result.
    os.environ.update(CB_SINGLE_HOST_RUN=RUN, CB_DOCKER=shlex.join(DOCKER), S8_IMAGE=IMAGE, S8_GRADING=str(grading))
    if spare:
        os.sched_setaffinity(0, spare)
    lock_rows = {name: sha256((HERE / name).read_bytes()).hexdigest() for name in ("profile.json", "performance.json", "test.sh", "driver.py")}
    for name, directory in (("driver", DRIVER), ("grader", grading)):
        for path in directory.rglob("*"):
            if path.is_file() and path.suffix != ".pyc":
                lock_rows[f"{name}/{path.relative_to(directory)}"] = sha256(path.read_bytes()).hexdigest()
    dump(out / "evaluation-lock.json", lock_rows)
    dump(out / "machine.json", {"host": os.uname().nodename, "cpus": cpus, "image": image, "run": RUN,
                                "observer_cpus": sorted(os.sched_getaffinity(0)),
                                "data_filesystem_free_bytes": shutil.disk_usage(work).free})
    rejected = None
    errors = []

    def stage(function, *arguments, **options):
        """Run one stage. Its failure is recorded and leaves the other stages alone."""
        try:
            return function(*arguments, **options)
        except Exception:
            errors.append(traceback.format_exc())
            (out / "driver-error.txt").write_text("\n".join(errors))
            return None

    submission = reference or work / "given-submission"
    if reference is None:
        try:
            harness.stage_source(args.submission, submission)
        except (OSError, ValueError, shutil.Error) as exc:
            rejected = str(exc)
    if rejected is None and development == "native":
        stage(native, work, submission, grading, out, cpus, development=True)
    elif rejected is None:
        digest = harness.source_digest(submission)
        (out / "source.sha256").write_text(digest + "\n")
        machine = stage(build_image, work, submission, digest, grading, out, cpus)
        payload = sealed = None
        if machine is not None:
            if development == "perf-scaled":
                with (out / "timing-control.json").open("wb") as stream:
                    perf_control(grading, work, stream, ",".join(map(str, selected[15:])))
            payload = stage(collect_external, work, submission, digest, grading, machine, plans, out, cpus, development)
        else:
            stage(scrub)
        if payload is not None:
            raw = out / "payload.json"
            raw.write_text(json.dumps(payload) + "\n")
            sealed = stage(seal_payload, work, submission, grading, raw, out)
        if development and sealed:
            with (out / "fixture-reduction.json").open("wb") as stream:
                docker("run", "--rm", "--pull=never", "--network=none", "--read-only",
                       "--cap-drop=ALL", "--security-opt=no-new-privileges", "--label", LABEL,
                       "--label", "org.infracraftbench.role=evidence", "-v", f"{grading}:/grading:ro",
                       "-v", f"{out}:/capture:ro", "-v", f"{sealed[1]}:/key:ro",
                       "-v", f"{DRIVER / 'reduce_fixture.py'}:/reduce.py:ro", IMAGE,
                       "python3", "-B", "/reduce.py", digest, stdout=stream)
        if not development:
            stage(native, work, submission, grading, out, cpus, *(sealed or (None, None)))
    stage(scrub)
    shutil.rmtree(work, ignore_errors=True)
    result = reduce_result(native_result(out), rejected)
    artifacts = sorted(p for p in out.rglob("*")
                       if p.is_file() and not p.is_symlink() and p not in (out / "result.json", out / "sha256.json"))
    hashes = {}
    for path in artifacts:
        with path.open("rb") as stream:
            hashes[str(path.relative_to(out))] = sha256_stream(stream)
    index = out / "sha256.json"
    dump(index, hashes)
    dump(out / "result.json", {**result, "evidence": [index.name, *hashes], "wall_s": time.monotonic() - started})
    if "S8_OWNER" in os.environ:
        uid, gid = map(int, os.environ["S8_OWNER"].split(":"))
        for path in (*out.rglob("*"), out):
            os.chown(path, uid, gid, follow_symlinks=False)
    return {"PASS": 0, "FAIL": 1}.get(result["status"], 2)


def sha256_stream(stream):
    digest = sha256()
    for data in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(data)
    return digest.hexdigest()


if __name__ == "__main__":
    sys.exit(main())
