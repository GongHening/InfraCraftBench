#!/usr/bin/env python3
"""Grade one F3-D2 submission, or the reference solution, on one Docker host."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shlex
import signal
import shutil
import stat
import subprocess
import tempfile
import sys
import time

HERE = Path(__file__).resolve().parent
TASK = HERE.parent
RUNTIME = "/opt/infracraftbench/f3rt"
GRADER_IMAGE = "infracraftbench-f3-d2-grader:dev"
RUNTIME_IMAGE = "infracraftbench-f3-d2-runtime:dev"
GRADING = HERE / "grading"
FREE_BYTES = 35 << 30
sys.dont_write_bytecode = True


class HostProblem(Exception):
    """This host cannot grade the task. Raised before anything of the submission is used."""


def runtime_root():
    """Parent of the observer's short paths: the idfs mount points, their control sockets, the audit sockets.

    The platform containers bind those mounts through the Docker engine, so a mount made below this
    directory has to reach the engine's mount namespace. On a host /run does. In a grader container
    (icb grade) /run is the host's directory with private propagation, and /tmp and
    /var/tmp are the ones mounted shared.
    """
    shared = {}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split()
        shared[fields[4]] = any(tag.startswith("shared:") for tag in fields[6:fields.index("-")])
    candidates = ("/run", "/tmp", "/var/tmp")
    for candidate in candidates:
        point = Path(candidate)
        while str(point) not in shared and point != point.parent:
            point = point.parent
        if shared.get(str(point)):
            return candidate
    return candidates[0]


def host_check(out, dock, root, label, repo, profile, grader):
    """What the host and the grading assets have to provide; returns the runtime report."""
    missing = [name for name in ("curl", "nsenter", "mount", "umount") if shutil.which(name) is None]
    if missing:
        raise HostProblem("missing programs: " + ", ".join(missing))
    if subprocess.run([*root, "true"], check=False).returncode:
        raise HostProblem("the observer needs root or sudo without a password")
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        raise HostProblem("the unified cgroup v2 hierarchy is required")
    if not Path("/dev/fuse").exists():
        raise HostProblem("/dev/fuse is required")
    parallel = min(int(os.environ.get("CB_F3D2_PARALLEL", "10")), len(profile["coverage"]["case_ids"]))
    if len(os.sched_getaffinity(0)) < 2 * parallel:
        raise HostProblem(f"{parallel} cases at a time need {2 * parallel} CPUs; lower CB_F3D2_PARALLEL")
    if shutil.disk_usage(out).free < FREE_BYTES:
        raise HostProblem("the output directory needs 35 GiB of free space")
    # Validate the workload supplied by the selected evaluator.
    def read(image, *arguments):
        return json.loads(dock("run", "--rm", "--network", "none", "--cap-drop", "ALL", "--read-only", "--label", label,
                               "--label", "org.infracraftbench.role=preflight", "--env", f"PYTHONPATH={HERE}",
                               "--mount", f"type=bind,src={repo},dst={repo},readonly",
                               "--entrypoint", arguments[0], image, *arguments[1:], capture_output=True).stdout)

    report = read(grader, RUNTIME + "/venv/bin/python", "-B", str(HERE / "verify_runtime.py"))
    if report["problems"]:
        raise HostProblem("the runtime does not match its lock: " + "; ".join(report["problems"]))
    return report


def verdict(profile, native, reason):
    """One row per declared check, and the overall status that follows from the rows alone."""
    observed = {row["id"]: row for row in native.get("checks", [])}
    rows = []
    for check in profile["checks"]:
        row = observed.get(check["id"], {"status": "INCONCLUSIVE", "detail": reason or "not reported by the native grader"})
        rows.append({**check, "status": row["status"], "detail": row["detail"]})
    states = {row["status"] for row in rows}
    status = "FAIL" if "FAIL" in states else "PASS" if states == {"PASS"} else "INCONCLUSIVE"
    return {**profile, "checks": rows, "status": status, "complete": "INCONCLUSIVE" not in states,
            "score_valid": status != "INCONCLUSIVE", "success": {"PASS": True, "FAIL": False}.get(status)}


def unsupported(submission):
    """The first entry of the submission that is neither a regular file nor a directory."""
    for path in sorted(submission.rglob("*")):
        mode = path.lstat().st_mode
        if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
            return str(path.relative_to(submission))
    return None


def invoke(args):
    out = args.out.resolve()
    trial = getattr(args, "throughput_trial", None)
    if trial:
        os.environ["CB_F3D2_PARALLEL"] = "1"
    out.mkdir(parents=True, exist_ok=True)
    evidence = out / "f3-d2"
    evidence.mkdir()
    profile = json.loads((HERE / "profile.json").read_text())
    engine = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
    token = os.environ.get("CB_SINGLE_HOST_RUN", "f3-d2-" + str(time.time_ns()))
    label = "org.infracraftbench.run=" + token
    runtime = os.environ.get("CB_F3D2_RUNTIME_IMAGE", RUNTIME_IMAGE)
    grader = os.environ.get("CB_F3D2_GRADER_IMAGE", GRADER_IMAGE)
    repo = args.repo.resolve()
    scratch = out / "native"
    scratch.mkdir(mode=0o755)
    app = scratch / "submission"
    grading = scratch / "grading"
    grading.mkdir()
    assets = scratch / "assets"
    (assets / "bin").mkdir(parents=True)
    work = None
    short = None
    native, error, errors = {}, "", []
    root = ["sudo", "-n"] if os.getuid() else []

    def dock(*arguments, **kwargs):
        return subprocess.run([*engine, *arguments], check=True, text=True, **kwargs)

    try:
        report = host_check(out, dock, root, label, repo, profile, grader)
        (scratch / "runtime-verification.json").write_text(json.dumps(report))
        if args.submission is None:
            # The bundled reference is the starting tree with the solution applied.
            shutil.copytree(TASK / "environment/app", app, symlinks=True)
            with (evidence / "materialize.log").open("w") as log:
                subprocess.run([str(TASK / "solution/solve.sh"), str(app)], check=True,
                               stdout=log, stderr=subprocess.STDOUT)
        else:
            submission = args.submission.resolve()
            if not submission.is_dir() or out.is_relative_to(submission) or submission.is_relative_to(out):
                raise HostProblem("the submission must be a directory outside the output directory")
    except (HostProblem, OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print("F3-D2 cannot be graded on this host: " + " ".join(str(exc).split()), file=sys.stderr)
        return 3

    # From here on every way out writes result.json.
    try:
        if args.submission is not None:
            entry = unsupported(submission)
            if entry is not None:
                detail = "the submission holds an entry that is not a regular file or directory: " + entry
                native = {"checks": [{**row, "status": "FAIL", "detail": detail} for row in profile["checks"]]}
                raise ValueError(detail)
            shutil.copytree(submission, app, ignore=shutil.ignore_patterns(".git", "__pycache__"))
        scratch_path = str(scratch)
        pin = ["--cpuset-cpus", ",".join(map(str, sorted(os.sched_getaffinity(0))))] if trial else []
        evaluator = dock("run", "-d", *pin, "--network", "none", "--read-only", "--cap-drop", "ALL",
                         "--security-opt", "no-new-privileges", "--label", label,
                         "--label", "org.infracraftbench.role=evaluator", "--tmpfs", "/tmp:rw,nosuid,nodev,size=1g,mode=1777",
                         "--user", f"{os.getuid()}:{os.getgid()}", "--env", "HOME=/tmp",
                         "--mount", f"type=bind,src={repo},dst={repo},readonly",
                         "--mount", f"type=bind,src={scratch_path},dst={scratch_path}",
                         "--entrypoint", "/bin/sleep", grader, "infinity", capture_output=True).stdout.strip()
        info = json.loads(dock("inspect", evaluator, capture_output=True).stdout)[0]
        (evidence / "evaluator.json").write_text(json.dumps({
            "container": evaluator, "role": "evaluator", "image": info["Image"], "started": info["State"]["StartedAt"],
            "network": info["HostConfig"]["NetworkMode"], "pid_mode": info["HostConfig"]["PidMode"],
            "mounts": [{"destination": row["Destination"], "rw": row["RW"]} for row in info["Mounts"]]
        }, indent=2))
        dock("cp", evaluator + ":/opt/idd/runtime-lock.json", str(scratch / "runtime-lock.json"))
        dock("cp", evaluator + ":" + RUNTIME + "/bin/idfs", str(assets / "bin/idfs"))
        dock("cp", evaluator + ":/datasets/corpus-v1", scratch_path)
        venv_bin = scratch / "venv-bin"
        dock("cp", evaluator + ":" + RUNTIME + "/venv/bin", str(venv_bin))
        subprocess.run([*root, "chown", "--recursive", "--no-dereference", f"{os.getuid()}:{os.getgid()}",
                        str(venv_bin)], check=True)
        real = dock("exec", evaluator, "readlink", "-f", RUNTIME + "/venv/bin/python", capture_output=True).stdout.strip()
        (scratch / "venv-bin/python").unlink()
        (scratch / "venv-bin/python").touch()
        (scratch / "venv-bin/python.real").symlink_to(real)

        (evidence / "images.json").write_text(dock("image", "inspect", "--format", "{{json .Id}}",
                                                   runtime, grader, capture_output=True).stdout)
        with (evidence / "native-entry.log").open("w") as log:
            grader_process = subprocess.Popen([*engine, "exec", evaluator, RUNTIME + "/venv/bin/python", "-B",
                str(GRADING / "grader.py"), "--submission", str(app), "--out", str(grading),
                "--driver", str(HERE / "driver"), "--runtime-lock", str(scratch / "runtime-lock.json"),
                "--dataset", str(scratch / "corpus-v1"), *(["--throughput-trial"] if trial else [])],
                stdout=log, stderr=subprocess.STDOUT)
            request = grading / "observer.request"
            deadline = time.monotonic() + 180
            while not request.exists() and grader_process.poll() is None and time.monotonic() < deadline:
                time.sleep(0.2)
            if request.exists():
                # Created here and not by the observer's mkdir -p: the name has to be new, also in /tmp.
                created = runtime_root() + "/cbf3-" + str(os.getpid())
                subprocess.run([*root, "mkdir", "--mode=0755", created], check=True)
                short = created
                work_root = os.environ.get("CB_F3D2_WORK_ROOT")
                if work_root:
                    work = Path(tempfile.mkdtemp(prefix="f3-d2-", dir=work_root))
                else:
                    work = scratch
                env = {"PYTHONPATH": str(HERE), "CB_F3_RUNTIME": str(assets),
                       "CB_F3_WORK": str(work / "driver-work"), "XDG_RUNTIME_DIR": short,
                       "CB_F3D2_ENGINE_ENDPOINT": os.environ.get("DOCKER_HOST", "unix:///var/run/docker.sock"),
                       "CB_F3_PARALLEL": os.environ.get("CB_F3D2_PARALLEL", "10"), "CB_F3D2_SCRATCH": scratch_path,
                       "CB_SINGLE_HOST_RUN": token, "CB_F3D2_RUNTIME_IMAGE": runtime, "CB_F3D2_EVALUATOR": evaluator,
                       "CB_F3D2_FROZEN_PYTHON": real, "CB_F3D2_EVALUATOR_GID": str(os.getgid())}
                if trial:
                    env.update(CB_F3_SKIP_PROBES="1", CB_F3D2_TRIAL_CPUSET=trial)
                with (evidence / "observer.log").open("w") as driver_log:
                    done = subprocess.run([*root, "env", "-i", "LANG=C.UTF-8", "PATH=/usr/bin:/bin:/usr/sbin:/sbin",
                                           *[f"{k}={v}" for k, v in env.items()],
                                           sys.executable, "-B", str(HERE / "container_observer.py"),
                                           *json.loads(request.read_text())], stdout=driver_log, stderr=subprocess.STDOUT)
                (grading / "observer.exit").write_text(str(done.returncode))
            elif grader_process.poll() is None:
                raise RuntimeError("trusted grader did not issue an observer request")
            grader_process.wait()
        if trial:
            if grader_process.returncode != 0:
                raise RuntimeError("throughput trial failed, see native-entry.log")
            shutil.copyfile(grading / "throughput.json", out / "throughput.json")
        else:
            native = json.loads((grading / "result.json").read_text())
    except (Exception, KeyboardInterrupt) as exc:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)  # the result is written in the time that is left
        error = f"{type(exc).__name__}: {exc}"
        errors.append(error)
        print(error, file=sys.stderr)

    def clean():
        remaining = dock("ps", "-aq", "--filter", "label=" + label, capture_output=True).stdout.split()
        if remaining:
            dock("rm", "-f", *remaining, capture_output=True)
        remaining = dock("ps", "-aq", "--filter", "label=" + label, capture_output=True).stdout.split()
        (evidence / "cleanup.json").write_text(json.dumps({"remaining_containers": remaining}))
        if remaining:
            raise RuntimeError("containers remain after cleanup")
        if work is not None and work != scratch:
            work.rmdir()

    def keep():
        for source, name in ((grading / "result.json", "native-result.json"), (grading / "request.json", "native-request.json"),
                             *((scratch / name, name) for name in ("containers.jsonl", "case-observations.json",
                                                                   "runtime-verification.json"))):
            if source.is_file():
                shutil.copyfile(source, evidence / name)
        capture = grading / "capture/capture.json"
        if subprocess.run([*root, "test", "-f", str(capture)], check=False).returncode == 0:
            digest_line = subprocess.check_output([*root, "sha256sum", str(capture)], text=True)
            (evidence / "capture.sha256").write_text(digest_line.split()[0] + "  native/grading/capture/capture.json\n")

    for action in (clean, keep):
        try:
            action()
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
    if short is not None:
        subprocess.run([*root, "rmdir", "--ignore-fail-on-non-empty", short + "/cbf3", short], check=False,
                       capture_output=True)
    if errors:
        (evidence / "error.txt").write_text("\n".join(errors) + "\n")
    if trial:
        return 2 if errors else 0
    result = verdict(profile, native, error)
    result["evidence"] = [str(path.relative_to(out)) for path in sorted(evidence.iterdir()) if path.stat().st_size]
    if errors:
        result["errors"] = errors
    (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(result["status"])
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--throughput-trial", metavar="CPUSET", help="diagnostic only, writes no grading result")
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    sys.exit(invoke(parser.parse_args()))
