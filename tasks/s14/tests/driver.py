"""S14 single-host container lifecycle and evidence export."""
import argparse
import hashlib
import json
import math
import os
import shlex
import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
TASK = HERE.parent
PROFILE = json.loads((HERE / "profile.json").read_text())
PERFORMANCE = json.loads((HERE / "performance.json").read_text())
LABEL = "org.infracraftbench.run"
IMAGE = "infracraftbench-s14-runtime:single-host-v1-native"
PUBLIC_FILES = ("lib/libsimaccel.so", "lib/libsimtok.so", "share/simtok-v0.merges")
SIMACCEL = Path("infrastructure/simaccel")
MODEL = "sim-7b-v1"
QUOTA = 32
SHARED_CAPACITY, ENGINE_RESERVE = 32, 64
# Requests that one engine executes at a time, and those that may wait for a slot.
MAX_RUNNING, QUEUE_LIMIT = 4, 12
TENANTS = (9007199254740992, 9007199254740993, 9223372036854775807)
VOCAB = "/opt/infracraftbench/share/simtok-v0.merges"
PLAN = dict(input=7, cached=3, shared_cached=2, output=11)
ADMIN = "local-fixture-admin"
INTERNAL = "local-fixture-control-service"
GATEWAYS = ("c1", "c2", "c3")
DEVICES = ("d1", "d2", "d3")
ARTIFACTS = ("bin/lf-engine", "bin/lf-gateway", "bin/ledger-export",
             "sdk/python/sdk-testee", "sdk/typescript/sdk-testee")
# Directories of a submission that are not graded.
IGNORED = {".git", ".lf-build"}
# Roles that run only evaluator code. The preflight runs before the submission is read.
TRUSTED = {"preflight", "evaluator", *("sim-" + node for node in DEVICES)}
# The compiler baseline x86-64-v3 as /proc/cpuinfo names it.
CPU_FLAGS = {"avx", "avx2", "bmi1", "bmi2", "f16c", "fma", "abm", "movbe"}
# Evaluator operations that select the fault of a service relay: the service and the state of its relay.
FAULTS = {"partition-c3": ("control", "cut"), "heal-c3": ("control", ""),
          "billing-lose-replies": ("billing", "lose-replies"), "billing-cut": ("billing", "cut"),
          "billing-heal": ("billing", "")}
# The evaluator limits its own phases to 1080 s and the deploy.sh commands after them.
EVALUATOR_S = 1320
BUILD_S, SELFTEST_S = 1500, 420
BUILD = """mkdir /tmp/submission
cp -a /source/. /tmp/submission/
cd /tmp/submission
status=0
bash build.sh || status=$?
for part in bin services sdk; do
  if [ -e .lf-build/$part ]; then cp -a .lf-build/$part /artifacts/ || status=1; fi
done
timeout --kill-after=10 "$SELFTEST_S" bash selftest.sh --out /artifacts/selftest.xml || true
exit $status
"""


def encoded(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def performance_metrics(results):
    """Keep the worst seed for each measurement, only with complete, valid evidence."""
    metrics = {}
    for name, spec in PERFORMANCE.items():
        rows = results.get(spec["check"], [])
        if [row["seed"] for row in rows] != PROFILE["seeds"]:
            continue
        values = [row.get(name) for row in rows]
        if all(type(value) in (float, int) and math.isfinite(value) and value >= 0 for value in values):
            metrics[name] = (max if spec["direction"] == "lower" else min)(values)
    return metrics


def performance_diagnostics(results):
    # Latencies only cover accepted requests. Keep the workload split for both sides of the pair.
    counts = {str(row["seed"]): dict(row["pressure_counts"], completion_rate_per_s=row.get("completion_rate_per_s"))
              for row in results.get("S14-EVC-002", [])
              if "pressure_counts" in row}
    return {"S14-EVC-002": counts} if counts else {}


def model_fixture(root):
    folder = root / "weights" / MODEL
    folder.mkdir(parents=True)
    name = "weights-0000.bin"
    size = 1811939328
    with (folder / name).open("wb") as stream:
        stream.truncate(size)
    digest = hashlib.sha256()
    block = bytes(4 * 1024 * 1024)
    for remaining in range(size, 0, -len(block)):
        digest.update(block[:min(len(block), remaining)])
    manifest = encoded(dict(base=None, files=[dict(bytes=size, name=name, sha256=digest.hexdigest())],
                            kind="model", release=MODEL, total_bytes=size))
    (folder / "MANIFEST.json").write_text(manifest)
    (root / "manifests.jsonl").write_text(manifest + "\n")


class Docker:
    def __init__(self, out):
        self.command = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
        self.run_id = os.environ.get("CB_SINGLE_HOST_RUN", f"s14-{os.getpid()}")
        self.prefix = "cb-s14-" + hashlib.sha256(self.run_id.encode()).hexdigest()[:14]
        self.out = out
        self.uid = f"{os.getuid()}:{os.getgid()}"
        self.live = []
        self.networks = []
        self.records = []
        self.runtime_image = None
        self.participant_image = None
        self.public_runtime = None

    def call(self, *args, log=None, timeout=600, check=True):
        if log is not None:
            with log.open("ab") as stream:
                return subprocess.run(self.command + list(args), stdout=stream, stderr=subprocess.STDOUT,
                                      text=True, timeout=timeout, check=check)
        return subprocess.run(self.command + list(args), capture_output=True, text=True,
                              timeout=timeout, check=check)

    def network(self, name):
        full = f"{self.prefix}-{name}"
        rid = self.call("network", "create", "--internal", "--label", f"{LABEL}={self.run_id}", full)
        self.networks.append(full)
        self.records.append(dict(role=name, type="network", id=rid.stdout.strip()))
        return full

    def start(self, role, network, command, *, env=None, mounts=(), log=None, timeout=600):
        name = f"{self.prefix}-{role}"
        # Only trusted roles may use the image containing the device tools and oracle.
        if role in TRUSTED:
            image = self.runtime_image
        else:
            image = self.participant_image
            mounts = [*mounts, (self.public_runtime, "/opt/infracraftbench", "ro")]
            env = {**(env or {}), "LD_LIBRARY_PATH": "/opt/infracraftbench/lib",
                   "SIMACCEL_VOCAB": VOCAB, "SIMTOK_LIB": "/opt/infracraftbench/lib/libsimtok.so"}
        if not image:
            raise RuntimeError(f"missing runtime for {role}")
        args = ["create", "--name", name, "--label", f"{LABEL}={self.run_id}", "--label",
                f"org.infracraftbench.role={role}", "--network", network, "--user", self.uid,
                "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only",
                "--tmpfs", "/tmp:rw,exec,nosuid", "--env", "HOME=/tmp"]
        if network != "none" and not network.startswith("container:"):
            args += ["--network-alias", role]
        for host, guest, mode in mounts:
            args += ["--volume", f"{host}:{guest}:{mode}"]
        for key, value in (env or {}).items():
            args += ["--env", f"{key}={value}"]
        self.live.append((role, name))
        created = self.call(*args, image, *command, timeout=120)
        self.records.append(dict(role=role, type="container", image=image, id=created.stdout.strip(),
                                 network=network, mounts=[{"target": g, "mode": m} for _, g, m in mounts]))
        # A command of the submission that cannot be executed is a service that never answers.
        started = self.call("start", name, timeout=120, check=False)
        if started.returncode:
            self.records[-1]["error"] = started.stderr.strip()
            if role in TRUSTED:
                raise RuntimeError(f"{role} did not start: {started.stderr.strip()}")
        if log:
            return self.wait(role, log, timeout)
        return name

    def wait(self, role, log, timeout=600):
        """The exit status of a container, None when it was stopped at the time limit."""
        name = f"{self.prefix}-{role}"
        try:
            status = int(self.call("wait", name, timeout=timeout).stdout.strip())
        except subprocess.TimeoutExpired:
            self.call("kill", name, timeout=60, check=False)
            status = None
        self.call("logs", name, log=log, check=False)
        return status

    def cleanup(self):
        problems = []

        def remove(*args):
            try:
                result = self.call(*args, check=False)
                if result.returncode:
                    problems.append(result.stderr)
            except subprocess.TimeoutExpired as exc:
                problems.append(str(exc))

        for role, name in reversed(self.live):
            try:
                self.call("logs", name, log=self.out / f"{role}.log", check=False)
            except (OSError, subprocess.TimeoutExpired) as exc:
                problems.append(str(exc))
            remove("rm", "-f", name)
        for network in reversed(self.networks):
            remove("network", "rm", network)
        self.live.clear()
        self.networks.clear()
        return problems


def prepare_runtime(docker, repo, work, out):
    if docker.call("image", "inspect", IMAGE, check=False).returncode == 0:
        return
    # The build context is runtime/Dockerfile and the simulator sources as one tree: the shared simulator,
    # the three files of runtime/simaccel that this task changes, and the repository's licence, which the
    # client's install step reads from the top of that tree.
    context = work / "runtime"
    context.mkdir()
    shutil.copyfile(HERE / "runtime" / "Dockerfile", context / "Dockerfile")
    shared = repo / SIMACCEL

    def build_output(directory, names):
        # The directories that a build inside the shared tree writes to, as the repository's ignore rules
        # name them. They stay out of the context: with them, make in the image would not rebuild what
        # they already hold.
        ignored = {"build"}
        if Path(directory) == shared / "daemon":
            ignored.add("bin")
        return ignored.intersection(names)

    shutil.copytree(shared, context / "simaccel", ignore=build_output)
    shutil.copytree(HERE / "runtime" / "simaccel", context / "simaccel", dirs_exist_ok=True)
    shutil.copyfile(repo / "LICENSE", context / "simaccel" / "LICENSE")
    docker.call("build", "--tag", IMAGE, str(context), log=out / "runtime-build.log", timeout=1200)


def preflight(docker, repo, work, out):
    """Everything that the evaluation needs from the host, before the submission is read."""
    flags = next((line.split(":", 1)[1].split() for line in Path("/proc/cpuinfo").read_text().splitlines()
                  if line.startswith("flags")), [])
    if missing := CPU_FLAGS - set(flags):
        raise RuntimeError(f"the CPU lacks x86-64-v3 features: {sorted(missing)}")
    prepare_runtime(docker, repo, work, out)
    docker.runtime_image = docker.call("image", "inspect", "--format", "{{.Id}}", IMAGE).stdout.strip()
    base = os.environ.get("CB_S14_TOOLCHAIN")
    if not base:
        sys.path.insert(0, str(repo / "src"))
        try:
            from infracraftbench.runner.resources import published_image
            base = published_image(repo, "S14", "CB_S14_TOOLCHAIN")
        finally:
            sys.path.pop(0)
    docker.participant_image = docker.call("image", "inspect", "--format", "{{.Id}}", base).stdout.strip()
    if docker.participant_image == docker.runtime_image:
        raise RuntimeError("participant toolchain cannot be the trusted simulator image")
    # Load the oracle and copy the same three files as environment/Dockerfile into a fresh allowlisted tree.
    public = work / "clients"
    (public / "lib").mkdir(parents=True)
    (public / "share").mkdir()
    status = docker.start("preflight", "none", [
        "bash", "-ec", 'for file do cp -L "/opt/infracraftbench/$file" "/clients/$file"; done; '
        "PYTHONPATH=/opt/s14-oracle python3 -B -c "
        f"\"from simaccel_oracle.oracle import Oracle; Oracle('{MODEL}')\"",
        "export", *PUBLIC_FILES,
    ], mounts=[(public, "/clients", "rw")], log=out / "preflight.log")
    files = {str(p.relative_to(public)) for p in public.rglob("*") if not p.is_dir() or p.is_symlink()}
    if status or files != set(PUBLIC_FILES) or any(not (public / f).is_file() or
                                                  (public / f).is_symlink() for f in files):
        raise RuntimeError("the runtime image does not provide the SimAccel files and the oracle")
    docker.public_runtime = public
    model_fixture(work / "model")


def tree_problem(root):
    """The first link that leaves the tree or dangles, or special file."""
    for path in sorted(root.rglob("*")):
        if IGNORED.intersection(path.relative_to(root).parts):
            continue
        inside = path.resolve().is_relative_to(root.resolve())
        if not inside or not (path.is_dir() or path.is_file()):
            return f"unsupported path {path.relative_to(root)}"
    return None


def snapshot(submission, work):
    src = work / "submission"
    if submission is None:
        # The bundled reference is the starting tree with the solution applied.
        shutil.copytree(TASK / "environment" / "app", src, symlinks=True)
        subprocess.run([str(TASK / "solution" / "solve.sh"), str(src)], check=True)
    else:
        if problem := tree_problem(submission):
            raise ValueError(problem)
        shutil.copytree(submission, src, symlinks=True, ignore=shutil.ignore_patterns(*IGNORED))
    return src


def build(docker, source, artifacts, out):
    """Build and test the submission offline. Returns the BLD-001 observation."""
    status = docker.start("build", "none", ["bash", "-uc", BUILD], env={"SELFTEST_S": str(SELFTEST_S)},
                          mounts=[(source, "/source", "ro"), (artifacts, "/artifacts", "rw")],
                          log=out / "build.log", timeout=BUILD_S)
    # Later mounts and copies must not follow anything that the build left behind.
    irregular = [path for path in artifacts.rglob("*") if path.is_symlink() or not (path.is_dir() or path.is_file())]
    for path in irregular:
        path.unlink()
    for part in ("bin", "services", "sdk"):
        (artifacts / part).mkdir(exist_ok=True)
    report = artifacts / "selftest.xml"
    if not report.is_file():
        report.write_text("<testsuite><testcase><failure /></testcase></testsuite>")
    missing = [name for name in ARTIFACTS if not os.access(artifacts / name, os.X_OK)]
    return dict(seed=PROFILE["seeds"][0], ok=status == 0 and not irregular and not missing, exit_code=status,
                artifacts=list(ARTIFACTS), missing=missing, irregular=[str(p.relative_to(artifacts)) for p in irregular])


def fixture(seed):
    return [dict(tenant_id=tenant, name=f"fixture-{i}",
                 prices_nano={kind: price + 2 * i + seed % 3 for kind, price in PLAN.items()},
                 shared_opt_in=i < 2,
                 cache_quota_blocks=QUOTA,
                 keys=[dict(key=f"lf-fixture-{seed}-{i}-{kind}", key_id=f"fixture-{i}-{kind}")
                       for kind in ("active", "basic", "restart", "partition")])
            for i, tenant in enumerate(TENANTS)]


def launch(docker, net, artifacts, work, model, seed):
    data = work / str(seed)
    data.mkdir()
    tenants = fixture(seed)
    base_mount = (artifacts, "/app", "ro")
    for role, port, script in (("control", 8300, "control/keyd.py"),
                               ("billing", 8400, "billing/service.py")):
        state = data / role
        state.mkdir()
        config = dict(listen=f"0.0.0.0:{port}", admin_token=ADMIN, internal_token=INTERNAL,
                      shared_capacity_blocks=SHARED_CAPACITY)
        if role == "control":
            config["bootstrap"] = dict(tenants=tenants)
            config["block_tokens"] = 16
        else:
            config["plans"] = {str(tenant["tenant_id"]): tenant["prices_nano"] for tenant in tenants}
        docker.start(role, net, ["python3", "-B", f"/app/services/{script}"],
                     mounts=[base_mount, (state, "/state", "rw")],
                     env={"IDD_DATA_DIR": "/state", "LF_" + role.upper() + "_CONFIG": encoded(config)})
    for role in DEVICES:
        path = data / role
        public, private = path / "public", path / "private"
        public.mkdir(parents=True)
        private.mkdir()
        (private / "events").mkdir()
        docker.start("sim-" + role, "none", [
            "/opt/infracraftbench/bin/simaccel-daemon", "--socket", "/public/sim.sock",
            "--admin-socket", "/private/admin.sock", "--salt-dev", "--node-data", "/data=/weights",
            "--weights-manifest", "/weights/manifests.jsonl", "--strict-manifests=true",
            "--verify-weights", "--hbm-bytes", "25769803776", "--lora-slots", "8",
            "--vocab", VOCAB, "--event-dir", "/private/events",
        ], mounts=[(public, "/public", "rw"), (private, "/private", "rw"), (model, "/weights", "ro")])
        limit = time.monotonic() + 60
        while not (public / "sim.sock").is_socket():
            if time.monotonic() >= limit:
                raise RuntimeError(f"{role} simulator socket missing")
            time.sleep(.05)
        docker.start(role, net, ["/app/bin/lf-engine"],
                     mounts=[base_mount, (public, "/device", "ro")],
                     env=dict(LF_ENGINE_LISTEN="0.0.0.0:8100", LF_DEVICE_SOCKET="/device/sim.sock",
                              LF_MODEL_PATH=f"/data/weights/{MODEL}", LF_CACHE_RESERVE=str(ENGINE_RESERVE),
                              LF_CACHE_QUOTAS=encoded({str(t): QUOTA for t in TENANTS}),
                              LF_CONTROL_URL="http://control:8300", LF_INTERNAL_TOKEN=INTERNAL,
                              LF_SHARED_CAPACITY_BLOCKS=str(SHARED_CAPACITY), LF_MAX_RUNNING=MAX_RUNNING,
                              LF_QUEUE_LIMIT=QUEUE_LIMIT, GOMAXPROCS="2", IDD_NODE=role))
    holds = data / "holds"
    holds.mkdir()
    for role in DEVICES:
        trace = data / f"dispatch-{role}"
        trace.mkdir()
        docker.start(f"dispatch-{role}", net, ["python3", "-B", "/relay.py", "dispatch"],
                     mounts=[(HERE / "relay.py", "/relay.py", "ro"), (trace, "/trace", "rw"),
                             (holds, "/holds", "ro")],
                     env={"S14_ENGINE": role})
    switch, calls = data / "switch", data / "billing-calls"
    switch.mkdir()
    calls.mkdir()
    docker.start("control-relay", net, ["python3", "-B", "/relay.py", "control"],
                 mounts=[(HERE / "relay.py", "/relay.py", "ro"), (switch, "/switch", "ro")])
    docker.start("billing-relay", net, ["python3", "-B", "/relay.py", "billing"],
                 mounts=[(HERE / "relay.py", "/relay.py", "ro"), (switch, "/switch", "ro"), (calls, "/trace", "rw")])
    for role in GATEWAYS:
        state = data / role
        state.mkdir()
        config = dict(listen="0.0.0.0:8080", replica=role, data_dir="/state", model=MODEL,
                      control_url="http://control-relay:8300" if role == "c3" else "http://control:8300",
                      billing_url="http://billing-relay:8400", internal_token=INTERNAL,
                      engines=[dict(node=n, url=f"http://dispatch-{n}:8100") for n in DEVICES])
        docker.start(role, net, ["/app/bin/lf-gateway"],
                     mounts=[base_mount, (state, "/state", "rw")],
                     env=dict(LF_GATEWAY_CONFIG=encoded(config), GOMAXPROCS="2"))
    return data


def replace_file(path, text):
    """Readers see the old or the new text, never a part of it."""
    pending = path.with_name(path.name + ".pending")
    pending.write_text(text)
    pending.rename(path)


def restart_service(docker, target, info):
    """Confirm SIGKILL on the running service, then a new start of the same container."""
    def state():
        result = docker.call("inspect", "--format", "{{json .State}}", target, timeout=30)
        return json.loads(result.stdout)

    before = state()
    info.update(signal="SIGKILL", pid_before=before["Pid"], started_before=before["StartedAt"])
    killed = docker.call("kill", "--signal", "KILL", target, timeout=30, check=False)
    info["kill_exit_code"] = killed.returncode
    resume = time.monotonic() + 1
    try:
        stopped = state()
        info.update(exit_code=stopped["ExitCode"], finished=stopped["FinishedAt"],
                    oom_killed=stopped["OOMKilled"], stopped=not stopped["Running"])
    finally:
        # Restore the service even if fault injection failed, so unrelated checks can proceed.
        time.sleep(max(0, resume - time.monotonic()))
        docker.call("start", target, timeout=30)
    after = state()
    info.update(pid_after=after["Pid"], started_after=after["StartedAt"])
    # A PID may be reused. Docker's start timestamp identifies each incarnation.
    if not (before["Running"] and before["Pid"] > 0 and killed.returncode == 0
            and not stopped["Running"] and stopped["StartedAt"] == before["StartedAt"]
            and stopped["ExitCode"] == 137 and not stopped["OOMKilled"]
            and after["Running"] and after["Pid"] > 0 and after["StartedAt"] != before["StartedAt"]):
        raise RuntimeError(f"unconfirmed SIGKILL or restart of {target}")


def wait_for_evaluator(docker, evaluator, data, artifacts, evidence):
    """Serve the evaluator's host operations until it ends. Returns its exit status, None at the time limit."""
    waiter = subprocess.Popen(docker.command + ["wait", evaluator], stdout=subprocess.PIPE, text=True)
    ops = {}
    deadline = time.monotonic() + EVALUATOR_S
    while waiter.poll() is None and time.monotonic() < deadline:
        for request in sorted(evidence.glob("op-*.request")):
            name = request.stem
            if name in ops:
                continue
            started = time.monotonic_ns()
            # An operation that is repeated has a suffix, for example restart-c2.usage.
            action = name.removeprefix("op-").partition(".")[0]
            info = {}
            try:
                if action in FAULTS:
                    service, fault = FAULTS[action]
                    replace_file(data / "switch" / service, fault)
                elif action in {"restart-c2", "restart-billing"}:
                    role = action.removeprefix("restart-")
                    target = f"{docker.prefix}-{role}"
                    restart_service(docker, target, info)
                elif action == "export-ledger":
                    docker.call("stop", "--time", "3", f"{docker.prefix}-billing", timeout=30)
                    (data / "billing/billing").mkdir(exist_ok=True)
                    try:
                        info["exit_code"] = docker.start("ledger-export", "none", [
                            "/app/bin/ledger-export", "--data-dir", "/data"
                        ], mounts=[(artifacts, "/app", "ro"), (data / "billing/billing", "/data", "ro")],
                            log=evidence / "ledger.jsonl", timeout=30)
                    finally:
                        docker.call("start", f"{docker.prefix}-billing", timeout=30)
                else:
                    raise ValueError(f"unknown evaluator operation {action}")
                info["ok"] = True
            except Exception as exc:
                info.update(ok=False, error=str(exc))
            info.update(start_ns=started, finish_ns=time.monotonic_ns())
            ops[name] = info
            replace_file(evidence / (name + ".response"), encoded(info))
        time.sleep(.1)
    status = int(waiter.stdout.read().strip()) if waiter.poll() == 0 else None
    waiter.kill()
    docker.call("logs", evaluator, log=evidence / "evaluator-console.log", check=False)
    save(evidence / "fault-operations.json", ops)
    return status


def evaluate(docker, seed, source, artifacts, work, out):
    """Deploy and evaluate one seed. Returns the observations that the evaluator wrote."""
    launched_at = time.monotonic_ns()
    docker.out = out
    net = docker.network(str(seed))
    data = launch(docker, net, artifacts, work, work / "model", seed)
    mounts = [(HERE, "/profile", "ro"), (HERE / "grading", "/grading", "ro"),
              (out, "/evidence", "rw"), (data / "holds", "/holds", "rw"),
              (artifacts / "selftest.xml", "/units/selftest.xml", "ro")]
    mounts += [(data / n / "private", f"/events/{n}", "ro") for n in DEVICES]
    mounts += [(data / f"dispatch-{n}", f"/dispatch/{n}", "ro") for n in DEVICES]
    mounts.append((data / "billing-calls", "/billing-calls", "ro"))
    evaluator = docker.start("evaluator", net, ["python3", "-B", "/profile/evaluator.py", str(seed)],
                             mounts=mounts, env={"S14_LAUNCH_NS": str(launched_at)})
    docker.start("sdk", "container:" + evaluator, ["python3", "-B", "/relay.py", "sdk"],
                 mounts=[(HERE / "relay.py", "/relay.py", "ro"), (artifacts / "sdk", "/sdk", "ro"),
                         (source, "/source", "ro"), (artifacts, "/artifacts", "ro")])
    status = wait_for_evaluator(docker, evaluator, data, artifacts, out)
    shutil.copytree(data, out / "device-events",
                    ignore=shutil.ignore_patterns("*.sock", "c1", "c2", "c3", "billing", "control"))
    if status != 0:
        raise RuntimeError(f"the evaluator of seed {seed} ended with status {status}")


def decide(results):
    """The rows, whether every gate is decided, and the result. Only the gates count for the last two."""
    rows = []
    for check in PROFILE["checks"]:
        observations = results.get(check["id"], [])
        count = 1 if check["id"] == "S14-BLD-001" else len(PROFILE["seeds"])
        outcomes = [item["ok"] for item in observations]
        status = ("FAIL" if False in outcomes else
                  "PASS" if len(outcomes) == count and None not in outcomes else "INCONCLUSIVE")
        rows.append(dict(**check, status=status, evidence=observations or [dict(missing="no observation")]))
    gates = {row["status"] for row in rows if row["gate"]}
    status = "FAIL" if "FAIL" in gates else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS"
    return rows, "INCONCLUSIVE" not in gates, status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--submission", type=Path)
    args = parser.parse_args()
    repo, out = args.repo.resolve(), args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    work = out / "work"
    work.mkdir()
    docker = Docker(out)
    results = {}
    errors = []
    cleanup = []

    def failed(where, exc):
        errors.append(f"{where}: {type(exc).__name__}: {exc}")
        with (out / "exceptions.txt").open("a") as log:
            log.write(f"{where}\n{traceback.format_exc()}\n")

    try:
        try:
            preflight(docker, repo, work, out)
        except Exception as exc:
            traceback.print_exc()
            detail = getattr(exc, "stderr", None) or ""
            print(f"S14 cannot be graded on this host: {exc} {detail}".strip().replace("\n", " "))
            return 3
        artifacts = work / "artifacts"
        artifacts.mkdir()
        try:
            source = snapshot(args.submission and args.submission.resolve(), work)
            results["S14-BLD-001"] = [build(docker, source, artifacts, out)]
            shutil.copyfile(artifacts / "selftest.xml", out / "candidate-selftest.xml")
        except Exception as exc:
            failed("build", exc)
            results.setdefault("S14-BLD-001", [dict(seed=PROFILE["seeds"][0], ok=False, error=str(exc))])
        # Without both of these no request can be served.
        if all(os.access(artifacts / name, os.X_OK) for name in ARTIFACTS[:2]):
            for seed in PROFILE["seeds"][:1] if os.environ.get("CB_S14_BOOTSTRAP") else PROFILE["seeds"]:
                seed_dir = out / str(seed)
                seed_dir.mkdir()
                try:
                    evaluate(docker, seed, source, artifacts, work, seed_dir)
                except Exception as exc:
                    failed(f"seed {seed}", exc)
                checks = seed_dir / "checks.json"
                for rid, observations in json.loads(checks.read_text()).items() if checks.is_file() else ():
                    results.setdefault(rid, []).append(dict(seed=seed, **observations))
                cleanup += docker.cleanup()
    finally:
        cleanup += docker.cleanup()
        save(out / "operations.json", dict(containers=docker.records, run_id=docker.run_id,
                                           host=os.uname().nodename, errors=errors, cleanup=cleanup,
                                           runtime_image=docker.runtime_image, participant_image=docker.participant_image))
    rows, complete, status = decide(results)
    names = ["operations.json", "build.log", "candidate-selftest.xml", "exceptions.txt"]
    names += [f"{seed}/{name}" for seed in PROFILE["seeds"] for name in (
        "checks.json", "http.json", "evaluator-console.log", "sdk/observations.json", "device-replay.json",
        "device-counters-quota.json", "device-counters-replay.json", "device-counters-final.json", "ledger.jsonl",
        "selftest.xml", "fault-operations.json", "dispatch.json", "billing-calls.json", "endpoints.json",
        "deploy-commands.json")]
    evidence = [name for name in names if (out / name).is_file() and (out / name).stat().st_size]
    save(out / "result.json", dict(task=PROFILE["task"], profile=PROFILE["profile"], seeds=PROFILE["seeds"], checks=rows,
                                  status=status, complete=complete,
                                  score_valid=status != "INCONCLUSIVE",
                                  success={"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status],
                                  errors=errors, evidence=evidence, performance_metrics=performance_metrics(results),
                                  performance_diagnostics=performance_diagnostics(results)))
    print(f"S14 {status}")
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


if __name__ == "__main__":
    raise SystemExit(main())
