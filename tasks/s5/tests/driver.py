"""Orchestrate the standalone S5 suites and a private fifteen-role trial fixture."""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import re
import shlex
import stat
import shutil
import subprocess
import sys
import time
import traceback
import uuid

if __package__:
    from .fixture.measurements import aggregate, fold_trials, repair_diagnostics
else:
    from fixture.measurements import aggregate, fold_trials, repair_diagnostics

HERE = Path(__file__).resolve().parent
TASK = HERE.parent              # the task directory: environment/, solution/, tests/
FIXTURE = HERE / "fixture"      # programs that run inside the fixture containers, mounted at /fixture
GRADING = HERE / "grading"      # the native grading sources; the containers get a private copy at /grading
PROFILE = json.loads((HERE / "profile.json").read_text())
TOPOLOGY = json.loads((TASK / "environment/app/task/topology.json").read_text())
IMAGE = os.environ.get("CB_S5_IMAGE", "infracraftbench-toolchain:abd627d7")
DOCKER = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
RUN = os.environ.get("CB_SINGLE_HOST_RUN", "s5-" + uuid.uuid4().hex)
LABEL = "org.infracraftbench.run=" + RUN
USER = f"{os.getuid()}:{os.getgid()}"
PLANS = ("encode-crash", "meta-failover", "rack-partition", "node-loss", "bitflip", "slow-disk", "replica-aba")
NATIVE = {row["id"] for row in PROFILE["checks"][:16]}
TOOLS = ("bash", "timeout", "cc", "c++", "make", "go", "java", "javac", "python3")
FREE_BYTES = 6_000_000_000
# Seconds of one trial, counted from the start of the submitted nodes (task/spec.md section 5).
TRIAL_LIMITS = {"rack-partition": 420, "node-loss": 510, "bitflip": 360, "replica-aba": 600}
# Source digest (grading/grader.py:source_digest) of the bundled reference: environment/app with
# solution/solve.sh applied.
EXPECTED_SOURCE = "b2e245f9aaa983399ca2ba7da12882ffe15326027166419aee2ed498a66f2b0f"


def write_json(path, value):
    pending = path.with_suffix(".pending")
    pending.write_text(json.dumps(value, indent=2) + "\n")
    pending.replace(path)


def docker(*args, check=True, **kwargs):
    return subprocess.run([*DOCKER, *args], check=check, text=True, **kwargs)


def output(*args):
    return docker(*args, stdout=subprocess.PIPE).stdout.strip()


def bind(source, dest, mode="ro"):
    return ["-v", f"{source}:{dest}:{mode}"]


def role_flags(role):
    return ["--label", LABEL, "--label", f"org.infracraftbench.role={role}", "--user", USER,
            "--security-opt", "no-new-privileges", "--cap-drop", "ALL",
            "--pids-limit", "160", "--memory", "512m", "--cpus", "2"]


def native(root, submission, grading):
    private_grading = root / "grading"
    shutil.copytree(grading, private_grading)
    private_grading.chmod(0o700)
    from cb_sandbox import participant

    work = root / "participant"
    work.mkdir()
    work.chmod(0o755)
    limits = ["--memory", "5g", "--pids-limit", "1024"]
    for _ in range(2):
        try:
            run_native(root, submission, private_grading, work, limits, participant)
        except Exception:
            # The suite records each verdict as it is reached. Keep those that exist.
            (root / "error.log").write_text(traceback.format_exc())
        if (root / "native").exists():
            break  # Otherwise Docker failed before the suite touched the submission.
    for name, key in (("result.json", "checks"), ("partial-results.json", None)):
        try:
            document = json.loads((root / "native" / name).read_text())
        except (OSError, ValueError):
            continue
        return {row["id"]: row for row in (document[key] if key else document) if row["id"] in NATIVE}
    return {}


def run_native(root, submission, private_grading, work, limits, participant):
    with participant(DOCKER, IMAGE, LABEL, "native-participant", exchange=work, options=limits) as control, \
            (root / "native.log").open("w") as log:
        docker("run", "--rm", "--label", LABEL, "--label", "org.infracraftbench.role=native-checks",
               "--user", "0:0", *control, "--cap-drop", "ALL",
               "--cap-add", "CHOWN", "--cap-add", "FOWNER", "--cap-add", "DAC_OVERRIDE", "--security-opt", "no-new-privileges",
               *limits, *bind(FIXTURE, "/fixture"),
               *bind(submission, "/submission"), *bind(private_grading, "/grading"),
               *bind(root, "/evidence", "rw"), IMAGE,
               "python3", "/fixture/native_suite.py", "--submission", "/submission", "--out", "/evidence/native",
               check=False, stdout=log, stderr=subprocess.STDOUT)


def build(root, submission):
    """Return None, or why there is no build for the trials."""
    root.mkdir()
    shutil.copytree(submission, root / "app", symlinks=True,
                    ignore=lambda path, names: ({"bin", "build", ".git", "target", "node_modules"} & set(names))
                    if Path(path) == submission else {"__pycache__"} & set(names))
    with (root / "build.log").open("w") as log:
        result = docker("run", "--rm", *role_flags("builder"), "--memory", "2g", "--network", "none",
                        *bind(root / "app", "/compiled", "rw"), "-e", "HOME=/tmp", "-e", "GOCACHE=/tmp/go",
                        "-w", "/compiled", IMAGE, "timeout", "-k", "10", "1800", "bash", "build.sh",
                        check=False, stdout=log, stderr=subprocess.STDOUT)
    return f"build.sh exited {result.returncode}" if result.returncode else None


def owned_bytes(path):
    total = 0
    for directory, _, names in os.walk(path):
        for name in names:
            try:
                attributes = os.lstat(os.path.join(directory, name))
            except FileNotFoundError:
                # The service can atomically replace a temporary file while the fixture scans.
                continue
            if stat.S_ISREG(attributes.st_mode):
                total += attributes.st_size
    return total


class Unfit(Exception):
    """This host or the grading assets cannot run the task. Raised before the submission is touched."""


def preflight(root, submission):
    """Return the submission, or the assembled reference, once the host and the assets are known to be usable."""
    free = shutil.disk_usage(root).free
    if free < FREE_BYTES:
        raise Unfit(f"{free} bytes free in the output directory, {FREE_BYTES} needed")
    if docker("image", "inspect", IMAGE, check=False, stdout=subprocess.DEVNULL).returncode:
        raise Unfit(f"toolchain image {IMAGE} is not available")
    missing = docker("run", "--rm", "--label", LABEL, "--label", "org.infracraftbench.role=preflight", "--network", "none",
                     IMAGE, "sh", "-c", 'for tool; do command -v "$tool" >/dev/null || echo "$tool"; done', "--", *TOOLS,
                     check=False, stdout=subprocess.PIPE)
    if missing.returncode or missing.stdout.strip():
        raise Unfit(f"toolchain image {IMAGE} lacks or cannot run: {missing.stdout.split() or 'containers'}")
    if submission is not None:
        return submission.resolve(strict=True)
    # The bundled reference is the starting tree with the solution applied.
    source = root / "raw/reference-source"
    shutil.copytree(TASK / "environment/app", source, symlinks=True)
    subprocess.run([str(TASK / "solution/solve.sh"), str(source)], check=True)
    sys.path.insert(0, str(GRADING))
    from grader import source_digest
    if (digest := source_digest(source)) != EXPECTED_SOURCE:
        raise Unfit(f"the bundled reference has source digest {digest}, expected {EXPECTED_SOURCE}")
    return source


class Fixture:
    def __init__(self, path, plan, seed, app, grading):
        self.path, self.app, self.grading = path, app, grading
        self.plan, self.seed = plan, seed
        self.name = "s5-" + uuid.uuid4().hex[:12]
        self.path.mkdir()
        self.private = self.path / "private"
        self.fabric = self.path / "fabric"
        self.state = self.path / "state"
        for directory in (self.private, self.fabric, self.state):
            directory.mkdir()
        self.networks = {}
        self.containers = {}
        self.nodes = {}
        self.started = set()
        self.released = False  # True once submitted code runs
        self.origin = time.monotonic()

    def audit(self, **row):
        with (self.path / "docker.jsonl").open("a") as out:
            out.write(json.dumps({"t": time.monotonic()-self.origin, **row}) + "\n")

    def address(self, name, rack):
        pattern = "{{(index .NetworkSettings.Networks " + json.dumps(self.networks[rack]) + ").IPAddress}}"
        return output("inspect", "-f", pattern, name)

    def start(self):
        racks = TOPOLOGY["racks"]
        rack_ids = [rack["id"] for rack in racks]
        for rack in (*rack_ids, "core"):
            name = self.name + "-" + rack
            ident = output("network", "create", "--internal", "--label", LABEL, name)
            self.networks[rack] = name
            self.audit(kind="network", role=rack, id=ident)
        inventory = {"schema": "tidewater-inventory-v1", "cluster_id": self.name,
                     "alert_url": "http://relay:9000/alerts", "nodes": [],
                     "config": {"cold_after_s": 8, "scrub_period_s": 4,
                                "repair_delay_s": 300,
                                "reclaim_deadline_s": 10,
                                "garbage_deadline_s": 30, "encode_stall_s": 30, "rollback_hold_s": 1800}}
        if self.plan == "replica-aba":
            # A fresh deployment with an explicit operator schedule. The
            # original six plans retain their full rollback hold.
            inventory["config"].update(cold_after_s=600, rollback_hold_s=2)
        # Coverage also lists the native evaluator and participant. Only roles
        # in the trusted task topology belong to this deployment.
        control_racks = {rack["control_host"]: rack["id"] for rack in racks}
        roles = [(name, "meta", control_racks[name]) for name in TOPOLOGY["metadata_member"]["ids"]]
        witness = TOPOLOGY["witness"]["id"]
        roles.append((witness, "witness", control_racks[witness]))
        roles.extend((name, "chunk", rack["id"]) for rack in racks for name in rack["chunk_nodes"])
        for i, (role, kind, rack) in enumerate(roles):
            port = 7500 + 2*i
            node = {"id": role, "role": kind,
                    "rack": rack, "url": f"http://relay:{port}", "data_dir": "/node"}
            row = {"rack": rack, "port": port}
            if kind == "meta":
                node["features"] = {"ec_migrate": role == "meta-b"}
            if kind == "chunk":
                node["peer_url"] = f"http://relay:{port + 1}"
                row["peer"] = port + 1
            (self.state / role).mkdir()
            self.nodes[role] = row
            inventory["nodes"].append(node)
        write_json(self.path / "inventory.json", inventory)
        self.relay = self.name + "-relay"
        write_json(self.fabric / "controls.json", {})
        # Every connection of the fifteen nodes holds a thread and up to one body here.
        ident = output("create", "--name", self.relay, *role_flags("rack-fabric"),
                       "--pids-limit", "2048", "--memory", "2g",
                       "--network", self.networks["core"], "--network-alias", "relay",
                       *bind(FIXTURE, "/fixture"), *bind(self.fabric, "/fabric", "rw"),
                       IMAGE, "python3", "/fixture/fabric.py", "/fabric")
        self.containers[self.relay] = ident
        for rack in rack_ids:
            docker("network", "connect", "--alias", "relay", self.networks[rack], self.relay)
        # Discover addresses after start. Roles wait for an inventory sentinel on their own state mount.
        def launch(item):
            role, _, rack = item
            name = self.name + "-" + role
            ident = output("run", "-d", "--name", name, *role_flags(role), "--network", self.networks[rack],
                           "--ulimit", "fsize=67108864:67108864", "--read-only",
                           "--tmpfs", "/tmp:rw,noexec,nosuid,size=32m",
                           *bind(self.app, "/app"), *bind(self.path / "inventory.json", "/inventory.json"),
                           *bind(self.state / role, "/node", "rw"), IMAGE, "bash", "-ec",
                           'until [ -e /node/.start ]; do sleep 0.1; done; exec bash /app/deploy.sh --inventory /inventory.json --node "$1"',
                           "--", role)
            return name, ident, role, rack, self.address(name, rack)
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            for name, ident, role, rack, ip in pool.map(launch, roles):
                self.containers[name] = ident
                self.nodes[role]["backend_ip"] = ip
                self.started.add(role)
                self.audit(kind="role", role=role, rack=rack, id=ident, ip=ip)
        write_json(self.fabric / "fabric.json", self.nodes)
        docker("start", self.relay, stdout=subprocess.DEVNULL)
        deadline = time.monotonic() + 60
        while not (self.fabric / "relay-ready").is_file():
            if time.monotonic() > deadline:
                raise RuntimeError("rack relay did not start")
            time.sleep(0.1)
        self.released = True
        for role in self.nodes:
            (self.state / role / ".start").touch()

    def request(self, path):
        req = json.loads(path.read_text())
        kind, target = req["kind"], req.get("target")
        controls = json.loads((self.fabric / "controls.json").read_text())
        if kind in ("kill", "start", "destroy"):
            if target not in self.nodes or (kind == "destroy" and not target.startswith("c")):
                raise ValueError(f"unowned fault target {target!r}")
            name = self.name + "-" + target
            if kind == "kill":
                # A role that has already exited cannot be killed. The inspection below decides.
                docker("kill", "-s", "KILL", name, check=False, stdout=subprocess.DEVNULL)
                state = output("inspect", "-f", "{{.State.Running}}", name)
                if state != "false":
                    raise RuntimeError("role still running after SIGKILL")
                self.started.discard(target)
            elif kind == "start":
                docker("start", name, stdout=subprocess.DEVNULL)
                if self.address(name, self.nodes[target]["rack"]) != self.nodes[target]["backend_ip"]:
                    raise RuntimeError(f"role {target} received a new address")
                self.started.add(target)
            else:
                if target in self.started:
                    raise RuntimeError("refusing to remove running role storage")
                directory = self.state / target
                for child in directory.iterdir():
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child)
                    else:
                        child.unlink()
                if any(directory.iterdir()):
                    raise RuntimeError("role storage is still populated")
            controls["offline"] = sorted(set(self.nodes) - self.started)
            write_json(self.fabric / "controls.json", controls)
        else:
            if kind == "partition" and target not in ("r1", "r2", None):
                raise ValueError("invalid rack")
            if kind == "slow" and target is not None and not (
                    self.plan == "slow-disk" and isinstance(target, dict)
                    and re.fullmatch(r"[0-9]+", str(target.get("object_id")))
                    and isinstance(target.get("fragments"), dict) and target["fragments"]
                    and all(re.fullmatch(r"[0-9]+/[0-9]+", k) and re.fullmatch(r"[0-9a-f]{64}", v)
                            for k, v in target["fragments"].items())):
                raise ValueError("invalid slow-storage target")
            if kind == "hold_reclaim" and (self.plan != "replica-aba" or
                                            (target is not None and (not isinstance(target, dict)
                                             or target.get("node") not in self.nodes
                                             or target.get("primary") not in ("meta-a", "meta-b")))):
                raise ValueError("invalid replica retirement target")
            if kind not in ("partition", "slow", "encode_hold", "hold_reclaim"):
                raise ValueError(f"invalid fault {kind}")
            controls[kind] = target
            write_json(self.fabric / "controls.json", controls)
        self.audit(kind=kind, target=target, verified=True)
        write_json(path.with_suffix(".reply"), {"ok": True})

    def run(self):
        self.start()
        self.evaluator = self.name + "-eval"
        with (self.path / "collector.log").open("w") as log:
            limit = TRIAL_LIMITS.get(self.plan, 240)
            began = time.monotonic()
            process = subprocess.Popen([*DOCKER, "run", "--name", self.evaluator,
                *role_flags("trial-evaluator"), "--network", self.networks["core"],
                *bind(FIXTURE, "/fixture"), *bind(self.grading, "/grading"),
                *bind(self.private, "/evidence", "rw"), *bind(self.state, "/state", "rw"),
                *bind(self.path / "inventory.json", "/inventory.json"),
                *bind(self.fabric, "/fabric", "ro"),
                IMAGE, "python3", "/fixture/trial.py", self.plan, str(self.seed), str(limit)],
                stdout=log, stderr=subprocess.STDOUT)
            handled = set()
            last_capacity = self.origin
            while process.poll() is None:
                # The collector keeps to the limit itself. This only ends one that hangs.
                if time.monotonic() - began > limit + 90:
                    raise RuntimeError("trial deadline exceeded")
                if time.monotonic() - last_capacity > 2:
                    for role in self.nodes:
                        owned = self.state / role
                        total = owned_bytes(owned)
                        if total > 384 * 1024 * 1024:
                            raise RuntimeError(f"{role} exceeded 384 MiB of owned storage")
                    last_capacity = time.monotonic()
                for path in self.private.glob("control-*.request"):
                    if path not in handled:
                        try:
                            self.request(path)
                        except Exception as exc:
                            self.audit(kind="failed-request", request=path.name, error=str(exc))
                            write_json(path.with_suffix(".reply"), {"ok": False, "error": str(exc)})
                        handled.add(path)
                time.sleep(0.05)
            if process.returncode:
                raise RuntimeError(f"trial collector exited {process.returncode}")

    def close(self):
        prefix = self.name + "-"
        for name in output("ps", "-a", "--filter", "label=" + LABEL, "--format", "{{.Names}}").splitlines():
            if not name.startswith(prefix):
                continue
            with (self.path / (name.removeprefix(prefix) + ".log")).open("w") as log:
                docker("logs", name, check=False, stdout=log, stderr=subprocess.STDOUT)
            docker("rm", "-f", name, check=False, stdout=subprocess.DEVNULL)
        for name in self.networks.values():
            docker("network", "rm", name, check=False, stdout=subprocess.DEVNULL)
        # Retain hashes, observations and sampled raw containers; release only owned role data.
        shutil.rmtree(self.state)
        self.audit(kind="cleanup")


def trial(root, plan, seed, app, grading):
    """Return the verdicts of one trial. "error" says why some are missing."""
    path = root / f"{plan}-{seed}"
    errors = []
    for attempt in range(2):
        fixture = Fixture(path, plan, seed, app, grading)
        failed = len(errors)
        for step in (fixture.run, fixture.close):
            try:
                step()
            except Exception:
                errors.append(traceback.format_exc())
        if errors:
            (path / "error.log").write_text("\n".join(errors))
        if len(errors) == failed or fixture.released or attempt:
            break
        # Docker failed before any submitted code ran: set the same trial up once more.
        path.rename(root / f"{plan}-{seed}-setup-failed")
    verdicts = {}
    if (fixture.private / "verdicts.json").is_file():
        verdicts = json.loads((fixture.private / "verdicts.json").read_text())
    return {**verdicts, "error": errors[-1].strip().splitlines()[-1] if len(errors) > failed else "the trial did not reach this check"}


def trials(pool, evidence, submission, grading):
    """Verdicts by case, or the reason why there can be none."""
    workspace = evidence / "build-suite"
    try:
        problem = build(workspace, submission)
    except Exception as exc:
        (evidence / "error.log").write_text(traceback.format_exc())
        problem = f"no build: {exc}"
    if problem:
        return {}, problem
    futures = {f"{plan}/{seed}": pool.submit(trial, evidence, plan, seed, workspace / "app", grading)
               for plan in PLANS for seed in PROFILE["seeds"]}
    results = {}
    for case, future in futures.items():
        try:
            results[case] = future.result()
        except Exception as exc:
            results[case] = {"error": str(exc)}
    return results, None


def judge(defs, native_checks, trial_results, problem):
    """One row per declared check. A check is decided by its own cases only."""
    checks = []
    for row in PROFILE["checks"]:
        ident = row["id"]
        if ident in NATIVE:
            detail = native_checks.get(ident, {"status": "INCONCLUSIVE", "detail": "the native suite did not reach this check"})
            verdict = detail["status"]
        else:
            detail = {}
            for case in (f"{plan}/{seed}" for plan in defs[ident]["plans"] for seed in PROFILE["seeds"]):
                verdicts = trial_results.get(case, {})
                detail[case] = ({"status": "FAIL", "error": problem} if problem else
                                verdicts.get(ident) or {"status": "INCONCLUSIVE", "error": verdicts.get("error")})
            verdict = fold_trials(detail)
        checks.append({**row, "status": verdict if verdict in ("PASS", "FAIL") else "INCONCLUSIVE", "detail": detail})
    return checks


def conclude(checks):
    """The status of the whole result and the fields and exit code that go with it."""
    gates = {row["status"] for row in checks if row["gate"]}
    status = "PASS" if gates == {"PASS"} else "FAIL" if "FAIL" in gates else "INCONCLUSIVE"
    success = {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status]
    return {"status": status, "complete": "INCONCLUSIVE" not in gates, "score_valid": success is not None,
            "success": success}, {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True,
                        help="the checkout; every file of this task is found relative to this program")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    opt = parser.parse_args()
    sys.path.insert(0, str(opt.repo.resolve() / "shared/grader"))
    root = opt.out.resolve()
    evidence = root / "raw"
    evidence.mkdir(parents=True)
    grading = evidence / "grading-staged"
    native_root = evidence / "native-suite"
    native_root.mkdir()
    try:
        submission = preflight(root, opt.submission)
        shutil.copytree(GRADING, grading, ignore=shutil.ignore_patterns("__pycache__"))
        grading.chmod(0o700)
        image = json.loads(output("image", "inspect", IMAGE))[0]
        write_json(evidence / "image.json", {"image": IMAGE, "id": image["Id"], "digests": image.get("RepoDigests")})
    except (Unfit, OSError, subprocess.SubprocessError) as exc:
        print(f"S5 cannot be graded here: {exc}", flush=True)
        return 3
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        native_future = pool.submit(native, native_root, submission, grading)
        trial_results, problem = trials(pool, evidence, submission, grading)
        try:
            native_checks = native_future.result()
        except Exception:
            native_checks = {}
            (native_root / "error.log").write_text(traceback.format_exc())
    defs = {row["id"]: row for row in json.loads((GRADING / "checks.json").read_text())}
    checks = judge(defs, native_checks, trial_results, problem)
    performance_metrics = aggregate(native_checks, trial_results, defs, PROFILE["seeds"])
    try:
        terminal = {"containers": output("ps", "-aq", "--filter", "label=" + LABEL).splitlines(),
                    "networks": output("network", "ls", "-q", "--filter", "label=" + LABEL).splitlines()}
    except Exception as exc:
        terminal = {"error": str(exc)}
    write_json(evidence / "terminal.json", terminal)
    candidates = [evidence / "terminal.json", evidence / "image.json", evidence / "error.log",
                  evidence / "build-suite/build.log", native_root / "native.log", native_root / "error.log",
                  native_root / "native/result.json", native_root / "native/build.log"]
    candidates += sorted((native_root / "participant/work").glob("S5-SDK-*.log"))
    candidates += sorted((native_root / "participant/work/logs").glob("*.log"))
    for plan in PLANS:
        for seed in PROFILE["seeds"]:
            fixture = evidence / f"{plan}-{seed}"
            candidates.extend(path for path in sorted(fixture.glob("*")) if path.suffix in (".log", ".jsonl"))
            candidates.extend(path for path in sorted((fixture / "fabric").glob("*.jsonl")))
            candidates.extend(path for path in sorted((fixture / "private").glob("*"))
                              if path.name == "verdicts.json" or path.suffix in (".tdc", ".jsonl"))
    retained = [str(path.relative_to(root)) for path in candidates
                if path.is_file() and not path.is_symlink() and path.stat().st_size]
    conclusion, code = conclude(checks)
    write_json(root / "result.json", {"task": PROFILE["task"], "profile": PROFILE["profile"], "seeds": PROFILE["seeds"],
               "checks": checks, "performance_metrics": performance_metrics,
               "performance_diagnostics": repair_diagnostics(trial_results, PROFILE["seeds"]),
               "evidence": retained, **conclusion})
    return code


if __name__ == "__main__":
    raise SystemExit(main())
