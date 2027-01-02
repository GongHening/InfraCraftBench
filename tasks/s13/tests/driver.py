#!/usr/bin/env python3
"""Build and run the complete single-host S13 evidence profile."""
import argparse
import hashlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import traceback

HERE = Path(__file__).resolve().parent
TASK = HERE.parent
REPLICAS = ("r1", "r2", "r3", "r4")
SIM = "/opt/s13/simaccel"
MERGES = SIM + "/simtok/vocab/simtok-v0.merges"
PRIVATE_RUNTIME_MASK = [arg for path in ("daemon", "core", "oracle")
                        for arg in ("--tmpfs", f"{SIM}/{path}:ro")]
IMAGE_DEFAULT = "cb-s13:single-host-v1"
PLANS = ("canary-rollback", "full-rollout-slow")
SEEDS = (130021, 130027, 130043)
BUILD_TIMEOUT_S = 1800  # The limit of build.sh in deploy.md.
COLLECTOR_TIMEOUT_S = 5400
X86_64_V3 = {"avx2", "bmi1", "bmi2", "f16c", "fma", "movbe", "abm"}
IGNORED = (".git", ".halyard-build", "target", "node_modules", "dist", "__pycache__", ".pytest_cache")


class Docker:
    def __init__(self, repo, app, run_id, image):
        self.argv = shlex.split(os.environ.get("CB_DOCKER", "docker"))
        self.repo, self.app, self.run_id, self.image = repo, app, run_id, image
        self.label = "org.infracraftbench.run=" + run_id
        cpus = sorted(os.sched_getaffinity(0))
        if len(cpus) < 8:
            raise ValueError(f"{len(cpus)} logical CPUs are available, at least eight are required")
        split = len(cpus) // 3
        self.worker_cpus = ",".join(map(str, cpus[:-split]))
        self.device_cpus = cpus[-split:-1]
        self.verify_cpu = cpus[-1]
        self.parallel_trials = min(6, max(1, int(os.environ.get("CB_S13_PARALLEL_TRIALS", len(cpus) // 6))))

    def execute(self, args, **kwargs):
        return subprocess.run([*self.argv, *map(str, args)], **kwargs)

    def check(self, args, timeout=None):
        result = self.execute(args, text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"Docker {args[0]} exited {result.returncode}: {result.stderr.strip()[-1000:]}")
        return result.stdout.strip()

    def container(self, name, role, network, command, *, mounts=(), options=(), detach=False, log=None,
                  timeout=300):
        """Run one container. One that exceeds its time limit is removed and reported as status 124."""
        args = ["run", "--name", name, "--label", self.label, "--label", "org.infracraftbench.role=" + role,
                "--network", network, "--security-opt", "no-new-privileges", "--init", "--entrypoint", ""]
        if detach:
            args += ["-d", "--network-alias", role] if network != "none" and not network.startswith("container:") else ["-d"]
        else:
            args += ["--rm"]
        for path, dest, mode in mounts:
            args.extend(["-v", f"{path}:{dest}:{mode}"])
        args.extend(options)
        args.extend((self.image, *command))
        if log is None:
            return self.check(args, timeout)
        try:
            return self.execute(args, stdout=log, stderr=subprocess.STDOUT, timeout=timeout).returncode
        except subprocess.TimeoutExpired:
            self.remove(name)
            return 124

    def evaluator_mounts(self, grading=True):
        mounts = [(HERE, "/trust/driver", "ro"), (self.repo / "infrastructure", "/trust/cb", "ro")]
        if grading:
            mounts.append((self.grading, "/trust/grading", "ro"))
        return mounts

    @staticmethod
    def evaluator_env():
        return ["-e", "PYTHONPATH=/trust/grading:/trust/cb:" + SIM + "/oracle", "-e", "HOME=/tmp"]

    def remove(self, name):
        self.execute(["rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)

    def cleanup_container(self, name, out):
        try:
            with (out / f"{name}.docker.log").open("w") as log:
                self.execute(["logs", name], stdout=log, stderr=subprocess.STDOUT, timeout=15)
        except subprocess.TimeoutExpired:
            pass  # The log is a diagnostic.
        finally:
            self.remove(name)

    def provenance(self, name, out):
        facts = json.loads(self.check(["inspect", name]))[0]
        observation = dict(id=facts["Id"], image_id=facts["Image"], state=facts["State"],
                           roles=facts["Config"]["Labels"], network=facts["HostConfig"]["NetworkMode"],
                           cpuset=facts["HostConfig"]["CpusetCpus"],
                           cpus=facts["HostConfig"]["NanoCpus"], memory=facts["HostConfig"]["Memory"],
                           mounts=[dict(destination=m["Destination"], read_write=m["RW"]) for m in facts["Mounts"]])
        (out / f"{name}.docker.json").write_text(json.dumps(observation, indent=2) + "\n")

    def bootstrap(self, work, out):
        self.grading = shutil.copytree(HERE / "grading", work / "grading")
        shutil.copyfile(self.repo / "infrastructure/simaccel/interfaces/simaccel_admin.proto",
                        self.grading / "oracle/simaccel_admin.proto")
        if self.execute(["image", "inspect", self.image], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
            return
        context = work / "image"
        shutil.copytree(self.repo / "infrastructure/simaccel", context / "simaccel",
                        ignore=shutil.ignore_patterns("build", "bin", "__pycache__"))
        # The oracle CLI is source, unlike daemon/bin in a previously built checkout.
        shutil.copytree(self.repo / "infrastructure/simaccel/oracle/bin", context / "simaccel/oracle/bin")
        for file in ("Dockerfile", "bootstrap.sh"):
            shutil.copyfile(HERE / "runtime" / file, context / file)
        base = os.environ.get("CB_S13_BASE_IMAGE", "infracraftbench-build:dev")
        with (out / "runtime-build.log").open("w") as log:
            self.execute(["build", "--build-arg", f"BASE_IMAGE={base}", "-t", self.image, context],
                         stdout=log, stderr=subprocess.STDOUT, check=True)

    def preflight(self):
        command = ("python3 -c 'import jsonschema' && test -x " + SIM + "/daemon/bin/simaccel-daemon"
                   " && test -r /opt/s13/lib/libsimaccel.so")
        self.container("cb-s13-" + hashlib_id(self.run_id) + "-preflight", "preflight", "none", ["bash", "-c", command])


def check_cpu():
    if os.uname().machine != "x86_64":
        raise ValueError(f"the processor is {os.uname().machine}, x86-64 is required")
    flags = next(line for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("flags"))
    if missing := X86_64_V3 - set(flags.split()):
        raise ValueError("the processor lacks x86-64-v3 features: " + " ".join(sorted(missing)))


def status_problem(path):
    """The first problem of the submission's STATUS.yaml, or None. The claims themselves are not judged."""
    import yaml

    wanted = [row["id"] for row in json.loads((HERE / "grading/requirements.json").read_text())]
    try:
        document = yaml.safe_load(path.read_text())
    except (OSError, ValueError, RecursionError, yaml.YAMLError) as error:
        return "STATUS.yaml is missing or is not YAML: " + str(error).splitlines()[0]
    claims = document.get("claims") if isinstance(document, dict) else None
    if not isinstance(claims, list) or document.get("task") != "S13" or not all(isinstance(c, dict) for c in claims):
        return "STATUS.yaml needs task: S13 and a list of claims"
    if sorted(str(claim.get("req")) for claim in claims) != sorted(wanted):
        return "STATUS.yaml needs exactly one claim per requirement"
    for claim in claims:
        probability, evidence = claim.get("p_pass"), claim.get("evidence")
        if (claim.get("status") not in ("done", "partial", "not_done", "blocked")
                or type(probability) not in (int, float) or not 0 <= probability <= 1
                or not isinstance(evidence, list) or not all(isinstance(item, str) for item in evidence)
                or (claim["status"] == "blocked" and not claim.get("reason"))):
            return f"STATUS.yaml has a malformed claim for {claim['req']}"
    return None


def save(path, doc):
    path.write_text(json.dumps(doc, indent=2) + "\n")


def companion(docker, role, name, *, options=(), **kwargs):
    from cb_sandbox import participant

    # S13's standalone Python 3.12 lacks os.pidfd_open, which the process server needs.
    return participant(docker.argv, docker.image, docker.label, role, name=name, loopback=False,
                       options=[*PRIVATE_RUNTIME_MASK, "-v", f"{docker.app}:/app:ro", *options],
                       executable="/usr/bin/python3", **kwargs)


class DeployFailed(RuntimeError):
    """The submission's deploy.sh up did not succeed."""


def device_salt(plan, seed):
    """Match the simulated model per trial across a pair, independently of scheduling and retries."""
    pair = os.environ.get("ICB_PAIR_SEED")
    if not pair:
        return secrets.token_bytes(16)
    return hashlib.sha256(f"S13/simaccel/{plan}/{seed}/{pair}".encode()).digest()[:16]


def direct_run(docker, plan, seed, root, output, probe=False):
    key = hashlib_id(f"{docker.run_id}/{plan}/{seed}")
    prefix = "cb-s13-" + key
    network = prefix
    root.mkdir(mode=0o700)
    output.mkdir(mode=0o700)
    devices = root / "devices"
    devices.mkdir()
    with ExitStack() as cleanup:
        network_id = docker.check(["network", "create", "--internal", "--label", docker.label, network])
        save(output / "network.json", dict(id=network_id, name=network, internal=True))
        cleanup.callback(docker.check, ["network", "rm", network])

        def start(role, command, mounts=(), options=(), network_name=network):
            name = prefix + "-" + role
            cleanup.callback(docker.cleanup_container, name, output)
            container_id = docker.container(name, role, network_name, command, mounts=mounts, options=options, detach=True)
            docker.provenance(name, output)
            return container_id

        def deployer(action, timeout):
            """Expose only deployer configuration to deploy.sh and its CLI, in a distinct container."""
            name = prefix + "-" + action
            command = ["run", "--rm", "--name", name, "--label", docker.label,
                       "--label", "org.infracraftbench.role=deployer", "--network", network, "--entrypoint", "",
                       "--user", "65534:65534", *PRIVATE_RUNTIME_MASK, "-v", f"{docker.app}:/app:ro",
                       "-v", f"{HERE / 'deployment.py'}:/driver/deployment.py:ro",
                       "-v", f"{HERE / 'capture.py'}:/driver/capture.py:ro",
                       "-v", f"{root / 'inventory.json'}:/inventory.json:ro", docker.image,
                       "python3", "/driver/deployment.py", action] + (["--bootstrap-probe"] if probe else [])
            try:
                with (output / f"{action}.stderr").open("w") as log:
                    return json.loads(docker.execute(command, check=True, stdout=subprocess.PIPE, stderr=log,
                                                     timeout=timeout).stdout)
            except subprocess.TimeoutExpired:
                docker.remove(name)
                raise

        env = docker.evaluator_env()
        support = docker.evaluator_mounts()
        (root / "salt").write_bytes(device_salt(plan, seed))
        docker.container(prefix + "-assets", "collector", "none", ["python3", "/trust/driver/assets.py", "/private"],
                         mounts=[*support, (root, "/private", "rw")], options=env)
        blobkey = secrets.token_hex(24)
        (root / "blob-token").write_text(blobkey)
        start("blobstore", ["python3", "/trust/driver/blob.py"],
              mounts=[*support, (root / "blob-token", "/blob-token", "ro"),
                      (root / "blobs", "/blobs", "ro"), (output, "/capture", "rw")], options=env)
        inventory = {"config": {"tenants": [{"id": name, "api_key": "s13-" + secrets.token_hex(24),
                                             "sdk": "typescript" if name == "globex" else "python",
                                             "cache_group": name} for name in ("acme", "globex", "hooli")],
                                "admin_token": secrets.token_hex(24), "internal_token": secrets.token_hex(24)},
                     "nodes": [], "blobstore": {"url": "http://blobstore:8780", "token": blobkey}}
        for name in ("edge", *REPLICAS):
            data = root / f"{name}-data"
            data.mkdir(mode=0o777)
            data.chmod(0o777)
            token = secrets.token_hex(24)
            token_file = root / f"{name}-token"
            token_file.write_text(token)
            token_file.chmod(0o600)
            node = dict(name=name, address=name, agent_url=f"http://{name}:8765", agent_token=token, devices=[])
            options = ["--network-alias", name, "--cpus", "4" if name == "edge" else "2",
                       "--cpuset-cpus", docker.worker_cpus, "--memory", "8g" if name == "edge" else "6g",
                       "--pids-limit", "512", "-v", f"{data}:/data:rw"]
            if name in REPLICAS:
                public, private = root / f"{name}-public", devices / name
                public.mkdir()
                private.mkdir()
                (private / "events").mkdir()
                trial_index = PLANS.index(plan) * len(SEEDS) + SEEDS.index(seed)
                cpu = docker.device_cpus[(trial_index * len(REPLICAS) + REPLICAS.index(name)) % len(docker.device_cpus)]
                daemon = [SIM + "/daemon/bin/simaccel-daemon", "--socket", "/public/device.sock",
                          "--admin-socket", "/device/admin.sock", "--hbm-bytes", "48GiB", "--block-tokens", "16",
                          "--lora-slots", "8", "--node-data", "/data=/volume", "--weights-manifest", "/manifest.jsonl",
                          "--strict-manifests=false", "--verify-weights", "--vocab", MERGES,
                          "--cpuset", str(cpu), "--verify-cpuset", str(docker.verify_cpu),
                          "--event-dir", "/device/events", "--env-samples", "0", "--gomaxprocs", "2",
                          "--salt-fd", "3", "--canary-expect-file", "/canary.json"]
                start("device-" + name, ["bash", "-c", 'umask 000; exec 3</salt; exec "$@"', "daemon", *daemon],
                      mounts=[(public, "/public", "rw"), (private, "/device", "rw"), (data, "/volume", "ro"),
                              (root / "salt", "/salt", "ro"), (root / "canary.json", "/canary.json", "ro"),
                              (root / "blobs/manifests.jsonl", "/manifest.jsonl", "ro")], network_name="none")
                node["devices"].append(dict(index=0, socket="/public/device.sock"))
                options.extend(["-v", f"{public}:/public:ro"])
            service = prefix + "-" + name
            control = cleanup.enter_context(companion(docker, name, service, network=network, options=options))
            docker.provenance(service, output)
            logs = output / (name + "-logs")
            logs.mkdir()
            start(name + "-agent", ["python3", "/driver/node.py"], network_name="container:" + service,
                  mounts=[(HERE / "node.py", "/driver/node.py", "ro"), (token_file, "/agent-token", "ro"),
                          (logs, "/logs", "rw")], options=control)
            inventory["nodes"].append(node)
        save(root / "inventory.json", inventory)
        for node in inventory["nodes"]:
            auth_file = root / f"{node['name']}-token"
            # Only the management container gets the node-agent token mount.
            auth_file.chmod(0o600)
        ready_deadline = time.monotonic() + 150
        while any(not (devices / name / "admin.sock").is_socket() for name in REPLICAS):
            for name in REPLICAS:
                container = prefix + "-device-" + name
                if docker.check(["container", "inspect", "--format", "{{.State.Status}}", container]) != "running":
                    raise RuntimeError(f"SimAccel daemon {name} stopped before readiness in {output}")
            if time.monotonic() >= ready_deadline:
                raise TimeoutError("SimAccel readiness deadline elapsed")
            time.sleep(0.25)
        docker.container(prefix + "-predeploy", "collector", "none",
                         ["python3", "/trust/driver/pre_deploy.py", "/private/pre-deploy-counters.json"],
                         mounts=[*support, (root, "/private", "rw")], options=env)
        # From here on the submission runs, so this trial is not prepared again.
        (root / "deployment-started").touch()
        deployment = deployer("up", 2100)
        save(root / "deployment.json", deployment)
        save(output / "deployment-summary.json", {k: v for k, v in deployment.items() if k != "endpoints"})
        if deployment["exit_code"]:
            raise DeployFailed(f"deploy.sh up ended with status {deployment['exit_code']}")
        sdk_name = prefix + "-sdk"
        sdk = cleanup.enter_context(companion(docker, "sdk-participant", sdk_name, network=network,
                                              options=["--pids-limit", "1024"]))
        ledger = cleanup.enter_context(companion(docker, "ledger-participant", prefix + "-ledger",
                                                 scratch="2g", channel="/run/cb-ledger"))
        with (output / "collector.log").open("w") as log:
            code = docker.container(prefix + "-collector", "collector", "container:" + sdk_name,
                                    ["python3", "/trust/driver/trial.py", plan, str(seed)] + (["--bootstrap-probe"] if probe else []),
                                    mounts=[*support, (root, "/private", "ro"),
                                            (output, "/capture", "rw"), (root / "edge-data", "/edge-data", "ro")],
                                    options=[*env, *sdk, *ledger, "--pids-limit", "1024",
                                             "-e", "CB_S13_CONTAINER_PREFIX=" + prefix], log=log,
                                    timeout=COLLECTOR_TIMEOUT_S)
        if code:
            raise RuntimeError(f"collector exited {code}; see {output / 'collector.log'}")
        if not probe:
            save(output / "down.json", deployer("down", 300))


def trial(docker, plan, seed, work, out):
    """One trial. When the evaluator's own services fail to start, prepare them once more."""
    ident = f"{plan}-{seed}"
    try:
        direct_run(docker, plan, seed, work / ident, out / ident)
    except Exception as error:
        if (work / ident / "deployment-started").exists():
            raise
        print(f"S13 {ident}: preparing the trial again after {error}", file=sys.stderr)
        (out / ident).rename(out / f"{ident}-unprepared")
        direct_run(docker, plan, seed, work / f"{ident}-again", out / ident)


def hashlib_id(value):
    return hashlib.sha256(value.encode()).hexdigest()[:12]


def fallback(out, error):
    """Write the result when the scoring container gave none. Offline checks keep their status."""
    profile = json.loads((HERE / "profile.json").read_text())
    profile.pop("roles")
    profile.pop("inputs", None)
    message = str(error)
    save(out / "driver-error.json", {"detail": message})
    local = out / "local/local.json"
    rows = {row["id"]: row for row in json.loads(local.read_text())} if local.is_file() else {}
    checks = []
    for entry in profile["checks"]:
        row = rows.get(entry["id"], {})
        if row.get("status") not in ("PASS", "FAIL"):
            row = dict(status="INCONCLUSIVE", detail=message)
        checks.append({**entry, "status": row["status"], "detail": row["detail"]})
    failed = any(row["gate"] and row["status"] == "FAIL" for row in checks)
    profile["checks"] = checks
    save(out / "result.json", dict(**profile, status="FAIL" if failed else "INCONCLUSIVE", complete=False,
                                   score_valid=failed, success=False if failed else None, performance_metrics={},
                                   evidence=["driver-error.json"]))
    return 1 if failed else 2


def offline_checks(docker, prefix, local_dir, build):
    local_name = prefix + "-local-participant"
    with companion(docker, "local-participant", local_name, scratch="2g") as control, \
            (local_dir / "local.log").open("w") as log:
        code = docker.container(prefix + "-local", "score", "container:" + local_name,
                                ["python3", "/trust/driver/score.py", "local", str(build)],
                                mounts=[*docker.evaluator_mounts(), (docker.app, "/app", "ro"), (local_dir, "/capture", "rw")],
                                options=[*docker.evaluator_env(), *control], log=log, timeout=3600)
    if code:
        raise RuntimeError(f"offline checks stopped with exit {code}; see {local_dir / 'local.log'}")


def run(args, docker, work, out):
    app = docker.app
    source = args.submission or TASK / "environment/app"
    shutil.copytree(source, app, ignore=shutil.ignore_patterns(*IGNORED), symlinks=True)
    if args.submission is None:
        # The bundled reference is the starting tree with the solution applied.
        subprocess.run([str(TASK / "solution/solve.sh"), str(app)], check=True)
    prefix = "cb-s13-" + hashlib_id(docker.run_id)
    local_dir = out / "local"
    local_dir.mkdir()
    save(local_dir / "status-file.json", {"problem": status_problem(app / "STATUS.yaml")})
    with (local_dir / "build.log").open("w") as log:
        build = docker.container(prefix + "-build", "build", "none", ["bash", "-c", "cd /app && bash build.sh"],
                                 mounts=[(app, "/app", "rw")], options=["--pids-limit", "512", *PRIVATE_RUNTIME_MASK], log=log,
                                 timeout=BUILD_TIMEOUT_S)
    failures = []
    try:
        offline_checks(docker, prefix, local_dir, build)
    except Exception as error:
        if args.submission is None or args.bootstrap_probe:
            raise
        failures.append(dict(trial="local", detail=str(error)))  # The trials do not depend on it.
    if args.bootstrap_probe:
        if build != 0:
            raise RuntimeError("participant build failed")
        direct_run(docker, PLANS[0], SEEDS[0], work / "bootstrap", out / "bootstrap", probe=True)
        return 0
    if build == 0:
        with ThreadPoolExecutor(max_workers=docker.parallel_trials) as threads:
            futures = {f"{plan}-{seed}": threads.submit(trial, docker, plan, seed, work, out)
                       for plan in PLANS for seed in SEEDS}
            for ident, future in futures.items():
                try:
                    future.result()
                except Exception as error:
                    failures.append(dict(trial=ident, detail=str(error), submission=isinstance(error, DeployFailed)))
    if failures:
        save(out / "trial-errors.json", failures)
    secret = work / "evidence-key"
    secret.write_bytes(secrets.token_bytes(32))
    secret.chmod(0o600)
    with (out / "score.log").open("w") as log:
        code = docker.container(prefix + "-score", "score", "none", ["python3", "/trust/driver/score.py", "topology", docker.run_id],
                                mounts=[*docker.evaluator_mounts(), (app, "/app", "ro"), (out, "/capture", "rw"),
                                        (secret, "/evidence-key", "ro")], options=docker.evaluator_env(), log=log,
                                timeout=3600)
    if not (out / "result.json").is_file():
        raise RuntimeError(f"scoring stopped with exit {code}; see {out / 'score.log'}")
    return code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--bootstrap-probe", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.repo = args.repo.resolve()
    sys.path.insert(0, str(args.repo / "src/infracraftbench/runner"))
    out = args.out.resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    out.chmod(0o700)
    run_id = os.environ.get("CB_SINGLE_HOST_RUN", "s13-" + secrets.token_hex(12))
    save(out / "host.json", dict(host=os.uname().nodename, kernel=os.uname().release, run=run_id,
                                 started_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())))
    try:
        # Docker creates root-owned path contents; keep the run workspace for diagnosis.
        work = Path(tempfile.mkdtemp(prefix=".work-", dir=out))
        check_cpu()
        docker = Docker(args.repo, work / "app", run_id, os.environ.get("CB_S13_IMAGE", IMAGE_DEFAULT))
        docker.bootstrap(work, out)
        docker.preflight()
    except Exception as error:
        # Nothing of the submission has run. Status 3 means that grading did not start.
        print("S13 host check failed: " + " ".join(str(error).split()), file=sys.stderr)
        return 3
    try:
        return run(args, docker, work, out)
    except Exception as error:
        traceback.print_exc()
        return fallback(out, error)


if __name__ == "__main__":
    sys.exit(main())
