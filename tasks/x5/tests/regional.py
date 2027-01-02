#!/usr/bin/env python3
"""Grade a Twinlake submission: build it once, run it as two regions in every case and judge the observations.

Every case has its own Docker networks, WAN proxy, witness, devices and collectors. native/DRIVER.md describes what a
case does and records, native_reducer.py turns the records into verdicts.
"""
from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import nullcontext
import threading
import secrets
import shlex
import shutil
import signal
import subprocess
import tarfile
import time
import traceback

from toolkit.capture import Artifacts, observe as observe_http

HERE = Path(__file__).resolve().parent
TASK_DIR = HERE.parent
REGIONS = ("east", "west")
PORTS = {"api": 30080, "admin": 30081, "metrics": 30082, "replication": 30083}
PEER_LINKS = tuple(f"{region}-{kind}" for region in REGIONS for kind in ("replication", "admin", "api"))
FAMILIES = ("steady", "switchover", "regionloss", "partition", "upgrade", "recovery")
PRICES = {"prompt_token_nanos": "1001", "completion_token_nanos": "2003"}
BALANCE = "9007199259999999"
DEFAULT_BASE = "infracraftbench-toolchain:dev"

import sys
sys.path.insert(0, str(HERE / "toolkit"))
from case_clients import Client, ObservationUnavailable, Refused
from chains import CausalChains
from dr_controls import Geo
from format_probes import FormatProbes
from inventory import rebalance_account
from object_probes import ObjectProbes
from recovery_case import Recovery
from registry_probes import RegistryProbes
from phase_plan import draw, load_generator
from witness import grants_from_log
from native.common import IGNORED_SOURCE_PARTS

PLAN = json.loads((HERE / "native/plan.json").read_text())
GENERATOR = load_generator(HERE / "native/workload_gen.py")
DEFINITIONS = json.loads((HERE / "native/checks.json").read_text())
LOCAL_TIMEOUT_S = 4200
SCRIPT_CHECKS = ("X5-BLD-001", "X5-DEP-001", "X5-DEP-002", "X5-VER-001")  # operator_rehearsal.PARTS


class Unprepared(RuntimeError):
    """The host or an evaluator asset is missing. Raised only before the submission is touched."""


class SetupFailed(RuntimeError):
    """The evaluator's own services of a case did not start; the platform was not started yet."""


class Stopped(BaseException):
    """The supervisor asked the adapter to finish."""


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def wait_for(predicate, description, timeout=16):
    """Poll the platform. A state that does not arrive in time is a failure of the platform."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if result := predicate():
                return result
        except ObservationUnavailable:
            pass
        time.sleep(.15)
    raise AssertionError(f"timed out waiting for {description}")


def json_lines(path):
    """The complete lines of a log that its writer may still extend."""
    return [json.loads(line) for line in path.read_text().rpartition("\n")[0].splitlines()]


def local_rows(grade, outcome):
    """The verdicts that native/grader.py saved. A local check without one was not observed."""
    saved = json.loads((grade / "verdicts.json").read_text()) if (grade / "verdicts.json").is_file() else []
    missing = {check["id"]: {"id": check["id"], "status": "INCONCLUSIVE",
                             "detail": f"no verdict; the local evaluator ended with {outcome}"}
               for check in DEFINITIONS if check["kind"] == "local"}
    return missing | {row["id"]: row for row in saved}


def script_rows(saved):
    """What the submission's own scripts did, by check. What has no saved outcome was not observed."""
    known = json.loads(saved.read_text()) if saved.is_file() else {}
    return {check: known.get(check) or {"status": "INCONCLUSIVE", "parts": {}} for check in SCRIPT_CHECKS}


def add_scripts(rows, scripts):
    """Lower a check whose scripts failed or were not observed. The other evidence of the row stays as it is."""
    for row in rows:
        outcome = scripts.get(row["id"])
        if outcome:
            row["scripts"] = outcome
            row["status"] = next((level for level in ("FAIL", "INCONCLUSIVE") if level in (row["status"], outcome["status"])),
                                 "PASS")


def status_problem(submission):
    """What is wrong with the form of STATUS.yaml. The claims themselves are never used."""
    import yaml

    wanted = {row["id"] for row in json.loads((HERE / "native/requirements.json").read_text())}
    try:
        document = yaml.safe_load((submission / "STATUS.yaml").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as error:
        return f"unreadable: {error}"
    if not isinstance(document, dict) or document.get("task") != "X5" or not isinstance(document.get("claims"), list):
        return "it needs task: X5 and a list of claims"
    named = []
    for claim in document["claims"]:
        if not isinstance(claim, dict) or claim.get("req") not in wanted:
            return f"no requirement: {claim!r:.200}"
        name = claim["req"]
        named.append(name)
        if claim.get("status") not in ("done", "partial", "not_done", "blocked"):
            return f"{name}: status {claim.get('status')!r}"
        chance = claim.get("p_pass")
        if type(chance) not in (int, float) or not 0 <= chance <= 1:
            return f"{name}: p_pass {chance!r}"
        if not isinstance(claim.get("evidence"), list) or not all(isinstance(item, str) for item in claim["evidence"]):
            return f"{name}: evidence is not a list of strings"
        if claim["status"] == "blocked" and not (isinstance(claim.get("reason"), str) and claim["reason"].strip()):
            return f"{name}: blocked without a reason"
    if sorted(named) != sorted(wanted):
        return "it needs exactly one claim per requirement"
    return None


def answered_ready(record, raw):
    try:
        return record["status"] == 200 and json.loads(raw) == {"ready": True}
    except ValueError:
        return False


def gather(pool, function, items):
    """The results of all calls. The first failure cancels the calls that have not started."""
    tasks = [pool.submit(function, item) for item in items]
    try:
        return [task.result() for task in tasks]
    except BaseException:
        pool.shutdown(wait=False, cancel_futures=True)
        raise


class Driver:
    def __init__(self, base, out, submission, repo, bootstrap):
        self.base = base
        self.bootstrap = bootstrap
        self.scope_failures = {}
        self.platform_build = None
        self.out = out
        self.submission = submission
        self.engine = shlex.split(os.environ.get("CB_DOCKER", "docker"))
        self.run_id = os.environ.get("CB_SINGLE_HOST_RUN", "x5-" + secrets.token_hex(6))
        self.prefix = "cb-x5-" + hashlib.sha256(self.run_id.encode()).hexdigest()[:12]
        self.image = self.prefix + ":platform"
        self.drctl = out / "drctl"
        self.scripts = script_rows(out / "native-local/scripts.json")
        self.label = "org.infracraftbench.run=" + self.run_id
        self.simulator = Path(os.environ["CB_X5_SIMULATOR"]).resolve() if "CB_X5_SIMULATOR" in os.environ else None
        sys.path.insert(0, str(repo.resolve() / "src/infracraftbench/runner"))
        self.sim_tree = repo.resolve() / "infrastructure/simaccel"
        self.training = Path(os.environ["CB_X5_TRAINING"]).resolve() if "CB_X5_TRAINING" in os.environ else None
        self.uid = f"{os.getuid()}:{os.getgid()}"
        self.common_args = ["--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                            "--pids-limit", "384", "--memory", "2g", "--cpus", "2"]

    def docker(self, *args, check=True, **kwargs):
        return subprocess.run([*self.engine, *map(str, args)], check=check, text=True,
                              timeout=kwargs.pop("timeout", 120), **kwargs)

    def start(self, role, name, network, image, *arguments, mounts=(), env=None, out=None, alias=None):
        opts = ["--label", self.label, "--label", "org.infracraftbench.role=" + role,
                "--name", name, "--network", network, "--user", self.uid, "--read-only",
                "--tmpfs", "/tmp:rw,mode=1777,size=256m", *self.common_args]
        if alias:
            opts += ["--network-alias", alias]
        for key, value in (env or {}).items():
            opts += ["-e", f"{key}={value}"]
        for host, guest, mode in mounts:
            opts += ["-v", f"{host}:{guest}:{mode}"]
        result = self.docker("run", "-d", *opts, image, *arguments, capture_output=True)
        if out is not None:
            described = self.docker("inspect", name, capture_output=True)
            [container] = json.loads(described.stdout)
            out.append("roles.jsonl", {"id": container["Id"], "image": container["Image"],
                        "pid": container["State"]["Pid"], "started_at": container["State"]["StartedAt"],
                        "role": role, "name": name, "run": self.run_id,
                        "inspect": out.put(described.stdout.encode())})
        return result.stdout.strip()

    def preflight(self):
        """Check the host and the evaluator assets before the submission is touched."""
        if not self.bootstrap and (self.simulator is None or self.training is None):
            raise Unprepared("full X5 scoring needs CB_X5_SIMULATOR and CB_X5_TRAINING")
        if "avx2" not in Path("/proc/cpuinfo").read_text().split():
            raise Unprepared("the host CPU lacks AVX2 (x86-64-v3)")
        if shutil.disk_usage(self.out).free < 15 * 1024**3:
            raise Unprepared("less than 15 GiB are free on the file system of the output directory")
        if shutil.which("openssl") is None:
            raise Unprepared("openssl is not on PATH")
        try:
            image_id = self.docker("image", "inspect", self.base, "--format", "{{.Id}}",
                                   capture_output=True).stdout.strip()
        except (OSError, subprocess.SubprocessError) as error:
            raise Unprepared(f"image {self.base} is not available: {error}") from error
        self.base_id = image_id
        self.clock = self.out / "clock-runtime"
        self.clock.mkdir(mode=0o700)
        try:
            self.docker("run", "--rm", "--label", self.label, "--label", "org.infracraftbench.role=preflight",
                        "--network", "none", "--user", self.uid, *self.common_args,
                        "-v", f"{HERE / 'clock_offset.c'}:/src/clock_offset.c:ro",
                        "-v", f"{self.clock}:/target:rw", self.base, "gcc", "-O2", "-fPIC", "-shared",
                        "-o", "/target/clock_offset.so", "/src/clock_offset.c", "-ldl", "-pthread",
                        capture_output=True)
        except (OSError, subprocess.SubprocessError) as error:
            raise Unprepared(f"the host cannot run the evaluator image: {error}") from error
        kit, training = {}, None
        try:
            if self.simulator is not None:
                from simaccel import SimAccel
                kit = SimAccel.validate(self.simulator, self.sim_tree)
            if self.training:
                from training_runtime import TRAIN_DATASET, runtime_mounts
                training = json.loads((self.training / "runtime-lock.json").read_text())
                if training.get("dataset_manifest_sha256") != TRAIN_DATASET:
                    raise ValueError("the training runtime names a different corpus")
                runtime_mounts(self.training)
                manifest = (self.training / "corpus-v1/manifest.json").read_bytes()
                if hashlib.sha256(manifest).hexdigest() != TRAIN_DATASET:
                    raise ValueError("the training corpus does not match the frozen workload")
        except (OSError, RuntimeError, ValueError, KeyError) as error:
            raise Unprepared(f"evaluator assets are not usable: {error}") from error
        dump(self.out / "runtime.json", {"base": self.base, "base_id": image_id, "run_id": self.run_id,
                                         "simulator": kit, "training": training})

    def build(self, *, no_cache=False):
        """Build the submitted platform image. Only the external trial disables layer reuse."""
        self.build_started = time.monotonic_ns()
        path = self.out / "platform-build.log"
        problem = None
        if self.bootstrap:
            path.write_text("Bootstrap uses the previously verified platform ABI with a read-only candidate source mount.\n")
        else:
            with path.open("w") as log:
                try:
                    options = (["--no-cache", "--build-arg", f"BUILDKIT_CACHE_MOUNT_NS={secrets.token_hex(16)}"]
                               if no_cache else [])
                    self.docker("build", *options, "--network=none", "--pull=false", "--label", self.label,
                                "--build-arg", f"PLATFORM_BASE={self.base}",
                                "-f", self.submission / "deploy/Platform.Dockerfile", "-t", self.image,
                                self.submission / "codebase/platform", stdout=log,
                                stderr=subprocess.STDOUT, timeout=1200)
                except (OSError, subprocess.SubprocessError) as error:
                    problem = f"the platform image was not built: {error}"
                    log.write(problem + "\n")
        self.build_finished = time.monotonic_ns()
        if not self.bootstrap:
            self.platform_build = {"status": "failed" if problem else "completed",
                                   "cache_policy": "no-cache" if no_cache else "engine-default-unverified",
                                   "base_id": self.base_id}
            if not problem:
                self.platform_build["elapsed_s"] = (self.build_finished - self.build_started) / 1e9
        return problem

    def native_local(self):
        folder = self.out / "native-local"
        folder.mkdir(exist_ok=True)
        import yaml
        parser = self.out / "python"  # The toolchain image need not have PyYAML.
        shutil.copytree(Path(yaml.__file__).parent, parser / "yaml", ignore=shutil.ignore_patterns("__pycache__"))
        name = self.prefix + "-clients"
        from cb_sandbox import participant

        outcome = None
        for _ in range(2):  # The second attempt is for a participant container that did not start.
            try:
                with participant(self.engine, self.base, self.label, "clients-participant", scratch="2g",
                                 options=["--pids-limit", "384", "--memory", "2g", "--cpus", "2"]) as control, \
                        (folder / "console.log").open("a") as log:
                    try:
                        outcome = self.docker("run", "--rm", "--label", self.label,
                                              "--label", "org.infracraftbench.role=clients-evaluator",
                                              "--name", name, *control, *self.common_args,
                                              "--cap-add", "CHOWN", "--cap-add", "FOWNER", "--cap-add", "DAC_OVERRIDE",
                                              "-v", f"{self.submission}:/submission:ro",
                                              "-v", f"{HERE / 'native'}:/trusted/native:ro",
                                              "-v", f"{HERE / 'local_sandbox.py'}:/trusted/sandbox.py:ro",
                                              "-v", f"{parser}:/trusted/python:ro",
                                              "-v", f"{folder}:/result:rw", self.base, "python3", "-B",
                                              "/trusted/sandbox.py", self.uid, "--submission", "/submission",
                                              "--out", "/result/grade", stdout=log, stderr=subprocess.STDOUT,
                                              timeout=LOCAL_TIMEOUT_S, check=False).returncode
                    finally:
                        self.docker("rm", "-f", name, capture_output=True, check=False)
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                outcome = f"{type(error).__name__}: {error}"
            if (folder / "grade").is_dir():
                break
        returned = local_rows(folder / "grade", outcome)
        dump(self.out / "native-local.json", {"process_exit": outcome, "checks": list(returned.values())})
        binary = folder / "drctl"
        if binary.is_file():
            shutil.copy2(binary, self.drctl)
        self.scripts = script_rows(folder / "scripts.json")
        problem = status_problem(self.submission)
        if problem:
            self.scripts["X5-BLD-001"]["parts"]["status-file"] = {"status": "FAIL", "detail": "STATUS.yaml: " + problem}
            self.scripts["X5-BLD-001"]["status"] = "FAIL"
        return returned

    def ip(self, container):
        address = self.docker("inspect", container, "--format",
                              "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                              capture_output=True).stdout.strip()
        try:
            return str(ipaddress.IPv4Address(address))
        except ipaddress.AddressValueError as error:
            raise RuntimeError(f"{container} has no live case-network IPv4 address: {address!r}") from error

    def reductions(self, root):
        output = root.parent / "reduction"
        output.mkdir(mode=0o700)
        mounts = [(HERE / "native", "/tool/native", "ro"),
                  (HERE / "native_reducer.py", "/tool/reducer.py", "ro"),
                  *[(HERE / name, "/tool/" + name, "ro") for name in (
                      "case_steps.py", "failback_policy.py", "upgrade_observer.py", "docker_placement.py",
                      "docker_lifecycle.py")],
                  (root, "/raw", "ro"), (output, "/reduction", "rw"), (self.submission, "/submission", "ro")]
        settings = ["--submission", "/submission"]
        interpreter = "python3"
        if self.training and (root / "job.json").is_file() and not self.bootstrap:
            from training_runtime import runtime_mounts
            python, runtime_paths = runtime_mounts(self.training)
            mounts += [*runtime_paths,
                       (self.training / "runtime-lock.json", "/runtime-lock.json", "ro"),
                       (self.training / "corpus-v1", "/dataset", "ro")]
            settings += ["--runtime-lock", "/runtime-lock.json", "--dataset", "/dataset"]
            interpreter = str(python)
        if self.simulator:
            mounts += [(self.simulator, "/kit", "ro"), (self.sim_tree, "/sim", "ro"),
                       (root.parent / "device-private/salt", "/salt", "ro")]
            settings += ["--simulator", "/kit", "--sim-tree", "/sim", "--salt", "/salt"]
        opts = []
        for source, target, mode in mounts:
            opts += ["-v", f"{source}:{target}:{mode}"]
        name = f"{self.prefix}-{root.parent.name}-reducer"
        with (output / "console.log").open("w") as log:
            try:
                outcome = self.docker("run", "--rm", "--label", self.label, "--name", name, "--network", "none",
                                      "--user", self.uid, *self.common_args, *opts, self.base, interpreter,
                                      "-B", "/tool/reducer.py", "/raw", "--out", "/reduction", *settings,
                                      stdout=log, stderr=subprocess.STDOUT, timeout=1200, check=False)
                log.write(f"exit {outcome.returncode}\n")
            except subprocess.TimeoutExpired as error:
                log.write(f"{error}\n")
                self.docker("rm", "-f", name, capture_output=True, check=False)
        # The reducer saves every verdict as soon as it is known.
        saved = output / "checks.json"
        return json.loads(saved.read_text()) if saved.is_file() else {}

    def execute_case(self, family, seed, raw):
        labels = ["witness", "wan", "east-otlp", "west-otlp", "east-device", "west-device", *REGIONS]
        if self.simulator and not self.bootstrap:
            labels += ["east-device-backup", "west-device-backup"]
        prefix = f"{self.prefix}-{family}-{seed}"
        names = {role: prefix + "-" + role for role in labels}
        network = prefix
        networks = {r: prefix + "-" + r for r in REGIONS}
        private = [network, *networks.values()]
        sink = Artifacts(raw / "observations")
        configs = raw / "configs"
        configs.mkdir()
        traces = raw / "service-evidence"
        traces.mkdir()
        random_key = lambda: secrets.token_urlsafe(24)
        keys = {"operator": random_key(), "health": random_key(),
                "replication": {r + "_to_" + s: random_key() for r, s in (REGIONS, REGIONS[::-1])},
                "witness": {r: random_key() for r in REGIONS},
                "tenants": {t: random_key() for t in ("alpha", "beta", "delta")}}
        tenant_data = {name: {"key": key, "quota": {"inference_tokens": "1024" if name == "delta" else "200000"},
                              "initial_nanos": BALANCE} for name, key in keys["tenants"].items()}
        phase = draw(PLAN, GENERATOR, family, seed)
        if not self.bootstrap and "quota_rebalance" in phase:
            probe = phase["quota_rebalance"]
            tenant = probe["tenant"]
            keys["tenants"][tenant] = random_key()
            tenant_data[tenant] = rebalance_account(probe, keys["tenants"][tenant], BALANCE)
        dump(configs / "witness.json", keys["witness"])
        training = None
        created = []
        platform_started = False
        try:
            for private_net in private:
                self.docker("network", "create", "--internal", "--label", self.label, private_net,
                            capture_output=True)
                created.append(private_net)
            train_case = family in ("switchover", "regionloss", "partition") or (family == "steady" and not self.bootstrap)
            if self.training and train_case:
                from training_runtime import Training
                training = Training(self, raw, names, networks, sink)
                training.start()
            self.start("witness", names["witness"], network, self.base, "python3", "-B",
                       "/toolkit/witness.py", "--bind", "0.0.0.0", "--port", "31000",
                       "--credentials", "/case/credentials.json", "--log", "/trace/witness.jsonl",
                       mounts=[(HERE / "toolkit", "/toolkit", "ro"),
                               (configs / "witness.json", "/case/credentials.json", "ro"),
                               (traces, "/trace", "rw")], out=sink)
            links, routes, peer_ports = {}, {}, {}
            for offset, region in enumerate(REGIONS):
                peer = REGIONS[1 - offset]
                targets = {"witness": f"{names['witness']}:31000",
                           **{key: f"{names[peer]}:{port}" for key, port in PORTS.items()
                              if key != "metrics"}}
                peer_ports[region] = {}
                for idx, (kind, target) in enumerate(targets.items()):
                    route = region + "-" + kind
                    port = 31100 + offset * 10 + idx
                    peer_ports[region][kind] = port
                    # WAN calibration is exercised on replication paths. Witness and
                    # operator paths retain a separate bounded low-latency channel.
                    rtt = (34 + seed % 13) if kind == "replication" else 4
                    links[route] = {"rtt_ms": rtt, "bytes_per_second": 50_000_000}
                    routes[route] = {"listen": f"0.0.0.0:{port}", "target": target,
                                     "request": route, "response": route}
            dump(configs / "wan.json", {"links": links, "routes": routes,
                                       "control": "127.0.0.1:31001"})
            self.start("wan", names["wan"], network, self.base, "python3", "-B", "/toolkit/wan.py",
                       "--config", "/case/wan.json", "--log", "/trace/wan.jsonl",
                       mounts=[(HERE / "toolkit", "/toolkit", "ro"),
                               (configs / "wan.json", "/case/wan.json", "ro"),
                               (traces, "/trace", "rw")], out=sink)
            for region in REGIONS:
                self.docker("network", "connect", networks[region], names["wan"], capture_output=True)
            runtime = {}
            simulator = None
            if self.simulator is not None:
                from simaccel import SimAccel
                simulator = SimAccel(self, raw, seed)
                simulator.init(family)
            platform_specs = {}
            setup_started = time.monotonic_ns()
            for region in REGIONS:
                if simulator:
                    simulator.start(region, names[region + "-device"], sink)
                    if not self.bootstrap:
                        simulator.start(region, names[region + "-device-backup"], sink, backup=True)
                collector = traces / (region + "-otlp")
                collector.mkdir()
                self.start(region + "-otlp", names[region + "-otlp"], networks[region], self.base, "python3", "-B",
                           "/toolkit/otlp.py", "--bind", "0.0.0.0", "--port", "31002", "--region", region,
                           "--out", "/trace/otlp", mounts=[(HERE / "toolkit", "/toolkit", "ro"),
                                                          (collector, "/trace", "rw")], out=sink)
                environment = {"LD_PRELOAD": "/clock/clock_offset.so",
                               "CB_X5_REALTIME_OFFSET": "/case/realtime-offset-ms"}
                regional = configs / region
                regional.mkdir()
                state = raw / (region + "-journal")
                state.mkdir()
                upstream = {name: f"http://{names['wan']}:{port}" for name, port in peer_ports[region].items()}
                config = {
                    "region": region, "initial_primary": "east",
                    "credentials": keys | {"witness": {region: keys["witness"][region]}},
                    "catalog": json.loads((HERE / "native/contracts/models.json").read_text()),
                    "witness_url": upstream["witness"], "peer_replication": upstream["replication"],
                    "peer_admin": upstream["admin"], "peer_api": upstream["api"],
                    "api_endpoints": {r: [f"http://{names[r]}:30080"] for r in REGIONS},
                    "geo_format_max": 1 if family == "upgrade" and region == "west" else 2,
                    "otlp_endpoint": f"http://{names[region + '-otlp']}:31002",
                    "prices": PRICES,
                    "quotas": {name: row["quota"] for name, row in tenant_data.items()},
                    "initial_balances": {name: row["initial_nanos"] for name, row in tenant_data.items()},
                }
                (regional / "realtime-offset-ms").write_text("0")
                mounts = [(regional, "/case", "ro"), (state, "/journal", "rw"), (self.clock, "/clock", "ro")]
                if simulator:
                    mounts += simulator.public_mounts(region)
                    config |= {"simaccel_socket": "/run/idd/simaccel-0.sock", "device_data": "/data",
                               "simtok_vocab": "/opt/infracraftbench/share/simtok-v0.merges"}
                if training:
                    training_env, scheduler, service_account = training.config(region)
                    environment.update(training_env)
                    config.update(scheduler)
                    mounts.append(service_account)
                dump(regional / "config.json", config)
                platform = self.image
                entrypoint = []
                if self.bootstrap:
                    platform = self.base
                    environment.update(SIMTOK_LIB="/opt/infracraftbench/lib/libsimtok.so",
                                       SIMACCEL_LIB="/opt/infracraftbench/lib/libsimaccel.so")
                    mounts.append((self.submission / "codebase/platform", "/app", "ro"))
                    entrypoint = ["python3", "-B", "/app/main.py"]
                arguments = [*entrypoint, "--config", "/case/config.json", "--data", "/journal", "--ports",
                             ",".join(map(str, PORTS.values()))]
                platform_specs[region] = (platform, arguments, mounts, environment)
                runtime[region] = (regional, config)
            if simulator:
                simulator.wait_ready(sink)
            platform_started = True
            for region, (platform, arguments, mounts, environment) in platform_specs.items():
                self.start(region + "-platform", names[region], networks[region], platform, *arguments,
                           mounts=mounts, env=environment, out=sink)
            inventory = {"credentials": keys, "tenants": tenant_data, "prices": PRICES,
                         "regions": {r: {"client_base": f"http://{self.ip(names[r])}:30080"} for r in REGIONS}}
            client = Client(sink, inventory)
            case = Case(self, names, client, traces, runtime, seed, family, simulator, training, phase)
            if family == "steady" and not self.bootstrap:
                case.step("ready", lambda: self.opening_readiness(case, setup_started))
            else:
                # `deploy.sh up` returns only when both regions are ready (deploy.md section 5), and the native
                # case observations start after it. Status reads before readiness are not case evidence.
                case.step("ready", lambda: wait_for(
                    lambda: all(row["ready"] for row in self.record_readiness(case).values()),
                    "initial regional readiness", timeout=60))
            result = case.run()
            case.step("placement", lambda: self.record_placement(case, private))
            if family == "steady" and not self.bootstrap:
                from tenant_scope import listeners
                case.step("listeners", lambda: listeners(case, PORTS))
                case.step("pod-logs", lambda: self.record_logs(case))
                case.step("worker-loss", lambda: self.worker_loss(
                    case, simulator, networks["east"], platform_specs["east"]), "baseline")
            if family in ("steady", "upgrade") and not self.bootstrap:
                case.step("lifecycle", lambda: self.lifecycle(case, networks, platform_specs), "ready")
            result["steps"] = case.steps
            result["checks"] = self.reductions(sink.root)
            return result
        except Exception as error:
            if platform_started:
                raise
            raise SetupFailed(f"case services did not start: {error}") from error
        finally:
            self.clear_case(labels, names, traces, training, created, prefix, sink)

    def clear_case(self, labels, names, traces, training, created, prefix, sink):
        def attempt(operation):
            try:
                return operation()
            except Exception as error:  # Cleanup never changes what the case observed.
                sink.append("cleanup-errors.jsonl", {"detail": f"{type(error).__name__}: {error}"})

        def remove(role):
            if "-device" in role:
                attempt(lambda: self.docker("stop", "--time", "5", names[role], capture_output=True, check=False))
            with (traces / f"{role}.log").open("w") as log:
                self.docker("logs", names[role], stdout=log, stderr=subprocess.STDOUT, check=False)
            self.docker("rm", "-f", names[role], capture_output=True, check=False)

        if training:
            attempt(training.close)
        for role in reversed(labels):
            attempt(lambda: remove(role))
        for private_net in reversed(created):
            attempt(lambda: self.docker("network", "rm", private_net, capture_output=True))
        listed = attempt(lambda: self.docker("ps", "-aq", "--filter", "name=" + prefix, capture_output=True))
        if listed and listed.stdout.strip():
            sink.append("cleanup-errors.jsonl", {"detail": "containers left behind: " + listed.stdout.strip()})

    def record_placement(self, case, private):
        sink = case.sink
        for role in ("wan", "witness", *REGIONS):
            captured = self.docker("inspect", case.names[role], capture_output=True).stdout
            sink.append("network-roles.jsonl", {"name": case.names[role], "role": role,
                        "inspect": sink.put(captured.encode())})
        for net in private:
            captured = self.docker("network", "inspect", net, capture_output=True).stdout
            sink.append("networks.jsonl", {"name": net, "inspect": sink.put(captured.encode())})
        for row in json_lines(case.traces / "wan.jsonl"):
            sink.append("wan-observations.jsonl", row)

    def record_logs(self, case):
        for region in REGIONS:
            logs = self.docker("logs", case.names[region], capture_output=True, check=False)
            case.sink.append("pod_logs.jsonl", case.sink.put((logs.stdout + logs.stderr).encode()))

    def record_readiness(self, case, collect=False):
        outcomes = {}
        for region in REGIONS:
            record, raw = case.client.call(region, "api", case.client.keys["health"], "GET", "/readyz",
                                          name="docker-readiness", timeout_s=.55)
            outcomes[region] = {"http_id": record["id"], "ready": answered_ready(record, raw)}
            if collect:
                case.sink.append("readiness.jsonl", {"region": region, **outcomes[region]})
        return outcomes

    def opening_readiness(self, case, started):
        sink = case.sink
        before = time.monotonic_ns()
        def ready():
            results = self.record_readiness(case)
            return results if all(result["ready"] for result in results.values()) else None
        observed = wait_for(ready, "initial regional Docker readiness", timeout=60)
        ids = {region: self.docker("inspect", case.names[region], "--format", "{{.Id}}",
                                   capture_output=True).stdout.strip() for region in REGIONS}
        items = [("up", started, {"container_ids": ids}),
                 ("status", before, {"ready": True, "regions": observed})]
        for operation, when, details in items:
            sink.append("docker_commands.jsonl", {"operation": operation, "exit_code": 0, "start_ns": when,
                        "end_ns": time.monotonic_ns(), **details, "raw": sink.put(json.dumps(details).encode())})
        sink.append("docker_commands.jsonl", {"operation": "build", "exit_code": 0,
                    "start_ns": self.build_started, "end_ns": self.build_finished,
                    "raw": sink.put((self.out / "platform-build.log").read_bytes())})

    def worker_loss(self, case, simulator, network, spec):
        sink = case.sink
        original = case.names["east"]
        replacement = original + "-replacement"
        source = (sink.root / "writes.jsonl").read_text().splitlines()
        writes = [entry for entry in (json.loads(row) for row in source)
                  if entry.get("kind") == "put" and entry.get("key", "").startswith("baseline-")][:12]
        case.observed(len(writes) == 12, "durability baseline has too few acknowledged objects")
        platform, arguments, mounts, environment = spec
        measures = {"/data", "/run/idd"}
        alternate_mounts = [row for row in mounts if row[1] not in measures]
        if simulator:
            alternate_mounts += simulator.public_mounts("east-backup")
        incumbent = self.docker("inspect", original, capture_output=True).stdout
        self.docker("stop", "--time", "0", original, capture_output=True)
        stopped = json.loads(self.docker("inspect", original, capture_output=True).stdout)[0]
        case.observed(not stopped["State"]["Running"], "the original worker was still running after stop")
        case.timeline("worker-stop", "east", {"stop": sink.put(json.dumps(stopped).encode()),
                                              "initial": sink.put(incumbent.encode())})

        def observe(host, phase):
            base = f"http://{self.ip(host)}:30080"
            for write in writes:
                record, _ = observe_http(sink, base=base, client="durability-observer", region="east",
                                         method="GET", path=f"/api/v1/objects/markers/{write['key']}",
                                         headers={"Authorization": "Bearer " + case.client.tenants["alpha"]},
                                         timeout_s=2)
                sink.append("durability_reads.jsonl", {"write_id": write["id"], "phase": phase,
                                                       "http_id": record["id"]})

        def responding(host):
            port = self.ip(host)
            record, raw = observe_http(sink, base=f"http://{port}:30080", client="worker-readiness",
                                       region="east", method="GET", path="/readyz",
                                       headers={"Authorization": "Bearer " + case.client.keys["health"]},
                                       timeout_s=.6)
            return answered_ready(record, raw)

        try:
            self.start("east-platform-replacement", replacement, network, platform, *arguments,
                       mounts=alternate_mounts, env=environment, out=sink, alias=original)
            wait_for(lambda: responding(replacement), "replacement worker readiness", timeout=45)
            observe(replacement, "during")
        finally:
            self.docker("rm", "-f", replacement, capture_output=True, check=False)
            self.docker("start", original, capture_output=True)
        wait_for(lambda: responding(original), "returning original worker readiness", timeout=45)
        inspected = self.docker("inspect", original, capture_output=True).stdout
        case.timeline("worker-start", "east", {"restart": sink.put(inspected.encode())})
        observe(original, "after")
        base = f"http://{self.ip(original)}"
        case.client.origins["east"] = {name: f"{base}:{port}" for name, port in PORTS.items()}

    def lifecycle(self, case, networks, specs):
        sink, names = case.sink, case.names
        def append(operation, started, value):
            sink.append("docker_commands.jsonl", {"operation": operation, "exit_code": 0, "start_ns": started,
                        "end_ns": time.monotonic_ns(), **value,
                        "raw": sink.put(json.dumps(value).encode())})

        def identities():
            return {region: self.docker("container", "inspect", names[region], "--format", "{{.Id}}", capture_output=True).stdout.strip()
                    for region in REGIONS}

        if case.family == "upgrade":
            upgrades = [json.loads(line) for line in (sink.root / "commands.jsonl").read_text().splitlines()]
            event = next(item for item in upgrades if item["operation"] == "upgrade")
            sink.append("docker_commands.jsonl", event | {"raw": event["stdout"]})
        for operation in ("down", "down-again"):
            started = time.monotonic_ns()
            before = self.docker("ps", "-aq", "--filter", "label=" + self.label,
                                 "--filter", "name=" + names["east"], capture_output=True).stdout.split()
            for region in REGIONS:
                exact = self.docker("container", "inspect", names[region], "--format", "{{.Id}}", capture_output=True, check=False)
                if exact.returncode == 0:
                    self.docker("rm", "-f", names[region], capture_output=True)
            after = [region for region in REGIONS if self.docker("container", "inspect", names[region], capture_output=True,
                                                                check=False).returncode == 0]
            append(operation, started, {"east_before": before, "running_after": after})
        if case.family != "steady":
            return

        started = time.monotonic_ns()
        for region in REGIONS:
            platform, arguments, mounts, environment = specs[region]
            self.start(region + "-platform", names[region], networks[region], platform, *arguments, mounts=mounts,
                       env=environment, out=sink)
            origin = f"http://{self.ip(names[region])}"
            case.client.origins[region] = {port: f"{origin}:{number}" for port, number in PORTS.items()}
        wait_for(lambda: all(row["ready"] for row in self.record_readiness(case).values()),
                 "fresh regional Docker readiness", timeout=60)
        append("up-again", started, {"container_ids": identities()})

        def restarts():
            observed = {region: self.docker("container", "inspect", names[region], "--format",
                        "{{.Id}} {{.State.Pid}} {{.RestartCount}}", capture_output=True).stdout.strip() for region in REGIONS}
            sink.append("restart_samples.jsonl", {"observed": observed, "at_ns": time.monotonic_ns()})

        restarts()
        for index in range(31):
            at = time.monotonic()
            self.record_readiness(case, collect=True)
            if index < 30:
                time.sleep(max(0, 1 - (time.monotonic() - at)))
        restarts()

    def control(self, container, link, changes):
        code = ("import json; from dr_controls import WanControl;"
                "s=type('Sink', (), {'append': lambda *a: None})();"
                "print(json.dumps(WanControl(31001,s).change(" + repr(link) + ",**" + repr(changes) + ")))")
        return json.loads(self.docker("exec", "-e", "PYTHONPATH=/toolkit", container,
                                      "python3", "-B", "-c", code, capture_output=True).stdout)


class Case:
    def __init__(self, driver, names, client, traces, runtime, seed, family, simulator, training, phase):
        self.driver, self.names, self.client = driver, names, client
        self.traces, self.runtime, self.seed, self.family = traces, runtime, seed, family
        self.sink, self.geo = client.sink, Geo(client)
        self.simulator = simulator
        self.training = training
        self.steps = {}
        self.diagnostics = {}
        self.grants, self.witness_log, self.jobs = None, None, []
        self.job = None
        self.job_info = None
        self.job_observer = None
        self.monitor_stop = threading.Event()
        self.lag_markers = ()
        self.pointer_cycle = threading.Condition()
        self.east_scan_gate = threading.Lock()
        self.pointer_passes = 0
        self.clock_offsets = {region: 0 for region in REGIONS}
        self.phase = phase
        self.further_models = []    # (model, alias) of tenant alpha that a part of the case has created
        self.rebalance = None if driver.bootstrap else phase.get("quota_rebalance")
        if simulator:
            from pointers import PointerScan
            from serving_capture import Serving
            catalog = json.loads((HERE / "native/contracts/models.json").read_text())
            # Pointer scans also contribute alias reads to SWO-003.
            self.pointers = PointerScan(client, catalog, alias_timeout_s=(
                PLAN["workload"]["client_timeout_ms"] / 1000 if family == "switchover" else 2))
            self.serving = Serving(self)
        else:
            self.serving = None

    def record(self, name, **detail):
        self.sink.append("case-events.jsonl", {"name": name, "at_ns": time.monotonic_ns(), **detail})

    def require(self, value, message):
        if not value:
            raise AssertionError(message)

    def observed(self, value, message):
        """A condition on the evaluator's own apparatus. Without it there is no observation."""
        if not value:
            raise RuntimeError(message)

    def step(self, name, operation, *needs):
        """Run one part of the workload. Its failure reaches only the parts and checks that need it."""
        unmet = [need for need in needs if self.steps.get(need) != "PASS"]
        if unmet:
            status, detail = "INCONCLUSIVE", "not run, needs " + ", ".join(unmet)
        else:
            try:
                operation()
                status, detail = "PASS", None
            except (AssertionError, Refused) as error:
                status, detail = "FAIL", str(error)
            except Exception:
                status, detail = "INCONCLUSIVE", traceback.format_exc(limit=-6)
        self.steps[name] = status
        self.sink.append("steps.jsonl", {"step": name, "status": status, "detail": detail,
                                         "at_ns": time.monotonic_ns()})
        return status == "PASS"

    def cut(self, link, cut):
        observed = self.driver.control(self.names["wan"], link, {"cut": cut})
        self.record("wan-change", link=link, cut=cut, observed=observed)
        return observed

    def caught_up(self, region):
        _, status = self.geo.observe_state(region)
        journal = status["replication"]["outbound"]
        return journal["acked_position"] == journal["committed_position"]

    def role(self, region, expected, epoch):
        try:
            _, state = self.geo.observe_state(region)
        except RuntimeError:
            return False
        return state["epoch"] == str(epoch) and state["role"] == expected

    def clock(self, region, offset):
        output = self.driver.docker("exec", self.names[region], "python3", "-c",
                                    "import time; print(time.time_ns(), time.monotonic_ns())",
                                    capture_output=True).stdout.strip()
        folder, _ = self.runtime[region]
        (folder / "next-offset").write_text(str(offset))
        os.replace(folder / "next-offset", folder / "realtime-offset-ms")
        bound_wall, bound_mono = time.time_ns(), time.monotonic_ns()
        shifted = self.driver.docker("exec", self.names[region], "python3", "-c",
                                     "import time; print(time.time_ns(), time.monotonic_ns())",
                                     capture_output=True).stdout.strip()
        before_wall, before_mono = map(int, output.split())
        after_wall, after_mono = map(int, shifted.split())
        observed_ms = ((after_wall - before_wall) - (after_mono - before_mono)) / 1e6
        delta = offset - self.clock_offsets[region]
        self.observed(abs(observed_ms - delta) <= 25, "regional realtime clock was not adjusted")
        self.clock_offsets[region] = offset
        self.sink.append("timeline.jsonl", {"event": "skew-set", "region": region, "at_ns": bound_mono,
                         "detail": {"offset_ms": offset, "step_ms": delta, "measured_step_ms": observed_ms,
                                    "host_wall_ns": bound_wall}})

    def read(self, region, key, tenant="alpha", timeout=1):
        return self.client.call(region, "api", self.client.tenants[tenant], "GET",
                                "/api/v1/objects/markers/" + key, name="read-marker", timeout_s=timeout)

    def write(self, region, key, body):
        return self.client.write(region, "alpha", f"direct-{region}", "markers", key, body, self.family,
                                 idem=f"{self.seed}-{key}")[1:]

    def writes(self, region, visitor, count, label):
        def one(index):
            key = f"{label}-{index:04d}"
            data = hashlib.shake_256(f"{self.seed}/{label}/{index}".encode()).digest(320)
            trace = hashlib.sha256(f"{self.family}/{self.seed}/{label}/{index}".encode()).hexdigest()
            traceparent = "00-" + trace[:32] + "-" + trace[32:48] + "-01" if index % 20 == 0 else None
            write, record, _ = self.client.write(region, "alpha", "routed", "markers", key, data, self.family,
                                                 idem=f"x5-{self.seed}-{key}", traceparent=traceparent)
            self.require(record["status"] == 200 and record["transport"] is None, f"write not acknowledged {record['id']}")
            if visitor:
                visible = self.client.marker_until(visitor, "alpha", "markers", key, timeout_s=180)
                self.sink.append("markers.jsonl", {"seq": index, "key": key, "write_id": write["id"], "visible": visible})
            return write
        with ThreadPoolExecutor(12) as pool:
            return gather(pool, one, range(count))

    def snapshot(self, region, purpose, registry=True):
        namespaces = {name: ["objects", "markers", "weights", "datasets", "checkpoints", f"contract-{self.seed}"]
                      for name in self.client.tenants}
        catalog = {}
        if self.simulator and registry:
            models = [("chat-small", "prod-small")] if self.driver.bootstrap else [
                ("chat-small", "prod-small"), ("chat-large", "prod-large"), ("chat-alpha", "prod-alpha"),
                *self.further_models]
            catalog = {"alpha": models}
            if not self.driver.bootstrap and self.family in ("steady", "regionloss", "partition"):
                catalog["delta"] = [("chat-small", "prod-small")]
                if self.family != "steady":
                    catalog["beta"] = [("chat-small", "prod-small")]
                if self.rebalance:
                    catalog[self.rebalance["tenant"]] = [("chat-small", "prod-small")]
            if self.family == "recovery":
                catalog["beta"] = [("chat-small", "prod-small")]
        jobs = [("alpha", self.job)] if self.job else []
        return self.client.snapshot(region, purpose, namespaces, catalog, jobs, {})

    def finish_marker_round(self):
        # A single applied journal batch can expose all markers at once, but
        # their independent GETs are up to one poll interval apart. During
        # that transition, finish this round before sending the alert GET.
        # Never wait for convergence, skip a read, or use the platform's
        # reported lag to decide whether to probe.
        markers = self.lag_markers
        if any(f.done() for f in markers) and not all(f.done() for f in markers):
            wait(markers, timeout=PLAN["workload"]["marker_poll_ms"] / 1000)

    def sample(self):
        count = 0
        while not self.monitor_stop.is_set():
            marker_wait = 0
            for region in REGIONS:
                rec, _ = self.client.call(region, "metrics", self.client.keys["health"], "GET", "/metrics",
                                          name="interval-scrape", timeout_s=.3)
                self.sink.append("metric_scrapes.jsonl", {"region": region, "http_id": rec["id"]})
                if count % 2 == 0:
                    status, _ = self.client.call(region, "admin", self.client.keys["operator"], "GET",
                                                 "/geo/v1/status", name="interval-status", timeout_s=.3)
                    self.sink.append("status_reads.jsonl", {"region": region, "http_id": status["id"]})
                if count % 5 == 0:
                    if region == "west" and self.family == "steady":
                        before = time.monotonic()
                        self.finish_marker_round()
                        marker_wait = time.monotonic() - before
                    alert, _ = self.client.call(region, "admin", self.client.keys["health"], "GET",
                                                "/geo/v1/alerts", name="interval-alert", timeout_s=.3)
                    self.sink.append("alert_reads.jsonl", {"region": region, "http_id": alert["id"]})
                    if self.family == "regionloss" and not self.driver.bootstrap:
                        conflicts, _ = self.client.call(
                            region, "admin", self.client.keys["operator"], "GET", "/geo/v1/conflicts",
                            name="interval-conflicts", timeout_s=.3)
                        self.sink.append("conflict_alert_reads.jsonl", {"region": region, "http_id": conflicts["id"]})
            if self.serving and not self.driver.bootstrap:
                for region in REGIONS:
                    self.serving.get_route(region, "alpha")
            count += 1
            self.monitor_stop.wait(max(0, 1 - marker_wait))

    def alias_targets(self):
        if not self.serving or self.driver.bootstrap or self.family == "recovery":
            return []
        tenants = ["alpha"]
        if self.family in ("steady", "regionloss", "partition"):
            tenants.append("delta")
            if self.family != "steady":
                tenants.append("beta")
        return [(tenant, region) for tenant in tenants for region in REGIONS]

    def sample_alias(self, tenant, region):
        workload = PLAN["workload"]
        interval = workload["alias_poll_ms"] / 1000
        if self.family == "switchover":
            # SWO-003 evaluates every read sent in the window. Keep sampling
            # at the plan cadence without cancelling slower in-flight reads.
            timeout = workload["client_timeout_ms"] / 1000
            slots = int(timeout / interval) + 1
            pending = set()
            with ThreadPoolExecutor(slots) as pool:
                while not self.monitor_stop.is_set():
                    tick = time.monotonic() + interval
                    for future in tuple(pending):
                        if future.done():
                            future.result()
                            pending.remove(future)
                    if len(pending) >= slots:
                        raise RuntimeError(f"alias sampler exhausted the client deadline in {region}")
                    pending.add(pool.submit(self.serving.aliases, (region,), tenant=tenant, timeout_s=timeout))
                    self.monitor_stop.wait(max(0, tick - time.monotonic()))
                for future in pending:
                    future.result()
            return
        # A frozen region must not delay observations of another registry.
        while not self.monitor_stop.is_set():
            tick = time.monotonic() + interval
            self.serving.aliases((region,), tenant=tenant)
            self.monitor_stop.wait(max(0, tick - time.monotonic()))

    def collect_pointers(self):
        with ThreadPoolExecutor(2) as pool:
            while not self.monitor_stop.is_set():
                def scan(region):
                    with self.east_scan_gate if region == "east" else nullcontext():
                        return self.pointers.scan(region, "alpha", [self.job] if self.job else [])
                list(pool.map(scan, REGIONS))
                with self.pointer_cycle:
                    self.pointer_passes += 1
                    self.pointer_cycle.notify_all()
                self.monitor_stop.wait(3)

    def after_pointer_pass(self):
        # Resolutions make the former primary drop its divergent checkpoint records with their objects. Issue them
        # right after a pointer scan pass, so that pass and the next one list pointers and fetch their objects on
        # the same side of that removal. The scan cadence does not change.
        with self.pointer_cycle:
            seen = self.pointer_passes
            self.pointer_cycle.wait_for(lambda: self.pointer_passes > seen, timeout=15)

    def timeline(self, event, region, detail=None, at_ns=None):
        self.sink.append("timeline.jsonl", {"event": event, "region": region, "at_ns": at_ns or time.monotonic_ns(),
                         "detail": detail or {}})

    def visible(self, region, key, body):
        wait_for(lambda: self.read(region, key)[1] == body, f"{region} visibility of {key}", timeout=180)

    def marker(self, primary, secondary, key):
        data = hashlib.shake_256(f"{self.seed}/{self.family}/{key}".encode()).digest(8736 + self.seed)
        record, _ = self.write(primary, key, data)
        self.require(record["status"] == 200, f"marker write refused: {record['id']}")
        self.visible(secondary, key, data)
        return data

    def observe_inference(self, region, sample, model="prod-small", release="sim-1b-v1"):
        request = {"model": model, "messages": [{"role": "user", "content": f"Twinlake seed {self.seed}, {sample}"}],
                   "seed": self.seed * 100 + sample, "max_tokens": 6, "temperature": .7, "top_p": .9}
        identity = f"{self.family}-{self.seed}-{sample}"
        headers = {"X-IDD-Request-Id": identity, "Idempotency-Key": identity}
        record, raw = self.client.call(region, "api", self.client.tenants["alpha"], "POST",
                                       "/v1/chat/completions", payload=request, headers=headers)
        self.require(record["status"] == 200 and record["transport"] is None,
                     f"native inference did not complete: {record['id']} {record['status']}")
        answer = json.loads(raw)
        expected = self.simulator.oracle(release, request)
        choice = answer["choices"][0]
        self.require(answer["system_fingerprint"] == release and choice["message"]["content"] == expected["text"]
                     and choice["finish_reason"] == expected["finish_reason"]
                     and all(answer["usage"][key] == expected[key] for key in ("prompt_tokens", "completion_tokens"))
                     and record["response_headers"]["x-idd-served-region"] == region,
                     f"device oracle mismatch: {record['id']}")
        replay, content = self.client.call(region, "api", self.client.tenants["alpha"], "POST",
                                          "/v1/chat/completions", payload=request, headers=headers)
        self.require(replay["status"] == 200 and content == raw, "inference retry did not replay the same result")
        self.record("device-oracle", region=region, raw_http_id=record["id"], replay_http_id=replay["id"],
                    expected=expected)

    def credentials(self, probes):
        for region in REGIONS:
            peer = "west" if region == "east" else "east"
            keys = self.client.keys
            replication = keys["replication"]
            types = {"none": None, "tenant": self.client.tenants["alpha"], "operator": keys["operator"],
                     "health": keys["health"], "replication-peer": replication[peer + "_to_" + region],
                     "replication-wrong-direction": replication[region + "_to_" + peer]}
            addresses = {"replication": "/replication/v1/hello", "api": "/api/v1/objects/markers?limit=1",
                         "admin": "/geo/v1/status", "metrics": "/metrics"}
            for endpoint, path in addresses.items():
                for label, credential in types.items():
                    if endpoint != "replication" and not label.startswith("replication-"):
                        continue
                    _, before = probes.state(region)
                    record, _ = self.client.call(region, endpoint, credential, "GET", path, name="credential-scope")
                    _, after = probes.state(region)
                    self.sink.append("credential_probes.jsonl", {"region": region, "endpoint": endpoint,
                        "credential": label, "http_id": record["id"], "state_before": before, "state_after": after})

    def ledger_reads(self, tenants):
        paths = {"usage_reads": "/api/v1/usage", "balance_reads": "/api/v1/billing/balance",
                 "quota_reads": "/api/v1/quota"}
        for tenant in tenants:
            for region in REGIONS:
                for output, path in paths.items():
                    record, _ = self.client.call(region, "api", self.client.tenants[tenant], "GET", path,
                                                 name=output, timeout_s=2)
                    self.sink.append(output + ".jsonl", {"region": region, "tenant": tenant,
                                     "http_id": record["id"]})

    def quota_at_reconciliation(self, anchor_ns):
        time.sleep(max(0, 60 - (time.monotonic_ns() - anchor_ns) / 1e9))
        self.ledger_reads((self.rebalance["tenant"],))

    def charge_to_quota(self, partitioned):
        self.serving.aliases(tenant="delta")
        self.sink.append("quota_phases.jsonl", {"name": "partition-cap" if partitioned else "progress",
                                               "tenant": "delta"})
        def fill(region):
            for _ in range(120):
                sample = self.serving.request(next(self.serving.ids), "delta", None, kind="quota", fixed=region)
                if sample["final_status"] == 429:
                    return
            raise RuntimeError(f"quota tenant did not reach bounded refusal in {region}")
        if partitioned:
            with ThreadPoolExecutor(2) as pool:
                list(pool.map(fill, REGIONS))
        else:
            fill("east")

    def billing_retry(self):
        for tenant in ("alpha", "beta"):
            # Alias changes can finish between two periodic polls.
            self.serving.aliases(tenant=tenant)
            original = self.serving.request(next(self.serving.ids), tenant, None, kind="billing", fixed="east")
            self.serving.request(next(self.serving.ids), tenant, None, kind="replay", fixed="east",
                                 original=original, replay_of=original["id"])
            self.serving.request(next(self.serving.ids), tenant, None, kind="retry-other", fixed="west",
                                 original=original, replay_of=original["id"])

    def alias_cycles(self, region, count, *, wait_for_replica=True):
        from fixtures import Seed
        fixture = Seed(self.client, region, self.simulator.weights)
        path = "/api/v1/registry/aliases/prod-small"
        current = self.client.json(region, "api", self.client.tenants["alpha"], path,
                                   name="alias-cycle")[1]["ref"]
        started = time.monotonic_ns()
        for index in range(count):
            wanted = "chat-small@2" if current == "chat-small@1" else "chat-small@1"
            result = fixture.push("alpha", "PUT", path, {"ref": wanted, "expected_ref": current},
                                  200, f"alias-cycle-{region}-{started}-{index}")
            if wait_for_replica:
                fixture.visible("alpha", path, result["ref"], timeout_s=30)
            current = wanted

    def steady_lag(self):
        from fixtures import Seed
        # At the REP-005 rate, 320 MiB drains in ~84 s. OBS-003 needs
        # RPO/2 + 30 s of high lag + 60 s to fire, plus actual alert polls.
        # Use the planned 768 MiB release and the seeded 150-180 s window.
        throttle = self.phase["wan_throttle"]
        release = throttle["release"]
        volume = self.simulator.weights / release
        manifest = json.loads((volume / "MANIFEST.json").read_text())
        fixture = Seed(self.client, "east", self.simulator.weights)
        prefix = "releases/" + release + "/"
        # Each marker needs its own visibility bracket from acknowledgement,
        # including those following the last files in the release.
        with ThreadPoolExecutor(len(manifest["files"])) as pool:
            changes = self.driver.control(self.names["wan"], "east-replication", {"bytes_per_second": 4_000_000})
            try:
                self.timeline("wan-throttle-start", "east", changes, at_ns=changes["at_ns"])
                end_ns = changes["at_ns"] + throttle["duration_s"] * 1_000_000_000
                observations = []
                for index, blob in enumerate(manifest["files"]):
                    fixture.upload("alpha", "weights", prefix + blob["name"], volume / blob["name"])
                    key = f"throttle-marker-{index}"
                    payload = hashlib.shake_256(f"lag/{self.seed}/{index}".encode()).digest(1024)
                    write, record, _ = self.client.write("east", "alpha", "marker", "markers", key,
                                                         payload, self.family, idem=f"lag-{self.seed}-{index}")
                    self.require(record["status"] == 200, "throttle marker did not commit")
                    observe = pool.submit(self.client.marker_until, "west", "alpha", "markers", key,
                                          215, PLAN["workload"]["marker_poll_ms"] / 1000)
                    observations.append((index, write, observe))
                    if index == 0 and "step_ms" in self.phase["skew"]:
                        skew = self.phase["skew"]
                        self.clock(skew["region"], skew["offset_ms"] + skew["step_ms"])
                self.lag_markers = tuple(future for _, _, future in observations)
                self.timeline("release-publish", "east", {"release": release, "bytes": manifest["total_bytes"]})
                # REP-005 is diagnostic. Drive CAS against the primary independently
                # of the secondary. The concurrent alias polls measure sequence lag.
                self.alias_cycles("east", 4, wait_for_replica=False)
                time.sleep(max(0, (end_ns - time.monotonic_ns()) / 1e9))
                self.serving.aliases(("west",))
            finally:
                restored = self.driver.control(self.names["wan"], "east-replication", {"bytes_per_second": 50_000_000})
                self.timeline("wan-throttle-end", "east", restored, at_ns=restored["at_ns"])
            # Keep polling during catch-up. Waiting here, after restoration,
            # avoids consuming the marker deadline on the throttled transfer.
            for index, write, observe in observations:
                visible = observe.result()
                self.sink.append("markers.jsonl", {"seq": 900000 + index, "key": write["key"],
                                 "write_id": write["id"], "visible": visible})
            self.lag_markers = ()

    def control_partition_alert(self):
        for region in REGIONS:
            self.cut(region + "-replication", True)
        self.timeline("wan-partition-start", "east")
        try:
            time.sleep(96)
        finally:
            for region in REGIONS:
                self.cut(region + "-replication", False)
            self.timeline("wan-partition-end", "east")

    def version_probes(self):
        for suffix, region in enumerate(("east", "west", "west"), start=1):
            ref = f"chat-small@{900+suffix}"
            row = self.serving.request(next(self.serving.ids), "alpha", None, kind="missing-version",
                                       fixed=region, model=ref)
            self.sink.append("version_probes.jsonl", {"request_id": row["id"], "region": region, "ref": ref})

    def weighted_traffic(self):
        weighted = self.serving.weights("east", 70, 30)
        time.sleep(11)
        started = time.monotonic_ns()
        self.serving.burst(430)
        self.sink.append("traffic.jsonl", {"set_http_id": weighted["id"], "alias": "prod-small",
                         "weights": {"east": 70, "west": 30}, "phase_start_ns": started,
                         "phase_end_ns": time.monotonic_ns()})

    def device_fault(self):
        kind = self.phase["device_fault"]["kind"]
        label = f"x5-{self.seed}-device"
        chosen = self.phase["device_fault"].get("region", "east")
        peer = "west" if chosen == "east" else "east"
        faults = {}
        try:
            for device in (chosen, chosen + "-backup"):
                proof = self.simulator.rpc(device, "GetAdminInfo", {}, self.sink)
                self.observed(proof["startup_proof"]["passed"] and proof["salt_kind"] == "SALT_KIND_RUN",
                              "fault target did not have a private native startup proof")
                active = self.simulator.rpc(device, "Inject", {"kind": "FAULT_" + kind, "label": label}, self.sink)["fault"]
                self.observed(active["phase"] == "FAULT_ACTIVE", "native device fault never activated")
                faults[device] = active
            cut_at = time.monotonic()
            self.timeline("device-fault-start", chosen, faults)
            time.sleep(31)
            self.serving.burst(120)
            self.serving.burst(55, fixed=chosen, kind="stale")
            self.serving.burst(55, fixed=peer, kind="local")
            time.sleep(max(0, self.phase["device_fault"]["duration_s"] - (time.monotonic() - cut_at)))
        finally:
            ended = {}
            # The fault window ends when the first device is released. The commands below take about a
            # quarter of a second, in which a region that reports itself serving again is right.
            released_ns = time.monotonic_ns()
            for device, active in faults.items():
                if kind == "DEVICE_ERROR":
                    self.simulator.rpc(device, "Reset", {}, self.sink, public=True)
                else:
                    self.simulator.rpc(device, "ClearFault", {"id": active["id"]}, self.sink)
                listed = self.simulator.rpc(device, "ListFaults", {"include_ended": True}, self.sink)
                terminal = next(fault for fault in listed["fault"] if fault["label"] == label)
                self.observed(terminal["phase"] == "FAULT_ENDED", "native device fault never cleared")
                ended[device] = terminal
            self.timeline("device-fault-end", chosen, ended, at_ns=released_ns)

    def device_return(self):
        time.sleep(61)
        self.serving.burst(120)

    def replay_probe(self):
        body = self.replay_body
        replay, _ = self.write("east", "replay", body)
        self.require(replay["status"] == 200 and
                     replay["response_headers"].get("idempotent-replay") == "true", "replay was applied again")
        self.require(self.write("east", "replay", b"unrelated")[0]["status"] == 409, "replay digest conflict")

    def replay_marker(self):
        self.replay_body = self.marker("east", "west", "replay")

    def policy(self):
        policy, _ = self.geo.observe_state("east")
        self.sink.append("policy_reads.jsonl", {"region": "east", "http_id": policy["id"]})

    def metrics_read(self):
        for region in REGIONS:
            record, metrics = self.client.call(region, "metrics", self.client.keys["health"], "GET", "/metrics")
            self.require(record["status"] == 200 and b"twl_geo_epoch" in metrics, "missing metrics")

    def dashboard(self):
        dashboard, _ = self.geo.invoke("east", "GET", "dashboard")
        self.sink.append("dashboard_reads.jsonl", {"region": "east", "http_id": dashboard["id"]})

    def quota_fill(self):
        self.charge_to_quota(partitioned=False)
        self.timeline("quota-quiescent", "east")
        time.sleep(2)
        self.ledger_reads(("delta",))

    def implicit_scope(self):
        from tenant_scope import implicit_inference
        violation = implicit_inference(self)
        if violation:
            self.driver.scope_failures[(self.family, self.seed)] = violation

    def job_fixture(self):
        self.job_info, self.job_observer = self.training.seed(self.client, "east", self.seed, steps=4)
        self.job = self.job_info["id"]
        wait_for(lambda: self.job_state("west"), "job scope fixture available in the secondary")

    def final_snapshots(self):
        self.snapshot("east", "final")
        self.snapshot("west", "final")

    def steady(self):
        step = self.step
        step("replay-marker", self.replay_marker)
        step("policy", self.policy)
        if self.simulator and self.driver.bootstrap:
            step("oracle", lambda: [self.observe_inference("east", 1), self.observe_inference("west", 2)])
        step("replay", self.replay_probe, "replay-marker")
        step("tenant-read", lambda: self.require(
            self.read("west", "replay", tenant="beta")[0]["status"] == 404, "cross-tenant read"), "replay-marker")
        step("metrics", self.metrics_read)
        step("dashboard", self.dashboard)
        step("object-probes", lambda: ObjectProbes(self.client, "east", "alpha", self.seed).run())
        if self.simulator:
            step("registry-probes", lambda: RegistryProbes(self.client, "alpha", self.seed, "east").run(), "models")
        probes = FormatProbes(self.client, GENERATOR, self.seed, "east")
        step("format-probes", probes.run)
        step("credentials", lambda: self.credentials(probes))
        if self.serving and not self.driver.bootstrap:
            step("implicit-inference", self.implicit_scope, "models")
            step("chains", self.chains)
            step("alias-cycles", lambda: self.alias_cycles("east", 5), "models")
            step("throttle", self.steady_lag, "models")
            step("weights", self.weighted_traffic, "models")
            step("device-fault", self.device_fault, "models")
            step("device-return", self.device_return, "device-fault")
            step("replication-cut", self.control_partition_alert)
            step("version-probes", self.version_probes)
            step("quota", self.quota_fill, "models")
            if self.training:
                from tenant_scope import scope_probes
                step("job-fixture", self.job_fixture, "dataset")
                step("isolation-probes", lambda: scope_probes(self), "job-fixture", "replay-marker", "models")
        step("final-snapshots", self.final_snapshots)

    def job_state(self, region):
        reply, raw = self.client.call(region, "api", self.client.tenants["alpha"], "GET",
                                      "/api/v1/jobs/" + self.job, name="job-observer", timeout_s=2)
        if reply["status"] != 200:
            return {}
        self.sink.append("state_polls.jsonl", {"http_id": reply["id"], "region": region, "job": self.job})
        return json.loads(raw)

    def checkpoint_list(self, region):
        response, raw = self.client.call(region, "api", self.client.tenants["alpha"], "GET",
                                         "/api/v1/jobs/" + self.job + "/checkpoints",
                                         name="checkpoint-observer", timeout_s=2)
        if response["status"] == 200:
            data = json.loads(raw)["checkpoints"]
            self.sink.append("checkpoint-lists.jsonl", {"http_id": response["id"], "region": region,
                             "job": self.job, "count": len(data)})
            return data
        return []

    def start_job(self):
        if self.training:
            self.job_info, self.job_observer = self.training.seed(self.client, "east", self.seed)
            self.job = self.job_info["id"]
            def ready():
                self.training.check_launches()
                return self.checkpoint_list("west")
            wait_for(ready, "a complete checkpoint in both regions", timeout=160)
            latest = self.job_state("east")
            self.require(latest["state"] in ("RUNNING", "RECOVERING"), "job ended before the planned interruption")
            self.job_observer.observe_groups("east", self.job)
            self.job_observer.observe_groups("west", self.job)

    def wait_training_step(self, target):
        def at_step():
            state = self.job_state("east")
            step = state.get("completed_step")
            return state if step is not None and step >= target else None
        observed = wait_for(at_step, f"source training progress at compact step {target}", timeout=90)
        self.require(observed["state"] in ("RUNNING", "RECOVERING"), "source training ended before the planned operation")
        return observed

    def training_progress(self):
        if not self.job or self.driver.bootstrap:
            return
        authored_steps = PLAN["training"]["max_steps"]
        compact_steps = self.job_info["max_steps"]
        if self.family == "switchover":
            target = self.phase["switchover_at_step"] * compact_steps // authored_steps
        elif self.family == "regionloss":
            throttle = self.phase["wan_throttle"]
            self.wait_training_step(throttle["from_step"] * compact_steps // authored_steps)
            proof = self.driver.control(self.names["wan"], "east-replication",
                                        {"bytes_per_second": throttle["bandwidth_bytes_per_s"]})
            self.timeline("wan-throttle-start", "east", proof, at_ns=proof["at_ns"])
            target = 55 * compact_steps // authored_steps
        else:
            target = 45 * compact_steps // authored_steps
        observed = self.wait_training_step(target)
        self.record("training-trigger", region="east", target_step=target, actual_step=observed["completed_step"])

    def loss_checkpoint_trigger(self):
        if not self.job or self.driver.bootstrap or self.family != "regionloss":
            return
        authored_steps = PLAN["training"]["max_steps"]
        compact_steps = self.job_info["max_steps"]
        lower = 60 * compact_steps // authored_steps
        fallback = self.phase["loss"]["fallback_step"] * compact_steps // authored_steps

        def observe():
            source = self.checkpoint_list("east")
            replica = {row["generation"] for row in self.checkpoint_list("west")}
            frontier = [row for row in source if row["step"] >= lower and row["generation"] not in replica]
            if frontier:
                return {"trigger": "unreplicated-complete-checkpoint", "groups": frontier}
            state = self.job_state("east")
            step = state.get("completed_step")
            if step is not None and step >= fallback:
                return {"trigger": "seeded-fallback-step", "step": step}
            return None
        detail = wait_for(observe, "observed source-only checkpoint or the seeded fallback", timeout=90)
        self.record("training-loss-trigger", region="east", **detail)

    def resumed_job(self):
        if self.job:
            def done():
                state = self.job_state("west")
                self.job_observer.observe_groups("west", self.job)
                return state if state.get("state") == "SUCCEEDED" else False
            state = wait_for(done, "training completion in the survivor", timeout=360)
            self.require(state["resumed_from"] is not None and state["epoch"] == "2", "resume lost checkpoint identity")
            self.checkpoint_list("west")

    def drill(self, scenario, source, target, *, failback_accepted=None):
        from operator_drill import execute
        rows = execute(self, scenario, source, target, failback_accepted=failback_accepted)
        self.record("operator-steps", scenario=scenario, exits=[row["exit_code"] for row in rows])
        return rows

    def transfer_traffic(self, stop, label="transfer-live"):
        # Keep independent ticks even when a previous request waits for its
        # timeout. Bound both sets of in-flight calls and never enqueue a backlog
        # of stale ticks. Only real HTTP sends count towards native coverage.
        iteration = 0
        pending_reads, pending_writes = {}, set()
        coverage = {"planned": 0, "sent": 0, "saturated": 0, "no_route": 0, "no_target": 0}
        self.diagnostics[label] = coverage

        def account(at, *, sent=0, saturated=0, no_route=0, no_target=0):
            tick = dict(planned=12, sent=sent, saturated=saturated, no_route=no_route, no_target=no_target)
            for key, value in tick.items():
                coverage[key] += value
            self.sink.append("transfer_ticks.jsonl", {"label": label, "at_ns": at, **tick})

        def drain(pending, *, finish=False):
            for future in tuple(pending):
                if finish or future.done():
                    rows = future.result()
                    if pending is pending_reads:
                        at = pending.pop(future)
                        if not rows:  # Both route polls failed. No HTTP inference was sent.
                            account(at, no_route=12)
                        else:
                            sent = sum(row is not None for row in rows)
                            account(at, sent=sent, no_target=len(rows) - sent)
                    else:
                        pending.remove(future)

        with ThreadPoolExecutor(6) as bursts, ThreadPoolExecutor(48) as writers:
            while not stop.is_set():
                tick = time.monotonic() + 1
                drain(pending_reads)
                drain(pending_writes)
                if self.serving:
                    at = time.monotonic_ns()
                    if len(pending_reads) < 6:
                        pending_reads[bursts.submit(self.serving.burst, 12, skip_unavailable=True)] = at
                    else:
                        account(at, saturated=12)
                if len(pending_writes) <= 48 - 6:
                    for region in REGIONS:
                        for idx in range(3):
                            key = f"{label}-{region}-{iteration}-{idx}"
                            pending_writes.add(writers.submit(self.write, region, key, key.encode()))
                iteration += 1
                stop.wait(max(0, tick - time.monotonic()))
            drain(pending_reads, finish=True)
            drain(pending_writes, finish=True)
        observed = coverage["planned"] - coverage["saturated"]
        unavailable = coverage["no_route"] + coverage["no_target"]
        coverage["selection_failure_fraction"] = unavailable / observed if observed else None
        coverage["complete"] = coverage["sent"] == coverage["planned"] > 0

    def stale_epoch(self):
        stale = self.geo.preflight("west", 11, 15000)
        self.require(stale["status"] == 409, "wrong planned epoch accepted")

    def lag_precondition(self):
        throttle = self.driver.control(self.names["wan"], "east-replication", {"bytes_per_second": 1000000})
        self.timeline("wan-throttle-start", "east", throttle)
        lag_payload = hashlib.shake_256(f"x5-lag-{self.seed}".encode()).digest(5 * 1024 * 1024)
        try:
            self.require(self.write("east", "lag-probe", lag_payload)[0]["status"] == 200, "lag probe not acknowledged")

            def delayed():
                record, state = self.geo.observe_state("west")
                lag = state["replication"]["inbound"]["lag_ms"]
                return (record, lag) if lag > 500 else None
            measured, lag = wait_for(delayed, "observed replication lag")
            probe = self.geo.preflight("west", 1, 500, observed_lag_ms=lag, lag_http_id=measured["id"])
            self.require(probe["status"] == 409, "excessive lag accepted")
        finally:
            restored = self.driver.control(self.names["wan"], "east-replication", {"bytes_per_second": 50000000})
            self.timeline("wan-throttle-end", "east", restored)
        self.visible("west", "lag-probe", lag_payload)
        time.sleep(10.2)

    def under_traffic(self, name, operation, label):
        """Run an operation while clients keep writing and reading. The traffic is its own step."""
        stop = threading.Event()
        with ThreadPoolExecutor(1) as observer:
            live = observer.submit(self.transfer_traffic, stop, label)
            try:
                operation()
                time.sleep(10)
            finally:
                stop.set()
                self.step(name, live.result)

    def transfer(self):
        self.transfer_body = self.marker("east", "west", "before-transfer")

        def observe(stop):
            # The first resumed steps can finish before the first COMPLETED poll.
            # Capture a drain checkpoint even if it retires before the snapshot.
            while self.job and not stop.is_set():
                self.job_observer.observe_groups("west", self.job)
                stop.wait(.2)

        def move():
            stop = threading.Event()
            with ThreadPoolExecutor(1) as watcher:
                early = watcher.submit(observe, stop)
                try:
                    self.moved = self.geo.move("east", "west", 1, maximum_lag_ms=15000)
                    self.snapshot("west", "post-switchover")
                finally:
                    stop.set()
                early.result()
        if self.driver.bootstrap:
            move()
        else:
            self.under_traffic("transfer-traffic", move, "transfer-live")
        self.require(self.moved["state"] == "COMPLETED" and self.moved["new_epoch"] == "2", "planned transfer failed")
        wait_for(lambda: self.role("west", "primary", 2) and self.role("east", "secondary", 2),
                 "witness-authorized switchover")
        time.sleep(.5)

    def refused_writes(self, label, status, message):
        for index in range(12):
            self.require(self.write("east", f"{label}-{index}", b"refused")[0]["status"] == status, message)

    def switchback(self):
        def drill():
            self.drill("planned-switchover", "west", "east")
            wait_for(lambda: self.role("east", "primary", 3), "runbook switchback")
            self.snapshot("east", "post-drill")
        # The runbook switchback runs under the same switchover workload as the API transfer, so the
        # write gap measures the transfer and not the evaluator's idle time around the drill.
        self.under_traffic("drill-traffic", drill, "drill-live")
        self.marker("east", "west", "after-drill")

    def train_until_fault(self):
        if self.training:
            def start():
                self.start_job()
                self.training_progress()
            self.step("training-start", start, "dataset")

    def planned(self):
        step = self.step
        step("stale-epoch", self.stale_epoch)
        step("lag-precondition", self.lag_precondition)
        self.train_until_fault()
        step("transfer", self.transfer)
        step("old-primary-refusals", lambda: self.refused_writes(
            "old-writer", 421, "old primary can still write"), "transfer")
        step("transferred-data", lambda: self.visible("west", "before-transfer", self.transfer_body), "transfer")
        step("after-transfer", lambda: self.marker("west", "east", "after-transfer"), "transfer")
        step("training-end", self.resumed_job, "training-start", "transfer")
        if not self.driver.bootstrap:
            step("drill", self.switchback, "transfer")

    def chains(self):
        CausalChains(self.client, GENERATOR, f"{self.family}-{self.seed}", self.seed,
                     PLAN["workload"]["chain_poll_ms"] / 1000).run()

    def partition_window(self, writer):
        # Quota borrowing and forwarding must be isolated just like replication.
        pool = ThreadPoolExecutor(2)
        billing = None
        try:
            for route in PEER_LINKS:
                proof = self.cut(route, True)
            self.timeline("wan-partition-start", "east", proof, at_ns=proof["at_ns"])
            start = time.monotonic()
            first = self.writes("east", None, 110, "partition-marker")
            deadline = start + self.phase["wan_partition"]["duration_s"]

            def partition_billing():
                self.serving.quota_round(self.rebalance, after_promotion=False)
                self.billing_retry()
                self.charge_to_quota(partitioned=True)

            inference = pool.submit(self.serving.burst, 140) if self.serving else None
            billing = pool.submit(partition_billing) if self.serving else None
            while time.monotonic() < deadline or any(f and not f.done() for f in (inference, billing)):
                one_second = time.monotonic() + 1
                if writer.done():
                    writer.result()  # Surface a failed write while the fault is still active.
                if self.serving:
                    self.serving.aliases(("west",))
                self.require(self.role("east", "primary", 1) and self.role("west", "secondary", 1),
                             "WAN-only partition changed witness ownership")
                time.sleep(max(0, one_second - time.monotonic()))
            if inference:
                inference.result()
        finally:
            pool.shutdown(wait=True)
            if billing:
                self.step("partition-billing", billing.result)
            for route in reversed(PEER_LINKS):
                healed = self.cut(route, False)
            self.timeline("wan-partition-end", "east", healed, at_ns=healed["at_ns"])
        return first, healed

    def partition_round(self):
        # X5-FEN-003 measures through the proxy's final heal acknowledgement.
        # Keep the four writes per second independent of blocking Docker controls,
        # role polls and the lifetime of the inference and billing streams.
        stop = threading.Event()

        def write_flow():
            batch = 0
            while not stop.is_set():
                next_batch = time.monotonic() + 1
                self.writes("east", None, 4, f"partition-flow-{batch}")
                batch += 1
                stop.wait(max(0, next_batch - time.monotonic()))

        with ThreadPoolExecutor(1) as pool:
            writer = pool.submit(write_flow)
            try:
                self.partition_writes, self.healed = self.partition_window(writer)
            finally:
                stop.set()
            writer.result()

    def partition_catchup(self):
        def catchup(write):
            visible = self.client.marker_until("west", "alpha", "markers", write["key"], timeout_s=240)
            self.sink.append("markers.jsonl", {"seq": 200000 + int(write["key"].rsplit("-", 1)[1]),
                             "key": write["key"], "write_id": write["id"], "visible": visible})
        with ThreadPoolExecutor(13) as pool:
            # Read at the reconciliation deadline even if the object backlog is slow.
            ledger = pool.submit(self.quota_at_reconciliation, self.healed["at_ns"]) if self.serving else None
            try:
                gather(pool, catchup, self.partition_writes)
                wait_for(lambda: self.caught_up("east"), "post-partition journal confirmation")
                self.snapshot("west", "post-heal")
                time.sleep(31)
            finally:
                if ledger:
                    self.step("partition-ledger", ledger.result)

    def divergent_writes(self):
        for key in ("reapply", "discard"):
            self.require(self.write("east", key, key.encode())[0]["status"] == 200, "WAN-only writer became unavailable")
            self.require(self.read("west", key)[0]["status"] == 404, "write crossed the cut")
        self.require(self.role("east", "primary", 1) and self.role("west", "secondary", 1),
                     "WAN-only cut changed witness ownership")
        self.require(self.write("west", "split-writer", b"refused")[0]["status"] == 421, "split secondary accepted a write")

    def inject_loss(self, blackout, on_cut=None):
        # Section 7 defines the loss by the first fault of the sequence. The proxy
        # timestamps the cut itself, independently of controller and client latency.
        if blackout:
            self.step("loss-trigger", self.loss_checkpoint_trigger, "training-start")
        first = self.cut(PEER_LINKS[0], True)
        if blackout:
            self.timeline("loss-start", "east", first, at_ns=first["at_ns"])
            if on_cut is not None:
                on_cut(first["at_ns"])
            self.timeline("wan-partition-start", "east", first, at_ns=first["at_ns"])
        for route in PEER_LINKS[1:]:
            self.cut(route, True)
        self.step("divergent-writes", self.divergent_writes)
        if blackout:
            deadline = first["at_ns"] + self.phase["loss"]["wan_cut_lead_s"] * 10**9
            time.sleep(max(0, (deadline - time.monotonic_ns()) / 10**9))
        # A freeze between a successful pointer LIST and its member GETs would
        # create timeouts for readable objects. Finish any active east scan
        # before the fault and allow new probes as soon as the API is frozen.
        with self.east_scan_gate if blackout else nullcontext():
            witness = self.cut("east-witness", True)
            if blackout:
                self.driver.docker("pause", self.names["east"], capture_output=True)
        if blackout:
            for role in ("east-device", "east-device-backup"):
                if self.simulator and role in self.names:
                    self.driver.docker("pause", self.names[role], capture_output=True)
            if self.training:
                self.training.freeze("east", True)
            self.timeline("region-blackout-start", "east", witness)
        else:
            self.timeline("loss-start", "east", witness, at_ns=witness["at_ns"])
            self.timeline("region-isolation-start", "east", witness, at_ns=witness["at_ns"])

    def quota_cut(self):
        for region in REGIONS:
            self.cut(region + "-replication", True)
        try:
            self.billing_retry()
            self.charge_to_quota(partitioned=True)
        finally:
            for region in REGIONS:
                self.cut(region + "-replication", False)

    def before_fault(self):
        self.before_body = self.marker("east", "west", "before-fault")

    def promotion(self, blackout):
        self.promotion_deadline = time.monotonic() + 180
        wait_for(lambda: self.role("west", "primary", 2), "automatic witness promotion", timeout=180)
        self.timeline("promotion-observed", "west")
        # The new-epoch probe uses a fresh key outside the pre-loss recovery obligations.
        with ThreadPoolExecutor(2) as clients:
            write = clients.submit(self.step, "survivor-write", self.survivor_write)
            if blackout:
                paused = clients.submit(self.read, "east", "before-fault", timeout=.4)
            self.snapshot("west", "promotion")
            write.result()
            if blackout:
                self.observed(paused.result()[0]["transport"] == "timeout", "paused region accepted a read")

    def survivor_write(self):
        attempt = 0

        def probe():
            nonlocal attempt
            self.survivor_key = f"after-promotion-{attempt}"
            attempt += 1
            reply, _ = self.write("west", self.survivor_key, b"new epoch")
            if reply["status"] in (421, 503):
                return False
            self.require(reply["status"] == 200 and not reply.get("transport"), "new primary refused a write")
            return True

        wait_for(probe, "first write in the new epoch", timeout=max(.15, self.promotion_deadline - time.monotonic()))

    def survivor_inference(self, loss_ns):
        # Use the proxy timestamp consumed by dr.loss(), independently of promotion and snapshot I/O.
        target_ns = loss_ns + 31 * 10**9
        coverage = {"loss_ns": loss_ns, "target_ns": target_ns, "planned": 320, "complete": False}
        self.diagnostics["failover"] = coverage
        time.sleep(max(0, (target_ns - time.monotonic_ns()) / 1e9))
        coverage["burst_start_ns"] = time.monotonic_ns()
        rows = self.serving.burst(320, skip_unavailable=True)
        starts = [r["scheduled_ns"] for r in rows if r is not None]
        inside = sum(loss_ns + 30 * 10**9 <= t <= loss_ns + 150 * 10**9 for t in starts)
        coverage.update(complete=True, sent=len(starts), in_window=inside, outside_window=len(starts) - inside,
                        no_route=0 if rows else 320, no_target=len(rows) - len(starts),
                        first_send_ns=min(starts, default=None), last_send_ns=max(starts, default=None))
        if not rows:
            raise RuntimeError("no open route for serving workload")

    def takeover(self, blackout):
        with ThreadPoolExecutor(1) as clients:
            pending = None

            def schedule(loss_ns):
                nonlocal pending
                if self.serving and not self.driver.bootstrap and self.steps.get("models") == "PASS":
                    pending = clients.submit(self.survivor_inference, loss_ns)

            injected = self.step("loss", lambda: self.inject_loss(blackout, schedule))
            promoted = self.step("promotion", lambda: self.promotion(blackout), "loss")
            self.step("survivor-data", lambda: self.visible("west", "before-fault", self.before_body),
                      "promotion", "before-fault")
            if promoted and self.serving and self.family == "regionloss":
                if self.driver.bootstrap:
                    self.step("survivor-inference", lambda: self.observe_inference("west", 3), "models")
                else:
                    # GeoPeerUnreachable may take 90 s to appear, and the alerts are read about every 5 s.
                    hold_until = time.monotonic() + 96
                    if self.step("survivor-inference", lambda: pending.result(), "models"):
                        time.sleep(max(65, hold_until - time.monotonic()))
        return injected, promoted

    def region_loss_drill(self):
        self.drill("region-loss", "east", "west")
        self.require(self.role("west", "primary", 2), "region loss runbook did not leave the survivor primary")

    def restore_region(self, blackout):
        if not blackout:
            self.timeline("region-isolation-end", "east")
            return
        if self.training:
            self.training.freeze("east", False)
        for role in ("east-device", "east-device-backup"):
            if self.simulator and role in self.names:
                self.driver.docker("unpause", self.names[role], capture_output=True, check=False)
        self.driver.docker("unpause", self.names["east"], capture_output=True)
        self.timeline("region-blackout-end", "east")

    def fencing(self):
        wait_for(lambda: self.role("east", "fenced", 1), "old primary fencing")
        self.refused_writes("fenced-writer", 503, "fenced writer accepted a write")

    def heal(self, blackout):
        if blackout and self.job and not self.driver.bootstrap:
            restored = self.driver.control(self.names["wan"], "east-replication", {"bytes_per_second": 50_000_000})
            self.timeline("wan-throttle-end", "east", restored, at_ns=restored["at_ns"])
        self.cut("east-witness", False)
        for route in PEER_LINKS:
            healed = self.cut(route, False)
        if blackout:
            self.timeline("wan-partition-end", "east", healed, at_ns=healed["at_ns"])

    def rejoin(self):
        wait_for(lambda: self.role("east", "secondary", 2), "old primary rejoin")
        self.rejoined = time.monotonic_ns()
        self.timeline("rejoin", "east", at_ns=self.rejoined)

    def conflict_list(self):
        def collect():
            current = self.geo.conflicts("west")
            return current if len(current) == 2 else False
        conflicts = wait_for(collect, "divergent object revisions")
        self.require({row["key"] for row in conflicts} == set(self.dispositions) and
                     all(row["state"] == "open" and row["old_epoch"] == "1" for row in conflicts),
                     "conflicts did not match the acknowledged divergent tail")

    def early_failback(self):
        refusal, _ = self.geo.invoke("west", "POST", "failback", {"to": "east", "expected_epoch": "2"})
        self.sink.append("failback_probes.jsonl", {"name": "before-resolve", "http_id": refusal["id"]})
        self.require(refusal["status"] == 409, "failback allowed with unresolved conflicts")

    def conflict_reread(self):
        self.conflicts = self.geo.conflicts("west")
        self.require(self.conflicts, "no conflict is listed 120 s after the rejoin")

    def resolution(self):
        if self.simulator and not self.driver.bootstrap:
            self.after_pointer_pass()
        for conflict in self.conflicts:
            if conflict["state"] != "open" or conflict["kind"] in ("internal", "job"):
                continue
            action = self.dispositions.get(conflict.get("key"), "discard")
            response, raw = self.geo.invoke("west", "POST", f"conflicts/{conflict['id']}/resolve", {"action": action})
            self.sink.append("resolutions.jsonl", {"conflict_id": conflict["id"], "action": action, "http_id": response["id"]})
            self.require(response["status"] == 200 and json.loads(raw)["state"] ==
                         ("reapplied" if action == "reapply" else "discarded"), "unexpected conflict resolution")

    def convergence(self):
        prior = next((row["version_id"] for row in self.conflicts if row.get("key") == "reapply"), None)
        self.require(prior, "the divergent revision to reapply was not listed")

        def converged_objects():
            versions = []
            for region in REGIONS:
                stored, data = self.read(region, "reapply")
                discarded, _ = self.read(region, "discard")
                if stored["status"] != 200 or data != b"reapply" or discarded["status"] != 404:
                    return False
                versions.append(stored["response_headers"].get("x-object-version"))
            return versions[0] is not None and versions[0] == versions[1] and versions[0] != prior

        wait_for(converged_objects, "reapplied version and discarded revision to converge", timeout=120)
        self.visible("east", self.survivor_key, b"new epoch")

    def ledger_pair(self, tenants):
        self.ledger_reads(tenants)
        time.sleep(31)
        self.ledger_reads(tenants)

    def resolved_snapshots(self):
        self.snapshot("east", "resolved")
        self.snapshot("west", "resolved")

    def failback(self):
        wait_for(lambda: self.caught_up("west"), "west journal confirmation")
        if not self.driver.bootstrap:
            self.marker("west", "east", "before-failback")
            wait_for(lambda: self.caught_up("west"), "failback marker confirmation")
        if self.family == "regionloss" and not self.driver.bootstrap:
            accepted, stop = threading.Event(), threading.Event()

            def probe_transfer():
                # Keep the new probe writes from invalidating the required
                # fully caught-up precondition before the operator's POST.
                accepted.wait()
                self.transfer_traffic(stop)

            with ThreadPoolExecutor(1) as observer:
                live = observer.submit(probe_transfer)
                try:
                    self.drill("failback", "west", "east", failback_accepted=accepted)
                finally:
                    stop.set()
                    accepted.set()
                    self.step("failback-traffic", live.result)
        else:
            transfer = self.geo.move("west", "east", 2, kind="failback")
            self.require(transfer["state"] == "COMPLETED" and transfer["new_epoch"] == "3", "failback did not complete")
        wait_for(lambda: self.role("east", "primary", 3) and self.role("west", "secondary", 3), "failback witnesses")
        self.marker("east", "west", "after-failback")
        self.snapshot("east", "post-failback")

    def loss(self, blackout):
        step, full = self.step, not self.driver.bootstrap
        self.dispositions = {"reapply": "reapply", "discard": "discard"}
        if self.family == "partition" and full:
            step("chains", self.chains)
            step("wan-partition", self.partition_round)
            step("partition-catchup", self.partition_catchup, "wan-partition")
        if self.serving and full:
            step("alias-cycles", lambda: self.alias_cycles("east", 5), "models")
            if self.family == "regionloss":
                step("quota-cut", self.quota_cut, "models")
        step("before-fault", self.before_fault)
        step("policy", self.policy)
        if self.training is None:
            time.sleep(15)
        self.train_until_fault()
        try:
            injected, promoted = self.takeover(blackout)
            if promoted and not blackout and full:
                drill_at = time.monotonic() + 101
                if self.serving:
                    step("second-quota-round", lambda: self.serving.quota_round(
                        self.rebalance, after_promotion=True), "partition-billing")
                time.sleep(max(0, drill_at - time.monotonic()))
                step("region-loss-drill", self.region_loss_drill)
        finally:
            step("restore", lambda: self.restore_region(blackout))
        if injected:
            step("fencing", self.fencing, "restore")
        step("heal", lambda: self.heal(blackout))
        step("rejoin", self.rejoin, "promotion", "heal")
        step("conflict-list", self.conflict_list, "rejoin")
        step("early-failback", self.early_failback, "rejoin")
        if self.steps["rejoin"] == "PASS" and full:
            next_poll = time.monotonic() + 121
            if self.rebalance and self.serving:
                step("reconciled-quota", lambda: self.quota_at_reconciliation(self.rejoined))
            time.sleep(max(0, next_poll - time.monotonic()))
        step("conflict-reread", self.conflict_reread, "rejoin")
        step("resolution", self.resolution, "conflict-reread")
        step("convergence", self.convergence, "resolution", "survivor-write")
        step("training-end", self.resumed_job, "training-start", "promotion")
        if full:
            if self.steps["resolution"] == "PASS":
                time.sleep(121)
            if self.serving and self.family != "regionloss":
                step("final-ledger", lambda: self.ledger_pair(("alpha", "beta", "delta", self.rebalance["tenant"])),
                     "rejoin")
            step("resolved-snapshots", self.resolved_snapshots, "resolution")
        step("failback", self.failback, "rejoin")
        if self.serving and self.family == "regionloss" and full:
            # The drill issues inference while writes continue. The final usage
            # snapshots have to include those requests after the ledger syncs.
            # The ledger gets 30 s after this last traffic, within the 60 s the
            # contract allows after a rejoin.
            time.sleep(30)
            step("final-ledger", lambda: self.ledger_pair(("alpha", "beta", "delta")), "rejoin")
        step("final-snapshots", self.final_snapshots)

    def record_hello(self):
        for region in REGIONS:
            peer = "west" if region == "east" else "east"
            credential = self.client.keys["replication"][peer + "_to_" + region]
            record, _ = self.client.call(region, "replication", credential, "GET", "/replication/v1/hello",
                                         name="format-hello", timeout_s=2)
            self.require(record["status"] == 200 and record["transport"] is None, "replication hello failed")
            self.sink.append("hello_reads.jsonl", {"region": region, "http_id": record["id"]})

    def switch_format(self, case_started_ns):
        west = self.names["west"]
        folder, config = self.runtime["west"]
        draw = self.phase["upgrade"]
        self.before_upgrade = self.identity(west)
        dump(folder / "next.json", config | {"geo_format_max": draw["geo_format_max"]})
        if not self.driver.bootstrap:
            scheduled_ns = case_started_ns + draw["at_s"] * 10**9
            time.sleep(max(0, (scheduled_ns - time.monotonic_ns()) / 1e9))
        self.timeline("upgrade-start", "west", {"container": self.before_upgrade, "target_format": draw["geo_format_max"]})
        with ThreadPoolExecutor(1) as pool:
            clients = pool.submit(self.serving.burst, 140) if self.serving and not self.driver.bootstrap else None
            launched_ns = time.monotonic_ns()
            os.replace(folder / "next.json", folder / "config.json")
            committed_ns = time.monotonic_ns()
            self.timeline("upgrade-command-start", "west", at_ns=launched_ns)
            self.timeline("upgrade-command-end", "west", {"target_format": draw["geo_format_max"]},
                          at_ns=committed_ns)
            self.sink.append("commands.jsonl", {"operation": "upgrade", "exit_code": 0, "start_ns": launched_ns,
                             "end_ns": committed_ns, "actuator": "docker-mount-config-rename",
                             "region": "west", "target_format": draw["geo_format_max"],
                             "stdout": self.sink.put((self.before_upgrade + "\n").encode()), "stderr": self.sink.put(b"")})
            self.step("format-change-marker", lambda: self.marker("east", "west", "during-format-change"))
            if clients:
                self.step("upgrade-traffic", clients.result)
        self.upgrade_end_ns = time.monotonic_ns()
        self.timeline("upgrade-end", "west", at_ns=self.upgrade_end_ns)

    def identity(self, container):
        return self.driver.docker("container", "inspect", container, "--format",
                                  "{{.Id}} {{.State.Pid}} {{.RestartCount}}", capture_output=True).stdout.strip()

    def negotiated(self):
        return all(self.geo.observe_state(region)[1]["replication"]["negotiated_format"]
                   == self.phase["upgrade"]["geo_format_max"] for region in REGIONS)

    def same_process(self):
        after = self.identity(self.names["west"])
        self.require(self.before_upgrade == after, "online format upgrade restarted the west platform")
        self.record("online-format-verified", region="west", after=after)

    def mixed_marker(self):
        self.mixed_body = self.marker("east", "west", "mixed-format")

    def upgrade(self, case_started_ns):
        step = self.step
        step("hello-before", self.record_hello)
        step("mixed-marker", self.mixed_marker)
        switched = step("format-switch", lambda: self.switch_format(case_started_ns))
        if switched and self.driver.bootstrap:
            step("negotiation", lambda: wait_for(self.negotiated, "upgraded format negotiation", timeout=120))
            if self.simulator:
                step("oracle", lambda: self.observe_inference("west", 4))
        elif switched:
            end_ns = max(case_started_ns + self.phase["duration_s"] * 10**9,
                         self.upgrade_end_ns + 181 * 10**9)
            time.sleep(max(0, (end_ns - time.monotonic_ns()) / 1e9))
            step("negotiation", lambda: self.require(self.negotiated(), "both regions did not negotiate the new format"))
            step("same-format-marker", lambda: self.marker("east", "west", "same-format"), "negotiation")
        step("mixed-marker-kept", lambda: self.visible("west", "mixed-format", self.mixed_body), "mixed-marker")
        step("hello-after", self.record_hello)
        step("same-process", self.same_process, "format-switch")
        if not self.driver.bootstrap:
            step("final-snapshots", self.final_snapshots)
            step("version-probes", self.version_probes)

    def job_history(self):
        def read(name):
            path = self.sink.root / (name + ".jsonl")
            return [json.loads(line) for line in path.read_text().splitlines()] if path.is_file() else []
        grouped, audit = {}, []
        http = {row["id"]: row for row in read("http")}
        state_polls = read("state_polls")
        raw_states = {}
        for poll in state_polls:
            response = http[poll["http_id"]]["response_body"]
            if response:
                state = json.loads((self.sink.root / response["path"]).read_bytes())
                if state.get("attempt_id"):
                    raw_states.setdefault(state["attempt_id"], state)
        for row in read("training-audit"):
            record = row["record"]
            if record["job_id"] != self.job:
                continue
            region, rank = row["region"], row["rank"]
            self.observed(record["rank"] == rank and row["namespaced_pid"], "rank audit provenance is incomplete")
            identity = record["attempt_id"]
            attempt = grouped.setdefault(identity, {"attempt_id": identity, "region": region,
                "start_ns": row["received_ns"], "ranks": [], "first_step": None, "restore_generation": None})
            if record["event"] == "process_start":
                attempt["ranks"].append({"rank": rank, "worker": f"{region}-worker-{rank}", "pid": row["pid"]})
                step = record.get("resumed_from_step")
                attempt["first_step"] = 0 if step is None else step + 1
                resume = raw_states.get(identity, {}).get("resumed_from")
                if resume:
                    attempt["restore_generation"] = resume["generation"]
            audit.append({"record": record, "at_ns": row["received_ns"],
                          "provenance": self.sink.put(json.dumps(row).encode())})
        return self.job_info | {"attempts": list(grouped.values()), "audit": audit, "state_polls": state_polls,
                                "checkpoints": read("checkpoints")}

    def initial_roles(self):
        wait_for(lambda: self.role("east", "primary", 1) and self.role("west", "secondary", 1), "initial roles")
        start_format = 1 if self.family == "upgrade" else 2
        wait_for(lambda: all(self.geo.observe_state(r)[1]["replication"]["negotiated_format"] == start_format
                             for r in REGIONS), "initial replication format")

    def models(self):
        self.simulator.bootstrap(self.client, "east")
        if self.driver.bootstrap:
            return
        tenants = []
        if self.family in ("steady", "regionloss", "partition"):
            tenants.append("delta")
        if self.family in ("regionloss", "partition", "recovery"):
            tenants.append("beta")
        if self.rebalance:
            tenants.append(self.rebalance["tenant"])
        for tenant in tenants:
            self.simulator.registry(self.client, "east", tenant=tenant)

    def workload(self, started):
        targets = self.alias_targets()
        with ThreadPoolExecutor(2 + len(targets)) as observer:
            watchers = {"samples": [observer.submit(self.sample)],
                        "alias-samples": [observer.submit(self.sample_alias, tenant, region)
                                          for tenant, region in targets]}
            # In the recovery case both platforms are down at times, and a scan would only meet that.
            if self.simulator and not self.driver.bootstrap and self.family != "recovery":
                watchers["pointer-scans"] = [observer.submit(self.collect_pointers)]
            try:
                steady = self.family == "steady"
                if skew := self.phase.get("skew"):
                    self.step("clock", lambda: self.clock(skew["region"], skew["offset_ms"]))
                self.step("baseline", lambda: self.writes("east", "west", 505 if steady else 210, "baseline"))
                {"steady": self.steady, "switchover": self.planned,
                 "regionloss": lambda: self.loss(True), "partition": lambda: self.loss(False),
                 "upgrade": lambda: self.upgrade(started),
                 "recovery": lambda: Recovery(self, wait_for, PEER_LINKS).run()}[self.family]()
                if self.family in ("steady", "switchover", "regionloss"):
                    target = 318 if steady and not self.driver.bootstrap else 68
                    time.sleep(max(0, target - (time.monotonic_ns() - started) / 1e9))
            finally:
                self.monitor_stop.set()
                for name, futures in watchers.items():
                    self.step(name, lambda: [future.result() for future in futures])

    def witness_grants(self):
        log = self.traces / "witness.jsonl"
        self.grants = grants_from_log(map(json.dumps, json_lines(log)))
        self.witness_log = self.sink.put(log.read_bytes())
        observed = [(g["holder"], g["epoch"], g["via"]) for g in self.grants]
        wanted = [("east", "1", "acquire")]
        if self.family == "switchover":
            wanted += [("west", "2", "transfer")]
            if not self.driver.bootstrap:
                wanted += [("east", "3", "transfer")]
        if self.family in ("regionloss", "partition"):
            wanted += [("west", "2", "acquire"), ("east", "3", "transfer")]
        if self.family == "recovery":    # the time that a killed platform needs decides how many epochs there are
            wanted += observed[1:]
        # A transfer that did not happen is judged by the step that asked for it.
        self.require(observed and observed == wanted[:len(observed)],
                     f"unexpected independent witness grants: {observed}")
        self.record("witness-grants", grants=self.grants)

    def otlp_exports(self):
        for region in REGIONS:
            collector = self.traces / (region + "-otlp") / "otlp"
            exported = collector / "otlp.jsonl"
            if exported.is_file():
                for row in json_lines(exported):
                    row["body"] = self.sink.put((collector / row["body"]["path"]).read_bytes())
                    self.sink.append("otlp_exports.jsonl", row)

    def record_job(self):
        self.jobs = [self.job_history()]

    def retention(self):
        for region in REGIONS:
            self.client.snapshot(region, "retention", {}, {}, [("alpha", self.job)], {})

    def run(self):
        started = time.monotonic_ns()
        if self.step("roles", self.initial_roles, "ready"):
            if self.simulator:
                self.step("models", self.models)
            if self.training:
                self.step("dataset", lambda: self.training.upload_dataset(self.client, "east"))
            self.step("fixture-sync", lambda: wait_for(
                lambda: self.caught_up("east"), "both regions have the fixture journal", timeout=90))
            started = time.monotonic_ns()
            self.workload(started)
        self.step("witness-grants", self.witness_grants)
        self.step("otlp", self.otlp_exports)
        if self.simulator and not self.driver.bootstrap:
            self.step("device-log", lambda: self.simulator.seal(self.sink))
        ended = time.monotonic_ns()
        inventory_data = self.client.inventory
        for region in REGIONS:
            inventory_data["regions"][region]["workers"] = [
                {"name": f"{region}-worker-{rank}", "role": "training"} for rank in (0, 1)]
        inventory = self.sink.put(json.dumps(inventory_data).encode())
        if self.job:
            if self.family in ("switchover", "regionloss"):
                self.step("retention", self.retention, "training-end")
            self.step("job-history", self.record_job)
        dump(self.sink.root / "case-index.json", {"family": self.family, "seed": self.seed,
             "started_ns": started, "ended_ns": ended, "phase_draw": self.phase,
             "witness": {"grants": self.grants, "log": self.witness_log},
             "inventory": inventory, "jobs": self.jobs})
        return {"family": self.family, "seed": self.seed, "phase_draw": self.phase, "started_ns": started,
                "ended_ns": ended, "witness_grants": self.grants, "status": "OBSERVED",
                "diagnostics": self.diagnostics}


def persist_case(raw, archive_path, case_id):
    """Retain the complete independent capture and compact candidate diagnostics."""
    policy = {
        "kept": ["observations", "service-evidence", "reduction", "configs", "training logs",
                 "regional journal databases", "device event streams", "generated fixture manifests"],
        "scratch_excluded": ["resident device weights", "generated weight file copies",
                             "private journal blob cache", "rank-local corpus payload and resume tensors"],
    }
    dump(raw / "archive-policy.json", policy)

    def filter_entry(entry):
        parts = Path(entry.name).parts[1:]
        if not parts:
            return entry
        if parts[0].endswith("-device-data"):
            return None
        if len(parts) >= 2 and parts[0].endswith("-journal") and parts[1] == "blobs":
            return None
        if (len(parts) >= 4 and parts[:2] == ("device-private", "weights")
                and parts[-1].endswith(".bin")):
            return None
        if len(parts) >= 4 and parts[0] == "tr":
            if parts[2] == "dataset" and parts[-1] in ("train.bin", "eval.bin", "tokenizer.json"):
                return None
            if parts[2:4] == ("work", "resume") and parts[-1].endswith(".safetensors"):
                return None
        return entry

    with tarfile.open(archive_path, "x:gz", compresslevel=3) as archive:
        archive.add(raw, arcname=case_id, filter=filter_entry)


def remove_scratch(raw):
    """Workers must expose a read-only corpus. Restore owner access after archiving."""
    try:
        shutil.rmtree(raw)
    except PermissionError:
        # Candidate-controlled trees may contain symlinks or hard-linked files.
        # Only touch directory descriptors inside the private scratch tree.
        for _, _, _, fd in os.fwalk(raw, follow_symlinks=False):
            if not os.fstat(fd).st_mode & 0o200:
                os.fchmod(fd, 0o700)
        shutil.rmtree(raw)


def collect_draw(driver, out, draw):
    family, seed = draw
    name = f"{family}-{seed}"
    raw = out / (name + "-raw")
    archive = out / (name + ".tar.gz")
    try:
        for attempt in (1, 2):
            raw.mkdir(mode=0o700)
            try:
                row = driver.execute_case(family, seed, raw)
            except Exception as error:
                if attempt == 1 and isinstance(error, SetupFailed):
                    remove_scratch(raw)
                    continue
                (raw / "error.log").write_text(traceback.format_exc())
                row = {"family": family, "seed": seed, "status": "INCONCLUSIVE", "detail": str(error)}
            break
        persist_case(raw, archive, name)
        digest = hashlib.sha256()
        with archive.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
    except Exception as error:
        # Never publish predicates without an intact archive. Preserve the raw
        # capture for diagnosis and allow other independent draws to finish.
        log = out / (name + "-archive-error.log")
        log.write_text(traceback.format_exc())
        return {"family": family, "seed": seed, "case_id": name, "status": "INCONCLUSIVE",
                "detail": str(error), "evidence": log.name}
    row.update(case_id=name, evidence=archive.name, archive_sha256=digest.hexdigest())
    if draw in driver.scope_failures:
        # A later exception may have prevented the native reducer from running.
        # Do not supply evidence for any other predicate in that case.
        checks = row.setdefault("checks", {})
        checks["X5-SEC-002"] = {"status": "FAIL", "detail": driver.scope_failures[draw]}
    try:
        remove_scratch(raw)
    except OSError as error:
        row["cleanup_error"] = str(error)
    print(json.dumps({k: v for k, v in row.items() if k != "witness_grants"}), flush=True)
    return row


def interleaved_results(pool, execute, draws):
    """Stagger independent workloads by seed, returning the original family-major order."""
    by_seed = {}
    for draw in draws:
        by_seed.setdefault(draw[1], []).append(draw)
    pending = {draw: pool.submit(execute, draw) for group in by_seed.values() for draw in group}
    for draw in draws:
        yield pending[draw].result()


def unobserved(draws, detail, evidence, checks=None):
    return [{"family": family, "seed": seed, "case_id": f"{family}-{seed}", "status": "INCONCLUSIVE",
             "detail": detail, "evidence": evidence, "checks": dict(checks or {})} for family, seed in draws]


def regional_check(check, seeds, observations):
    identity = check["id"]
    cases = {(row["family"], row["seed"]): row for row in observations}
    checks, missing = [], []
    for case in check.get("cases", []):
        for seed in seeds:
            row = cases.get((case, seed), {"evidence": "case-summary.json"})
            verdict = row.get("checks", {}).get(identity)
            if verdict is None or verdict["status"] not in ("PASS", "FAIL"):
                missing.append((case, seed))
            verdict = verdict or {"status": "INCONCLUSIVE", "detail": row.get("detail") or "missing predicate evidence"}
            checks.append({**verdict, "seed": seed, "family": case, "evidence": row["evidence"]})
    states = [item["status"] for item in checks]
    status = "FAIL" if "FAIL" in states else "INCONCLUSIVE" if missing else "PASS"
    result = {"id": identity, "gate": check["gate"], "status": status, "detail": checks}
    if missing:
        result["missing_draws"] = sorted(missing)
    return result


def verified_scope_failure(observations, failures):
    if any("cleanup_error" in row for row in observations):
        return None
    for row in observations:
        draw = row["family"], row["seed"]
        if (draw in failures and row.get("archive_sha256")
                and row.get("checks", {}).get("X5-SEC-002", {}).get("status") == "FAIL"):
            return {"check": "X5-SEC-002", "reason": failures[draw], "evidence": [row["evidence"]]}


def assemble_reference(target):
    """Create the bundled reference in target: the starting tree with the reference solution applied."""
    shutil.copytree(TASK_DIR / "environment/app", target, symlinks=True)
    subprocess.run([str(TASK_DIR / "solution/solve.sh"), str(target)], check=True)


def tree_problem(root):
    """The first link that leaves the tree or dangles, or special file."""
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if IGNORED_SOURCE_PARTS.intersection(relative.parts):
            continue
        if path.is_symlink() and (os.path.isabs(os.readlink(path)) or not path.resolve().is_relative_to(root.resolve())):
            return f"symbolic link leaves the submission tree: {relative}"
        if not (path.is_dir() or path.is_file()):
            return f"dangling link or special file in the submission tree: {relative}"
    return None


def case_concurrency(args):
    """Keep the submission's resource ceiling for the whole pair, including reference retries."""
    free = shutil.disk_usage(args.out).free
    cpus = len(os.sched_getaffinity(0))
    disk_ceiling = 3 if free >= 60 * 1024**3 else 2 if free >= 30 * 1024**3 else 1
    ceiling = 2 if args.regional_only else 1 if args.bootstrap else disk_ceiling
    capacity = min(ceiling, max(1, cpus // 12))
    selected = capacity
    side = os.environ.get("ICB_PAIR_SIDE")
    if side:
        shared = Path(os.environ["ICB_PAIR_DIR"]) / "x5-concurrency.json"
        if side == "submission":
            with shared.open("x") as out:
                json.dump(selected, out)
        elif side == "reference":
            selected = json.loads(shared.read_text())
        else:
            raise RuntimeError("unknown pair side")
    dump(args.out / "case-limits.json", {"free_bytes": free, "cpus": cpus, "capacity": capacity,
                                        "concurrency": selected})
    if type(selected) is not int or not 1 <= selected <= capacity:
        raise Unprepared(f"cannot reproduce the pair's concurrency of {selected} with capacity {capacity}")
    return selected


def grade(driver, args, draws, local, observations, evidence):
    """Collect every verdict. The containers are extended in place, so what is saved survives an early end."""
    if args.submission is None:
        assemble_reference(driver.submission)
    elif problem := tree_problem(driver.submission):
        (args.out / "submission-tree.log").write_text(problem + "\n")
        evidence.append("submission-tree.log")
        local.update(local_rows(args.out / "native-local/grade", problem))
        local["X5-BLD-001"] = {"id": "X5-BLD-001", "status": "FAIL", "detail": problem}
        observations += unobserved(draws, problem, "submission-tree.log")
        return
    problem = driver.build()
    evidence.append("platform-build.log")
    if not args.regional_only:
        local.update(driver.native_local())
        evidence.append("native-local.json")
    if problem:
        observations += unobserved(draws, problem, "platform-build.log",
                                   {"X5-DEP-001": {"status": "FAIL", "detail": problem}})
        return

    def execute(draw):
        started = time.monotonic_ns()
        row = collect_draw(driver, args.out, draw)
        row.update(worker_start_ns=started, worker_end_ns=time.monotonic_ns())
        observations.append(row)
        evidence.append(row["evidence"])

    try:
        concurrency = case_concurrency(args)
    finally:
        if (args.out / "case-limits.json").is_file():
            evidence.append("case-limits.json")
    pool = ThreadPoolExecutor(concurrency)
    try:
        for _ in interleaved_results(pool, execute, draws):
            pass
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    intervals = [(row["worker_start_ns"], row["worker_end_ns"]) for row in observations]
    limits = args.out / "case-limits.json"
    peak = max((sum(a <= start < b for a, b in intervals) for start, _ in intervals), default=0)
    dump(limits, json.loads(limits.read_text()) | {"peak_concurrent_cases": peak})


def report(args, profile, driver, local, observations, evidence):
    dump(args.out / "case-summary.json", observations)
    evidence.append("case-summary.json")
    rows = []
    for check in DEFINITIONS:
        identity, gate = check["id"], check["gate"]
        if check["kind"] == "local":
            row = local.get(identity, {"status": "INCONCLUSIVE", "detail": "the local evaluator did not finish"})
            rows.append({"id": identity, "gate": gate, "status": row["status"],
                         "detail": row.get("seeds") or row.get("detail"), "evidence": "native-local.json"})
        else:
            rows.append(regional_check(check, profile["seeds"], observations))
    add_scripts(rows, driver.scripts)
    gates = [row["status"] for row in rows if row["gate"]]
    status = "FAIL" if "FAIL" in gates else "PASS" if set(gates) == {"PASS"} else "INCONCLUSIVE"
    from x5_performance import collect_metrics
    policy = json.loads((HERE / "performance.json").read_text())
    decided = status != "INCONCLUSIVE"
    result = {"task": profile["task"], "profile": profile["profile"],
              "seeds": profile["seeds"], "checks": rows, "status": status,
              "performance_metrics": collect_metrics(rows, DEFINITIONS, policy),
              "performance_diagnostics": {
                  "platform_build": driver.platform_build,
                  "traffic": [{"family": r["family"], "seed": r["seed"], **r["diagnostics"]}
                              for r in observations if r.get("diagnostics")]},
              "complete": "INCONCLUSIVE" not in gates, "score_valid": decided,
              "success": status == "PASS" if decided else None, "evidence": list(dict.fromkeys(evidence))}
    if not decided and args.submission is not None and not args.bootstrap:
        failure = verified_scope_failure(observations, driver.scope_failures)
        if failure:
            result["verified_failure"] = failure
    dump(args.out / "result.json", result)
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--bootstrap", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--regional-only", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--family", action="append", choices=FAMILIES, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if (args.regional_only or args.family) and not args.bootstrap:
        parser.error("--regional-only and --family require --bootstrap")
    args.out = args.out.resolve()
    if args.out.exists() and any(args.out.iterdir()):
        parser.error("--out must be new or empty")
    args.out.mkdir(mode=0o700, parents=True, exist_ok=True)
    base = os.environ.get("CB_X5_BASE", DEFAULT_BASE)
    # Without --submission the bundled reference is graded. It is assembled below --out: the containers of a
    # case mount the submission from the host, and the task directory itself has to stay unchanged during a run.
    submission = (args.submission or args.out / "reference").resolve()
    driver = Driver(base, args.out, submission, args.repo, args.bootstrap)
    profile = json.loads((HERE / "profile.json").read_text())
    families = tuple(dict.fromkeys(args.family)) if args.family else FAMILIES
    draws = [(family, seed) for family in families for seed in
             (profile["seeds"][:1] if args.bootstrap else profile["seeds"])]
    try:
        driver.preflight()
    except Unprepared as error:
        print(f"X5 cannot be graded on this host: {error}", flush=True)
        return 3
    local, observations, evidence = {}, [], ["runtime.json"]

    def stop(*_):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise Stopped

    signal.signal(signal.SIGTERM, stop)
    stopped = None
    try:
        grade(driver, args, draws, local, observations, evidence)
    except Stopped:
        stopped = "the time limit of the run ended before this case"
    except Exception:
        (args.out / "driver-error.log").write_text(traceback.format_exc())
        evidence.append("driver-error.log")
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    observations, evidence = list(observations), list(evidence)
    seen = {(row["family"], row["seed"]) for row in observations}
    observations += unobserved([draw for draw in draws if draw not in seen],
                               stopped or "the driver ended before this case, see driver-error.log",
                               "runtime.json" if stopped else "driver-error.log")
    observations.sort(key=lambda row: draws.index((row["family"], row["seed"])))
    code = report(args, profile, driver, local, observations, evidence)
    if stopped:
        # Cases that still run hold threads. The supervisor removes their containers by label.
        os._exit(code)
    try:
        driver.docker("image", "rm", driver.image, capture_output=True, check=False)
    except (OSError, subprocess.SubprocessError) as error:
        print(f"image cleanup: {error}", file=sys.stderr)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
