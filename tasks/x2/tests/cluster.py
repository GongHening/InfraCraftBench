"""Private Docker topology and evaluator-owned facilities for one seeded Quarry case."""
import contextlib
import hashlib
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import tempfile
import time

from blobstore import Facility
from common import Incomplete, canonical_json, require, sha_file
from oracle_bridge import OracleBridge
from recording import Journal, Recorder
from telemetry import Collector


PART = "org.infracraftbench.run"
ROLE = "org.infracraftbench.role"
WORKER = "org.infracraftbench.x2.worker"
BASE = "sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1"
WORKERS = tuple(f"w{i}" for i in range(1, 7))
SIMACCEL_FILES = ("daemon/bin/simaccel-daemon", "daemon/bin/simaccel-control", "core/build/libsimaccel_core.so",
                  "simtok/build/libsimtok.so", "simtok/vocab/simtok-v0.merges")
SIMACCEL_SOURCES = Path(__file__).resolve().parents[3] / "shared/simaccel"


def docker(*args, check=True, timeout=180):
    return subprocess.run([*shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker")),
                           *map(str, args)], capture_output=True, check=check, timeout=timeout)


def write_json(path, data):
    path.write_bytes(canonical_json(data) + b"\n")


def mount(source, destination, writable=False):
    return f"type=bind,src={source},dst={destination}" + ("" if writable else ",readonly")


def small_model(root):
    """The real 0.3 device validates the catalog and all surrogate weight bytes."""
    directory = root / "models" / "sim-3b-v1"
    directory.mkdir(parents=True)
    records = []
    for i in range(12):
        path = directory / f"weights-{i:04d}.bin"
        with path.open("wb") as stream:
            stream.write(hashlib.sha256(f"quarry-fixture-v1:{i}".encode()).digest())
            stream.truncate(64 << 20)
        records.append(dict(name=path.name, bytes=path.stat().st_size, sha256=sha_file(path)))
    manifest = canonical_json(dict(release=directory.name, kind="model", base=None, files=records,
                                   total_bytes=sum(row["bytes"] for row in records)))
    (directory / "MANIFEST.json").write_bytes(manifest)
    (root / "manifests.jsonl").write_bytes(manifest + b"\n")


def roles():
    for shard in range(4):
        for replica in range(2):
            yield f"shard-{shard}-{replica}", "shard", WORKERS[(shard + 2 * replica) % 6], shard, ".370", "1300m"
    yield "ingest", "ingest", "w3", None, ".900", "1400m"
    yield "gateway-0", "gateway", "w1", None, ".450", "384m"
    yield "gateway-1", "gateway", "w2", None, ".450", "384m"
    for worker in ("w5", "w6"):
        yield f"generator-{worker}", "generator", worker, None, ".700", "900m"


class Cluster:
    def __init__(self, path, sim, run_id, config, seed, image_prefix=None):
        self.path, self.sim, self.run_id = path, sim, run_id
        self.config, self.seed = config, seed
        self.image_prefix = image_prefix or f"infracraft-x2-{run_id.lower()}"
        self.network = f"{run_id}-s{seed}"
        self.names = {}
        self.versions = {}
        self.endpoints = {}
        self.facility = None
        self.oracle = None
        self.recorder = None
        self.cleanup = contextlib.ExitStack()
        self.plan = dict((item[0], item) for item in roles())
        self.path.mkdir(mode=0o700)
        self.lifecycle = Journal(self.path / "lifecycle.jsonl")
        self.cleanup.callback(self.lifecycle.close)
        self.credentials = {key: secrets.token_urlsafe(24) for key in ("internal", "blobstore", "operator", "health")}
        self.credentials["tenants"] = {tenant: secrets.token_urlsafe(24) for tenant in config["tenants"]}
        self.control = Path(self.cleanup.enter_context(tempfile.TemporaryDirectory(prefix="q2-", dir=os.environ.get("CB_X2_SCRATCH"))))
        self.models = self.control / "models"
        small_model(self.models)

    def dc(self, *args, check=True, timeout=180):
        return self.command(*args, check=check, timeout=timeout).stdout

    def command(self, *args, check=True, timeout=180):
        started = time.monotonic_ns()
        try:
            result = docker(*args, check=False, timeout=timeout)
            self.lifecycle.write(dict(argv=list(map(str, args)), start_ns=started, end_ns=time.monotonic_ns(),
                                      exit_code=result.returncode, stdout=result.stdout.decode(errors="replace"),
                                      stderr=result.stderr.decode(errors="replace")))
            if check:
                result.check_returncode()
            return result
        except subprocess.TimeoutExpired:
            self.lifecycle.write(dict(argv=list(map(str, args)), start_ns=started, end_ns=time.monotonic_ns(),
                                      timeout=timeout))
            raise

    def inspect(self, name):
        return json.loads(self.dc("inspect", name))[0]

    def closed(self, name, *, force=False):
        if force:
            self.dc("rm", "-f", name, check=False)
        else:
            self.dc("stop", "--time", "3", name, check=False)
            self.dc("rm", name, check=False)

    def save_logs(self, role, name):
        result = docker("logs", name, check=False)
        with (self.path / f"{role}.log").open("ab") as stream:
            stream.write(result.stdout + result.stderr)

    def launch(self, name, role, image, *, extra=(), command=(), worker=None, network=True, alias=None):
        flags = ["run", "-d", "--name", name, "--label", f"{PART}={self.run_id}",
                 "--label", f"{ROLE}={role}", "--network", self.network if network else "none",
                 "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--pids-limit", "384"]
        if worker:
            flags += ["--label", f"{WORKER}={worker}"]
        if alias:
            flags += ["--network-alias", alias]
        self.cleanup.callback(self.closed, name, force=True)
        self.dc(*flags, *extra, image, *command)

    def start_device(self, worker, salt_name, proof, cpu, verify_cpu):
        name = f"{self.network}-device-{worker}"
        work = self.control / worker
        for directory in ("public", "weights"):
            (work / directory).mkdir(parents=True, mode=0o755)
        (work / "weights").chmod(0o777)
        (work / "weights" / "sim-3b-v1").mkdir()
        (work / "weights" / "sim-3b-v1").chmod(0o777)
        events = self.path / f"device-{worker}"
        events.mkdir(mode=0o755)
        self.launch(name, f"device-{worker}", BASE, network=False, worker=worker,
                    extra=["--mount", mount(self.sim, "/sim"), "--mount", mount(work, "/device", True),
                           "--mount", mount(events, "/events", True), "--mount", mount(self.models, "/models"),
                           "--mount", mount(salt_name, "/salt"), "--mount", mount(proof, "/proof"),
                           "--user", f"{os.getuid()}:{os.getgid()}"],
                    command=["sh", "-ec", 'exec 3</salt; exec "$@"', "--",
                             "/sim/daemon/bin/simaccel-daemon", "--salt-fd", "3",
                             "--socket", "/device/public/simaccel-0.sock", "--admin-socket", "/device/admin.sock",
                             "--device-index", "0", "--hbm-bytes", str(24 << 30), "--block-tokens", "16",
                             "--canary-expect-file", "/proof", "--vocab", "/sim/simtok/vocab/simtok-v0.merges",
                             "--event-dir", "/events", "--node-data", "/var/lib/idd/weights=/device/weights",
                             "--weights-manifest", "/models/manifests.jsonl",
                             "--cpuset", str(cpu), "--verify-cpuset", str(verify_cpu)])
        self.cleanup.callback(self.save_logs, f"device-{worker}", name)
        limit = time.monotonic() + 25
        while not (work / "public/simaccel-0.sock").exists():
            if time.monotonic() > limit or not self.inspect(name)["State"]["Running"]:
                raise RuntimeError(f"device {worker} failed to become ready")
            time.sleep(.2)
        (work / "public/simaccel-0.sock").chmod(0o666)

    def __enter__(self):
        try:
            return self.open()
        except BaseException:
            self.cleanup.close()
            raise

    def open(self):
        self.dc("network", "create", "--internal", "--label", f"{PART}={self.run_id}", self.network)
        self.cleanup.callback(self.dc, "network", "rm", self.network, check=False)
        network = json.loads(self.dc("network", "inspect", self.network))[0]
        address = network["IPAM"]["Config"][0]["Gateway"]
        self.facility = Facility(self.path / "blob", "run", "models", self.models / "models",
                                 self.credentials["blobstore"], (address, 0)).start()
        self.cleanup.callback(self.facility.stop)
        self.telemetry = Collector(address, self.path)
        self.cleanup.callback(self.telemetry.stop)
        self.settings = self.control / "settings.json"
        write_json(self.settings, {"config": self.config, "credentials": self.credentials,
                                  "blobstore": {"endpoint": f"http://{address}:{self.facility.http.server_port}",
                                                "bucket": "run", "models_bucket": "models"},
                                  "otlp_endpoint": self.telemetry.address,
                                  "writer": "ingest:7070",
                                  "placement": {name:spec[2] for name,spec in self.plan.items()},
                                  "services": [name+":7070" for name in self.plan],"metrics_primary":"gateway-0",
                                  "shards": [[f"shard-{i}-{j}:7070" for j in range(2)] for i in range(4)],
                                  "generators": ["generator-w5:7070", "generator-w6:7070"]})
        self.settings.chmod(0o444)
        salt, proof = self.control / "salt", self.control / "proof"
        fd = os.open(salt, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o400)
        with os.fdopen(fd, "wb") as stream:
            stream.write(secrets.token_bytes(16))
        # A simulator directory that `prepare` built is the whole SimAccel tree. The Docker Hub release
        # unpacks the built artifacts only; the oracle package and the tokenizer sources are then the
        # checkout's, which the artifacts were built from (CB_X2_SOURCE_REVISION).
        sources = self.sim if (self.sim / "oracle/simaccel_oracle/oracle.py").is_file() else SIMACCEL_SOURCES
        self.oracle = OracleBridge(sources, self.sim / "core/build/libsimaccel_core.so",
                                   self.sim / "simtok/build/libsimtok.so", salt)
        self.cleanup.callback(self.oracle.close)
        from simaccel_oracle.canary import canary, to_json
        proof.write_text(to_json(canary(salt.read_bytes())))
        cpus = sorted(os.sched_getaffinity(0))
        self.start_device("w5", salt, proof, cpus[-4], cpus[-3])
        self.start_device("w6", salt, proof, cpus[-2], cpus[-1])
        started = time.monotonic_ns()
        self.unready_roles = self.bring_up(self.plan)
        self.deploy_s = (time.monotonic_ns() - started) / 1e9
        require(not {"gateway-0", "gateway-1"} <= self.unready_roles.keys(), f"no gateway became ready: {self.unready_roles}")
        self.recorder = Recorder(self.path, self.endpoints, self.credentials, self.seed)
        self.cleanup.callback(self.recorder.stop)
        bound = {
            "blobstore":self.facility.http.server_address,
            "otlp":self.telemetry.http.server_address,
            "recording-proxy":self.recorder.http.server_address,
        }
        write_json(self.path/"facility-listeners.json", [
            {"role":role,"container":self.run_id+"-collector","address":address,"observed_ns":time.monotonic_ns()}
            for role,address in bound.items()
        ])
        return self

    def start_role(self, name, version, *, pending=False):
        _, role, worker, shard, cpu, memory = self.plan[name]
        key = f"{self.network}-{name}"
        if pending:
            key += f"-roll-{version}-{secrets.token_hex(4)}"
        flags = ["--mount", mount(self.settings, "/etc/quarry/settings.json"), "--cpus", cpu, "--memory", memory,
                 "--memory-swap", memory, "--read-only", "--tmpfs", "/tmp:rw,noexec,nosuid,size=32m",
                 "--env", f"QUARRY_ROLE={role}", "--env", f"QUARRY_POD={name}", "--user", "1000:1000"]
        if shard is not None:
            flags += ["--env", f"QUARRY_SHARD={shard}"]
        if role == "generator":
            flags += ["--mount", mount(self.control / worker / "public", "/run/idd"),
                      "--mount", mount(self.control / worker / "weights", "/var/lib/idd/weights", True)]
        self.names[name], self.versions[name] = key, version
        self.launch(key,name,f"{self.image_prefix}:v{version}",extra=flags,worker=worker,
                    alias=None if pending else name)
        self.cleanup.callback(self.save_logs, name, key)
        if role == "gateway" and not pending:
            self.refresh_endpoints()

    def refresh_endpoints(self):
        addresses = [self.address(name) for name in sorted(self.names) if name.startswith("gateway")]
        self.endpoints.update({kind: addresses for kind in ("gateway", "admin", "health", "metrics")})

    def address(self, name):
        found = json.loads(self.command("inspect", self.names[name], check=False).stdout or b"[]")
        ip = found and found[0]["NetworkSettings"]["Networks"].get(self.network, {}).get("IPAddress")
        # A missing, stopped or disconnected instance has no address. Requests to port 1 are refused at once.
        return ip + ":7070" if ip else "127.0.0.1:1"

    def bring_up(self, roles):
        """Start the roles and return the reason for each one that does not become ready."""
        problems = {}
        for role in roles:
            try:
                self.start_role(role, 1)
            except subprocess.SubprocessError as exc:
                problems[role] = f"container did not start: {exc}"
        for role in roles:
            if role not in problems:
                try:
                    self.ready([role])
                except Incomplete as exc:
                    problems[role] = str(exc)
        return problems

    def heal(self):
        """Bring back every instance that the previous phase left absent, stopped, paused or disconnected."""
        found = json.loads(self.command("inspect", *self.names.values(), check=False).stdout or b"[]")
        found = {info["Name"].lstrip("/"): info for info in found}
        changed = []
        for role in self.plan:
            name = self.names.get(role)
            info = found.get(name)
            if info is None:
                self.bring_up([role])
                continue
            steps = []
            if info["State"]["Paused"]:
                steps.append(("unpause", name))
            if self.network not in info["NetworkSettings"]["Networks"]:
                steps.append(("network", "connect", "--alias", role, self.network, name))
            if not info["State"]["Running"]:
                steps.append(("start", name))
            for step in steps:
                self.dc(*step, check=False)
            if steps:
                changed.append(role)
        if changed:
            self.refresh_endpoints()
        for role in changed:
            with contextlib.suppress(Incomplete):
                self.ready([role])

    def ready(self, roles=None):
        names = roles or tuple(self.names)
        for name in names:
            address = self.address(name)
            limit = time.monotonic() + 30
            while True:
                # Record HTTP errors as responses. Never forward a health token
                # to a redirect target, or persist the request headers.
                probe = dict(probe="readyz", role=name, address=address, start_ns=time.monotonic_ns())
                conn = HTTPConnection(address, timeout=1)
                try:
                    conn.request("GET", "/readyz", headers={"Authorization":"Bearer " + self.credentials["health"]})
                    with conn.getresponse() as response:
                        probe["status"] = response.status
                except (OSError, HTTPException) as exc:
                    probe["transport_error"] = type(exc).__name__
                finally:
                    conn.close()
                probe["end_ns"] = time.monotonic_ns()
                if probe.get("status") == 200:
                    self.lifecycle.write(probe)
                    break
                state = self.inspect(self.names[name])["State"]
                if not state["Running"] or time.monotonic() >= limit:
                    reason = "container exited" if not state["Running"] else "readiness watchdog expired"
                    probe.update(reason=reason, exit_code=state.get("ExitCode"), oom=state.get("OOMKilled"))
                    self.lifecycle.write(probe)
                    last = probe.get("status", probe.get("transport_error"))
                    raise Incomplete(f"{name} {reason}, last /readyz={last}, exit={probe['exit_code']}, "
                                     f"oom={probe['oom']}, see lifecycle.jsonl")
                self.lifecycle.write(probe)
                time.sleep(.15)

    def restart(self, names, version=None, *, kill=True):
        names = tuple(names)
        for role in names:
            key = self.names[role]
            if version is not None:
                self.roll(role,version)
                continue
            if kill:
                self.dc("kill","--signal","KILL",key,check=False)
            self.save_logs(role,key)
            self.dc("restart","--time","3",key)
        self.refresh_endpoints()
        self.ready(names)

    def roll(self, role, version):
        previous = self.names[role]
        old_version = self.versions[role]
        try:
            self.start_role(role,version,pending=True)
            replacement = self.names[role]
            self.ready([role])
            if not role.startswith("gateway"):
                # The old service still owns its DNS alias while the replacement becomes ready.
                self.dc("network","disconnect",self.network,replacement)
                self.dc("network","connect","--alias",role,self.network,replacement)
                self.ready([role])
            self.refresh_endpoints()
        except BaseException:
            replacement = self.names[role]
            self.names[role],self.versions[role] = previous,old_version
            self.closed(replacement,force=True)
            self.refresh_endpoints()
            raise
        self.save_logs(role,previous)
        self.closed(previous)

    def snapshot(self):
        data = {role: self.inspect(name) for role, name in self.names.items()}
        write_json(self.path / f"snapshot-{time.monotonic_ns()}.json", data)
        return data

    def __exit__(self, *exc):
        return self.cleanup.__exit__(*exc)
