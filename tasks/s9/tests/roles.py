"""Dedicated role networks, containers, read-only artifacts and isolated stores."""
from concurrent.futures import ThreadPoolExecutor
import errno
import ipaddress
import json
import os
from pathlib import Path
import shlex
import socket
import subprocess
import time

from cluster import Proxy, Webhook, as_object, sample_get
from proxies import ProxyHandler, WebhookHandler
from cache import PowerCache, unmount
from http.server import ThreadingHTTPServer
import threading

DOCKER = shlex.split(os.environ.get("CB_DOCKER", "docker"))
RUN = os.environ["CB_SINGLE_HOST_RUN"]
LABEL = "org.infracraftbench.run=" + RUN
IMAGE = os.environ.get("CB_S9_IMAGE", "infracraftbench-build:dev")
UID = f"{os.getuid()}:{os.getgid()}"
ROLES = ("origin", "controller", *(f"n{i:02}" for i in range(1, 25)))
CORES, RAM = 1.0, 1536 * 1024**2
# Cache is bounded by the mount's tmpfs size, not only the submitted daemon.
CACHE = 1024**3


class SubmissionFailure(RuntimeError):
    """The submission broke off a trial. The checks that miss evidence because of it fail."""


def docker(*args):
    result = subprocess.run(DOCKER + list(args), text=True, errors="replace", capture_output=True, timeout=80)
    if result.returncode:
        raise RuntimeError(f"Docker {' '.join(args[:3])} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def bind(local, guest, read_only=True):
    return f"type=bind,src={local},dst={guest}" + (",readonly" if read_only else "")


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def server(address, handler, **properties):
    listener = ThreadingHTTPServer((address, 0), handler)
    for name, value in properties.items():
        setattr(listener, name, value)
    threading.Thread(target=listener.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    return listener


class RoleProxy(Proxy):
    def listen(self, src, address):
        listener = server(address, ProxyHandler, proxy=self, src=src)
        self.servers.append(listener)
        return f"http://{address}:{listener.server_address[1]}"


class RoleWebhook(Webhook):
    def __init__(self, clock, address):
        self.clock = clock
        self.lock = threading.Lock()
        self.records = []
        self.failed_once = False
        handler = type("RoleWebhookHandler", (WebhookHandler,), {"collector": self})
        self.server = server(address, handler)
        self.url = f"http://{address}:{self.server.server_address[1]}/events"


def cpu_ids(text):
    cpus = set()
    for part in text.strip().split(","):
        low, _, high = part.partition("-")
        cpus.update(range(int(low), int(high or low) + 1))
    return cpus


def split_cpus():
    """The calibration CPU, its physical core and the CPUs left for the workload."""
    cpus = os.sched_getaffinity(0)
    calibration = max(cpus)
    siblings = Path(f"/sys/devices/system/cpu/cpu{calibration}/topology/thread_siblings_list")
    reserved = cpu_ids(siblings.read_text()) & cpus
    if not cpus - reserved:
        raise RuntimeError("no workload CPUs after reserving the calibration core")
    return calibration, reserved, cpus - reserved


def free_subnets():
    """One free /28 per role in the reserved range, judged by Docker's existing IPAM allocations."""
    reserved = ipaddress.ip_network("198.18.0.0/15")
    prefix = len(ROLES) * 16
    # This run is assumed to be the only one that creates Docker networks on the host while it lasts.
    existing = json.loads(docker("network", "inspect", *docker("network", "ls", "-q").split()))
    used = [ipaddress.ip_network(item["Subnet"]) for n in existing
            for item in (n["IPAM"].get("Config") or []) if item.get("Subnet") and ":" not in item["Subnet"]]
    for base in range(0, reserved.num_addresses, prefix):
        block = [ipaddress.ip_network((reserved.network_address + base + i * 16, 28)) for i in range(len(ROLES))]
        if not any(subnet.overlaps(u) for subnet in block for u in used):
            return block
    raise RuntimeError("no available isolated S9 bridge subnet block")


class Platform:
    """One disjoint internal bridge per role. Host proxies terminate all peer links."""

    def __init__(self, out, built, idfs):
        self.out, self.built, self.idfs = out, built, idfs
        self.networks = {}
        self.addrs = {}
        self.audit = out / "docker.jsonl"
        self.lock = threading.Lock()
        self.original_cpus = os.sched_getaffinity(0)
        self.calibration_cpu, self.reserved, self.workload = split_cpus()
        self.workload_string = ",".join(map(str, sorted(self.workload)))

    def record(self, row):
        with self.lock, self.audit.open("a") as out:
            out.write(json.dumps(row) + "\n")

    def __enter__(self):
        os.sched_setaffinity(0, self.workload)
        self.record({"calibration_cpu": self.calibration_cpu, "reserved_core": sorted(self.reserved),
                     "workload_cpus": sorted(self.workload)})
        for attempt in range(3):
            try:
                self.connect()
                return self
            except Exception:
                try:
                    self.clean()
                finally:
                    if attempt == 2:
                        os.sched_setaffinity(0, self.original_cpus)
                        raise

    def connect(self):
        for role, subnet in zip(ROLES, free_subnets()):
            name = f"{RUN}-s9-{role}"
            cid = docker("network", "create", "--internal", "--subnet", str(subnet), "--label", LABEL, name)
            self.networks[role] = name
            inspection = json.loads(docker("network", "inspect", cid))[0]
            gateway = inspection["IPAM"]["Config"][0]["Gateway"]
            self.addrs[role] = gateway
            self.record({"role": role, "network": cid, "gateway": gateway,
                         "internal": inspection["Internal"], "labels": inspection["Labels"]})

    def clean(self):
        sweep()
        networks, self.networks = self.networks, {}
        for name in networks.values():
            docker("network", "rm", name)

    def __exit__(self, *exc):
        try:
            self.clean()
        finally:
            os.sched_setaffinity(0, self.original_cpus)


def sweep():
    """Remove every container of this run that the topology evaluator started."""
    names = f"name=^/{RUN}-s9-"
    for cid in docker("ps", "-aq", "--filter", "label=" + LABEL, "--filter", names).splitlines():
        docker("rm", "-f", cid)


class RoleSet:
    def __init__(self, platform, work, clock, power_node):
        self.platform, self.work, self.clock = platform, work, clock
        self.power_node, self.power = power_node, None
        self.containers = {}
        self.meta = {}
        self.lock = threading.Lock()
        self.events = []
        self.addresses = {}
        self.hostpaths = {}
        self.trial = work.name
        self.mounts = []

    def create_all(self):
        # Create with fixed addresses, so each role's inventory exists before
        # any process starts. Docker's default /16 bridge leaves room for .2.
        for role, gateway in self.platform.addrs.items():
            self.addresses[role] = str(ipaddress.ip_address(gateway) + 1)
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(self.create, ROLES))

    def mount_cache(self, path):
        mount_options = f"size={CACHE},uid={os.getuid()},gid={os.getgid()},mode=0700,nosuid,nodev,noexec"
        subprocess.run(["sudo", "-n", "mount", "-t", "tmpfs", "-o", mount_options,
                        "cb-s9-cache", str(path)], check=True, timeout=10)
        self.mounts.append(path)

    def create(self, role):
        node = role.startswith("n")
        host = self.work / role
        host.mkdir(exist_ok=True)
        self.hostpaths[role] = host
        if role == self.power_node:
            backing = self.work / ".power-backing"
            backing.mkdir()
            self.mount_cache(backing)
            self.power = PowerCache(host, backing, self.work, CACHE, self.platform.idfs)
        elif node:
            self.mount_cache(host)
        inventory = self.work / "configuration" / role
        inventory.mkdir(parents=True, exist_ok=True)
        cmd = ["create", "--name", f"{RUN}-s9-daemon-{self.trial}-{role}", "--label", LABEL,
               "--label", "org.infracraftbench.role=" + role, "--network", self.platform.networks[role],
               "--ip", self.addresses[role], "--user", UID, "--init", "--entrypoint", "/bin/bash", "--read-only",
               "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--pids-limit", "128",
               "--cpus", str(CORES if node else 2), "--cpuset-cpus", self.platform.workload_string,
               "--memory", str(RAM if node else 2 * RAM),
               "--memory-swap", str(RAM if node else 2 * RAM),
               "--mount", bind(self.platform.built, "/submission"), "--mount", bind(inventory, "/config"),
               "--mount", bind(host, "/cache", False), "--tmpfs", "/tmp:rw,noexec,size=32m",
               "--env", "HOME=/tmp", "--env", "PYTHONDONTWRITEBYTECODE=1", "--workdir", "/submission",
               IMAGE, "deploy.sh", "--inventory", "/config/inventory.json",
               "--role", "node" if node else role]
        if node:
            cmd += ["--node", role]
        cid = docker(*cmd)
        self.containers[role] = cid

    def config(self, inv, token):
        for role in ROLES:
            directory = self.work / "configuration" / role
            write_json(directory / "inventory.json", inv)
            # The origin API alone requires its admin secret.
            secret = directory / "admin.token"
            secret.write_text(token + "\n" if role == "origin" else "\n")
            secret.chmod(0o600)

    def start_all(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(self.start, ROLES))

    def start(self, role):
        cid = self.containers[role]
        docker("start", cid)
        meta = json.loads(docker("inspect", cid))[0]
        self.meta[role] = meta
        pid = meta["State"]["Pid"]
        self.event(role, "start", pid)
        path = self.hostpaths[role]
        fs = os.statvfs(path)
        capacity = fs.f_frsize * fs.f_blocks
        if role.startswith("n") and capacity != CACHE:
            raise RuntimeError(f"{role} cache mount has capacity {capacity}, expected {CACHE}")
        try:
            namespace = subprocess.run(["sudo", "-n", "readlink", f"/proc/{pid}/ns/net"], text=True,
                                       capture_output=True, check=True, timeout=10).stdout.strip()
        except subprocess.CalledProcessError:
            self.require_running(role)
            raise
        self.platform.record({"trial": self.trial, "role": role, "container": cid, "start": meta["State"],
                              "network_namespace": namespace, "cache_device": os.stat(path).st_dev,
                              "backing_capacity": capacity,
                              "network": meta["NetworkSettings"]["Networks"], "mounts": meta["Mounts"],
                              "resources": {k: meta["HostConfig"][k] for k in ("NanoCpus", "Memory", "PidsLimit", "CpusetCpus")}})
        for _ in range(120):
            status, body, _ = sample_get(self.url(role) + "/healthz", timeout=1)
            if status == 200 and as_object(body).get("ready") is True:
                return
            time.sleep(.15)
        self.require_running(role)
        raise SubmissionFailure(f"{role} was not ready within 18 s of its launch")

    def require_running(self, role):
        state = json.loads(docker("inspect", "--format", "{{json .State}}", self.containers[role]))
        if not state["Running"]:
            raise SubmissionFailure(f"{role} exited on its own: code {state['ExitCode']}, OOM {state['OOMKilled']}")

    def url(self, role):
        return f"http://{self.addresses[role]}:7000"

    def event(self, role, action, pid, **detail):
        with self.lock:
            self.events.append(dict(t=self.clock.now(), node=role, action=action, pid=pid, **detail))

    def signal_power_cut(self, role):
        self.require_running(role)
        cid = self.containers[role]
        init_pid = self.meta[role]["State"]["Pid"]
        rows = docker("top", cid, "-eo", "pid").splitlines()[1:]
        pids = {int(row.strip()) for row in rows}
        if init_pid not in pids or len(pids) < 2:
            raise RuntimeError(f"{role}: could not establish owned container processes")
        # A process blocked in FUSE may wait for the pending request to
        # complete before delivering the container exit event. Signal the
        # observed owned PID set without waiting for that event; idfs's drop
        # abandons the request and lets the already doomed process exit.
        subprocess.run(["sudo", "-n", "kill", "-KILL", "--", *map(str, sorted(pids, reverse=True))],
                       check=True, timeout=5)
        return init_pid, sorted(pids)

    def verify_exit(self, role, pid, signaled_at, member_pids=None):
        cid = self.containers[role]
        exit_code = int(docker("wait", cid))
        if exit_code != 137:
            raise RuntimeError(f"{role} exited with code {exit_code} after SIGKILL, expected 137")
        # A stopped container's bridge address may silently drop a TCP SYN.
        # Probe the health port directly so only connection timeouts count as unreachable.
        try:
            with socket.create_connection((self.addresses[role], 7000), timeout=.4):
                raise RuntimeError(f"{role} health port is still reachable after SIGKILL")
        except TimeoutError:
            pass
        except OSError as error:
            if error.errno not in (errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH):
                raise
        self.event(role, "SIGKILL", pid, status=0, exit_code=exit_code,
                   signal_t=signaled_at, members=member_pids)

    def stop(self, role):
        self.require_running(role)
        cid = self.containers[role]
        pid = self.meta[role]["State"]["Pid"]
        began = self.clock.now()
        docker("kill", "--signal", "KILL", cid)
        self.verify_exit(role, pid, began)
        return pid

    def clean(self):
        """Release everything the trial holds. The recorded problems are diagnostics."""
        errors = []

        def attempt(function, *args):
            try:
                function(*args)
            except Exception as exc:  # noqa: BLE001 - the remaining resources still have to go
                errors.append(f"{type(exc).__name__}: {exc}")

        def terminate(pair):
            role, cid = pair
            # Exit status and logs explain a failure to the reader. They decide no check.
            docker("stop", "--time", "3", cid)
            state = json.loads(docker("inspect", "--format", "{{json .State}}", cid))
            self.platform.record({"trial": self.trial, "role": role, "container": cid, "terminal": state})
            (self.work / (role + ".log")).write_text(docker("logs", cid))

        if self.power is not None:
            attempt(self.power.release)
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(lambda pair: attempt(terminate, pair), list(self.containers.items())))
        attempt(sweep)
        self.containers.clear()
        released = list(self.mounts)
        if self.power is not None:
            released.append(self.power.mount)
            attempt(self.power.close)
        for cache in self.mounts:
            attempt(unmount, cache)
        self.mounts.clear()
        leftovers = [str(cache) for cache in released if cache.is_mount()]
        self.platform.record({"trial": self.trial, "reclaimed_cache_mounts": len(released),
                              "mounts_remaining": leftovers, "cleanup_errors": errors})
