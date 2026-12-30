"""Docker topology, fault control and host-side observations."""
from concurrent.futures import ThreadPoolExecutor
import fcntl
from http import client as http_client
import json
import os
from pathlib import Path
import selectors
import shlex
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import uuid

# Wall-clock guards bound stalled probes only. Expiry is missing evidence.
WATCHDOG = 300
STATE_ROOT = Path(os.environ.get("CB_S1_STATE_ROOT", "/dev/shm/infracraftbench-s1"))
SOCKET_ROOT = Path(os.environ.get("CB_S1_SOCKET_DIR", "/var/tmp/infracraftbench-s1"))
DATA = tuple(f"d{i}" for i in range(1, 6))
CONTROLS = tuple(f"c{i}" for i in range(1, 4))
ROLES = (*DATA, *CONTROLS, "g1", "witness")
DOCKER = shlex.split(os.environ.get("CB_DOCKER", "docker"))
RUN_LABEL = os.environ.get("CB_SINGLE_HOST_RUN", f"s1-{os.getpid()}")
LABELS = ["--label", "org.infracraftbench.run=" + RUN_LABEL]
SANDBOX = ["--cap-drop=ALL", "--security-opt=no-new-privileges", "--pids-limit=384"]
KINDS = {"read":1, "write":2, "flush":4}  # the bits of device.c
EVENT = struct.Struct("=QQqIIIIQQQ")
CREDENTIALS = struct.Struct("=iii")
QUIET = dict(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


class NotReady(Exception):
    """A participant of the submission did not report ready."""


class Turn:
    """A lock between the trial processes. The kernel releases it when its holder dies."""
    def __init__(self, path):
        self.path = path

    def __enter__(self):
        self.stream = self.path.open("w")
        fcntl.flock(self.stream, fcntl.LOCK_EX)

    def __exit__(self, *_):
        self.stream.close()


def write(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def docker(*args, check=True, **kwargs):
    return subprocess.run([*DOCKER, *args], check=check, **kwargs)


def start(name, *args):
    """docker run -d. Status 125 means that the engine failed before anything ran: try once more."""
    command = ("run", "-d", "--name", name, *args)
    if docker(*command, check=False, stdout=subprocess.DEVNULL).returncode == 125:
        docker("rm", "-f", name, check=False, **QUIET)
        docker(*command, stdout=subprocess.DEVNULL)


def json_out(*args):
    return json.loads(docker(*args, stdout=subprocess.PIPE).stdout)


def address(url):
    host, port = url.removeprefix("http://").split(":")
    if not host:
        # An empty host would reach whatever listens on the grader's own loopback.
        raise ConnectionError("a stopped participant has no address")
    return host, int(port)


def http(url, path, body=None, timeout=8, raw=False):
    conn = http_client.HTTPConnection(*address(url), timeout=timeout)
    try:
        headers = {} if body is None else {"Content-Type":"application/json"}
        conn.request("GET" if body is None else "POST", path,
                     body=None if body is None else json.dumps(body).encode(), headers=headers)
        response = conn.getresponse()
        data = response.read()
        return response.status, data.decode() if raw else json.loads(data)
    except RecursionError as exc:
        raise ValueError("response nests too deeply") from exc
    finally:
        conn.close()


class VirtualDisk:
    def __init__(self, path, raw):
        path.mkdir()
        self.path = path
        self.mode = path / "delays"
        self.mode.write_bytes(b"0")
        self.raw = raw
        self.events = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.events.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
        self.events.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        self.events.settimeout(.2)
        self.events.bind(str(path / "events.sock"))
        (path / "events.sock").chmod(0o622)
        self.closed = threading.Event()
        self.idle = threading.Event()
        self.stable = {}
        self.guard = threading.Lock()
        self.receiver = threading.Thread(target=self.capture, daemon=True)
        self.receiver.start()

    def set_delay(self, kinds):
        """Slow down these kinds of operation, and no others."""
        with self.mode.open("r+b", buffering=0) as mode:
            mode.write(b"%d" % sum(KINDS[kind] for kind in kinds))

    def register_fixture(self, directory):
        for path in directory.glob("*.log"):
            if path.stem.isdecimal():
                self.stable[(0,int(path.stem))] = path.stat().st_size

    def capture(self):
        with self.raw.open("wb") as stream:
            while not self.closed.is_set():
                try:
                    record, ancillary, flags, _ = self.events.recvmsg(EVENT.size, socket.CMSG_SPACE(12))
                except TimeoutError:
                    self.idle.set()
                    continue
                if len(record) != EVENT.size or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
                    continue
                for level, kind, credentials in ancillary:
                    if level == socket.SOL_SOCKET and kind == socket.SCM_CREDENTIALS and len(credentials) >= 12:
                        stream.write(record+credentials[:12])
                        _, _, result, op, _, _, _, wal, extent, _ = EVENT.unpack(record)
                        if op==2 and wal and result==0:
                            with self.guard:
                                pid, _, _ = CREDENTIALS.unpack_from(credentials)
                                identity = (pid, wal)
                                self.stable[identity] = max(extent, self.stable.get(identity,0))
                        break

    def settle(self):
        """Wait until the queue has been empty for one receive timeout. The writers must have stopped."""
        self.idle.clear()
        if not self.idle.wait(30):
            raise TimeoutError("device events are still arriving from a stopped participant")

    def close(self):
        self.closed.set()
        self.receiver.join()
        self.events.close()


class Cluster:
    def __init__(self, root, raw, tag, image, evaluator_image, virtual):
        self.root, self.raw, self.tag = root, raw, tag
        self.image, self.evaluator_image, self.virtual = image, evaluator_image, virtual
        self.names = {role:f"{tag}-{role}" for role in ROLES}
        self.disks, self.info, self.events = {}, {}, []
        self.endpoints = {}
        self.up = set()
        self.load_name = self.tag+"-load"
        self.load_stderr = None
        self.application_cpus = os.environ.get("CB_S1_CANDIDATE_CPUS")
        self.networks = []
        self.role_networks = {role:f'{self.tag}-{role}' if role in DATA else self.tag for role in ROLES}
        self.path = Path(tempfile.mkdtemp(prefix=f"{tag}-", dir=STATE_ROOT))
        self.uid = str(os.getuid())
        self.gid = str(os.getgid())

    def setup(self):
        self.root.mkdir()
        self.raw.mkdir()
        # The host and the container have different socket paths. Keep the host
        # path within sockaddr_un's bound regardless of the run output path.
        self.fault_root = Path(tempfile.mkdtemp(prefix="cb-s1-", dir=SOCKET_ROOT))
        for role in (*DATA, "g1"):
            (self.path / role).mkdir()
        for role in (*DATA, "g1"):
            self.disks[role] = VirtualDisk(self.fault_root / role, self.raw / f"{role}.device.bin")
        nodes = [dict(id=role, role="data" if role in DATA else "control" if role in CONTROLS else "gateway",
                      url=f"http://witness:{1800+int(role[1:])}" if role in DATA else f"http://{role}:8080",
                      data_dir="/data", device=f"virtual-{role}") for role in (*DATA, *CONTROLS, "g1")]
        self.webhook = self.root / "webhook"
        self.webhook.mkdir()
        self.inventory = self.root / "inventory.json"
        write(self.inventory, {"cluster_id":self.tag, "nodes":nodes, "alert_url":"http://witness:9099/alerts"})
        for network in sorted(set(self.role_networks.values())):
            docker("network", "create", *LABELS, "--internal", network, stdout=subprocess.DEVNULL)
            self.networks.append(network)

    def utility(self, *args, role="fixture", mounts=(), image=None, network="none", timeout=180):
        pin = [] if not self.application_cpus else ["--cpuset-cpus",self.application_cpus]
        for _ in range(2):
            name = f"{self.tag}-{role}-{uuid.uuid4().hex[:8]}"
            try:
                done = docker("run", "--rm", "--name", name, *LABELS, "--label", f"org.infracraftbench.role={role}",
                              *SANDBOX, *pin, "--network", network, "--user", f"{self.uid}:{self.gid}",
                              *mounts, image or self.evaluator_image, *args, check=False,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
            except subprocess.TimeoutExpired:
                docker("rm", "-f", name, check=False, **QUIET)
                raise
            if done.returncode != 125:  # 125: the engine failed before anything ran
                break
        done.check_returncode()
        return done

    def launch(self, role):
        mounts = []
        if role == "witness":
            mounts = ["-v", f"{self.webhook}:/webhook:ro"]
            # The log is evidence. An engine default that rotates it would drop rows.
            args = ["--log-driver", "json-file", "--log-opt", "max-size=1g",
                    "--log-opt", "mode=blocking", self.evaluator_image, "/grader/witness"]
        else:
            mounts = ["-v", f"{self.inventory}:/inventory.json:ro"]
            if role in (*DATA, "g1"):
                mounts += ["-v", f"{self.path / role}:/data"]
            if role in self.disks:
                mounts += ["-v", f"{self.fault_root / role}:/virtual-disk:ro",
                           "-v", f"{self.virtual}:/virtual-disk.so:ro",
                           "-e", "LD_PRELOAD=/virtual-disk.so"]
            args = ["-e", "S1_LISTEN_ADDR=:8080", "-e", "S1_DETECTOR_WINDOW=1s", "-e", "S1_VIRTUAL_FILE_IO=1",
                    "-e", "GOMAXPROCS=2", self.image, "./deploy.sh", "--config", "/inventory.json", "--node", role]
        name = self.names[role]
        pin = [] if not self.application_cpus else ["--cpuset-cpus",self.application_cpus]
        self.up.add(role)
        start(name, *LABELS, "--label", f"org.infracraftbench.role={role}",
              *SANDBOX, "--network", self.role_networks[role], "--network-alias", role, "--user", f"{self.uid}:{self.gid}",
              "--entrypoint", "", "--read-only", "--tmpfs", "/tmp", "--memory", "1g", "--cpus", "2", *pin, *mounts, *args)
        if role == "witness":
            for member in DATA:
                docker("network", "connect", "--alias", role, self.role_networks[member], name,
                       stdout=subprocess.DEVNULL)
        self.inspect(role, "start")

    def load_process(self, schedule, cpus):
        self.load_stderr = (self.raw/"load-client.stderr").open("wb")
        command = [*DOCKER,"run","--rm","-i","--name",self.load_name,*LABELS,
                   "--label","org.infracraftbench.role=load-witness",*SANDBOX,
                   "--network",self.tag,"--entrypoint","","--cpuset-cpus",",".join(map(str,sorted(cpus))),
                   "--read-only","--memory","1g","--user",f"{self.uid}:{self.gid}",
                   "-v",f"{schedule}:/schedule.jsonl:ro",self.evaluator_image,
                   "/grader/load","/schedule.jsonl",self.url("g1")+"/v1/op"]
        self.load = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.load_stderr)
        with selectors.DefaultSelector() as selector:
            selector.register(self.load.stdout,selectors.EVENT_READ)
            if not selector.select(timeout=60) or self.load.stdout.readline()!=b"ready\n":
                raise RuntimeError("native scheduled client failed startup")
        return self.load

    def inspect(self, role, action):
        item = json_out("inspect", self.names[role])[0]
        connected = item["NetworkSettings"]["Networks"]
        network = connected[self.role_networks[role]]
        point = dict(role=role, action=action, ns=time.monotonic_ns(), id=item["Id"],
                     address=network["IPAddress"], pid=item["State"]["Pid"],
                     exit=item["State"]["ExitCode"], running=item["State"]["Running"],
                     mounts=item["Mounts"], hostname=item["Config"]["Hostname"], cpus=item["HostConfig"]["CpusetCpus"],
                     networks={name: details["IPAddress"] for name,details in connected.items()})
        self.info[role] = point
        self.events.append(point)

    def launch_all(self, absent=()):
        """Start every participant except the absent ones, which launch() can add later."""
        roles = [role for role in ROLES if role not in absent]
        for role, disk in self.disks.items():
            disk.register_fixture(self.path/role)
        start = time.monotonic()
        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(self.launch, roles))
        self.endpoints = dict(gateway=self.url("g1"), controls=[self.url(role) for role in CONTROLS],
                              data={role:self.url(role) for role in DATA if role in roles})
        deadline = start + WATCHDOG
        for role in roles:
            self.ready(role, deadline)
        return time.monotonic()-start

    def ready(self, role, deadline):
        while time.monotonic() < deadline:
            try:
                status, result = http(self.url(role), "/health" if role == "witness" else "/healthz",
                                      timeout=.3, raw=role == "witness")
                if status == 200 and (role == "witness" or result.get("ready") is True):
                    self.events.append(dict(role=role, action="ready", ns=time.monotonic_ns(), result=result))
                    return
            except (OSError, ValueError, http_client.HTTPException):
                pass
            time.sleep(.05)
        raise NotReady(f"{role} not ready")

    def url(self, role):
        return f"http://{self.info[role]['address']}:{9099 if role=='witness' else 8080}"

    def kill(self, role):
        # The kill fails for a node that has already died. Its exit status then tells.
        docker("kill", "-s", "KILL", self.names[role], check=False, **QUIET)
        self.inspect(role, "kill")
        if self.info[role]["running"]:
            raise RuntimeError(f"{role} survived docker kill")

    def terminate(self, roles, seconds):
        """SIGTERM. The engine sends SIGKILL to a node that is still running after the given time."""
        docker("stop", "-t", str(seconds), *(self.names[role] for role in roles), stdout=subprocess.DEVNULL)
        for role in roles:
            self.inspect(role, "terminate")

    def restart(self, role, timeout=WATCHDOG):
        if docker("start", self.names[role], check=False, stdout=subprocess.DEVNULL).returncode:
            docker("start", self.names[role], stdout=subprocess.DEVNULL)
        self.inspect(role, "restart")
        self.ready(role, time.monotonic() + timeout)

    def record_fault(self, role, enabled, kinds=tuple(KINDS)):
        """Start or end a slow disk. An incident may leave some kinds of operation at full speed."""
        slow = kinds if enabled else ()
        self.disks[role].set_delay(slow)
        self.events.append(dict(role=role, action="delay-on" if enabled else "delay-off", ns=time.monotonic_ns(),
                                read_ms=80*("read" in slow), write_ms=80*("write" in slow), sync_ms=250*("flush" in slow)))

    def refuse_alerts(self, enabled):
        """While enabled, the webhook answers every firing alert with 503."""
        flag = self.webhook/"refuse"
        if enabled:
            flag.touch()
        else:
            flag.unlink()
        self.events.append(dict(role="witness", action="webhook-out" if enabled else "webhook-back",
                                ns=time.monotonic_ns()))

    def witnessed(self):
        """The rows that the witness has written so far."""
        log = docker("logs", self.names["witness"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout
        complete = log[:log.rfind(b"\n")+1]
        return [json.loads(line) for line in complete.splitlines() if line.startswith(b"{")]

    def discard_unsynced_wal(self):
        # Drop only unflushed WAL tails, after every participant has stopped.
        # This is a bounded crash projection over owned files on virtual disks.
        records = []
        for role,disk in self.disks.items():
            disk.settle()
            allowed = {0,*(e["pid"] for e in self.events if e.get("role")==role and e.get("pid",0)>0)}
            stable = {}
            with disk.guard:
                for (pid,wal),extent in disk.stable.items():
                    if pid in allowed:
                        stable[wal] = max(extent, stable.get(wal,0))
            for path in sorted((self.path/role).glob("*.log")):
                if not path.stem.isdecimal() or path.is_symlink():
                    continue
                actual = path.stat().st_size
                retained = min(actual, stable.get(int(path.stem),0))
                records.append(dict(role=role, file=path.name, bytes=actual, retained=retained))
                if retained < actual:
                    with path.open("r+b") as stream:
                        stream.truncate(retained)
                        os.fsync(stream.fileno())
        write(self.raw/"virtual-crash.json",records)

    def logs(self):
        for role in sorted(self.up):
            with (self.raw/f"{role}.log").open("wb") as stream:
                docker("logs", self.names[role], stdout=stream, stderr=subprocess.STDOUT, check=False)

    def close(self):
        """Release everything. A failed step is noted and costs no observation."""
        def stop_load():
            if hasattr(self,"load") and self.load.poll() is None:
                docker("rm","-f",self.load_name,check=False,**QUIET)
                self.load.wait(timeout=10)
            if self.load_stderr is not None:
                self.load_stderr.close()
        def remove(kind, names):
            if names:
                docker(*kind, *names, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        steps = [stop_load, self.logs, lambda: write(self.raw/"topology.json", self.events),
                 lambda: remove(("rm","-f"), [self.names[role] for role in sorted(self.up)]),
                 lambda: remove(("network","rm"), self.networks),
                 *(disk.close for disk in self.disks.values()),
                 lambda: shutil.rmtree(self.path)]
        if hasattr(self, "fault_root"):
            steps.append(lambda: shutil.rmtree(self.fault_root))
        problems = []
        for step in steps:
            try:
                step()
            except Exception as exc:
                problems.append(repr(exc)+" "+(getattr(exc,"stderr",None) or b"").decode(errors="replace"))
        if problems and self.raw.is_dir():
            write(self.raw/"cleanup-problems.json", problems)
