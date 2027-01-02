# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evaluator-owned Docker topology. All observations and credentials live outside the nodes."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import signal
import socket
import struct
import subprocess
import threading
import time

from http.client import HTTPException
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from device import mask_legacy_tools
from schedule import stop_before

PYTHON = "/opt/infracraftbench/torch-venv/bin/python"
TRAIN = "/opt/osprey/workload/train.py"
NODES = ["controller", *(f"worker-{i}" for i in range(6))]
AGENT_PORT = 8081
clock = time.monotonic_ns


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def docker(*args, check=True, timeout=120):
    return subprocess.run([*shlex.split(os.environ.get("CB_DOCKER", "docker")), *map(str, args)], text=True, errors="replace", capture_output=True, check=check, timeout=timeout)


def started_ns(process):
    """When the kernel created this process, on the clock of all other observations. Resolution 10 ms."""
    since_boot = process["start_ticks"] * 1_000_000_000 // os.sysconf("SC_CLK_TCK")
    return since_boot - time.clock_gettime_ns(time.CLOCK_BOOTTIME) + clock()


def identity(pid):
    proc = Path("/proc") / str(pid)
    args = [s.decode(errors="replace") for s in (proc/"cmdline").read_bytes().split(b"\0") if s]
    status = (proc/"status").read_text()
    fields = {k: v.strip() for k,v in (line.split(":", 1) for line in status.splitlines() if ":" in line)}
    start_ticks = int((proc/"stat").read_text().rsplit(")", 1)[1].split()[19])
    return dict(pid=int(fields["NSpid"].split()[-1]), host_pid=pid, ppid=int(fields["PPid"]),
                exe=os.readlink(proc/"exe"), argv=args, start_ticks=start_ticks)


def open_files(pid):
    """What the descriptors of a process refer to. Some may close while they are read."""
    targets = set()
    try:
        names = os.listdir(f"/proc/{pid}/fd")
    except (FileNotFoundError, ProcessLookupError):
        return targets
    for name in names:
        try:
            targets.add(os.readlink(f"/proc/{pid}/fd/{name}"))
        except (FileNotFoundError, ProcessLookupError):
            pass
    return targets


def signal_rank(process, signum=signal.SIGKILL):
    pid = process["host_pid"]
    descriptor = os.pidfd_open(pid)
    try:
        if identity(pid)["start_ticks"] != process["start_ticks"]:
            raise RuntimeError("fault target process identity changed")
        signal.pidfd_send_signal(descriptor, signum)
    finally:
        os.close(descriptor)


def container_path(root, absolute):
    """Resolve absolute interpreter symlinks relative to the process mount root."""
    remaining = list(Path(absolute).parts[1:])
    current = []
    symlinks = 0
    while remaining:
        part, *remaining = remaining
        if part == "..":
            if current:
                current.pop()
            continue
        target = root.joinpath(*current, part)
        if target.is_symlink():
            symlinks += 1
            if symlinks > 40:
                raise ValueError("interpreter symlink loop")
            link = target.readlink()
            if link.is_absolute():
                current = []
            remaining[:0] = list(link.parts[1:] if link.is_absolute() else link.parts)
        else:
            current.append(part)
    return root.joinpath(*current)


def participant(pid, node, python, train, workload_hash, runtime_path, runtime_hash):
    proc = Path("/proc") / str(pid)
    process = identity(pid)
    args = process["argv"]
    root = proc/"root"
    if (args[:3] != [python, train, "--job"] or len(args) != 4
            or not Path(args[3]).is_absolute() or not Path(args[3]).is_relative_to("/data/osprey/jobs")
            or not os.path.samefile(proc/"exe", container_path(root, python)) or sha(root/train[1:]) != workload_hash):
        raise ValueError("unregistered rank process")
    job_raw = container_path(root, args[3]).read_bytes()
    job = json.loads(job_raw)
    env = dict(f.split("=", 1) for f in (proc/"environ").read_bytes().decode().split("\0") if "=" in f)
    rank, world = int(env["OSPREY_RANK"]), int(env["OSPREY_WORLD_SIZE"])
    if (not 0 <= rank < world or world != job["world_size"] or env["OSPREY_JOB_FILE"] != args[3]
            or env["OSPREY_NODE_ID"] != node or sha(root/runtime_path[1:]) != runtime_hash):
        raise ValueError("rank environment or runtime differs from its job")
    if identity(pid)["start_ticks"] != process["start_ticks"]:
        raise ValueError("rank process was replaced during observation")
    return dict(**process, started_ns=started_ns(process), job_id=job["job_id"], attempt_id=job["attempt_id"],
                node=node, rank=rank, world_size=world, job_file=args[3],
                job_file_sha256=hashlib.sha256(job_raw).hexdigest(),
                job_spec={k: v for k, v in job.items() if k not in ("job_id", "attempt_id")},
                workload_sha256=workload_hash, runtime_lock_sha256=runtime_hash, observed_ns=clock())


class Audit:
    def __init__(self, path, node, workload_hash, runtime_hash, owner):
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        fd = os.open(path, os.O_DIRECTORY)
        try:
            self.socket.bind(f"/proc/self/fd/{fd}/audit.sock")
        finally:
            os.close(fd)
        (path/"audit.sock").chmod(0o666)
        self.socket.listen(32)
        self.socket.settimeout(0.5)
        self.node, self.hash, self.runtime_hash, self.owner = node, workload_hash, runtime_hash, owner
        self.stop = threading.Event()
        self.readers = []
        self.thread = threading.Thread(target=self.accept, daemon=True)
        self.thread.start()

    def accept(self):
        while not self.stop.is_set():
            try:
                conn, _ = self.socket.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            reader = threading.Thread(target=self.read, args=(conn,), daemon=True)
            self.readers = [thread for thread in self.readers if thread.is_alive()]
            self.readers.append(reader)
            reader.start()

    def read(self, conn):
        pid, uid, _gid = struct.unpack("3i", conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        try:
            proc = Path("/proc") / str(pid)
            try:
                if self.owner.groups[self.node] != (proc/"cgroup").read_text().strip():
                    raise ValueError("unregistered audit peer")
                peer = participant(pid, self.node, PYTHON, TRAIN, self.hash, "/opt/osprey/runtime-lock.json",
                                   self.runtime_hash)
            except (FileNotFoundError, ProcessLookupError):
                if proc.exists():
                    raise
                return  # A rank stopped right after it connected. It gets no participant entry.
            if not Path(peer["job_file"]).is_relative_to("/data/osprey/jobs"):
                raise ValueError("unexpected rank job path")
            with self.owner.changed:
                prior_live = []
                for item in self.owner.participants:
                    if item["job_id"] == peer["job_id"] and item["attempt_id"] != peer["attempt_id"]:
                        try:
                            process = identity(item["host_pid"])
                        except (FileNotFoundError, ProcessLookupError):
                            continue
                        if process["start_ticks"] == item["start_ticks"]:
                            prior_live.append(item["host_pid"])
                self.owner.participants.append({**peer, "prior_attempt_pids": prior_live})
            with conn.makefile("rb") as stream:
                seq = 0
                for raw in stream:
                    stamp = clock()
                    if not raw.endswith(b"\n"):
                        break  # the rank was killed inside its last record
                    if len(raw) > 65536:
                        raise ValueError("oversized audit message")
                    event = json.loads(raw)
                    if (event["job_id"], event["attempt_id"], event["rank"], event["world_size"], event["seq"]) != (
                            peer["job_id"], peer["attempt_id"], peer["rank"], peer["world_size"], seq):
                        raise ValueError("job, attempt, rank or sequence mismatch")
                    seq += 1
                    with self.owner.changed:
                        self.owner.audit.append(dict(at_ns=stamp, node=self.node, pid=pid, record=event))
                        self.owner.changed.notify_all()
                    if event.get("event") == "process_start":
                        try:
                            conn.sendall(bytes([stop_before(peer["job_spec"])]))
                        except (BrokenPipeError, ConnectionResetError):
                            # A rank can die between its first record and the reply.
                            return
        except Exception as error:
            self.owner.tamper.append(dict(at_ns=clock(), node=self.node, pid=pid, uid=uid, reason=str(error)))
        finally:
            conn.close()

    def close(self):
        self.stop.set()
        self.socket.close()
        self.thread.join(1)
        deadline = time.monotonic() + 2
        for reader in self.readers:
            reader.join(max(0, deadline - time.monotonic()))
        if any(reader.is_alive() for reader in self.readers):
            self.owner.tamper.append(dict(at_ns=clock(), node=self.node, reason="audit stream still open at teardown"))


class Cluster:
    def __init__(self, root, app, evaluator, assets, image, cpus, shared=None):
        self.root, self.app, self.evaluator = Path(root), Path(app).resolve(), Path(evaluator).resolve()
        self.assets = Path(assets).resolve() if assets is not None else None
        self.image, self.cpus = image, cpus
        self.run_id = os.environ.get("CB_SINGLE_HOST_RUN", self.root.name)
        self.ids = {}
        self.shared = Path(shared) if shared else self.root/"shared"
        self.prefix = "cb-s18-" + secrets.token_hex(5)
        self.nodes, self.groups, self.leaders, self.baseline, self.addresses = {}, {}, {}, {}, {}
        self.audit, self.tamper, self.collectors, self.participants = [], [], [], []
        self.changed = threading.Condition()
        self.address = None
        self.root.mkdir(parents=True, exist_ok=True)
        self.shared.mkdir(parents=True, exist_ok=True)
        (self.shared/"osprey"/"ckpt").mkdir(parents=True, exist_ok=True)
        (self.shared/"osprey"/"ckpt").chmod(0o777)
        (self.shared/"osprey"/"import").mkdir(parents=True, exist_ok=True)
        self.inventory = self.root/"inventory.json"
        self.inventory.write_text(json.dumps(dict(controller=dict(id="controller", address="controller", api_port=8080),
                                  workers=[dict(id=n, address=n, agent_port=AGENT_PORT) for n in NODES[1:]],
                                  rendezvous_port=29500)))
        self.inventory.chmod(0o444)

    def start_nodes(self, volume):
        docker("network", "create", "--internal", "--label", f"org.infracraftbench.run={self.run_id}", self.prefix)
        train_sha = sha(self.evaluator/"oracle_workload/train.py")
        runtime_sha = sha(self.assets/"runtime-lock.json") if self.assets else None
        for idx,node in enumerate(NODES):
            path = self.root/node
            path.mkdir()
            sock = path/"audit"
            sock.mkdir()
            name = self.prefix + "-" + node
            mounts = {self.app: "/opt/app", self.evaluator/"oracle_workload": "/opt/osprey/workload",
                      self.inventory: "/etc/osprey/inventory.json", sock: "/run/idd"}
            if self.assets is not None:
                py = (self.assets/"venv/bin/python").resolve()
                pyroot = py.parent.parent
                mounts.update({self.assets/"venv": "/opt/infracraftbench/torch-venv", pyroot: str(pyroot),
                               self.assets/"corpus-v1": "/datasets/corpus-v1",
                               self.assets/"runtime-lock.json": "/opt/osprey/runtime-lock.json"})
            options = mask_legacy_tools()
            for src,dst in mounts.items():
                options.extend(["--mount", f"type=bind,src={src},dst={dst},readonly"])
            role = "controller" if idx == 0 else "worker"
            docker("run", "-d", "--init", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
                   "--label", f"org.infracraftbench.run={self.run_id}", "--label", f"org.infracraftbench.role={node}",
                   "--user=65534:65534", "--name", name, "--hostname", node, "--network", self.prefix,
                   "--network-alias", node, "--cpuset-cpus", self.cpus[idx], "--memory=4g", "--memory-swap=4g",
                   "--tmpfs", "/tmp:rw,size=2000000000,mode=1777", "--tmpfs", "/data:rw,size=8000000000,mode=1777",
                   "-e", f"OSPREY_ROLE={role}", "-e", f"OSPREY_NODE_ID={node}",
                   "--mount", f"type=bind,src={volume},dst=/shared",
                   *options, "-w", "/opt/app", "--entrypoint", "/bin/sleep", self.image, "infinity")
            self.nodes[node] = name
            info = json.loads(docker("inspect", name).stdout)[0]
            self.ids[node] = info["Id"]
            pid = info["State"]["Pid"]
            self.leaders[node] = pid
            mounts = Path(f"/proc/{pid}/mountinfo").read_text().splitlines()
            dev = volume.stat().st_dev
            expected = f"{os.major(dev)}:{os.minor(dev)}"
            if not any(row.split()[2:5] == [expected, "/", "/shared"] and
                       row.split(" - ", 1)[1].split()[0].split(".")[0] == "fuse" for row in mounts):
                raise RuntimeError(f"S18 checkpoint mount did not propagate to {node}")
            self.groups[node] = (Path("/proc")/str(pid)/"cgroup").read_text().strip()
            self.baseline[node] = set(self.pids(node))
            self.addresses[node] = info["NetworkSettings"]["Networks"][self.prefix]["IPAddress"]
            if idx == 0:
                self.address = "http://" + self.addresses[node] + ":8080"
                if runtime_sha is None:
                    runtime_sha = sha(Path(f"/proc/{pid}/root/opt/osprey/runtime-lock.json"))
            else:
                self.collectors.append(Audit(sock, node, train_sha, runtime_sha, self))

    def cg(self, node):
        relative = self.groups[node].split("::", 1)[1]
        return Path("/sys/fs/cgroup") / relative.lstrip("/")

    def pids(self, node):
        return [int(s) for s in (self.cg(node)/"cgroup.procs").read_text().split()]

    def platform_pids(self, node):
        items = []
        for pid in set(self.pids(node)) - self.baseline[node]:
            try:
                items.append(identity(pid))
            except (FileNotFoundError, ProcessLookupError):
                pass
        return sorted(items, key=lambda p:p["pid"])

    def serving(self, node, port):
        """PIDs inside the node of the platform processes that hold a TCP socket listening on this port."""
        listening = set()
        for table in Path(f"/proc/{self.leaders[node]}/net").glob("tcp*"):
            for line in table.read_text().splitlines()[1:]:
                fields = line.split()
                if fields[3] == "0A" and int(fields[1].rsplit(":", 1)[1], 16) == port:
                    listening.add(f"socket:[{fields[9]}]")
        return [process["pid"] for process in self.platform_pids(node) if listening & open_files(process["host_pid"])]

    def cmd(self, node, *args):
        start = clock()
        try:
            done = docker("exec", self.nodes[node], *args, check=False)
        except subprocess.TimeoutExpired as expired:
            return dict(at_ns=start, exit_code=124, duration_ns=clock()-start, stdout="", stderr=str(expired))
        return dict(at_ns=start, exit_code=done.returncode, duration_ns=clock()-start, stdout=done.stdout,
                    stderr=done.stderr)

    def deploy(self, action):
        def do(node):
            return self.cmd(node, "bash", "deploy.sh", action)
        with ThreadPoolExecutor(6) as pool:
            items = list(pool.map(do, NODES[1:]))
        return dict(zip(NODES, [do("controller"), *items]))

    def http(self, path, body=None, timeout=5, address=None):
        """One request. A bytes body is sent as it is. No answer gives status None."""
        data = body if body is None or isinstance(body, bytes) else json.dumps(body).encode()
        at = clock()
        req = Request((address or self.address) + path, data=data, headers={"Content-Type": "application/json"})
        try:
            try:
                res = urlopen(req, timeout=timeout)
            except HTTPError as err:
                res = err
            with res:
                data = res.read().decode(errors="replace")
                return dict(at_ns=at, end_ns=clock(), status=res.status, body=data)
        except (OSError, HTTPException, ValueError) as err:
            return dict(at_ns=at, end_ns=clock(), status=None, body="", transport_error=str(err))

    def worker_status(self, node):
        response = self.http("/v1/processes", address=f"http://{self.addresses[node]}:{AGENT_PORT}")
        return dict(**response, observed_processes=self.platform_pids(node))

    def close(self):
        try:
            if self.nodes:
                docker("rm", "-f", *self.nodes.values(), check=False)
            docker("network", "rm", self.prefix, check=False)
        finally:
            for c in self.collectors:
                c.close()
