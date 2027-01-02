"""Launch and observe one Juniper case on a private single-host network."""
import codecs
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import select
import shlex
import shutil
import signal
import socket
import stat
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid

from blobstore import BlobStore
from prepare import HERE, IMAGE, sha

ENV_KEYS = ["OMP_NUM_THREADS", "MKL_NUM_THREADS", "MKL_CBWR", "ATEN_CPU_CAPABILITY", "ONEDNN_MAX_CPU_ISA", "PYTHONHASHSEED"]
DETERMINISM = dict(zip(ENV_KEYS, ["1", "1", "AVX2", "avx2", "AVX2", "0"]))
PY_ROOT = "/opt/infracraftbench/torch-venv"
ROLES = ["controller", "io", "worker-0", "worker-1", "worker-2", "worker-3"]
DOCKER = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
class ClockTrace:
    def __init__(self, path):
        self.path = path
        self.out = path.open("xb",buffering=0)
        self.lock = threading.Lock()

    def record(self, **row):
        with self.lock:
            at = self.out.tell()
            row["at_ns"] = time.monotonic_ns()
            self.out.write((json.dumps(row,separators=(",",":"))+"\n").encode())
            return self.path.name+"#"+str(at)


class AuditReceiver:
    def __init__(self, location, output, worker_groups, immutable_script, interpreter, on_record):
        self.trace, self.workers = output, worker_groups
        self.script = sha(immutable_script)
        self.interpreter = interpreter
        self.on_record = on_record
        self.rejected = []
        self.rows = []
        self.peers = {}
        self.cv = threading.Condition()
        self.sock = socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        self.sock.bind(str(location))
        os.chmod(location,0o666)
        self.sock.listen(32)
        self.sock.settimeout(.5)
        self.alive = True
        self.clients = []
        self.thread = threading.Thread(target=self.accept,daemon=True)
        self.thread.start()

    def accept(self):
        while self.alive:
            try:
                client,_ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(target=self.collect,args=(client,),daemon=True)
            self.clients.append(thread)
            thread.start()

    def collect(self, client):
        with client:
            try:
                pid, uid, gid = struct.unpack("3i",client.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))
                if uid != 65534:
                    raise ValueError("unexpected workload peer UID")
                proc = Path("/proc")/str(pid)
                command_line = (proc/"cmdline").read_bytes()
                if not command_line:
                    raise ProcessLookupError(pid)
                group = (proc/"cgroup").read_text().strip().split("::")[-1]
                node = self.workers[group]
                argv = command_line.rstrip(b"\0").decode().split("\0")
                env = dict(item.split("=",1) for item in (proc/"environ").read_bytes().rstrip(b"\0").decode().split("\0"))
                job, attempt, rank = env["IDTRAIN_JOB_ID"],env["IDTRAIN_ATTEMPT_ID"],int(env["IDTRAIN_RANK"])
                if node != f"worker-{rank}" or argv != ["/opt/infracraftbench/torch-venv/bin/python","/opt/idd/train/train.py",
                                                            "--job",f"/data/jobs/{job}/job.json"]:
                    raise ValueError("unexpected training command or rank")
                root = proc/"root"
                if sha(root/"opt/idd/train/train.py") != self.script:
                    raise ValueError("wrong training script")
                expected_exe = self.interpreter.stat()
                exe = (proc/"exe").stat()
                if (exe.st_ino,exe.st_dev) != (expected_exe.st_ino,expected_exe.st_dev):
                    raise ValueError("unexpected interpreter inode")
                start = int((proc/"stat").read_text().rsplit(")",1)[1].split()[19])
                self.trace.record(op="peer",node=node,pid=pid,start_ticks=start,uid=uid,gid=gid,cgroup=group,argv=argv,
                                  env={k:env[k] for k in ENV_KEYS},job_file=json.loads((root/env["IDTRAIN_JOB_SPEC"].lstrip("/")).read_text()),
                                  work_sha256=self.script, rendezvous=env.get("IDTRAIN_RENDEZVOUS"))
                with self.cv:
                    self.peers[pid, start] = os.pidfd_open(pid)
                with client.makefile("rb") as stream:
                    for seq,line in enumerate(stream):
                        record = json.loads(line)
                        if (len(line)>65536 or (record["job_id"],record["attempt_id"],record["rank"],record["seq"]) != (job,attempt,rank,seq)):
                            raise ValueError("audit identity or sequence mismatch")
                        self.trace.record(op="audit",node=node,pid=pid,start_ticks=start,record=record)
                        self.on_record(record)
                        with self.cv:
                            self.rows.append((node,pid,record))
                            self.cv.notify_all()
            except (FileNotFoundError, ProcessLookupError) as error:
                # Supervision can kill a rank right after it connects. It reported nothing.
                self.trace.record(op="peer_exited",reason=str(error))
            except Exception as error:
                self.rejected.append(str(error))
                self.trace.record(op="reject",reason=str(error))

    def exits(self):
        """Sample the kernel's exit state for every authenticated training process without waiting."""
        with self.cv:
            poller = select.poll()
            for fd in self.peers.values():
                poller.register(fd, select.POLLIN)
            dead = {fd for fd, events in poller.poll(0) if events & select.POLLIN}
            return [{"pid": pid, "start_ticks": start, "exited": fd in dead}
                    for (pid, start), fd in self.peers.items()]

    def close(self):
        self.alive = False
        self.sock.close()
        self.thread.join(2)
        for t in self.clients:
            t.join(3)
        with self.cv:
            for fd in self.peers.values():
                os.close(fd)
            self.peers.clear()



def docker(*args, check=True, timeout=60):
    # Output of submitted programs can hold any bytes.
    return subprocess.run([*DOCKER, *args], check=check, timeout=timeout, capture_output=True,
                          encoding="utf-8", errors="replace")


def discard(name):
    """Remove a container whose client was cut off by a time limit."""
    with contextlib.suppress(subprocess.TimeoutExpired):
        docker("rm", "-f", name, check=False)


def bind(source, remote, readonly=True):
    return ["--mount", f"type=bind,src={source},dst={remote}" + (",readonly" if readonly else "")]


def build(app, run_id, image):
    name = "s3-build-" + uuid.uuid4().hex[:12]
    try:
        # The contract allows 240 seconds. The rest covers starting the container.
        return docker("run", "--rm", "--name", name, "--network", "none", "--label", f"org.infracraftbench.run={run_id}",
                      "--label", "org.infracraftbench.role=build", *bind(app, "/app", False), image,
                      "/app/deploy.sh", "build", check=False, timeout=255)
    except subprocess.TimeoutExpired:
        discard(name)
        raise


class Cluster:
    def __init__(self, work, case_out, runtime, assets, run_id, image=IMAGE, cpus=()):
        self.work = work
        self.application = work / "app"
        self.runtime = runtime
        self.assets = assets
        self.out = case_out
        self.out.mkdir(parents=True)
        self.image = image
        self.run_id = run_id
        self.cpus = cpus
        self.net = "s3-" + uuid.uuid4().hex[:12]
        self.containers = {}
        self.addresses = {}
        self.cgroups = {}
        self.storage = {}
        self.tmp = {}
        self.audit = self.blob = None
        self.token = uuid.uuid4().hex
        self.groups = {}
        self.trace = ClockTrace(case_out / "host.jsonl")
        self.scratch = Path(tempfile.mkdtemp(prefix="infracraft-s3-", dir="/dev/shm"))
        self.scratch.chmod(0o755)
        self.shared = self.scratch / "shared"
        # Unix socket paths are limited to 107 bytes, so they cannot depend on the output directory.
        self.runidd = self.scratch / "run"
        self.shared.mkdir(mode=0o777)
        self.shared.chmod(0o777)
        self.runidd.mkdir(mode=0o755)
        self.job = None
        self.steps = None
        self.control = None
        self.observer = None
        self.packet = None
        self.packet_error = None
        self.topology = json.loads((self.work / "topology.json").read_text())
        (self.runidd / "topology.json").write_text(json.dumps(self.topology))

    def observe_audit(self, record):
        pass

    def provision(self):
        """Create the network, the storage, the observers and six idle node containers."""
        docker("network", "create", "--internal", "--label", f"org.infracraftbench.run={self.run_id}", self.net)
        network = json.loads(docker("network", "inspect", self.net).stdout)[0]
        gateway = network["IPAM"]["Config"][0]["Gateway"]
        self.blob = BlobStore(self.scratch / "blob", (gateway, 0), self.token, "")
        self.blob.start()
        self.audit = AuditReceiver(self.runidd / "audit.sock", ClockTrace(self.out / "audit.jsonl"), self.groups,
                                   self.work / "workload/train.py", self.runtime / "bin/python3.13", self.observe_audit)
        common = {self.application: "/opt/app", self.work / "workload": "/opt/idd/train",
                  self.assets / "corpus-v1": "/datasets/corpus-v1", self.runtime: PY_ROOT,
                  self.assets / "runtime-lock.json": "/opt/idd/runtime-lock.json", self.runidd: "/run/idd"}
        if self.control:
            control = self.out / "control"
            control.mkdir()
            shutil.copyfile(HERE / "baseline_idtrain.py", control / "baseline_idtrain.py")
            shutil.copyfile(HERE / self.control, control / "idtrain.py")
            common[control] = "/opt/compare"
        for node in self.topology["nodes"]:
            role = node["id"]
            storage = self.storage[role] = self.scratch / (role + "-data")
            storage.mkdir()
            storage.chmod(0o777)
            mounts = [arg for source, remote in common.items() for arg in bind(source, remote)]
            mounts.extend(bind(storage, "/data", False))
            mounts.extend(bind(self.shared, "/shared", False))
            env = {
                "IDD_NODE_ID": role, "IDD_NODE_ROLE": node["role"],
                "IDD_TOPOLOGY_FILE": "/run/idd/topology.json",
                "IDD_BLOBSTORE_URL": f"http://{gateway}:{self.blob.server.server_port}",
                "IDD_BLOBSTORE_TOKEN": self.token,
                "IDD_CHECKPOINT_PROFILE": "juniper-single-host-v4",
                "PATH": PY_ROOT + "/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                "PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp", **DETERMINISM,
            }
            cpu = self.cpus[int(role[-1])] if role.startswith("worker-") else self.cpus[4 if role == "controller" else -1]
            name = self.net + "-" + role
            self.containers[role] = name
            container_id = docker("run", "-d", "--name", name, "--network", self.net, "--network-alias", role,
                                  "--label", "org.infracraftbench.role=" + role, "--label", f"org.infracraftbench.run={self.run_id}",
                                  "--user", "65534:65534", "--read-only", "--cap-drop", "ALL",
                                  "--security-opt", "no-new-privileges", "--tmpfs", "/tmp:rw,nosuid,nodev,size=128m",
                                  "--cpuset-cpus", str(cpu), "--memory", str(node["memory_bytes"]), "--memory-swap", str(node["memory_bytes"]),
                                  *mounts, *[arg for key, value in env.items() for arg in ("--env", f"{key}={value}")],
                                  self.image, "sleep", "infinity").stdout.strip()
            inspect = json.loads(docker("inspect", name).stdout)[0]
            pid = inspect["State"]["Pid"]
            group = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::")[-1]
            self.groups[group] = role
            self.cgroups[role] = Path("/sys/fs/cgroup" + group)
            self.tmp[role] = Path(f"/proc/{pid}/root/tmp")
            self.addresses[role] = inspect["NetworkSettings"]["Networks"][self.net]["IPAddress"]
            self.trace.record(op="container", role=role, container_id=container_id, node_pid=pid,
                              group=group, address=self.addresses[role], cpu=cpu, network_id=network["Id"])
        ips = [self.addresses[f"worker-{rank}"] for rank in range(4)]
        bpf = "tcp and (" + " or ".join("src host " + ip for ip in ips) + ") and ("
        bpf += " or ".join("dst host " + ip for ip in ips) + ")"
        self.packet_error = (self.out / "wire.log").open("wb")
        self.packet = subprocess.Popen(
            ["tcpdump", "-n", "-U", "-Z", "root", "-i", "br-" + network["Id"][:12], "-s", "64",
             "-w", str(self.out / "wire.pcap"), bpf], stdout=self.packet_error, stderr=self.packet_error)
        deadline = time.monotonic() + 20
        while self.packet.poll() is None and time.monotonic() < deadline:
            if "listening on" in (self.out / "wire.log").read_text():
                break
            time.sleep(.025)
        else:
            raise RuntimeError("packet observer failed to attach")

    def start(self):
        roles = ("io", "worker-0", "worker-1", "worker-2", "worker-3", "controller")
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(lambda role: self.deploy(role, "start"), roles))

    def deploy(self, role, action, check=True):
        started = time.monotonic_ns()
        # The contract allows 60 seconds. The rest covers docker exec.
        result = docker("exec", self.containers[role], "/opt/app/deploy.sh", action, check=False, timeout=65)
        self.trace.record(op="deploy", role=role, action=action, duration_ns=time.monotonic_ns() - started,
                          exit=result.returncode, stdout=result.stdout,
                          stderr=result.stderr)
        if check:
            result.check_returncode()
        return result

    def trainctl(self, action, target):
        result = docker("exec", "--env", "TRAIN_API_URL=http://controller:8080",
                        self.containers["controller"], "/opt/app/codebase/trainctl", action, target, "--json",
                        check=False)
        self.trace.record(op="cli", action=action, exit=result.returncode, stdout=result.stdout, stderr=result.stderr)
        return result

    def cli(self, action):
        result = self.trainctl(action, self.job)
        result.check_returncode()
        return json.loads(result.stdout)

    def probe_routes(self):
        """Health routes of both node kinds and the replies for a job that does not exist."""
        rows = {role + route: self.call(route, role=role) for role in ("controller", "worker-0")
                for route in ("/healthz", "/readyz")}
        rows["unknown"] = self.call("/api/v1/jobs/job-unknown")
        rows["unknown_cli_exit"] = self.trainctl("status", "job-unknown").returncode
        return rows

    def live_pids(self, role):
        """The node's processes, numbered as inside its container."""
        found = []
        for pid in (self.cgroups[role] / "cgroup.procs").read_text().split():
            try:
                rows = (Path("/proc") / pid / "status").read_text().splitlines()
            except (FileNotFoundError, ProcessLookupError):
                continue
            found.append(int(next(row for row in rows if row.startswith("NSpid:")).split()[-1]))
        return found

    def verify_deploy(self):
        def status(role):
            return json.loads(self.deploy(role, "status").stdout)
        roles = tuple(self.containers)
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            states = [list(pool.map(status, roles))]
            for i in range(5):
                if i == 0:
                    list(pool.map(lambda role: self.deploy(role, "start"), roles))
                time.sleep(1)
                states.append(list(pool.map(status, roles)))
        return {"roles": roles, "samples": states, "live_pids": [self.live_pids(role) for role in roles]}

    def cycle_io(self):
        """Stop the I/O node twice, look at its status, and start it again."""
        self.deploy("io", "stop")
        self.deploy("io", "stop")
        stopped = json.loads(self.deploy("io", "status", check=False).stdout)
        self.deploy("io", "start")
        return stopped

    def await_training(self, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if {record["rank"] for _, _, record in self.audit.rows if record["event"] == "step_end"} == set(range(4)):
                return True
            time.sleep(.1)
        raise TimeoutError(f"no step on all four ranks in {seconds} seconds")

    def job_reply(self, response):
        """Sample when the top-level state arrives, even in a streamed response."""
        body = bytearray()
        utf8 = codecs.getincrementaldecoder("utf-8-sig")()
        decode = json.JSONDecoder().raw_decode
        pending = ""
        while block := response.read1(65536):
            received = time.monotonic_ns()
            body.extend(block)
            pending = (pending + utf8.decode(block)).lstrip()
            # Consume complete members only. Events can contain their own
            # state fields, and the wire can split a key or an escaped string.
            while pending.startswith(("{", ",")):
                field = pending[1:].lstrip()
                try:
                    key, index = decode(field)
                    suffix = field[index:].lstrip()
                    if not suffix.startswith(":"):
                        break
                    field = suffix[1:].lstrip()
                    value, index = decode(field)
                except json.JSONDecodeError:
                    break
                if key == "state" and isinstance(value, str):
                    if value == "COMPLETED":
                        probe = {"response_ns": received}
                        try:
                            probe["peers"] = self.audit.exits()
                            probe["local"] = sha(self.shared / "ckpt" / self.job / "final.safetensors")
                        except OSError as error:
                            probe["error"] = repr(error)
                        self.completion = probe
                    # Still validate the entire response before accepting the job.
                    body.extend(response.read())
                    return json.loads(body)
                suffix = field[index:].lstrip()
                if not suffix.startswith((",", "}")):
                    break
                pending = suffix
        return json.loads(body)

    def call(self, endpoint, body=None, role="controller"):
        addr = self.addresses[role]
        port = {"controller": 8080, "io": 9100}.get(role, 8081)
        payload = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(f"http://{addr}:{port}{endpoint}", data=payload,
                                         headers={"Content-Type": "application/json"})
        started = time.monotonic_ns()
        try:
            response = urllib.request.urlopen(request, timeout=8)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            if (response.status == 200 and role == "controller" and self.job
                    and endpoint == f"/api/v1/jobs/{self.job}" and not hasattr(self, "completion")):
                result = response.status, self.job_reply(response)
            else:
                result = response.status, json.load(response)
        self.trace.record(op="http", role=role, endpoint=endpoint, body=body, status=result[0], reply=result[1],
                          started_ns=started)
        return result

    def submit(self, job, fallback_name=None):
        self.submitted_ns = time.monotonic_ns()
        code, reply = self.call("/api/v1/jobs", job)
        if code == 400 and fallback_name is not None:
            # The first response remains in host.jsonl for S3-API. Obtain the
            # independent training evidence even if the name was rejected.
            self.submitted_ns = time.monotonic_ns()
            code, reply = self.call("/api/v1/jobs", {**job, "name": fallback_name})
        if code != 201:
            raise RuntimeError(f"job submission rejected ({code}): {reply}")
        return self.accept(job, reply["id"])

    def submit_cli(self, job):
        """Submit through trainctl. If that fails, HTTP still supplies the training evidence."""
        source = self.storage["controller"] / "submitted-job.json"
        source.write_text(json.dumps(job))
        source.chmod(0o644)
        self.submitted_ns = time.monotonic_ns()
        try:
            result = self.trainctl("submit", "/data/submitted-job.json")
            result.check_returncode()
            return self.accept(job, json.loads(result.stdout)["id"])
        except (subprocess.SubprocessError, ValueError, KeyError, TypeError):
            return self.submit(job)

    def accept(self, job, identity):
        self.job = identity
        self.steps = job["max_steps"]
        self.blob.scope = self.job
        return self.job

    def archive_storage(self, role, storage):
        # The stopped container can leave sockets, pipes and links in /data.
        # Record their presence without opening them or following host paths.
        def skip_special(directory, names):
            ignored = []
            for name in names:
                path = Path(directory) / name
                mode = path.lstat().st_mode
                if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                    self.trace.record(op="archive_skip", role=role, path=str(path.relative_to(storage)),
                                      mode=stat.filemode(mode))
                    ignored.append(name)
            return ignored

        shutil.copytree(storage, self.out / (role + "-data"), ignore=skip_special, symlinks=True)

    def close(self, on_stopped=None):
        # A failed observation must not prevent the remaining teardown steps
        # or discard the terminal result. Report failures to the reducer.
        errors = []

        @contextlib.contextmanager
        def attempt(step):
            try:
                yield
            except Exception as error:
                errors.append(f"{step}: {error!r}")

        with attempt("stop"):
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                list(pool.map(lambda role: self.deploy(role, "stop", check=False), self.containers))
        for role, name in self.containers.items():
            group = self.cgroups.get(role)
            if not group:
                continue
            with attempt(f"stop_cgroup {role}"):
                resident = (group / "cgroup.procs").read_text().split()
                self.trace.record(op="stop_cgroup", role=role, pids=resident, container=name)
        if on_stopped is not None:
            with attempt("final inventory"):
                on_stopped()
        removed = not self.containers
        if self.containers:
            with attempt("remove"):
                result = docker("rm", "-f", *self.containers.values(), check=False)
                removed = result.returncode == 0
                self.trace.record(op="remove", exit=result.returncode, stdout=result.stdout, stderr=result.stderr)
        if self.packet:
            with attempt("packet capture"):
                self.packet.send_signal(signal.SIGINT)
                try:
                    self.packet.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.packet.kill()
                    self.packet.wait(timeout=10)
                    raise
        if self.packet_error:
            with attempt("packet log"):
                self.packet_error.close()
        if self.observer:
            with attempt("phase observer"):
                self.observer.close()
        if self.audit:
            with attempt("audit receiver"):
                self.audit.close()
            with attempt("audit log"):
                self.audit.trace.out.close()
        if self.blob:
            with attempt("blobstore"):
                self.blob.close()
            with attempt("blob log"):
                shutil.copyfile(self.scratch / "blob/blob.jsonl", self.out / "blob.jsonl")
        if removed:
            for role, storage in self.storage.items():
                with attempt(f"archive {role}"):
                    self.archive_storage(role, storage)
        with attempt("network_remove"):
            for _ in range(3):
                result = docker("network", "rm", self.net, check=False)
                if result.returncode == 0:
                    break
                time.sleep(1)
            self.trace.record(op="network_remove", exit=result.returncode, stdout=result.stdout, stderr=result.stderr)
        with attempt("scratch"):
            shutil.rmtree(self.scratch)
        with attempt("host log"):
            self.trace.out.close()
        return errors

    def wait(self, seconds=100):
        """Return the terminal job, or the job as last seen when the time is up."""
        deadline = time.monotonic() + seconds
        while True:
            status, body = self.call(f"/api/v1/jobs/{self.job}")
            if status != 200:
                raise RuntimeError(f"query failed: {status} {body}")
            if body["state"] in {"COMPLETED", "FAILED", "CANCELLED"} or time.monotonic() >= deadline:
                return body
            time.sleep(.25)
