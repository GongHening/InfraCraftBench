"""Fresh nine-node container topology. All participant commands run without host privileges."""
import concurrent.futures
import hashlib
import json
import os
import shlex
import signal
import shutil
import stat
import socket
import struct
import subprocess
import time
import uuid
from pathlib import Path

NODES = ["coord", *(f"data-{n}" for n in range(4)), *(f"trainer-{n}" for n in range(4))]
UID = 20000
BUILD_LIMIT_S = 3600
RUN_LABEL = "org.infracraftbench.run"


def labels(role):
    return ["--label", RUN_LABEL + "=" + os.environ["CB_SINGLE_HOST_RUN"],
            "--label", "org.infracraftbench.role=" + role]


def command(argv, **kwargs):
    return subprocess.run(list(map(str, argv)), stdin=subprocess.DEVNULL, check=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kwargs)


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write(path, data, mode=0o644):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data if isinstance(data, bytes) else data.encode())
    path.chmod(mode)


def mount(src, dst, ro=True):
    return ["--mount", f"type=bind,src={src},dst={dst}" + (",readonly" if ro else "")]


def parallel(fn, items):
    items = list(items)
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(12,len(items))) as pool:
        return list(pool.map(fn,items))


def quiet(argv):
    """Cleanup. What it leaves behind is not an observation of the submission."""
    return subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def prepare_build(args, lock, work, cpus):
    app = work / "app"
    shutil.copytree(args.submission, app)
    command(["chown","-hR",str(UID),app])
    log = args.out / "build.log"
    # Exit 125 with an engine error means that the container never ran. Only then is it started again.
    for _ in range(3):
        name = "wren-build-" + uuid.uuid4().hex[:12]
        cmd = ["docker","run","--name",name,*labels("build"),"--network","none","--cpuset-cpus",",".join(map(str,cpus)),
               "--cap-drop","ALL","--security-opt","no-new-privileges","--user",str(UID),"--read-only",
               "--tmpfs","/tmp:rw,exec,nosuid,nodev,size=4g","-e","HOME=/tmp","-e","GOCACHE=/tmp/go",
               "-e","CARGO_HOME=/tmp/cargo","--workdir","/opt/app",*mount(app,"/opt/app",False),
               lock["image_digest"],"bash","build.sh"]
        started = time.monotonic()
        with log.open("wb") as stream:
            run = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT)
            try:
                code = run.wait(BUILD_LIMIT_S)
            except subprocess.TimeoutExpired:
                quiet(["docker","kill",name])
                run.wait()
                code = 124
                stream.write(f"\nbuild.sh exceeded {BUILD_LIMIT_S} s\n".encode())
        duration = time.monotonic() - started
        try:
            inspection = json.loads(command(["docker","inspect",name]).stdout)[0]
        except subprocess.CalledProcessError:
            inspection = None
        quiet(["docker","rm","-f",name])
        if code == 0 or inspection and not inspection["State"].get("Error"):
            break
    isolated = bool(inspection) and (inspection["HostConfig"]["NetworkMode"] == "none"
                                     and inspection["Image"] == lock["image_digest"])
    artifacts = []
    for rel in ("build/bin/wren-coord", "build/bin/wren-worker", "bin/wren-trainer"):
        entry = app / rel
        if entry.is_file() and not entry.is_symlink():
            mode = entry.lstat().st_mode
            artifacts.append({"path":rel, "regular":stat.S_ISREG(mode), "mode":stat.S_IMODE(mode),"sha256":sha(entry)})
    return {"log":"build.log","duration_s":duration,"exit_code":code,"network_disabled":isolated,"artifacts":artifacts}


class Topology:
    def __init__(self, args, lock, work, app, cpus):
        self.args, self.lock, self.work, self.app, self.cpus = args, lock, work, app, cpus
        self.name = "wren-" + uuid.uuid4().hex[:12]
        self.containers, self.pids, self.ips, self.groups = {}, {}, {}, {}
        self.environment = {}
        self.inspections = {}
        self.quotas = {}
        self.control = self.name + "-control"
        self.ssh = ["ssh","-o","ConnectTimeout=15","-o","BatchMode=yes","-o","IdentitiesOnly=yes",
                    "-o",f"UserKnownHostsFile={work}/hostkeys","-o","StrictHostKeyChecking=yes","-o","LogLevel=ERROR",
                    "-i",str(work / "client_key")]
        self.closed = False

    def init(self):
        w = self.work
        w.mkdir(mode=0o700,parents=True,exist_ok=True)
        for key in ("host_key","client_key"):
            command(["ssh-keygen","-q","-N","","-t","ed25519","-f",w/key])
        self.shared = w/"shared"
        (self.shared/"ckpt").mkdir(parents=True)
        os.chown(self.shared/"ckpt",UID,UID)
        self.control_run = w/"control"
        self.control_run.mkdir()
        os.chown(self.control_run,UID,UID)
        priv = w/"connection"
        priv.mkdir()
        shutil.copy(w/"client_key",priv/"id_ed25519")
        os.chown(priv/"id_ed25519",UID,UID)
        write(priv/"config", "Host *\n  BatchMode yes\n  IdentitiesOnly yes\n  IdentityFile /run/connection/id_ed25519\n"
              "  StrictHostKeyChecking yes\n  UserKnownHostsFile /run/connection/known_hosts\n")
        write(w/"sshd_config", "Port 22\nListenAddress 0.0.0.0\nHostKey /run/observer/host_key\n"
              "AuthorizedKeysFile /etc/wren_authorized_keys\nPasswordAuthentication no\nKbdInteractiveAuthentication no\n"
              "PermitRootLogin no\nUsePAM no\nAllowUsers wren\nAllowTcpForwarding no\nX11Forwarding no\nPermitTunnel no\n"
              "PermitUserEnvironment no\nPidFile /run/sshd/pid\nPrintMotd no\nStrictModes no\nLogLevel ERROR\n")
        command(["docker","network","create","--internal","--label",RUN_LABEL+"="+os.environ["CB_SINGLE_HOST_RUN"],self.name])
        network = json.loads(command(["docker", "network", "inspect", self.name]).stdout)[0]
        self.gateway = network["IPAM"]["Config"][0]["Gateway"]
        parallel(self._node,enumerate(NODES))
        host_pub = (w/"host_key.pub").read_text().split()[:2]
        write(w/"hostkeys","".join(f"{ip} {' '.join(host_pub)}\n" for ip in self.ips.values()))
        shutil.copy(w/"hostkeys",priv/"known_hosts")
        def inv(node):
            return {"id":node,"host":self.ips[node],"ssh":"wren@"+self.ips[node],
                    "state_dir":"/data/wren/"+("coord" if node=="coord" else "worker" if node.startswith("data-") else "trainer")}
        self.inventory = {"format":"s20-inventory-v1","app_root":"/opt/app","dataset":"/datasets/wren-corpus-v1",
                          "python":"/opt/s20/bin/python3","checkpoint_root":"/shared/ckpt","coordinator":inv("coord"),
                          "data_nodes":[inv(n) for n in NODES if n.startswith("data-")],
                          "trainer_nodes":[inv(n) for n in NODES if n.startswith("trainer-")]}
        write(self.control_run/"inventory.json",json.dumps(self.inventory))
        parallel(self.start_sshd, NODES)
        command(["docker","run","-d","--name",self.control,*labels("deployment"),"--network",self.name,"--cpuset-cpus",str(self.cpus[-1]),
                 "--cap-drop","ALL","--security-opt","no-new-privileges","--user",str(UID),"--read-only",
                 "--tmpfs","/tmp:rw,exec,size=4g","-e","HOME=/tmp","-e","PYTHONDONTWRITEBYTECODE=1",
                 "--memory","2g","--memory-swap","2g","--pids-limit","640","-w","/opt/app",
                 *mount(self.app,"/opt/app"),*mount(self.control_run,"/run/wren",False),*mount(priv,"/run/connection"),
                 *mount(priv/"config","/etc/ssh/ssh_config"),self.lock["image_digest"],"sleep","infinity"])
        return self

    def _node(self, item):
        index, node = item
        name = self.name+"-"+node
        self.containers[node] = name
        d = self.work/node
        for path in ("run","audit","private"):
            (d/path).mkdir(mode=0o755,parents=True)
        (d/"private").chmod(0o700)
        shutil.copy(self.work/"host_key",d/"private/host_key")
        cpu = self.cpus[:2] if node=="coord" else [self.cpus[index+1]]
        mb = 2048 if node.startswith("data-") else 4096
        command(["docker","run","-d","--name",name,*labels(node),"--hostname",node,"--network",self.name,"--read-only",
                 "--cpuset-cpus",",".join(map(str,cpu)),"--cpus",str(len(cpu)),"--memory",f"{mb}m","--memory-swap",f"{mb}m",
                 "--security-opt","no-new-privileges","--pids-limit","640",
                 "--tmpfs",f"/data:rw,exec,size=4g,uid={UID},mode=0755",
                 "--tmpfs","/tmp:rw,exec,nosuid,nodev,size=1g,mode=1777","--tmpfs","/run/sshd:rw,size=1m",
                 *mount(self.app,"/opt/app"),*mount(self.args.canonical_workload,"/opt/idd/train"),
                 *mount(self.args.runtime_lock,"/opt/idd/runtime-lock.json"),*mount(self.args.dataset,"/datasets/wren-corpus-v1"),
                 *mount(self.shared,"/shared",not node.startswith("trainer-")),*mount(d/"run","/run/wren"),*mount(d/"audit","/run/idd"),
                 *mount(d/"private","/run/observer"),*mount(self.work/"sshd_config","/etc/wren_sshd_config"),
                 *mount(self.work/"client_key.pub","/etc/wren_authorized_keys"),self.lock["image_digest"],
                 "/usr/bin/tini","-s","--","/usr/sbin/sshd","-D","-e","-f","/etc/wren_sshd_config"])
        inspect = json.loads(command(["docker","inspect",name]).stdout)[0]
        self.inspections[node] = {"id": inspect["Id"], "image": inspect["Image"], "name": name,
                                  "mounts": inspect["Mounts"], "host_config": inspect["HostConfig"]}
        pid = inspect["State"]["Pid"]
        self.pids[node] = pid
        self.ips[node] = inspect["NetworkSettings"]["Networks"][self.name]["IPAddress"]
        cg = Path("/sys/fs/cgroup") / Path(f"/proc/{pid}/cgroup").read_text().strip().split("::")[1].lstrip("/")
        self.groups[node] = cg
        quota, period = map(int,(cg/"cpu.max").read_text().split())
        self.quotas[node] = quota, period
        observed = {"vcpus": quota/period,"memory_bytes":int((cg/"memory.max").read_text()),"image_digest":inspect["Image"]}
        if observed != {"vcpus":len(cpu),"memory_bytes":mb<<20,"image_digest":self.lock["image_digest"]}:
            raise RuntimeError(f"node {node} isolation mismatch: {observed}")
        # Prove that this node's mounted content and CPU runtime match the lock.
        self.environment[node] = observed

    def verify(self, node):
        program = Path(__file__).with_name("runtime_probe.py").read_text()
        result = command(["docker","exec",self.containers[node],"/opt/s20/bin/python3","-I","-c",program])
        observed = json.loads(result.stdout)
        if any(self.lock[k] != observed[k] for k in observed if k != "python_realpath"):
            raise RuntimeError(f"{node}: runtime attestation differs from lock: {observed}")
        self.environment[node]["cpu_isa"] = observed["cpu_isa"]
        return observed

    def start_sshd(self, node):
        deadline = time.monotonic()+60
        problem = None
        while time.monotonic()<deadline:
            try:
                result = subprocess.run(self.ssh_cmd(node,["true"]),capture_output=True,timeout=20)
                if result.returncode == 0:
                    return
                problem = result.stderr
            except subprocess.TimeoutExpired as error:
                problem = error
            time.sleep(.1)
        raise RuntimeError(f"{node}: SSH failed: {problem!r}")

    def processes(self, node):
        return [int(pid) for pid in (self.groups[node] / "cgroup.procs").read_text().split()]

    def signal_process(self, node, pid, signum, *, publication=None):
        try:
            descriptor = os.pidfd_open(pid)
        except ProcessLookupError:
            return False
        try:
            if pid not in self.processes(node):
                return False
            status = Path(f"/proc/{pid}/status").read_text().splitlines()
            uid = next(int(line.split()[1]) for line in status if line.startswith("Uid:"))
            if uid != UID:
                raise RuntimeError(f"attempted to signal a system process within {node}")
            if publication is not None:
                publication["signal_ns"] = time.monotonic_ns()
            signal.pidfd_send_signal(descriptor, signum)
            return True
        except (FileNotFoundError, ProcessLookupError):
            return False
        finally:
            os.close(descriptor)

    def socket_inodes(self, node, source, dest):
        """Find client sockets still backed by a file in this node's network namespace."""
        proc = Path("/proc") / str(self.pids[node])
        def endpoint(address, ipv6):
            ip, port = address
            packed = socket.inet_aton(ip)
            if ipv6:
                packed = bytes(10) + b"\xff\xff" + packed
            # procfs prints each 32-bit word in host byte order.
            host = "".join(f"{word:08X}" for word, in struct.iter_unpack("=I", packed))
            return f"{host}:{port:04X}"

        inodes = set()
        for table in ("tcp", "tcp6"):
            local = endpoint(source, table == "tcp6")
            remote = endpoint(dest, table == "tcp6")
            rows = (proc / "net" / table).read_text().splitlines()
            if not rows or "inode" not in rows[0]:
                raise ValueError(f"missing {table} header")
            for row in rows[1:]:
                cols = row.split()
                if cols[1] == local and cols[2] == remote and cols[9] != "0":
                    inodes.add(f"socket:[{cols[9]}]")
        return inodes

    def socket_owner(self, node, source, dest):
        inodes = self.socket_inodes(node, source, dest)
        if not inodes:
            return None
        for pid in self.processes(node):
            fd = Path("/proc") / str(pid) / "fd"
            try:
                for entry in fd.iterdir():
                    try:
                        if entry.readlink().as_posix() in inodes:
                            return pid
                    except (FileNotFoundError, ProcessLookupError):
                        pass
            except (FileNotFoundError, ProcessLookupError):
                pass
        return None

    def root(self, node):
        return Path("/proc") / str(self.pids[node]) / "root"

    def run_file(self, node, path, data):
        relative = Path(path).relative_to("/run/wren")
        write(self.work / node / "run" / relative, data)

    def serve_pid(self, node):
        role = "coord" if node == "coord" else "worker"
        path = self.root(node) / "data/wren" / role / f"{role}.pid"
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
            with os.fdopen(descriptor, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    return None
                inner = int(stream.read(16))
        except (OSError, ValueError):
            return None
        for pid in self.processes(node):
            try:
                lines = (Path("/proc") / str(pid) / "status").read_text().splitlines()
            except (FileNotFoundError, ProcessLookupError):
                continue
            nspid = next((line.split()[-1] for line in lines if line.startswith("NSpid:")), None)
            if nspid == str(inner):
                return pid
        return None

    def ssh_cmd(self,node,argv,env=None):
        args = ["env","-i","PATH=/opt/rust/bin:/usr/local/go/bin:/usr/bin:/bin","HOME=/tmp","LANG=C.UTF-8",
                "PYTHONDONTWRITEBYTECODE=1",*(f"{k}={v}" for k,v in (env or {}).items()),*map(str,argv)]
        return [*self.ssh,"wren@"+self.ips[node],"exec "+shlex.join(args)]

    def deploy(self, action, extra=(), timeout=900):
        argv = ["docker","exec",self.control,"bash","/opt/app/deploy.sh",action,"--inventory","/run/wren/inventory.json",*extra]
        return subprocess.run(argv,capture_output=True,timeout=timeout)

    def close(self):
        if self.closed:
            return
        self.closed=True
        for name in [self.control,*self.containers.values()]:
            quiet(["docker","rm","-f",name])
        quiet(["docker","network","rm",self.name])
