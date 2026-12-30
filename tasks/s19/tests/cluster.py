"""Single-host S19 node lifecycle and HTTP observations."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import time
from urllib.request import build_opener, ProxyHandler, Request
from urllib.error import HTTPError

HERE = Path(__file__).resolve().parent
ROLES = ("controller", *(f"worker-{rank}" for rank in range(4)))
IMAGE = "infracraftbench-s19-runtime:dev"
PYTHON = "/opt/infracraftbench/torch-venv/bin/python"
OPENER = build_opener(ProxyHandler({}))
IGNORED = (".git", "__pycache__", "build")      # left out of a submission wherever it is read


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def reject_constant(value):
    raise ValueError("non-finite JSON number " + value)


def finite(text):
    value = float(text)
    if value - value:
        reject_constant(text)
    return value


def strict_json(text):
    """JSON written by the submission. NaN and infinities are refused, because no evidence file can hold them."""
    return json.loads(text, parse_constant=reject_constant, parse_float=finite)


def digest(path):
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
    return checksum.hexdigest()


def source_digest(root):
    """Digest of the files that are copied for the build. A symbolic link or special file among them is refused."""
    checksum = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        mode = path.lstat().st_mode
        if stat.S_ISLNK(mode):
            raise ValueError("submission contains a symlink: " + relative.as_posix())
        if stat.S_ISDIR(mode):
            continue
        if not stat.S_ISREG(mode):
            raise ValueError("submission contains a special file: " + relative.as_posix())
        checksum.update(relative.as_posix().encode() + b"\0" + bytes.fromhex(digest(path)) + b"\n")
    return checksum.hexdigest()


class Docker:
    def __init__(self):
        self.command = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
        self.run_id = os.environ["CB_SINGLE_HOST_RUN"]
        self.label = "org.infracraftbench.run=" + self.run_id
        self.uid = f"{os.getuid()}:{os.getgid()}"

    def __call__(self, *args, timeout=60, check=True, stderr=subprocess.STDOUT):
        return subprocess.run([*self.command, *map(str, args)], check=check, timeout=timeout,
                              stdout=subprocess.PIPE, stderr=stderr, text=True, errors="replace")

    def bounded(self, *args, timeout, stderr=subprocess.STDOUT):
        """Exit status and output of a command of the submission. Status 124 means that its limit expired."""
        try:
            proc = self(*args, timeout=timeout, check=False, stderr=stderr)
            return proc.returncode, proc.stdout
        except subprocess.TimeoutExpired as error:
            output = error.stdout or ""
            return 124, output.decode(errors="replace") if isinstance(output, bytes) else output

    def run(self, name, *args, timeout):
        """One container from start to exit. Status 125 means that the engine did not start it: try once more."""
        for _ in range(2):
            try:
                code, output = self.bounded("run", "--rm", "--name", name, "--label", self.label, *args,
                                            timeout=timeout)
            finally:
                self.remove(name)
            if code != 125:
                break
        return code, output

    def remove(self, name):
        try:
            self("rm", "-f", name, check=False)
        except subprocess.TimeoutExpired:
            pass    # The supervisor removes what is left with the label of this run.


class Runtime:
    def __init__(self, directory):
        self.directory = directory.resolve()
        self.dataset = self.directory / "corpus-v1"
        self.lock = self.directory / "runtime-lock.json"
        manifest = self.dataset / "manifest.json"
        if digest(manifest) != json.loads(self.lock.read_text())["dataset_manifest_sha256"]:
            raise ValueError("S19 corpus manifest does not match the runtime lock")

    def options(self):
        return ["-v", f"{self.dataset}:/datasets/corpus-v1:ro",
                "-v", f"{self.lock}:/opt/heron/runtime-lock.json:ro"]


def build(docker, source, directory):
    app = directory / "app"
    started = time.monotonic_ns()
    name = "s19-build-" + hashlib.sha256(str(directory).encode()).hexdigest()[:16]
    try:
        shutil.copytree(source, app, ignore=shutil.ignore_patterns(*IGNORED))
    except (OSError, shutil.Error) as error:
        code, output = 1, f"the source tree cannot be copied: {error}\n"
    else:
        code, output = docker.run(name, "--network", "none", "--label", "org.infracraftbench.role=build",
                                  "--user", docker.uid, "--cap-drop", "ALL", "-v", f"{app}:/opt/app", IMAGE,
                                  "/opt/app/build.sh", timeout=600)
    log = directory / "build.log"
    log.write_text(output + f"\nbuild.sh: exit status {code}\n")
    return app, {"exit_code": code, "offline": True,
                 "duration_ms": (time.monotonic_ns() - started) // 1_000_000, "log": log.name}


class Cluster:
    def __init__(self, docker, runtime, app, directory, *, proxied=False, pinned=False):
        self.docker, self.runtime, self.app, self.directory = docker, runtime, app, directory
        self.network = "s19-" + hashlib.sha256(str(directory).encode()).hexdigest()[:16]
        self.ids = {}
        self.owned_names = []
        self.info = {}
        self.starts = {}
        self.stops = {}
        self.idle_pids = {}
        self.shared = directory / "shared"
        self.shared.mkdir()
        (self.shared / "ckpt").mkdir()
        self.audit_mounts = {}
        self.cores = sorted(os.sched_getaffinity(0))[:6] if pinned else []
        self.proxy = self.network + "-proxy" if proxied else None
        self.controls = directory / "controls"
        self.controls.mkdir()
        self.workload = directory / 'workload'
        shutil.copytree(HERE / 'evaluator' / 'oracle_workload', self.workload)
        shutil.copyfile(HERE / 'instrumentation' / 'sitecustomize.py', self.workload / 'sitecustomize.py')

    def provision(self):
        """Create the network and the idle nodes. Nothing of the submission runs yet, so a failure is retried once."""
        try:
            self._provision()
        except (OSError, ValueError, LookupError, subprocess.SubprocessError):
            self.cleanup()
            for record in (self.ids, self.owned_names, self.info, self.idle_pids):
                record.clear()
            self._provision()

    def _provision(self):
        self.docker("network", "create", "--internal", "--label", self.docker.label, self.network)
        if self.proxy:
            self.docker("run", "-d", "--init", "--name", self.proxy, "--network", self.network, "--network-alias",
                        "management-proxy", "--label", self.docker.label, "--label", "org.infracraftbench.role=fault-proxy",
                        "--user", self.docker.uid, "--cap-drop", "ALL", "--read-only",
                        "-v", f"{HERE / 'management_proxy.py'}:/proxy.py:ro",
                        "-v", f"{self.controls}:/controls:ro", IMAGE, "python3", "/proxy.py")
        self.topology = self.directory / "topology.json"
        dump(self.topology, {"nodes": [
            {"id": role, "role": "controller" if role == "controller" else "worker", "address": role}
            for role in ROLES], "controller_api": "http://controller:7400",
            "ckpt_root": "/shared/ckpt", "dataset": "/datasets/corpus-v1",
            "workload_dir": "/opt/heron/workload", "python": PYTHON,
            "runtime_lock": "/opt/heron/runtime-lock.json", "audit_socket": "/run/heron/audit.sock"})
        for role in ROLES:
            state = self.directory / role
            state.mkdir(exist_ok=True)
            sock_dir = self.audit_mounts.get(role)
            socket_mount = ["-v", f"{sock_dir}:/run/heron:ro"] if sock_dir else []
            proxy_env = ["-e", "HTTP_PROXY=http://management-proxy:7800",
                         "-e", "NO_PROXY=controller,localhost,127.0.0.1"] if self.proxy and role == "controller" else []
            cpuset = []
            if self.cores:
                cores = self.cores[4:] if role == "controller" else [self.cores[int(role[-1])]]
                cpuset = ["--cpuset-cpus", ",".join(map(str, cores))]
            name = self.network + "-" + role
            self.owned_names.append(name)
            cid = self.docker(
                "run", "-d", "--init", "--name", name, "--network", self.network, "--network-alias", role,
                "--label", self.docker.label, "--label", f"org.infracraftbench.role={role}",
                "--user", self.docker.uid, "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "--read-only", "--tmpfs", "/tmp:rw,size=512m", "--shm-size", "256m",
                "--cpus", "2" if role == "controller" else "1", "--memory",
                "4g" if role == "controller" else "2g", "--pids-limit", "160",
                "-e", f"HERON_NODE_ID={role}", "-e", f"HERON_NODE_ROLE={('controller' if role == 'controller' else 'worker')}",
                "-e", "HERON_TOPOLOGY_FILE=/etc/heron-topology.json",
                "-v", f"{self.topology}:/etc/heron-topology.json:ro",
                "-v", f"{self.app}:/opt/app:ro",
                "-v", f"{self.workload}:/opt/heron/workload:ro",
                "-v", f"{self.shared}:/shared", "-v", f"{state}:/data/heron",
                *cpuset, *proxy_env, *socket_mount, *self.runtime.options(), IMAGE, "sleep", "infinity").stdout.strip()
            self.ids[role] = name
            info = json.loads(self.docker("inspect", cid).stdout)[0]
            self.idle_pids[role] = self.processes(role)
            self.info[role] = {"id": cid, "init_pid": info["State"]["Pid"],
                               "address": info["NetworkSettings"]["Networks"][self.network]["IPAddress"],
                               "image": info["Image"], "baseline_pids": sorted(self.idle_pids[role]),
                               "root_read_only": info["HostConfig"]["ReadonlyRootfs"],
                               "mounts": [{"destination": mount["Destination"], "rw": mount["RW"]}
                                          for mount in info["Mounts"]],
                               "limits": {k: info["HostConfig"][k] for k in ("NanoCpus", "CpusetCpus", "Memory", "PidsLimit")}}
        dump(self.directory / "containers.json", self.info)

    def deploy(self, role, action):
        started = time.monotonic_ns()
        # Only a successful start has to keep standard error empty.
        code, output = self.docker.bounded("exec", self.ids[role], "/opt/app/deploy.sh", action, timeout=85,
                                           stderr=subprocess.STDOUT if action == "start" else subprocess.PIPE)
        return {"role": role, "action": action, "started_ns": started, "at_ns": time.monotonic_ns(),
                "exit_code": code, "output": output.strip()}

    def heronctl(self, *args):
        code, output = self.docker.bounded("exec", "-e", "HERON_API_URL=http://controller:7400",
                                           self.ids["controller"], "/opt/app/build/bin/heronctl", *args,
                                           timeout=30, stderr=subprocess.PIPE)
        return {"args": list(args), "exit_code": code, "output": output}

    def start(self):
        """Run deploy.sh start on every node and return the nodes on which it failed."""
        with ThreadPoolExecutor(max_workers=4) as executor:
            rows = list(executor.map(lambda role: self.deploy(role, "start"), ROLES[1:]))
        self.starts = {row["role"]: row for row in [*rows, self.deploy("controller", "start")]}
        dump(self.directory / "start.json", self.starts)
        return [role for role, row in self.starts.items() if row["exit_code"]]

    def http(self, path, *, role="controller", method="GET", body=None, raw=False):
        port = 7400 if role == "controller" else 7401
        address = self.info[role]["address"]
        request = Request(f"http://{address}:{port}{path}", data=body, method=method,
                          headers={"Content-Type": "application/json"})
        try:
            try:
                response = OPENER.open(request, timeout=3)
            except HTTPError as error:
                response = error
            with response:
                body = response.read().decode(errors="replace")
        except (OSError, HTTPException) as error:
            return {"at_ns": time.monotonic_ns(), "status": 0, "body": str(error)}
        at_ns = time.monotonic_ns()
        if not raw:
            try:
                body = strict_json(body)
            except (ValueError, RecursionError):
                pass    # The body stays text. The checks of this response then find no JSON document.
        return {"at_ns": at_ns, "status": response.status, "body": body}

    def oversized_submit(self):
        """POST a specification of 1 MiB and one byte. A server may answer and close before it has read the body."""
        body = b'{"api_version": "heron/v2"}'.ljust((1 << 20) + 1)
        connection = HTTPConnection(self.info["controller"]["address"], 7400, timeout=5)
        try:
            try:
                connection.request("POST", "/v1/jobs", body, {"Content-Type": "application/json"})
            except (BrokenPipeError, ConnectionResetError):
                pass
            response = connection.getresponse()
            text = response.read(1 << 16).decode(errors="replace")
        except (OSError, HTTPException) as error:
            return {"at_ns": time.monotonic_ns(), "status": 0, "body": str(error)}
        finally:
            connection.close()
        try:
            return {"at_ns": time.monotonic_ns(), "status": response.status, "body": strict_json(text)}
        except ValueError:
            return {"at_ns": time.monotonic_ns(), "status": response.status, "body": text}

    def processes(self, role):
        stdout = self.docker("top", self.ids[role], "-eo", "pid,args").stdout
        return {int(values[0]) for line in stdout.splitlines()[1:] if (values := line.split()) and values[0].isdigit()}

    def close(self):
        with ThreadPoolExecutor(max_workers=5) as executor:
            def stop(role):
                observations = []
                for _ in range(2):
                    row = self.deploy(role, "stop")
                    for _ in range(5):      # A killed process needs a moment to leave the process table.
                        row["remaining_pids"] = sorted(self.processes(role) - self.idle_pids.get(role, set()))
                        if not row["remaining_pids"]:
                            break
                        time.sleep(0.2)
                    observations.append(row)
                return observations
            self.stops = dict(zip(self.ids, executor.map(stop, self.ids)))
        dump(self.directory / "stop.json", self.stops)

    def cleanup(self):
        for name in reversed(self.owned_names):
            self.docker.remove(name)
        if self.proxy:
            _, logs = self.docker.bounded("logs", self.proxy, timeout=60)
            (self.directory / "proxy.jsonl").write_text(logs)
            self.docker.remove(self.proxy)
        self.docker.bounded("network", "rm", self.network, timeout=60)
