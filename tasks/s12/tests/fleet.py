"""Private Docker deployment for the S12 evaluator."""
import base64
import contextlib
import ctypes
import itertools
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import threading
import time
import traceback
import urllib.parse
import uuid

MODEL = "sim-7b-v1"
DEVICES = ("d1", "d2", "d3", "d4")
REQUEST_LIMIT_S = 300  # An answer that is still trickling in by then is cut off.
MODEL_BYTES = 1811939328
ADAPTER_BYTES = 16777216
BLOCK_BYTES = 1048576
CUT_BYTES = 5 * BLOCK_BYTES      # A cut transfer ends after these bytes,
ALTERED_BYTE = 8 * BLOCK_BYTES   # an altered one has a wrong bit here
STALLED_BYTES = BLOCK_BYTES      # and a stalled one stops here until the disturbance ends.
ADMIN_SERVICE = "simaccel.admin.v0.SimAccelAdmin"
PUBLIC_SERVICE = "simaccel.v0.SimAccel"


def b64(value):
    return base64.b64encode(value).decode()


def write_json(path, value):
    # Escaped output also holds the lone surrogates that a submission may put into its JSON strings.
    path.write_text(json.dumps(value, separators=(",", ":")) + "\n")


def again(action, *args):
    """Repeat a failed read-only collection step of the evaluator once."""
    try:
        return action(*args)
    except (OSError, ValueError, subprocess.SubprocessError):
        return action(*args)


def mount(source, target, writable=False):
    return ["--mount", f"type=bind,src={source},dst={target}" + ("" if writable else ",readonly")]


def client_mounts(runtime):
    """Match the public files in the agent image. Never bind the runtime directory."""
    files = ("lib/libsimaccel.so", "lib/libsimtok.so", "share/simtok-v0.merges")
    args = []
    for name in files:
        source = runtime / name
        if not source.is_file() or source.resolve() != runtime.resolve() / name:
            raise ValueError(f"invalid public client file: {source}")
        args.extend(mount(source, "/opt/infracraftbench/" + name))
    return args


def writable(path):
    path.mkdir(parents=True, exist_ok=True)
    path.chmod(0o777)
    return path


def file_hash(path):
    with path.open("rb") as stream:
        digest = hashlib.sha256()
        while block := stream.read(1024 * 1024):
            digest.update(block)
        return digest.hexdigest()


def fixture(directory, release, kind, size, marker):
    directory.mkdir(parents=True, exist_ok=True)
    name = "weights-0000.bin" if kind == "model" else "adapter-0000.bin"
    path = directory / name
    with path.open("wb") as stream:
        stream.write(marker)
        stream.truncate(size)
    manifest = {
        "base": None if kind == "model" else MODEL,
        "files": [{"bytes": size, "name": name, "sha256": file_hash(path)}],
        "kind": kind, "release": release, "total_bytes": size,
    }
    encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    (directory / "MANIFEST.json").write_bytes(encoded)
    return encoded, manifest["files"]


def headers_lower(items):
    return {key.lower(): value for key, value in items}


class BlobServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128

    def __init__(self, address, objects, token, observations):
        super().__init__(address, BlobHandler)
        self.objects = objects
        self.token = token
        self.observations = observations
        self.connection_limit = threading.BoundedSemaphore(64)
        self.bandwidth_lock = threading.Lock()
        self.next_transmit = 0
        self.disturbance_lock = threading.Lock()
        self.disturbances = {}
        self.disturbed = []
        self.healed = threading.Event()

    def disturb(self, modes):
        """Spoil the next transfer of every path in `modes`, {path: mode}."""
        with self.disturbance_lock:
            self.disturbances, self.disturbed = dict(modes), []
            self.healed.clear()

    def heal(self):
        """End the disturbance. Returns the spoiled transfers, [(path, mode, start in ns)]."""
        with self.disturbance_lock:
            self.disturbances = {}
            self.healed.set()
            return list(self.disturbed)

    def disturbance(self, path):
        with self.disturbance_lock:
            return self.disturbances.pop(path, None)

    def record_disturbance(self, path, mode, started_ns):
        # A selected transfer may disconnect before the handler reaches the fault.
        with self.disturbance_lock:
            if not self.healed.is_set():
                self.disturbed.append((path, mode, started_ns))


class BlobHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        started = time.monotonic_ns()
        name = urllib.parse.urlsplit(self.path).path
        file = self.server.objects.get(name)
        allowed = secrets.compare_digest(self.headers.get("Authorization", ""), "Bearer " + self.server.token)
        code = 401 if not allowed else 200 if file is not None else 404
        mode = self.server.disturbance(name) if code == 200 else None
        if mode == "refused":
            code = 503
        transferred = 0
        first_body_ns = None
        with self.server.connection_limit:
            try:
                self.send_response(code)
                size = file.stat().st_size if code == 200 else 0
                self.send_header("Content-Length", str(size))
                self.end_headers()
                if mode == "refused":
                    self.server.record_disturbance(name, mode, started)
                if code == 200:
                    with file.open("rb") as stream:
                        while block := stream.read(BLOCK_BYTES):
                            if mode == "cut" and transferred == CUT_BYTES:
                                self.server.record_disturbance(name, mode, started)
                                break
                            if mode == "altered" and transferred == ALTERED_BYTE:
                                block = bytes([block[0] ^ 1]) + block[1:]
                            if mode == "stalled" and transferred == STALLED_BYTES:
                                self.server.record_disturbance(name, mode, started)
                                self.server.healed.wait()
                            with self.server.bandwidth_lock:
                                now = time.monotonic()
                                deadline = max(now, self.server.next_transmit)
                                self.server.next_transmit = deadline + len(block) / 800_000_000
                            local_due = started / 1e9 + (transferred + len(block)) / 100_000_000
                            time.sleep(max(0, max(deadline, local_due) - time.monotonic()))
                            self.wfile.write(block)
                            if first_body_ns is None:
                                first_body_ns = time.monotonic_ns()
                            transferred += len(block)
                        if mode == "altered" and transferred == size and transferred > ALTERED_BYTE:
                            self.server.record_disturbance(name, mode, started)
            except OSError:
                pass
            finally:
                self.server.observations.append({
                    "path": name, "status": code, "bytes": transferred, "disturbance": mode,
                    "peer": self.client_address[0], "started_ns": started,
                    "first_body_ns": first_body_ns, "ended_ns": time.monotonic_ns(),
                })


def cpu_partition():
    visible = sorted(os.sched_getaffinity(0))
    cores = {}
    for cpu in visible:
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        sibling_key = topology.read_text().strip() if topology.is_file() else str(cpu)
        cores.setdefault(sibling_key, []).append(cpu)
    distinct = list(cores.values())
    if len(distinct) < 16:
        raise RuntimeError("four device/verifier pairs, the collector and the fleet require at least 16 physical cores")
    pair_cpus = [cpu_group[0] for cpu_group in distinct[:8]]
    dispatch = (distinct[8][0],)
    collector = tuple(itertools.chain.from_iterable(distinct[9:11]))
    snapshot = tuple(distinct[11])
    participant = tuple(itertools.chain.from_iterable(distinct[12:]))
    return pair_cpus, participant, dispatch, collector, snapshot


class Engine:
    def __init__(self, node, root):
        self.node = node
        self.data = writable(root / node / "data")
        self.public = writable(root / node / "p")
        self.admin = root / node / "a"
        self.events = root / node / "events"
        writable(self.admin)
        writable(self.events)


class Fleet:
    def __init__(self, root, runtime, built, plan, run_id, image, pair_seed=None):
        self.root = root
        self.root.mkdir(mode=0o700)
        self.runtime = runtime
        self.built = built
        self.plan = plan
        self.run_id = run_id
        self.image = image
        self.docker = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
        self.namespace = "s12-" + uuid.uuid4().hex[:12]
        self.stack = contextlib.ExitStack()
        self.devices = {node: Engine(node, root) for node in DEVICES}
        self.salt = (hashlib.sha256(f"S12/simaccel/{plan['seed']}/{pair_seed}".encode()).digest()[:16]
                     if pair_seed else secrets.token_bytes(16))
        (self.device_cpus, self.participant_cpus, self.dispatch_cpus,
         self.collector_cpus, self.snapshot_cpus) = cpu_partition()
        self.blob_token = secrets.token_urlsafe(24)
        self.containers = {}
        self.container_lock = threading.Lock()
        self.starts = {}
        self.processes = []
        self.blob_observations = []
        self.secret = root / "trusted"
        self.secret.mkdir(mode=0o755)

    def cli(self, *args, **kwargs):
        options = {"check": True, "text": True, "errors": "replace", "capture_output": True, "timeout": 90}
        options.update(kwargs)
        return subprocess.run([*self.docker, *map(str, args)], **options)

    def name(self, label):
        return f"{self.namespace}-{label}"

    def logged_cleanup(self, name):
        logs = self.cli("logs", name, check=False)
        (self.root / (name + ".log")).write_text(logs.stdout + logs.stderr)
        self.cli("rm", "-f", name, check=False)

    def container(self, label, role, argv, mounts=(), env=None, alias=None, port=None,
                  trusted=False, data_tmp=False, cpus=None, workdir=None, cpu_quota=2, memory=6144, read_all=False, node_network=None):
        name = self.name(label)
        network = "none" if trusted else self.namespace
        if node_network is not None:
            if trusted or alias or port or node_network not in ("ctl", *DEVICES):
                raise ValueError("invalid node network")
            network = "container:" + self.name("net-" + node_network)
        args = ["run", "--detach", "--name", name,
                "--label", f"org.infracraftbench.run={self.run_id}",
                "--label", f"org.infracraftbench.role={role}",
                "--network", network,
                "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "--tmpfs", "/tmp:rw,nosuid,nodev,size=256m",
                "--pids-limit", "768" if role == "sdk-client" else "384", "--cpus", str(cpu_quota), "--memory", f"{memory}m"]
        pinned = cpus if cpus else self.participant_cpus
        args.extend(["--cpuset-cpus", ",".join(map(str, pinned))])
        if read_all:
            if not trusted:
                raise ValueError("read-all capability requires an evaluator-only container")
            args.extend(["--cap-add", "DAC_OVERRIDE"])
        if not trusted:
            args.extend(["--user", "10001:10001"])
        if workdir:
            args.extend(["--workdir", workdir])
        if alias:
            args.extend(["--network-alias", alias])
        if port:
            args.extend(["--publish", f"127.0.0.1::{port}"])
        if data_tmp:
            args.extend(["--tmpfs", "/idd-tmp:rw,nosuid,nodev,size=256m"])
        for key, value in (env or {}).items():
            args.extend(["--env", f"{key}={value}"])
        self.stack.callback(self.logged_cleanup, name)
        try:
            result = self.cli(*args, *mounts, self.image, *argv)
        except subprocess.CalledProcessError as error:
            if error.returncode != 125:
                raise
            # The engine itself failed; nothing of the command has run.
            self.cli("rm", "-f", name, check=False)
            result = self.cli(*args, *mounts, self.image, *argv)
        with self.container_lock:
            self.containers[label] = result.stdout.strip()
            write_json(self.root / "containers.json", self.containers)
        return name

    def inspect(self, name):
        return json.loads(self.cli("inspect", name).stdout)[0]

    @staticmethod
    def process_start_ns(pid):
        try:
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            clock_ticks = int(fields[19])
        except (OSError, ValueError, IndexError):
            return time.monotonic_ns()
        suspend = time.clock_gettime_ns(time.CLOCK_BOOTTIME) - time.monotonic_ns()
        return int(clock_ticks * 1_000_000_000 / os.sysconf("SC_CLK_TCK")) - suspend

    def started(self, label, node):
        state = self.inspect(self.name(label))["State"]
        start = self.process_start_ns(state["Pid"])
        row = dict(node=node, service=label, pid=state["Pid"], start_ns=start, seen_ns=time.monotonic_ns(),
                   kill_ns=None, exit_ns=None, exit=None)
        if not state["Running"]:
            row.update(exit_ns=time.monotonic_ns(), exit=f"exit {state['ExitCode']}")
        self.processes.append(row)
        self.starts[label] = row
        return row

    def process_sample(self):
        labels = list(self.starts)
        sample = json.loads(self.cli("inspect", *map(self.name, labels), timeout=5).stdout)
        return [{"service": label, "container": row["Id"], "state": row["State"]}
                for label, row in zip(labels, sample)]

    def kill(self, label):
        row = self.starts[label]
        row["kill_ns"] = time.monotonic_ns()
        killed = self.cli("kill", "--signal", "KILL", self.name(label), check=False)
        if killed.returncode and self.inspect(self.name(label))["State"]["Running"]:
            raise RuntimeError(f"cannot kill {label}: {killed.stderr.strip()}")
        row["exit_ns"] = time.monotonic_ns()
        row["exit"] = "exited before the kill" if killed.returncode else "SIGKILL"
        return row["pid"]

    def restart(self, label, node):
        again(self.cli, "start", self.name(label))
        return self.started(label, node)

    def address(self, label, port):
        network = self.inspect(self.name(label))["NetworkSettings"]["Networks"][self.namespace]
        return network["IPAddress"], port

    def listener_ports(self, node, label):
        # Observe only the service's own PID and network namespaces. Never run
        # the observer with participant-supplied environment, mounts or PATH.
        name = self.name(label)
        result = self.cli("run", "--rm", "--label", f"org.infracraftbench.run={self.run_id}",
                          "--label", "org.infracraftbench.role=evaluator",
                          "--network", "container:" + self.name("net-" + node), "--pid", "container:" + name,
                          "--user", "10001:10001", "--read-only", "--cap-drop", "ALL",
                          "--security-opt", "no-new-privileges", "--memory", "128m", "--cpus", "1",
                          "--cpuset-cpus", ",".join(map(str, self.collector_cpus)),
                          *mount(Path(__file__).with_name("listeners.py"), "/listeners.py"),
                          self.image, "python3", "-IS", "/listeners.py", timeout=15)
        return json.loads(result.stdout)

    def rpc(self, node, method, body=None, public=False):
        if method in ("Inject", "Reset", "Wipe"):
            return self.rpc_once(node, method, body, public)
        return again(self.rpc_once, node, method, body, public)

    def rpc_once(self, node, method, body, public):
        dev = self.devices[node]
        socket = dev.public if public else dev.admin
        tool = self.runtime / "bin/simaccel-control"
        command = [str(tool), "--socket", "s", "--method", method, "--timeout", "4s",
                   "--service", PUBLIC_SERVICE if public else ADMIN_SERVICE]
        if public:
            return json.loads(subprocess.run(command, cwd=socket, input=json.dumps(body or {}),
                            text=True, capture_output=True, timeout=5, check=True).stdout)
        # The private daemon socket grants administrative access only to the evaluator.
        return json.loads(self.cli("exec", "-i", self.name("device-" + node),
                            "/opt/infracraftbench/bin/simaccel-control",
                            "--socket", "/admin/s", "--method", method, "--timeout", "4s",
                            input=json.dumps(body or {}), timeout=7).stdout)

    def artifacts(self):
        from simaccel_oracle.canary import canary
        write_json(self.secret / "canary.json", canary(self.salt))
        (self.secret / "salt").write_bytes(self.salt)
        private = self.root / "objects"
        immutable = private / "models" / MODEL
        model, _ = fixture(immutable, MODEL, "model", MODEL_BYTES, b"")
        core = ctypes.CDLL(os.environ["SIMACCEL_LIB"])
        core.sac_version_id.argtypes = [ctypes.c_char_p] * 3
        core.sac_version_id.restype = ctypes.c_uint64
        objects = {}
        catalog = []
        lines = [model]
        seed = self.plan["seed"]
        ordered = sorted(self.plan["catalog"], key=lambda item: not item["legacy"])
        for adapter in ordered:
            for version, art in adapter["artifacts"].items():
                directory = private / art["blob_prefix"]
                marker = hashlib.sha256(f"{seed}/{art['release']}".encode()).digest()
                encoded, files = fixture(directory, art["release"], "adapter", ADAPTER_BYTES, marker)
                lines.append(encoded)
                for file in directory.iterdir():
                    objects["/" + file.relative_to(private).as_posix()] = file
                catalog.append({
                    "tenant": adapter["tenant"], "name": adapter["name"], "version": int(version),
                    "release": art["release"], "blob_prefix": art["blob_prefix"],
                    "legacy": adapter["legacy"],
                    "release_id": str(core.sac_version_id(b"lora", art["lora_id"].encode(),
                                                          art["lora_version"].encode())),
                    "manifest_sha256": hashlib.sha256(encoded).hexdigest(), "files": files,
                })
        (self.secret / "manifests.jsonl").write_bytes(b"\n".join(lines) + b"\n")
        write_json(self.root / "catalog.json", catalog)
        for file in immutable.iterdir():
            objects["/" + file.relative_to(private).as_posix()] = file
        for device in self.devices.values():
            writable(device.data / "juniper")
            model_dir = writable(device.data / "juniper" / "models" / MODEL)
            model_file = immutable / "weights-0000.bin"
            (model_dir / model_file.name).hardlink_to(model_file)
        return catalog, objects

    def start_threaded(self, server):
        def serve():
            os.sched_setaffinity(0, self.collector_cpus)
            server.serve_forever()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        self.stack.callback(server.server_close)
        self.stack.callback(thread.join)
        self.stack.callback(server.shutdown)
        return server

    def start_volume_observer(self):
        collector = Path(__file__).with_name("volume_observer.py")
        mounts = mount(collector, "/observer.py")
        for device in self.devices.values():
            mounts += mount(device.data, f"/volumes/{device.node}")
        self.container("volume-observer", "volume-observer", ["sleep", "infinity"], mounts,
                       trusted=True, cpus=self.snapshot_cpus, cpu_quota=1, memory=512, read_all=True)
        write_json(self.root / "cpu-partition.json", {
            "device_and_verifier": self.device_cpus, "participant": self.participant_cpus,
            "dispatch": self.dispatch_cpus, "collector": self.collector_cpus, "snapshot": self.snapshot_cpus,
        })

    def volume_snapshot(self):
        output = self.cli("exec", self.name("volume-observer"), "python3", "/observer.py", timeout=60)
        return json.loads(output.stdout)

    def wait_device(self, node, device):
        deadline = time.monotonic() + 90
        retries = 0
        while time.monotonic() < deadline:
            if (device.public / "s").is_socket():
                return
            name = self.name("device-" + node)
            state = self.inspect(name)["State"]
            if not state["Running"]:
                logs = self.cli("logs", name, check=False)
                last = logs.stderr.splitlines()[-1:]
                detail = last[0] if last else logs.stderr[-2000:]
                transient = ("pinning to the cpuset failed" in detail and "no such process" in detail)
                if state["ExitCode"] == 2 and transient and retries < 3:
                    retries += 1
                    with (self.root / "device-startup-retries.jsonl").open("a") as stream:
                        record = {"node": node, "monotonic_ns": time.monotonic_ns(), "attempt": retries,
                                  "container": self.containers["device-" + node], "detail": detail}
                        stream.write(json.dumps(record) + "\n")
                    self.cli("start", name)
                    continue
                raise RuntimeError(f"trusted device {node} exited with {state['ExitCode']}: {detail}")
            time.sleep(0.5)
        raise RuntimeError(f"timed out waiting for {node} public socket")

    def start(self, tenants):
        catalog, objects = self.artifacts()
        self.cli("network", "create", "--internal", "--label",
                 f"org.infracraftbench.run={self.run_id}", self.namespace)
        self.stack.callback(lambda: self.cli("network", "rm", self.namespace, check=False))
        network = json.loads(self.cli("network", "inspect", self.namespace).stdout)[0]
        self.gateway = network["IPAM"]["Config"][0]["Gateway"]
        write_json(self.root / "network.json", network)
        self.blob = self.start_threaded(BlobServer((self.gateway, 0), objects, self.blob_token, self.blob_observations))
        blob_config = json.dumps({"url": f"http://{self.gateway}:{self.blob.server_port}", "token": self.blob_token})
        shared = mount(self.runtime, "/opt/infracraftbench")
        runtime = "/opt/infracraftbench"
        cpus = self.device_cpus
        for index, (node, dev) in enumerate(self.devices.items()):
            device_cpu, verify_cpu = cpus[index * 2:index * 2 + 2]
            # The participant gets the public socket and its own data. Salt, logs and
            # device administration are accessible only to the trusted side.
            self.container("device-" + node, "device-" + node, [
                "bash", "-ec", 'exec "$@" 3</trusted/salt', "simaccel",
                runtime + "/bin/simaccel-daemon", "--device-index", str(index),
                "--socket", "/public/s", "--admin-socket", "/admin/s",
                "--salt-fd", "3", "--canary-expect-file", "/trusted/canary.json",
                "--node-data", "/data=/data", "--weights-manifest", "/trusted/manifests.jsonl",
                "--strict-manifests=true", "--verify-weights", "--cpuset", str(device_cpu),
                "--verify-cpuset", str(verify_cpu), "--vocab", runtime + "/share/simtok-v0.merges",
                "--hbm-bytes", "25769803776", "--lora-slots", "8", "--event-dir", "/events",
            ], [*shared, *mount(dev.data, "/data"), *mount(dev.public, "/public", True),
                *mount(dev.admin, "/admin", True), *mount(dev.events, "/events", True),
                *mount(self.secret, "/trusted")], trusted=True, cpus=(device_cpu, verify_cpu))
        for node, dev in self.devices.items():
            self.wait_device(node, dev)
        from deployment import deploy
        deploy(self, tenants, blob_config)
        self.start_volume_observer()
        return catalog

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        try:
            write_json(self.root / "blob-observations.json", self.blob_observations)
            self.stack.__exit__(None, None, None)
        except Exception:
            # Every cleanup step has been tried. A leftover changes no verdict.
            (self.root / "cleanup-error.log").write_text(traceback.format_exc())


def wait_for(predicate, description, timeout=90):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {description}")


def _content_event(data):
    try:
        choices = json.loads(data).get("choices", [])
        return any(isinstance(choice.get("delta", {}).get("content"), str) for choice in choices)
    except (ValueError, TypeError, AttributeError):
        return False


def request(address, method, path, headers=None, value=None, timeout=20, chunks=False, abandon=None, first_content=None,
            total_timeout=None):
    connection = http.client.HTTPConnection(*address, timeout=timeout)
    payload = (json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
               if value is not None and not isinstance(value, bytes) else None)
    if isinstance(value, bytes):
        payload = value
    row = dict(status=0, response_headers={}, response=b"", chunks=[], headers_ns=None,
               sent_ns=None, ended_ns=None, client_closed=False, error=None)
    parts = bytearray()
    try:
        # Measure the wire send after socket setup so connect scheduling is not mistaken for admission.
        connection.connect()
        sock = connection.sock
        row["sent_ns"] = time.monotonic_ns()
        cutoff = row["sent_ns"] / 1e9 + (total_timeout if total_timeout is not None else max(timeout, REQUEST_LIMIT_S))
        try:
            connection.request(method, path, body=payload, headers=headers or {})
        except (BrokenPipeError, ConnectionResetError):
            pass  # A server may refuse a body early. Its answer is then waiting to be read.
        if total_timeout is not None:
            sock.settimeout(max(0.001, min(timeout, cutoff - time.monotonic())))
        response = connection.getresponse()
        row["headers_ns"] = time.monotonic_ns()
        row["status"] = response.status
        row["response_headers"] = headers_lower(response.getheaders())
        lines = event_start = 0
        while not response.isclosed():
            remaining = cutoff - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("the answer did not end in time")
            sock.settimeout(min(timeout, remaining))
            part = response.readline() if abandon else response.read1(65536)
            if not part:
                break
            parts.extend(part)
            if chunks:
                row["chunks"].append([time.monotonic_ns(), len(parts)])
            if first_content is not None or abandon:
                # Release the barrier only after the complete frame delimiter is
                # in the wire capture. Headers, a role and a partial line do not count.
                from evidence import stream_events
                for data, event_start in stream_events(parts, event_start):
                    if not _content_event(data):
                        continue
                    if first_content is not None:
                        first_content.set()
                        first_content = None
                    lines += 1
                    if lines == abandon:
                        row["client_closed"] = True
                        break
                if row["client_closed"]:
                    break
        if total_timeout is not None and time.monotonic() > cutoff:
            raise TimeoutError("the answer did not end in time")
    except (OSError, http.client.HTTPException) as error:
        if row["sent_ns"] is None:
            row["sent_ns"] = time.monotonic_ns()
        row["error"] = str(error)
        row["watchdog"] = isinstance(error, TimeoutError)
    finally:
        row["ended_ns"] = time.monotonic_ns()
        connection.close()
        row["response"] = bytes(parts)
    return row
