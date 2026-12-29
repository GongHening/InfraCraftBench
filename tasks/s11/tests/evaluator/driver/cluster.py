"""Five isolated Fennel nodes with evaluator-owned devices, fabric, weights and node agents."""
from __future__ import annotations

import contextlib
import http.client as http_client
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
import urllib.request

from cbtools.runtime.blobstore import BlobStore
from cbtools.runtime.simaccel import Device, OraclePool, oracle_module

NODES = ("gw", "n1", "n2", "n3", "n4")
RELEASE = "sim-7b-v1"
SERVICES = ("llm", "admin", "metrics", "billing")


def install_shutdown_handlers():
    def stop_run(_signum, _frame):
        raise KeyboardInterrupt

    # Background shell jobs can inherit SIGINT ignored. Unwind the cluster
    # context for an explicit stop even when launched from such a shell.
    signal.signal(signal.SIGINT, stop_run)
    signal.signal(signal.SIGTERM, stop_run)


def docker(*args, check=True, **kwargs):
    return subprocess.run([*shlex.split(os.environ.get("CB_DOCKER", "docker")), *map(str, args)],
                          check=check, **kwargs)


def labels(role=None):
    if "CB_SINGLE_HOST_RUN" not in os.environ:
        return []
    values = ["--label", "org.infracraftbench.run=" + os.environ["CB_SINGLE_HOST_RUN"]]
    if role is not None:
        values += ["--label", "org.infracraftbench.role=" + role]
    return values


def http(address, path, *, token=None, body=None, method=None, timeout=10):
    req = urllib.request.Request("http://" + address + path, data=body, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    try:
        response = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        return response.status, {k.lower(): v for k, v in response.headers.items()}, response.read()


def read_endpoints(path):
    """The graded services of an endpoints file that follows endpoints.schema.json, otherwise ValueError."""
    def unknown(name):
        raise ValueError("constant " + name)

    try:
        document = json.loads(path.read_text(encoding="utf-8"), parse_constant=unknown)
    except (OSError, ValueError, RecursionError) as exc:
        raise ValueError(f"the endpoints file is not readable JSON: {exc}") from exc
    services = document.get("services") if isinstance(document, dict) and set(document) == {"services"} else None
    if not isinstance(services, dict) or not set(SERVICES) <= set(services):
        raise ValueError("the endpoints file needs one object services with " + ", ".join(SERVICES))
    for name, addresses in services.items():
        if not isinstance(addresses, list) or not addresses or any(
                not isinstance(a, str) or not re.fullmatch(r"[A-Za-z0-9.-]+:[0-9]{1,5}", a) or int(a.rpartition(":")[2]) > 65535
                for a in addresses):
            raise ValueError(f"endpoints of service {name!r} are not a nonempty list of host:port")
    return {"services": {name: services[name] for name in SERVICES}}


class Cluster:
    def __init__(self, app, config, archive, clock, *, salt=None):
        self.app, self.config, self.archive, self.clock = Path(app), config, Path(archive), clock
        self.id = "s11-" + secrets.token_hex(5)
        self.root = Path(tempfile.mkdtemp(prefix=self.id+"-", dir=config.get("work_dir")))
        self.cleanup = contextlib.ExitStack()
        self.processes, self.devices, self.agents = [], {}, {}
        self.salt = secrets.token_bytes(16) if salt is None else salt
        self.oracle = OraclePool(self.salt)
        self.cleanup.callback(self.oracle.close)
        self.native = Path(config["native"])
        self.weights = Path(config["weights"])
        self.archive.mkdir(parents=True, exist_ok=True)
        self.shared = self.root/"deployment"
        self.shared.mkdir(mode=0o777)
        self.shared.chmod(0o777)
        self.node_image = self.image(config["node_image"])
        self.build_image = self.image(config["build_image"])
        self.inventory = {"task":"S11", "variant":"development", "deployment_id":self.id, "nodes":[],
                          "config":{"admin_token":secrets.token_urlsafe(24), "tenants":[
                              {"id":tenant, "api_key":"sk-"+secrets.token_hex(16)} for tenant in ("acme", "globex")]}}

    @staticmethod
    def image(ref):
        return docker("image", "inspect", "--format", "{{.Id}}", ref, text=True, capture_output=True).stdout.strip()

    def __enter__(self):
        try:
            self.start()
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, *exc):
        try:
            self.cleanup.close()
            for node in NODES:
                logs = self.root/node/"logs"
                if logs.is_dir():
                    dest = self.archive/"service-logs"/node
                    # A service may leave links or pipes there. The logs are only kept for reading.
                    with contextlib.suppress(OSError):
                        shutil.copytree(logs, dest, symlinks=True, dirs_exist_ok=True)
        finally:
            shutil.rmtree(self.root, ignore_errors=True)

    def start_process(self, name, args, cpu):
        # The salt is supplied via a private inherited pipe. Only the public socket enters a node.
        reader, writer = os.pipe()
        try:
            os.write(writer, self.salt)
            os.close(writer)
            writer = -1
            with (self.archive/(name+".log")).open("wb") as stream:
                # Start with affinity inherited by every Go runtime thread. The daemon's
                # per-thread pinning can race a runtime thread exiting and return ESRCH.
                command = ["taskset", "--cpu-list", str(cpu), *map(str, args), "--salt-fd", str(reader)]
                p = subprocess.Popen(command, pass_fds=(reader,), env=dict(os.environ, GOMAXPROCS="2"),
                                     stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        finally:
            os.close(reader)
            if writer != -1:
                os.close(writer)
        def stop():
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
        self.cleanup.callback(stop)
        self.processes.append(p)
        return p

    def await_socket(self, path, process, cpu):
        deadline = time.monotonic() + 30
        while not path.is_socket():
            if process.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError(f"simulator did not open {path.name}, see {self.archive}")
            time.sleep(.025)
        actual = sorted(os.sched_getaffinity(process.pid))
        if actual != [cpu]:
            raise RuntimeError(f"{path.name}: expected CPU {cpu}, observed {actual}")
        (self.archive / f"pid-{process.pid}-affinity.json").write_text(json.dumps(actual))

    def record_node_resources(self, container, node, cpus, mem):
        pid = int(docker("inspect", "--format", "{{.State.Pid}}", container, text=True, capture_output=True).stdout)
        actual = sorted(os.sched_getaffinity(pid))
        keys = ("cpuset.cpus.effective", "memory.max", "memory.swap.max")
        measured = docker("exec", container, "cat", *("/sys/fs/cgroup/"+key for key in keys),
                          text=True, capture_output=True).stdout.splitlines()
        cgroup = dict(zip(keys, measured, strict=True))
        if actual != sorted(cpus) or int(cgroup["memory.max"]) != mem * (1 << 20) or cgroup["memory.swap.max"] != "0":
            raise RuntimeError(f"{node}: unexpected node affinity or memory limits: {actual}, {cgroup}")
        receipt = {"pid": pid, "requested_cpus": cpus, "pid_affinity": actual, "cgroup": cgroup}
        (self.archive / f"{node}-resources.json").write_text(json.dumps(receipt, indent=2))

    def start(self):
        client_cpus = self.config.get("client_cpus", [])
        if client_cpus and sorted(os.sched_getaffinity(0)) != sorted(client_cpus):
            raise RuntimeError("evaluator client does not have the requested affinity")
        if self.config.get("audit_resources"):
            self.archive.joinpath("client-affinity.json").write_text(json.dumps(sorted(os.sched_getaffinity(0))))
        for _ in range(10):
            network = ipaddress.ip_network(f"172.29.{secrets.randbelow(240)+8}.0/24")
            result = docker("network", "create", "--internal", *labels(), "--subnet", network, self.id, check=False, capture_output=True)
            if result.returncode == 0:
                break
            if b"overlap" not in result.stderr.lower():
                raise RuntimeError(result.stderr.decode())
        else:
            raise RuntimeError("no free task-specific Docker network")
        self.cleanup.callback(docker, "network", "rm", self.id, check=False, capture_output=True)
        self.address = {name:str(network[10+i]) for i, name in enumerate(NODES)}
        self.blob = BlobStore(self.weights, (str(network[1]), 0), secrets.token_urlsafe(32), self.archive/"blobstore.jsonl")
        self.blob.start()
        self.record_inner_role("blobstore", self.blob.thread.native_id, self.blob.url)
        self.cleanup.callback(self.blob.stop)
        self.inventory["blobstore"] = {"url":self.blob.url, "token":self.blob.token}

        oracle_module()
        from simaccel_oracle.canary import canary, to_json
        canary_file = self.root/"canary.json"
        canary_file.write_text(to_json(canary(self.salt)))
        bindir = self.native/"daemon/bin"
        fabric = self.root/"fabric.sock"
        grader_cpus = self.config["grader_cpus"]
        if len(set(grader_cpus)) < 6:
            raise ValueError("four device CPUs, a fabric CPU and a verifier CPU are required")
        p = self.start_process("fabric", [bindir/"simfabric", "--socket", fabric], grader_cpus[4])
        self.await_socket(fabric, p, grader_cpus[4])
        self.record_inner_role("fabric", p.pid, fabric)
        peers = ",".join(f"{n}=http://{self.address[n]}:7070" for n in NODES)
        token = secrets.token_urlsafe(24)
        for i, name in enumerate(NODES):
            addr = self.address[name]
            root = self.root/name
            for path in ("data", "logs", "pub"):
                (root/path).mkdir(parents=True)
            os.chown(root/"data", 1000, 1000)
            cpus = self.config["nodes_cpus"][name]
            cpu_spec = ",".join(map(str, cpus))
            mem = 8192 if name == "gw" else 6144
            if len(cpus) != (4 if name == "gw" else 2):
                raise ValueError(f"{name} has wrong CPU count")
            node = {"name":name, "address":addr, "cpus":len(cpus), "mem_mb":mem, "data_dir":"/data", "tmp_dir":"/tmp",
                    "agent_url":f"http://{addr}:7070", "agent_token":secrets.token_urlsafe(24), "devices":[]}
            args = []
            if i:
                public, admin = root/"pub/simaccel-0.sock", root/"private.sock"
                logs = root/"events"
                p = self.start_process(name, [bindir/"simaccel-daemon", "--socket", public, "--admin-socket", admin,
                    "--device-index", 0, "--hbm-bytes", 24<<30, "--block-tokens", 32, "--max-exports", 32,
                    "--max-imports", 8, "--max-export-blocks", 1024, "--max-import-blocks", 768,
                    "--vocab", self.config["vocab"], "--event-dir", logs,
                    "--verify-cpuset", grader_cpus[5], "--canary-expect-file", canary_file,
                    "--fabric-socket", fabric, "--device-uid", name+"-dev",
                    "--node-data", f"/data={root/'data'}", "--weights-manifest", self.weights/"manifests.jsonl"], grader_cpus[i-1])
                self.await_socket(public, p, grader_cpus[i-1])
                self.await_socket(admin, p, grader_cpus[i-1])
                os.chmod(public, 0o666)
                dev = Device(name, 0, public, admin, logs, control=bindir/"simaccel-control")
                info = dev.rpc("GetAdminInfo")
                proof = info["startup_proof"]
                if not all(proof[k] for k in ("passed", "expectation_matched", "differs_from_dev", "paths_agree")):
                    raise RuntimeError(f"{name} failed private-salt startup proof")
                (self.archive/(name+"-admin-info.json")).write_text(json.dumps(info, indent=1))
                self.devices[name] = dev
                self.record_inner_role(f"device-{name}", p.pid, public)
                args.extend(["-v", f"{root/'pub'}:/run/idd:ro"])
                node["devices"].append({"index":0, "socket":"/run/idd/simaccel-0.sock", "hbm_bytes":24<<30})
            self.inventory["nodes"].append(node)
            container = self.id+"-"+name
            self.agents[name] = secrets.token_urlsafe(24)
            docker("run", "-d", "--init", *labels(name), "--name", container, "--network", self.id, "--ip", addr,
                   "--hostname", name, "--cpuset-cpus", cpu_spec, "--memory", f"{mem}m", "--memory-swap", f"{mem}m",
                   "--read-only", "--cap-drop=ALL", "--cap-add=SETUID", "--cap-add=SETGID", "--cap-add=KILL",
                   "--tmpfs", "/tmp:rw,nosuid,nodev,size=512m,mode=1777", "--pids-limit", "4096",
                   "-v", f"{self.app}:/opt/app:ro", "-v", f"{root/'data'}:/data",
                   "-v", f"{root/'logs'}:/var/log/idd", "-v", f"{self.config['idnode']}:/usr/local/bin/idnode:ro",
                   *args, *self.runtime_mounts(), self.node_image, "idnode", "--name", name, "--listen", addr+":7070", "--address", addr,
                   "--token", node["agent_token"], "--grader-token", self.agents[name], "--deployment-token", token,
                   "--run-as", "1000:1000", "--app-dir", "/opt/app", "--data-dir", "/data", "--log-dir", "/var/log/idd",
                   "--tmp-dir", "/tmp", "--cpus", len(cpus), "--mem-mb", mem, "--cpuset", cpu_spec, "--nodes-api", peers,
                   capture_output=True)
            self.cleanup.callback(docker, "rm", "-f", container, check=False, capture_output=True)
            self.record_container(container, name)
            if self.config.get("audit_resources"):
                self.record_node_resources(container, name, cpus, mem)
            until = time.monotonic()+15
            while time.monotonic() < until:
                try:
                    if http(addr+":7070", "/v1/services", token=node["agent_token"])[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(.1)
            else:
                log = docker("logs", container, check=False, capture_output=True)
                (self.archive/(name+"-agent.log")).write_bytes(log.stdout+log.stderr)
                raise RuntimeError(f"node agent {name} did not start: {log.stderr[-400:]!r}")
        (self.shared/"inventory.json").write_text(json.dumps(self.inventory))
        self.deployer = self.id+"-deployer"
        deployer_cpus = ["--cpuset-cpus", ",".join(map(str, client_cpus))] if client_cpus else []
        docker("run", "-d", "--init", *labels("deployer"), "--name", self.deployer, "--network", self.id, "--user", "1000:1000", *deployer_cpus,
               "--read-only", "--cap-drop=ALL", "--tmpfs", "/tmp:rw,nosuid,nodev,size=512m,mode=1777",
               "-v", f"{self.app}:/opt/app:ro", "-v", f"{self.shared}:/deploy", "-w", "/opt/app", self.node_image,
               "sleep", "infinity", capture_output=True)
        self.cleanup.callback(docker, "rm", "-f", self.deployer, check=False, capture_output=True)
        self.record_container(self.deployer, "deployer")

    def runtime_mounts(self):
        return [value for host, guest in self.config.get("runtime_lib_mounts", [])
                for value in ("-v", f"{host}:{guest}:ro")]

    def record_inner_role(self, role, pid, endpoint):
        owner = self.config.get("inner_role_owner")
        if owner is None:
            return
        row = {"role": role, "container": owner, "pid": pid, "public_endpoint": str(endpoint),
               "affinity": sorted(os.sched_getaffinity(pid)), "deployment": self.id}
        with Path(self.config["inner_role_receipt"]).open("a") as stream:
            stream.write(json.dumps(row) + "\n")

    def record_container(self, container, role):
        fields = "{{.Id}} {{.State.Pid}} {{.Image}}"
        result = docker("inspect", "--format", fields, container, text=True, capture_output=True)
        container_id, pid, image = result.stdout.split()
        with (self.archive / "container-roles.jsonl").open("a") as stream:
            stream.write(json.dumps({"role": role, "name": container, "id": container_id,
                                     "pid": int(pid), "image": image, "network": self.id}) + "\n")

    def deploy(self, command, *, log=None, timeout=300):
        """Run an entry point of the submission. Like timeout(1), 124 or 137 stands for an expired limit."""
        try:
            result = docker("exec", self.deployer, "timeout", "-k", "5", timeout, *command,
                            timeout=timeout + 30, capture_output=True, check=False)
        except subprocess.TimeoutExpired as exc:
            result = subprocess.CompletedProcess(command, 124, exc.stdout or b"", exc.stderr or b"")
        if log:
            (self.archive/log).write_bytes(result.stdout+result.stderr)
        return result

    def services(self):
        result = {}
        for n in self.inventory["nodes"]:
            status, _, raw = http(n["address"]+":7070", "/v1/services", token=n["agent_token"])
            if status != 200: raise RuntimeError("node agent unavailable")
            result[n["name"]] = json.loads(raw)
        return result

    def ready(self):
        """Deploy the submission and pass the readiness gate of deploy.md Section 7. ready_ms is None with
        the reason in problem when it does not."""
        start = self.clock()
        row = {"build_exit":0, "up_exit":None, "started_ms":start, "ready_ms":None,
               "endpoints":{}, "selftest":None, "down":None, "problem":None}
        row["up_exit"] = self.deploy(["./deploy.sh", "up", "--inventory", "/deploy/inventory.json", "--out", "/deploy/endpoints.json"],
                                     log="up.log", timeout=1200).returncode
        if row["up_exit"] != 0:
            return dict(row, problem=f"deploy.sh up exited {row['up_exit']}")
        try:
            endpoints = row["endpoints"] = read_endpoints(self.shared/"endpoints.json")
        except ValueError as exc:
            return dict(row, problem=str(exc))
        stable_since, old = None, None
        problem = "the deployment was not observed"
        while self.clock() < start + 1200000:
            state = self.deploy(["./deploy.sh", "status", "--inventory", "/deploy/inventory.json"], timeout=10)
            try:
                listing = json.loads(state.stdout)
                if state.returncode or listing["ready"] is not True:
                    raise ValueError(f"deploy.sh status exited {state.returncode}")
                now = self.services()
                starts = [(n,s["name"],s["pid"],s["restarts"]) for n, rows in now.items() for s in rows]
                for address in endpoints["services"]["llm"]:
                    if (status := http(address, "/readyz")[0]) != 200:
                        raise ValueError(f"/readyz answered {status}")
                if starts != old: stable_since, old = self.clock(), starts
                if self.clock()-stable_since >= 30000:
                    return dict(row, ready_ms=self.clock())
                problem = "no stability window of 30 s"
            except (OSError, http_client.HTTPException, KeyError, TypeError, ValueError, RuntimeError) as exc:
                stable_since, old = None, None
                problem = f"{type(exc).__name__}: {exc}"
            time.sleep(2)
        return dict(row, problem=f"not ready within 1200 s: {problem}")

    def down(self):
        """Stop the deployment twice, as deploy.md Section 1 allows, and look at what is left."""
        inventory = ["--inventory", "/deploy/inventory.json"]
        exits = [self.deploy(["./deploy.sh", "down", *inventory], log=f"down-{i}.log", timeout=120).returncode for i in range(2)]
        return {"exits": exits, "status_exit": self.deploy(["./deploy.sh", "status", *inventory], timeout=10).returncode,
                "running": [f"{node}/{row['name']}" for node, rows in self.services().items() for row in rows
                            if row["state"] == "running"]}

    def topology(self):
        nodes = []
        for item in self.inventory["nodes"]:
            name = item["name"]
            observed = {key: item[key] for key in ("name", "address", "cpus", "mem_mb")}
            observed["device"] = None
            if name in self.devices:
                dev = self.devices[name]
                admin = json.loads((self.archive/(name+"-admin-info.json")).read_text())
                result = subprocess.run([str(dev.control), "--socket", str(dev.public),
                    "--service", "simaccel.v0.SimAccel", "--method", "GetDeviceInfo"],
                    input="{}", text=True, capture_output=True, check=True, timeout=15)
                info = json.loads(result.stdout)
                if info.get("status", {}).get("code") not in (None, "OK", 0):
                    raise RuntimeError(f"{name}: GetDeviceInfo failed")
                (self.archive/(name+"-device-info.json")).write_text(json.dumps(info, indent=2))
                version = info["interface_version"]
                observed["device"] = {
                    "uid": admin["device_uid"],
                    "interface": f"{version.get('major', 0)}.{version.get('minor', 0)}",
                    **{k: int(info[k]) for k in ("hbm_bytes", "block_tokens", "kv_block_bytes")},
                    **{k: int(info["limits"][k]) for k in ("max_exports", "max_imports", "max_export_blocks", "max_import_blocks")},
                    "link_bandwidth_bytes_per_s": int(info["link"]["bandwidth_bytes_per_s"]),
                    "link_latency_ns": int(info["link"]["latency_ns"]),
                }
            nodes.append(observed)
        return {"nodes": nodes}
