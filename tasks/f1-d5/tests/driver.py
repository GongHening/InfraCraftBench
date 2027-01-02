#!/usr/bin/env python3
"""F1-D5 single-host cluster driver."""
import argparse
import base64
import hashlib
import importlib.util
from ipaddress import ip_network
import json
import math
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import signal
import statistics
import struct
import subprocess
import sys
import time

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
TASK = HERE.parent              # the task directory: environment/, solution/, tests/
GRADING = HERE / "grading"      # the native grading sources
sys.path.insert(0, str(GRADING))
try:
    from clock_evidence import CLOCK_OFFSETS
    from clock_replay import replay_windows
    from model import Incomplete, Violation
finally:
    sys.path.pop(0)
PROFILE = json.loads((HERE / "profile.json").read_text())
HOST_UNFIT = 3                  # the supervisor's exit status for a host that cannot run the task
BUILD_IMAGE = os.environ.get("CB_F1_D5_BUILD_IMAGE", "infracraftbench-build:dev")
NODE_IMAGE = os.environ.get("CB_F1_D5_NODE_IMAGE", "infracraftbench-node:dev")


def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def digest(root):
    h = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in (".git", ".idd-build", "__pycache__") for part in relative.parts):
            continue
        if path.is_symlink():
            h.update(relative.as_posix().encode() + b"\0" + os.fsencode(os.readlink(path)) + b"\0")
        elif path.is_file():
            h.update(relative.as_posix().encode() + b"\0")
            h.update(hashlib.sha256(path.read_bytes()).digest())
    return h.hexdigest()


def status_problem(output, status):
    """What a ready status line violates of status-output.schema.json and deploy.md, or None."""
    import jsonschema
    schema = json.loads((TASK / "environment/app/task/interfaces/status-output.schema.json").read_text())
    try:
        jsonschema.validate(status, schema)
    except jsonschema.ValidationError as exc:
        return f"deploy.sh status output: {exc.message}"
    if len(output.strip().splitlines()) != 1:
        return "deploy.sh status printed more than one line"
    return None


def deliverable_problem(source):
    """What is wrong with selftest.sh or STATUS.yaml, or None. Their claims and results are not judged."""
    import jsonschema
    import yaml
    if not os.access(source / "selftest.sh", os.X_OK) or not (source / "selftest.sh").is_file():
        return "selftest.sh is missing or not executable"
    interfaces = TASK / "environment/app/task/interfaces"
    required = {row["id"] for row in json.loads((TASK / "environment/app/task/requirements.json").read_text())}
    try:
        # The round trip turns an unquoted timestamp into the string that the schema describes.
        status = json.loads(json.dumps(yaml.safe_load((source / "STATUS.yaml").read_text()), default=str))
        jsonschema.validate(status, json.loads((interfaces / "status.schema.json").read_text()))
    except (OSError, TypeError, ValueError, yaml.YAMLError) as exc:
        return f"STATUS.yaml is missing or unreadable: {exc}"
    except jsonschema.ValidationError as exc:
        return f"STATUS.yaml: {exc.message}"
    claimed = [claim["req"] for claim in status["claims"]]
    if wrong := {name for name in required.union(claimed) if claimed.count(name) != 1 or name not in required}:
        return f"STATUS.yaml must have one claim for each requirement: {', '.join(sorted(wrong))}"
    return None


class CandidateFailure(Exception):
    """The deployment contract was broken by the candidate, not by the evaluator."""


class Cluster:
    def __init__(self, source, out, *, run_id=None, shared_app=None, config=None, relay=None,
                 tools=None):
        self.out = out
        self.source = source
        self.grading = GRADING
        self.engine = shlex.split(os.environ.get("CB_DOCKER", "docker"))
        self.run_id = run_id or os.environ.get("CB_SINGLE_HOST_RUN", "f1d5-" + secrets.token_hex(8))
        unique = re.sub(r"[^a-zA-Z0-9_-]", "-", self.run_id)
        self.network = unique + "-f1d5-" + secrets.token_hex(3)
        self.label = "org.infracraftbench.run=" + self.run_id
        self.shared_app = shared_app
        self.app = shared_app or (out / "app")
        self.settings = config or {}
        self.inventory = out / "inventory.json"
        self.nodes = []
        self.network_created = False
        self.deploy_attempted = False
        self.ownership = f"{os.getuid()}:{os.getgid()}"
        self.tools = tools or Path(os.environ.get("CB_F1_D5_TOOLS", out.parent / "tools")).resolve()
        self.grader_auth = out / "grader-auth.json"
        self.grader_token = secrets.token_urlsafe(24)
        self.control = out / "storage-control"
        self.virtual = os.environ.get("CB_F1_D5_PHYSICAL_BOOTSTRAP") != "1"
        self.relay_enabled = relay if relay is not None else os.environ.get("CB_F1_D5_RELAY") == "1"
        self.relays = []
        self.volume_processes = {}
        self.sidecar = None
        self.sdk_auth = out / "sdk-auth.json"
        self.agent_token_path = out / "node-grader-token"
        self.clock_controls = out / "clock-controls"
        self.oplogs = out / "storage-observations"
        self.deploy_problems = []       # breaches of the deploy.sh contract that leave the deployment usable

    def docker(self, *args, timeout=30, check=True, **kwargs):
        return subprocess.run([*self.engine, *map(str, args)], timeout=timeout, check=check, **kwargs)

    def bind(self, source, target, writable=False):
        return ("--mount", f"type=bind,src={source},dst={target}" + ("" if writable else ",readonly"))

    def job(self, role, args, mounts, image=BUILD_IMAGE, network="none", timeout=120, log=None, node_agent=False):
        name = f"{self.network}-{role}-{secrets.token_hex(3)}"
        # The trusted adapter calibration builds and runs a Go reader in /tmp.
        tmp = "/tmp:rw,exec,nosuid,nodev,size=2g,mode=1777" if node_agent else "/tmp:rw,size=2g,mode=1777"
        opts = ["--rm", "--pull=never", "--name", name, "--network", network, "--read-only",
                "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "--label", self.label, "--label", "org.infracraftbench.role=" + role,
                "--user", "0:0" if node_agent else self.ownership, "--memory", "3g", "--pids-limit", "384",
                "--tmpfs", tmp, "-e", "HOME=/tmp", "-e", "GOCACHE=/tmp/go-cache",
                "-e", "GOTOOLCHAIN=local", "-e", "GOPROXY=off", "-e", "GOSUMDB=off",
                "-e", "PYTHONDONTWRITEBYTECODE=1"]
        if node_agent:
            opts += ["--cap-add", "SETUID", "--cap-add", "SETGID", "--cap-add", "KILL"]
        try:
            if log is None:
                return self.docker("run", *opts, *mounts, image, *args, timeout=timeout, capture_output=True, text=True)
            with (self.out / log).open("ab") as stream:
                return self.docker("run", *opts, *mounts, image, *args, timeout=timeout,
                                   stdout=stream, stderr=subprocess.STDOUT)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            self.docker("rm", "-f", name, capture_output=True, check=False)
            raise

    def deploy(self, action, *options):
        mounts = [*self.bind(self.app, "/app"), *self.bind(self.inventory, "/inventory.json"),
                  *self.bind(self.out / "deployment", "/deployment", True)]
        args = ["/app/deploy.sh", action, "--inventory", "/inventory.json", *options]
        if action == "up":
            args += ["--out", "/deployment/endpoints.json"]
        return self.job("deploy", args, mounts, network=self.network, timeout=95,
                        log=f"deploy-{action}.log" if action != "status" else None)

    def prepare(self):
        """Check the host, grading assets and service runtimes before the candidate is touched."""
        for module in ("jsonschema", "yaml"):
            if importlib.util.find_spec(module) is None:
                raise RuntimeError(f"python3 cannot import {module}")
        if shutil.disk_usage(self.out).free < (10 << 30):
            raise RuntimeError("the output directory needs at least 10 GiB of free space")
        absent = [name for name in ("grader-token-file", "idfs", "idnode") if not (self.tools / name).is_file()]
        if absent:
            raise FileNotFoundError(f"evaluator tools missing in {self.tools}: {', '.join(absent)}")
        if not Path("/dev/fuse").exists():
            raise FileNotFoundError("/dev/fuse is missing")
        subprocess.run(["sudo", "-n", "true"], check=True, timeout=5)
        for image in (BUILD_IMAGE, NODE_IMAGE):
            self.docker("image", "inspect", image, capture_output=True)
        self.prepare_clock()

    def build(self):
        """Build the candidate once; every phase deploys this copy."""
        source_hash = digest(self.source)
        shutil.copytree(self.source, self.app, symlinks=True,
                        ignore=shutil.ignore_patterns(".git", ".idd-build", "__pycache__"))
        self.job("build", ["bash", "-ec", "cd /app; ./deploy.sh build; test -x .idd-build/bin/server"],
                 [*self.bind(self.app, "/app", True)],
                 timeout=240, log="build.log")
        if digest(self.app) != source_hash:
            raise CandidateFailure("deploy.sh build changed source files")
        dump(self.out / "artifacts.json", {
            "source_sha256": source_hash,
            "server": hashlib.sha256((self.app / ".idd-build/bin/server").read_bytes()).hexdigest(),
            "tools": {name: hashlib.sha256((self.tools / name).read_bytes()).hexdigest() for name in ("idnode", "idfs")},
        })

    def start(self):
        (self.out / "deployment").mkdir()
        self.docker("network", "create", "--internal", "--label", self.label, self.network, capture_output=True)
        self.network_created = True
        network = json.loads(self.docker("network", "inspect", self.network, capture_output=True).stdout)[0]
        if not network["Internal"]:
            raise RuntimeError("expected private Docker network")
        subnet = ip_network(network["IPAM"]["Config"][0]["Subnet"])
        inv = json.loads((TASK / "environment/app/task/interfaces/inventory.example.json").read_text())
        inv["config"].update(capacity_bytes=128 << 20, initial_shards=8)
        inv["config"].update(split_bytes=64 << 20, split_ops_per_second=5000, split_hot_seconds=60)
        inv["config"].update(self.settings)
        for i, node in enumerate(inv["nodes"], 15):
            address = str(subnet[i])
            actual = str(subnet[i + 20]) if self.relay_enabled else address
            node.update(address=address, agent_url=f"http://{address}:7070",
                        agent_token=secrets.token_urlsafe(24), tmp_dir="/tmp")
            node["actual_address"] = actual
        dump(self.inventory, inv)
        relay_tokens = {}
        if self.relay_enabled:
            aliases = {node["actual_address"]: node["id"] for node in inv["nodes"]}
            for node in inv["nodes"]:
                token = secrets.token_urlsafe(24)
                relay_tokens[node["id"]] = token
                self.start_relay(node, aliases, token)
        dump(self.grader_auth, {"agent": self.grader_token, "relay": relay_tokens})
        self.grader_auth.chmod(0o600)
        self.agent_token_path.write_text(self.grader_token)
        self.agent_token_path.chmod(0o400)
        subprocess.run(["sudo", "-n", "chown", "0:0", str(self.agent_token_path)], check=True, timeout=5)
        self.control.mkdir(mode=0o700)
        self.clock_controls.mkdir(mode=0o755)
        self.oplogs.mkdir(mode=0o700)
        for node in inv["nodes"]:
            clock = self.clock_controls / node["id"]
            clock.mkdir(mode=0o755)
            clock.chmod(0o755)
            (clock / "offset").write_text("0")
            (clock / "offset").chmod(0o644)
        for node in inv["nodes"]:
            self.start_node(node)
        self.deploy_attempted = True
        # The node agent starts each candidate command with a task-owned UID.
        self.deploy_candidate()
        topology = []
        for name in self.relays:
            spec = json.loads(self.docker("inspect", name, capture_output=True).stdout)[0]
            topology.append({"name": name, "id": spec["Id"], "image": spec["Image"], "role": "link-relay"})
        for node, name in self.nodes:
            spec = json.loads(self.docker("inspect", name, capture_output=True).stdout)[0]
            topology.append({"node": node["id"], "name": name, "id": spec["Id"],
                             "image": spec["Image"], "mounts": spec["Mounts"], "state": spec["State"]})
        dump(self.out / "topology.json", {
            "host": os.uname().nodename, "network": network["Id"], "private": network["Internal"],
            "nodes": topology, "inventory_config": inv["config"],
        })

    def deploy_candidate(self):
        try:
            self.deploy("up")
            json.loads((self.out / "deployment/endpoints.json").read_text())["services"]
        except (subprocess.SubprocessError, OSError, ValueError, KeyError, TypeError) as exc:
            raise CandidateFailure(f"deploy.sh up failed or wrote no usable endpoints file: {exc!r}") from exc
        for attempt in range(60):
            try:
                output = self.deploy("status").stdout
                status = json.loads(output)
                if status["ready"] is True:
                    if problem := status_problem(output, status):
                        self.deploy_problems.append(problem)
                    return
            except subprocess.TimeoutExpired as exc:
                raise CandidateFailure("deploy.sh status exceeded its 95 s limit") from exc
            except (subprocess.CalledProcessError, ValueError, KeyError, TypeError):
                pass    # not ready yet; one JSON line with ready=true and exit status 0 ends the wait
            time.sleep(.5)
        raise CandidateFailure("deploy.sh status never reported ready")

    def prepare_clock(self):
        mounts = [*self.bind(self.tools / "idnode", "/idnode"),
                  *self.bind(TASK / "environment/app/support", "/app/support"),
                  *self.bind(HERE / "clock_preflight.py", "/clock_preflight.py"),
                  *self.bind(HERE / "wall-probe.go", "/wall-probe.go"),
                  *self.bind(GRADING / "clock_evidence.py", "/grading/clock_evidence.py"),
                  *self.bind(GRADING / "model.py", "/grading/model.py")]
        self.job("preflight", ["python3", "-B", "/clock_preflight.py", "/app/support", "--agent"],
                 mounts, timeout=180, log="clock-build.log", node_agent=True)

    def start_relay(self, node, aliases, token):
        directory = self.out / "relay"
        directory.mkdir(mode=0o700, exist_ok=True)
        config = directory / (node["id"] + ".json")
        dump(config, {"role": node["id"], "target": node["actual_address"],
                      "actual_addresses": aliases, "token": token})
        config.chmod(0o600)
        name = f"{self.network}-{node['id']}-relay"
        self.docker(
            "run", "-d", "--pull=never", "--name", name, "--network", self.network, "--ip", node["address"],
            "--label", self.label, "--label", "org.infracraftbench.role=relay-" + node["id"],
            "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", self.ownership, "--memory", "256m", "--pids-limit", "64",
            *self.bind(config, "/relay-config.json"), *self.bind(HERE / "relay.py", "/relay.py"),
            NODE_IMAGE, "python3", "/relay.py", capture_output=True,
        )
        self.relays.append(name)

    def start_node(self, node):
        name = f"{self.network}-{node['id']}"
        backing = self.out / "backing" / node["id"]
        backing.mkdir(parents=True)
        subprocess.run(["sudo", "-n", "chown", "1000:1000", str(backing)], check=True, timeout=5)
        volume = self.start_volume(node["id"], backing) if self.virtual else backing
        limits = ["--read-only", "--cap-drop", "ALL", "--cap-add", "SETUID", "--cap-add", "SETGID",
                  "--cap-add", "KILL", "--security-opt", "no-new-privileges", "--cpus", str(node["cpus"]),
                  "--memory", f"{node['mem_mb']}m", "--memory-swap", f"{node['mem_mb']}m",
                  "--pids-limit", "384", "--log-opt", "max-size=2m", "--log-opt", "max-file=1"]
        mounts = [*self.bind(volume, "/data", True), *self.bind(self.app, "/app"),
                  *self.bind(self.inventory, "/inventory.json"), *self.bind(self.tools / "idnode", "/idnode"),
                  *self.bind(self.clock_controls / node["id"], "/clock"),
                  "--tmpfs", "/tmp:rw,nosuid,nodev,size=64m,mode=1777"]
        mounts += self.bind(self.agent_token_path, "/node-grader-token")
        agent_auth = ["--grader-token-file", "/node-grader-token"]
        self.docker("run", "-d", "--pull=never", "--name", name,
                    "--label", self.label, "--label", "org.infracraftbench.role=" + node["id"],
                    "--network", self.network, "--ip", node["actual_address"], *limits, *mounts,
                    "--user", "0:0", BUILD_IMAGE, "/idnode", "--name", node["id"], "--listen", node["actual_address"] + ":7070",
                    "--address", node["address"], "--token", node["agent_token"], *agent_auth, "--app-dir", "/app",
                    "--data-dir", "/data", "--tmp-dir", "/tmp", "--log-dir", "/tmp/agent-logs",
                    "--run-as", "1000:1000", "--nodes-api", node["agent_url"],
                    "--cpus", "2" if node["role"] == "data" else "1",
                    "--mem-mb", str(node["mem_mb"]), capture_output=True)
        self.nodes.append((node, name))

    def start_volume(self, role, backing):
        mount = self.out / "volumes" / role
        mount.mkdir(parents=True)
        socket = self.control / f"{role}.sock"
        token = secrets.token_urlsafe(24)
        dump(self.control / f"{role}.json", {"token": token})
        log = self.out / f"{role}-idfs.log"
        oplog = self.oplogs / f"{role}.jsonl"
        oplog.touch(mode=0o600)
        with log.open("wb") as stream:
            process = subprocess.Popen(
                ["sudo", "-n", str(self.tools / "idfs"), "--mount", str(mount),
                 "--backing", str(backing), "--control", socket.name, "--token", token,
                 "--quota-bytes", str(1 << 30), "--allow-other", "--reclaim-unlinked", "--oplog", str(oplog)],
                cwd=self.control, stdout=stream, stderr=subprocess.STDOUT,
            )
        self.volume_processes[role] = (process, mount)
        deadline = time.monotonic() + 10
        while not socket.is_socket():
            if process.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"idfs mount failed: {log.read_text()}")
            time.sleep(.05)
        subprocess.run(["sudo", "-n", "chown", self.ownership, str(socket)], check=True, timeout=5)
        return mount

    def start_sdk_sidecar(self):
        alias = "sdk-runner"
        dump(self.sdk_auth, {"alias": alias, "token": secrets.token_urlsafe(24)})
        self.sdk_auth.chmod(0o644)
        name = self.network + "-sdk-runner"
        self.docker(
            "run", "-d", "--pull=never", "--name", name, "--network", self.network, "--network-alias", alias,
            "--label", self.label, "--label", "org.infracraftbench.role=sdk-runner",
            "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", "1000:1000", "--memory", "512m", "--pids-limit", "128",
            "--tmpfs", "/tmp:rw,size=32m,mode=1777", *self.bind(self.app, "/app"),
            *self.bind(HERE / "sdk_runner.py", "/runner.py"), *self.bind(self.sdk_auth, "/sdk-auth.json"),
            BUILD_IMAGE, "python3", "/runner.py", capture_output=True,
        )
        self.sidecar = name

    def evaluator_mounts(self):
        return [*self.bind(self.grading, "/grader"), *self.bind(HERE / "observe.py", "/observe.py"),
                *self.bind(self.inventory, "/inventory.json"),
                *self.bind(self.grader_auth, "/grader-auth.json"),
                *self.bind(self.control, "/storage-control"),
                *self.bind(HERE / "external.py", "/external.py"),
                *self.bind(HERE / "performance.py", "/performance.py"),
                *self.bind(HERE / "capture.py", "/capture.py"),
                *self.bind(HERE / "sdk_migration.py", "/sdk_migration.py"),
                *self.bind(self.clock_controls, "/clock-controls", True),
                *self.bind(self.oplogs, "/storage-observations"),
                *self.bind(self.out / "deployment/endpoints.json", "/endpoints.json"),
                *self.bind(self.out / "observations", "/observations", True)]

    def observe(self, modes):
        mounts = self.evaluator_mounts()
        if "sdk" in modes:
            self.start_sdk_sidecar()
            mounts += [*self.bind(self.app, "/app"), *self.bind(self.sdk_auth, "/sdk-auth.json"),
                       *self.bind(HERE / "sdk_isolation.py", "/sdk_isolation.py")]
        (self.out / "observations").mkdir(exist_ok=True)
        self.job("evaluator", ["python3", "/observe.py", *modes], mounts,
                 network=self.network, timeout=2400, log="evaluator.log")

    def observed(self):
        """The checks that finished, also when the evaluator stopped before the last one."""
        path = self.out / "observations/checks.json"
        return json.loads(path.read_text()) if path.is_file() else []

    def redeploy(self):
        """Take the deployment down, empty every node's tmpfs and deploy again on the same volumes."""
        def keys(step):
            self.job("evaluator", ["python3", "/observe.py", "redeploy=" + step], self.evaluator_mounts(),
                     network=self.network, timeout=120, log="redeploy.log")

        try:
            keys("write")
        except subprocess.SubprocessError as exc:
            return {"status": "INCONCLUSIVE", "detail": f"no writes before the redeployment: {exc!r}"}
        try:
            self.deploy("down")
            self.docker("restart", *(name for _, name in self.nodes), timeout=120, capture_output=True)
            self.deploy_candidate()
            keys("read")
        except (CandidateFailure, subprocess.SubprocessError) as exc:
            return {"status": "FAIL", "detail": f"acknowledged writes after down, tmpfs loss and up: {exc!r}"}
        return {"status": "PASS", "detail": "every acknowledged write survived down, tmpfs loss and up"}

    def close(self):
        failures = []
        removed = []

        def attempt(label, command):
            """Run one cleanup step; a failed step must not keep the following ones from running."""
            try:
                if not command().returncode:
                    return True
                failures.append(label)
            except (OSError, subprocess.SubprocessError) as exc:
                failures.append(f"{label}: {exc!r}")
            return False

        def remove(name, log, lines):
            with (self.out / log).open("wb") as stream:
                attempt(f"logs of {name}", lambda: self.docker(
                    "logs", "--tail", lines, name, stdout=stream, stderr=subprocess.STDOUT, check=False))
            if attempt(f"container cleanup failed: {name}",
                       lambda: self.docker("rm", "-f", name, capture_output=True, check=False)):
                removed.append(name)

        if self.deploy_attempted:
            log_dir = self.out / "application-logs"
            log_dir.mkdir()
            mounts = [*self.bind(HERE / "capture-logs.py", "/capture-logs.py"),
                      *self.bind(self.inventory, "/inventory.json"), *self.bind(log_dir, "/logs", True)]
            attempt("application logs", lambda: self.job(
                "logs", ["python3", "/capture-logs.py"], mounts, network=self.network, timeout=15,
                log="application-log-collection.log"))
            try:
                # The second call checks that the subcommand is idempotent.
                self.deploy("down")
                self.deploy("down")
            except subprocess.SubprocessError as exc:
                self.deploy_problems.append(f"deploy.sh down failed: {exc!r}")
            for action, options, problem in (("status", (), "deploy.sh status exited with 0 after down"),
                                             ("down", ("--no-such-option",), "deploy.sh accepted an unknown option")):
                try:
                    self.deploy(action, *options)
                    self.deploy_problems.append(problem)
                except subprocess.CalledProcessError:
                    pass
                except subprocess.TimeoutExpired:
                    self.deploy_problems.append(f"deploy.sh {action} exceeded its 95 s limit")
            try:
                running = self.job("logs", ["python3", "/capture-logs.py", "--running"], mounts,
                                   network=self.network, timeout=30).stdout.split()
                if running:
                    self.deploy_problems.append(f"deploy.sh down left storage running on {', '.join(running)}")
            except subprocess.SubprocessError as exc:
                failures.append(f"service state after down: {exc!r}")
        if self.sidecar is not None:
            remove(self.sidecar, "sdk-runner.log", 300)
        for node, name in reversed(self.nodes):
            remove(name, node["id"] + "-agent.log", 100)
        for name in self.relays:
            remove(name, name + ".log", 100)
        if self.network_created:
            attempt(f"network cleanup failed: {self.network}",
                    lambda: self.docker("network", "rm", self.network, capture_output=True, check=False))
        volume_cleanup = {}
        for role, (process, mount) in self.volume_processes.items():
            if mount.is_mount():
                attempt(f"storage mount cleanup failed: {role}", lambda: subprocess.run(
                    ["sudo", "-n", "umount", str(mount)], capture_output=True, timeout=15))
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                failures.append(f"storage simulator did not exit: {role}")
            volume_cleanup[role] = {"mounted": mount.is_mount(), "exit_code": process.poll()}
        if (self.out / "backing").is_dir():
            # The volumes of a finished phase would use up the space that the next phase needs.
            attempt("backing cleanup failed", lambda: subprocess.run(
                ["sudo", "-n", "rm", "-rf", str(self.out / "backing")], capture_output=True, timeout=60))
        for secret in (self.sdk_auth, self.inventory, self.grader_auth, self.agent_token_path,
                       *(self.out / "relay").glob("*.json"), *self.control.glob("*.json"), *self.control.glob("*.sock")):
            secret.unlink(missing_ok=True)
        dump(self.out / "cleanup.json", {"removed": removed, "deploy_problems": self.deploy_problems,
                                          "volumes": volume_cleanup, "failures": failures})
        return not failures


def observation_count(records):
    """Count nested measurement series once, independent of JSON packaging."""
    windows = [window for entry in records for window in entry.get("runs", ())]
    if windows:
        return sum(len(window) for window in windows)
    if len(records) == 1:
        for key in ("cycles", "samples"):
            if isinstance(records[0].get(key), list):
                return len(records[0][key])
    return len(records)


def case_rows(row, directory, out):
    """The evidence rows of the cases of one check. A case without readable evidence gets none."""
    for observation in row["observations"]:
        identity = f"{row['id']}:{observation['seed']}"
        observed = observation.get("observed", {})
        scenarios = observed.get("scenarios")
        for scenario in [observation] if scenarios is None else scenarios:
            if scenario["status"] == "INCONCLUSIVE":
                continue
            case = identity if scenarios is None else f"{identity}:{scenario['scenario']}"
            name = (observed.get("wire_trace", f"{identity.replace(':', '-')}-wire.jsonl") if scenarios is None
                    else scenario["evidence"])
            trace = directory / "observations" / name
            try:
                if scenarios is not None:
                    records = json.loads(trace.read_text())
                    if (row["id"] == "F1-D5-FLT-005" and scenario["scenario"] in CLOCK_OFFSETS
                            and scenario["status"] == "PASS"):
                        try:
                            target = replay_windows(records, scenario["scenario"], observation["seed"])
                            if target != scenario.get("faulted_role"):
                                raise Incomplete("clock target does not match the scenario")
                        except (Incomplete, Violation) as error:
                            status = "FAIL" if isinstance(error, Violation) else "INCONCLUSIVE"
                            scenario.update(status=status, detail=str(error))
                            if observation["status"] != "FAIL":
                                observation["status"] = status
                            if status == "INCONCLUSIVE":
                                continue
                    count = observation_count(records)
                elif trace.is_file():
                    with trace.open() as stream:
                        count = sum(bool(line.strip()) for line in stream)
                else:
                    trace = directory / "observations/checks.json"
                    count = len(observed["languages"]) * (
                        observed["required_scripted_cases"] + observed["live_cases_per_language"])
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                continue
            if count:
                yield {"case_id": case, "seed": observation["seed"], "evidence": trace.relative_to(out).as_posix(),
                       "observation_count": count, "observed": scenario["status"]}


def verdict(declaration, observations, missing):
    """FAIL on any violation. PASS only when every seed, scenario and case was observed to pass."""
    statuses = {row["status"] for row in observations}
    if "FAIL" in statuses:
        return "FAIL"
    complete = {row["seed"] for row in observations} == set(declaration["seeds"]) and all(
        sorted(row["scenario"] for obs in observations if obs["seed"] == seed
               for row in obs.get("observed", {}).get("scenarios", [])) == sorted(declaration.get("scenarios", []))
        for seed in declaration["seeds"])
    if not declaration.get("scenarios"):
        complete = complete and len(observations) == len(declaration["seeds"])
    if statuses == {"PASS"} and complete and not any(case.startswith(declaration["id"] + ":") for case in missing):
        return "PASS"
    return "INCONCLUSIVE"


def performance_fields(checks):
    """Export only complete, trusted measurements, independently of other checks."""
    owner = "F1-D5-SLO-001"
    check = next(row for row in checks if row["id"] == owner)
    empty = {"performance_metrics": {}, "performance_workloads": {}}
    if check["status"] != "PASS":
        return empty

    # verdict() already verified every seed, scenario and evidence file.
    def valid(value):
        return type(value) in (float, int) and value >= 0 and math.isfinite(value)

    try:
        scenarios = [row for obs in check["observations"] for row in obs["observed"]["scenarios"]]
        workloads = {row["scenario"]: row["workload_sha256"] for row in scenarios}
        if not all(re.fullmatch("[0-9a-f]{64}", digest) for digest in workloads.values()):
            raise ValueError("invalid workload digest")
        metrics = {}
        for row in scenarios:
            for op, latency in row.get("pooled_p99_ms", {}).items():
                metrics[f"{row['scenario'].lower()}_{op.lower()}_p99_ms"] = latency
        writes = next(row for row in scenarios if row["scenario"] == "W")
        windows = [{"w_put_ops_s": w["ops_per_second"], "w_put_p99_ms": w["p99_ms"]["PUT"], "errors": w["errors"]}
                   for w in writes["windows"]]
        if (len(windows) != 3 or sum(w["errors"] == 0 for w in windows) < 2 or
                any(type(w["errors"]) is not int or w["errors"] < 0 or not valid(w["w_put_p99_ms"]) or
                    not valid(w["w_put_ops_s"]) or (w["errors"] == 0 and w["w_put_ops_s"] == 0)
                    for w in windows)):
            raise ValueError("invalid W windows")
        # The medians are descriptive. The supervisor compares matching windows
        # in original order and requires joint success in at least two.
        for name in ("w_put_ops_s", "w_put_p99_ms"):
            metrics[name] = statistics.median(w[name] for w in windows)
        if (metrics.keys() != json.loads((HERE / "performance.json").read_text()).keys() or
                not all(valid(value) for value in metrics.values())):
            raise ValueError("missing or invalid SLO measurements")
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError, StopIteration) as exc:
        check.update(status="INCONCLUSIVE", detail=f"Invalid SLO evidence: {exc}")
        return empty
    workload = hashlib.sha256(json.dumps(workloads, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"performance_metrics": metrics, "performance_workloads": {owner: workload},
            "performance_windows": windows}


def explain(observations):
    parts = []
    for row in observations:
        if row["status"] != "PASS":
            scenarios = [f"{item['scenario']}: {item.get('detail') or item['status']}"
                         for item in row.get("observed", {}).get("scenarios", []) if item["status"] != "PASS"]
            parts.append(f"{row['phase']}: {row.get('detail') or '; '.join(scenarios) or row['status']}")
    return " | ".join(parts) or "Some required scenarios were not observed."


def late_ttl_read(path, seed):
    """Recheck REQ-F1-SEM-005 for an unambiguous three-call wire trace.

    Only certify direct calls. Retries or additional operations would need
    separate attribution. The normal probe verdict still applies to them.
    """
    from grading.wire import Schema

    schema = Schema.load(GRADING / "kvp.json")
    try:
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        if [row["kind"] for row in rows] != ["wire_send", "wire_receive", "wire_send", "wire_receive", "kvp"] * 3:
            return None
        put, early, late = rows[4::5]
        encoded = put["request"]["Key"]
        key = base64.b64decode(encoded["base64"], validate=True)
        if not re.fullmatch(rb"d5-%d-[0-9]+-ttl" % seed, key):
            return None
        version = put["response"]["fields"]["Version"]
        if type(version) is not int or version < 1:
            return None
        hello_fields = {"MinVersion": 1, "MaxVersion": 1, "Capabilities": schema.caps_mask(),
                        "ClientName": b"infracraftbench"}
        last_end = 0
        for i, operation in enumerate(("PUT", "GET", "GET")):
            hello, welcome, send, reply, call = rows[5*i:5*i+5]
            flags = ["TTL"] if operation == "PUT" else []
            fields = {"Key": key, "Value": b"v", "TtlMs": 1000} if flags else {"Key": key}
            result = {"Version": version}
            if operation == "GET":
                result["Value"] = {"base64": "dg=="}
            expected = {"Key": encoded}
            if operation == "PUT":
                expected.update(Value={"base64": "dg=="}, TtlMs=1000)
            if (call["operation"] != operation or call["flags"] != flags or call["request"] != expected
                    or welcome["message"] != "HELLO" or welcome["status"] != "OK"
                    or base64.b64decode(hello["request_bytes"]["base64"], validate=True)
                    != schema.request("HELLO", welcome["id"], hello_fields)
                    or reply["message"] != operation or reply["status"] != "OK" or reply["fields"] != result
                    or call["response"] != {"status": "OK", "fields": result, "request_id": reply["id"]}
                    or any(row["address"] != put["address"] for row in (hello, welcome, send, reply, call))
                    or base64.b64decode(send["request_bytes"]["base64"], validate=True)
                    != schema.request(operation, reply["id"], fields, flags)):
                return None
            times = [last_end, call["start_ns"]]
            for event in (hello, welcome, send, reply):
                times.extend((event["start_ns"], event["end_ns"]))
            last_end = call["end_ns"]
            times.append(last_end)
            if not all(type(t) is int for t in times) or times != sorted(times):
                return None
        elapsed = late["start_ns"] - put["end_ns"]
        if early["end_ns"] - put["start_ns"] <= 950_000_000 and elapsed >= 1_100_000_000:
            return elapsed
    except (OSError, KeyError, TypeError, ValueError, AttributeError, struct.error):
        return None


def verified_ttl_failure(out, result):
    check = next(row for row in result["checks"] if row["id"] == "F1-D5-SEM-002")
    if not check["gate"] or check["status"] == "PASS":
        return None
    for observation in check["observations"]:
        seed = observation["seed"]
        relative = f"seed-{seed}/observations/{check['id']}-{seed}-wire.jsonl"
        if (seed not in PROFILE["seeds"] or observation["phase"] != f"seed-{seed}"
                or observation["status"] != "FAIL" or relative not in result["evidence"]):
            continue
        elapsed = late_ttl_read(out / relative, seed)
        if elapsed is not None:
            return {"check": check["id"], "evidence": [relative],
                    "reason": f"Seed {seed}: GET issued {elapsed} ns after a 1000 ms TTL PUT acknowledgement "
                              "returned OK with the original value and version. REQ-F1-SEM-005 requires "
                              "NOT_FOUND at or beyond 1100000000 ns."}


def grading_plans(out, split_fixture):
    """Each disruptive case owns its deployment. Only the built application and tools are shared."""
    declarations = json.loads((GRADING / "checks.json").read_text())
    topology = ("F1-D5-SHD-002", "F1-D5-MEM-001", "F1-D5-OPS-002")
    faults = [row for row in declarations if row["id"].startswith("F1-D5-FLT-")
              or row["id"] in ("F1-D5-OPS-003", "F1-D5-DIAG-001")]
    separate = {*topology, "F1-D5-OPS-001", *(row["id"] for row in faults)}
    regular = [row["id"] for row in declarations if row["id"] not in separate]
    # The final item of a plan names the checks to charge if deployment fails.
    for seed in PROFILE["seeds"]:
        key = f"seed={seed}"
        name = f"seed-{seed}"
        yield (name, out / name, ["build", "live", "sdk", "external", "phase=regular", key, *regular],
               {}, regular)
        for check in topology:
            name = f"topology-{check[6:].lower()}-{seed}"
            modes = ["external", "sdk"] if check == "F1-D5-OPS-002" else ["live"]
            yield name, out / name, [*modes, "phase=topology", key, check], {}, [check]
        for row in faults:
            check = row["id"]
            batch = row["reducer"] == "batch"
            for scenario in row["scenarios"]:
                prefix = "batch-fault" if batch else "fault"
                name = f"{prefix}-{check[6:].lower()}-{scenario}-{seed}"
                modes = ["external", check, "phase=fault", key, f"scenario={scenario}"]
                if check == "F1-D5-FLT-007":
                    modes.append("sdk")
                yield name, out / name, modes, ({"sync": "batch"} if batch else {}), [check]
        for scenario in ("size_trigger", "hot_trigger"):
            name = f"split-{scenario}-{seed}"
            yield (name, out / name, ["external", "F1-D5-OPS-001", "phase=split", f"scenario={scenario}", key],
                   split_fixture, ["F1-D5-OPS-001"])
        # Test down/up on the same volumes, without inheriting a batch crash or power loss.
        name = f"redeploy-{seed}"
        yield name, out / name, [], {"sync": "batch"}, ["F1-D5-FLT-004"]
        name = f"capacity-{seed}"
        yield (name, out / name, ["external", "F1-D5-RES-001", "phase=capacity", key],
               {"capacity_bytes": 1 << 20, "automatic_split": False}, ["F1-D5-RES-001"])


def main():
    def cancel(signum, _frame):
        signal.signal(signum, signal.SIG_IGN)
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, cancel)
    signal.signal(signal.SIGINT, cancel)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True,
                        help="the checkout; every adapter is given it, this one finds its files relative to itself")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path,
                        help="the source tree to grade; without it the bundled reference is assembled and graded")
    parser.add_argument("--bootstrap", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--qualify", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--collect", nargs="+", help=argparse.SUPPRESS)
    parser.add_argument("--scenario", action="append", default=[], help=argparse.SUPPRESS)
    parser.add_argument("--seed", type=int, choices=PROFILE["seeds"], help=argparse.SUPPRESS)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if set(p.name for p in out.iterdir()) - {"docker-events.jsonl"}:
        parser.error("output must be empty")
    if args.submission is None:
        # The reference is copied from the task directory, so the output must not lie inside it.
        if out.is_relative_to(TASK):
            parser.error("output must lie outside the task directory")
        # The bundled reference is the starting tree with the solution applied, assembled below the output.
        source = out / "reference"
        try:
            shutil.copytree(TASK / "environment/app", source, symlinks=True)
            subprocess.run([str(TASK / "solution/solve.sh"), str(source)], check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            print(f"cannot assemble the bundled reference: {exc!r}", file=sys.stderr)
            return 2
    else:
        source = args.submission.resolve()
        if out == source or out.is_relative_to(source) or source.is_relative_to(out):
            parser.error("output and submission must be disjoint")
    qualifications = args.bootstrap or args.qualify or args.collect is not None
    run_id = os.environ.get("CB_SINGLE_HOST_RUN", "f1d5-" + secrets.token_hex(8))
    split_fixture = {"split_bytes": 12 << 20, "split_ops_per_second": 600, "split_hot_seconds": 3}
    settings = {}
    if qualifications:
        if args.collect and "F1-D5-OPS-001" in args.collect:
            settings.update(split_fixture)
        modes = ["build"] if args.bootstrap else ["build", "live", "sdk"] if args.qualify else ["live", "external", *args.collect, *(f"scenario={item}" for item in args.scenario)]
        if args.collect and set(args.collect) & {"F1-D5-FLT-007", "F1-D5-OPS-002"}:
            modes.append("sdk")
        if args.seed is not None:
            modes.append("seed=" + str(args.seed))
        plans = [("qualification", out, modes, settings, [])]
    else:
        plans = list(grading_plans(out, split_fixture))
    grouped = {row["id"]: [] for row in PROFILE["checks"]}
    case_evidence = []
    errors = []
    cleaned = True
    tools = Path(os.environ.get("CB_F1_D5_TOOLS", out.parent / "tools")).resolve()
    common = {"run_id": run_id, "tools": tools}
    base = Cluster(source, out, **common)
    try:
        if not (qualifications or base.virtual):
            raise RuntimeError("CB_F1_D5_PHYSICAL_BOOTSTRAP=1 disables the disk faults that a graded run needs")
        base.prepare()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"this host cannot run F1-D5: {exc}", file=sys.stderr)
        return HOST_UNFIT

    def record(phase, checks, status, detail):
        for check in checks:
            grouped[check].extend({"phase": phase, "seed": seed, "status": status, "detail": detail}
                                  for seed in PROFILE["seeds"])

    try:
        base.build()
    except Exception as exc:
        detail = f"deploy.sh build failed, see build.log: {exc!r}"
        errors.append({"phase": "build", "detail": detail})
        record("build", grouped, "FAIL", detail)
        plans = []
    if problem := deliverable_problem(source):
        record("deliverables", ["F1-D5-DEP-001"], "FAIL", problem)
    for phase, directory, modes, config, covers in plans:
        directory.mkdir(exist_ok=True)
        cluster = Cluster(source, directory, shared_app=base.app, config=config,
                          relay=None if qualifications else phase.startswith(("seed-", "fault-", "topology-")),
                          **common)
        problem = None
        seen = set()
        try:
            cluster.start()
            if phase.startswith("redeploy-"):
                (directory / "observations").mkdir(exist_ok=True)
                grouped["F1-D5-FLT-004"].append({"phase": phase, "seed": int(phase.split("-")[1]),
                                                 **cluster.redeploy()})
                seen.add("F1-D5-FLT-004")
            else:
                cluster.observe(modes)
        except CandidateFailure as exc:
            problem = ("FAIL", str(exc))
        except Exception as exc:
            problem = ("INCONCLUSIVE", repr(exc))
        finally:
            try:
                cleaned = cluster.close() and cleaned
            except Exception as exc:
                cleaned = False
                errors.append({"phase": phase, "detail": f"cleanup: {exc!r}"})
        for row in cluster.observed():
            seen.add(row["id"])
            case_evidence.extend(case_rows(row, directory, out))
            grouped[row["id"]].extend({"phase": phase, **observation} for observation in row["observations"])
        if problem:
            (directory / "error.log").write_text(problem[1] + "\n")
            errors.append({"phase": phase, "detail": problem[1]})
            record(phase, [check for check in covers if check not in seen], *problem)
        if cluster.deploy_problems:
            record(phase, ["F1-D5-DEP-001"], "FAIL", "; ".join(cluster.deploy_problems))
    declarations = {row["id"]: row for row in json.loads((GRADING / "checks.json").read_text())}
    expected_cases = set(PROFILE["coverage"]["case_ids"])
    missing_cases = sorted(expected_cases - {row["case_id"] for row in case_evidence})
    checks = []
    for check in PROFILE["checks"]:
        observations = grouped[check["id"]]
        status = verdict(declarations[check["id"]], observations, missing_cases)
        checks.append({**check, "status": status, "observations": observations,
                       "detail": "Every required observation passed." if status == "PASS" else explain(observations)})
    with (out / "coverage-observations.jsonl").open("w") as stream:
        for evidence_row in case_evidence:
            stream.write(json.dumps(evidence_row) + "\n")
    dump(out / "phase-summary.json", {"phase_errors": errors, "all_cleanup_verified": cleaned,
                                      "missing_cases": missing_cases})
    evidence = ["phase-summary.json", "coverage-observations.jsonl"] + [
        path.relative_to(out).as_posix()
        for path in ([out / name for name in ("artifacts.json", "build.log", "clock-build.log")] + [
            path for _, directory, *_ in plans
            for path in ([directory / relative for relative in (
                "topology.json", "observations/checks.json", "cleanup.json", "error.log", "evaluator.log",
                "redeploy.log", "observations/redeployment.json", "deploy-up.log", "deploy-down.log")] +
                sorted((directory / "observations").glob("F1-D5-*.*")) +
                sorted((directory / "application-logs").glob("*.log")))
        ])
        if path.is_file()
    ] + [path.relative_to(out).as_posix() for path in sorted(out.glob("**/storage-observations/*.jsonl"))]
    measured = performance_fields(checks)
    gates = {row["status"] for row in checks if row["gate"]}
    complete = not qualifications and "INCONCLUSIVE" not in gates
    result = {"task": PROFILE["task"], "profile": PROFILE["profile"], "seeds": PROFILE["seeds"], "checks": checks,
              "complete": complete, "evidence": evidence, **measured}
    status = ("INCONCLUSIVE" if qualifications else "PASS" if gates == {"PASS"} else
              "FAIL" if "FAIL" in gates else "INCONCLUSIVE")
    if args.submission is not None and not qualifications and not errors and cleaned and missing_cases:
        proof = verified_ttl_failure(out, result)
        if proof:
            # A witnessed violation settles this check. The missing cases keep the run INCONCLUSIVE.
            gate = next(row for row in checks if row["id"] == proof["check"])
            gate.update(status="FAIL", detail=proof["reason"])
            result["verified_failure"] = proof
            status = "INCONCLUSIVE"
            result["complete"] = False
    result.update(status=status, score_valid=status != "INCONCLUSIVE" and result["complete"],
                  success=None if status == "INCONCLUSIVE" else status == "PASS")
    dump(out / "result.json", result)
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


if __name__ == "__main__":
    sys.exit(main())
