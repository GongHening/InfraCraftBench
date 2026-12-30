"""Docker service isolation and owned Linux network fault injection."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
import csv
import io
import ipaddress
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import threading
import time

UID_BASE = 230000
APP_UID = 1000
NODE_IDS = ("controller", "worker-0", "worker-1", "worker-2", "worker-3")
TRAINCTL = "/opt/app/codebase/trainctl"


def cpu_ids(text):
    cpus = set()
    for token in text.split(","):
        left, _, right = token.partition("-")
        first, last = int(left), int(right or left)
        if first < 0 or first > last:
            raise ValueError(f"invalid Linux CPU pool {text!r}")
        cpus.update(range(first, last + 1))
    return cpus


def topology_cpu_mask(name, configured):
    if not configured:
        return None
    cpus = sorted(cpu_ids(configured))
    if len(cpus) != 6:
        return configured
    index = NODE_IDS.index(name)
    return ",".join(map(str, cpus[:2])) if index == 0 else str(cpus[index + 1])


def run(argv, *, check=True, **kwargs):
    cmd = [str(x) for x in argv]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors="replace", **kwargs)
    if check and result.returncode:
        raise RuntimeError(f"{cmd!r} exited {result.returncode}: {result.stderr[-1800:]}")
    return result


class Network:
    def __init__(self):
        self.tag = "cf" + secrets.token_hex(4)
        self.bridge = self.tag
        # A private bridge gets an independent /28 from the benchmarking address block.
        used = {row["dst"] for row in json.loads(run(["ip", "-j", "route"]).stdout) if "dst" in row}
        for _ in range(100):
            block = secrets.randbelow(8192)
            network = ipaddress.ip_network((int(ipaddress.IPv4Address("198.18.0.0")) + 16 * block, 28))
            if str(network) not in used:
                self.network = network
                break
        else:
            raise RuntimeError("no independent benchmark subnet available")
        self.clean = ExitStack()
        self.names = {}
        self.addresses = {}
        self.partitions = {}

    def __enter__(self):
        try:
            self.identifier = docker(
                "network", "create", "--internal", "--driver", "bridge", "--subnet", self.network,
                "--opt", "com.docker.network.bridge.name=" + self.bridge,
                "--label", "org.infracraftbench.run=" + os.environ["CB_SINGLE_HOST_RUN"], self.tag,
            ).stdout.strip()
            self.clean.callback(docker, "network", "rm", self.identifier)
            receipt("network-start", name=self.tag, id=self.identifier, subnet=str(self.network))
            isolated = ["iptables", "-w", "-t", "filter"]
            match = ["INPUT", "-i", self.bridge, "-m", "conntrack", "--ctstate", "NEW", "-j", "DROP"]
            run([*isolated, "-I", *match])
            self.clean.callback(run, [*isolated, "-D", *match])
            return self
        except BaseException:
            self.clean.close()
            raise

    def add(self, node):
        i = len(self.names)
        self.names[node] = self.tag + str(i)
        self.addresses[node] = str(self.network[2 + i])

    def _inside(self, node):
        return ["ip", "netns", "exec", self.names[node]]

    def _counters(self, node):
        """The rules of a node as the kernel dumps them, and what each commented one has matched."""
        raw = run([*self._inside(node), "iptables-save", "-c", "-t", "filter"]).stdout
        counters = {}
        for line in raw.splitlines():
            if "--comment" in line:
                args = shlex.split(line)
                packets, size = (int(value) for value in args[0].strip("[]").split(":"))
                counters[args[args.index("--comment") + 1]] = {"packets": packets, "bytes": size}
        return raw, counters

    def partition(self, node, install):
        """Apply a worker-only TCP partition and publish its owned rule counters."""
        if node == "controller" or node not in self.names:
            raise ValueError("the partition target must be an existing worker")
        if install == (node in self.partitions):
            raise ValueError("invalid partition transition for " + node)
        tag = self.tag + "-" + node
        rules = {}
        for peer, addr in self.addresses.items():
            if peer in (node, "controller"):
                continue
            for chain, flag in (("OUTPUT", "-d"), ("INPUT", "-s")):
                comment = f"{tag}-{peer}-{chain}"
                rules[comment] = f"{chain} -p tcp {flag} {addr} -m comment --comment {comment} -j DROP"
        if not rules:
            raise RuntimeError("no worker peers to partition")
        counters = {}
        raw = None
        if not install:
            raw, counted = self._counters(node)
            counters = {comment: count for comment, count in counted.items() if comment in rules}
            if counters.keys() != rules.keys():
                raise RuntimeError("kernel counter dump omitted partition rules for " + node)
        # iptables-restore applies both directions for every peer in one filter
        # transaction, so the recorded timestamps bound a single kernel action.
        action = "-I" if install else "-D"
        transaction = "*filter\n" + "".join(f"{action} {rule}\n" for rule in rules.values()) + "COMMIT\n"
        run([*self._inside(node), "iptables-restore", "-w", "--noflush"], input=transaction)
        at_ns = time.monotonic_ns()
        if install:
            self.partitions[node] = at_ns
            installed_ns = at_ns
        else:
            installed_ns = self.partitions.pop(node)
        return {"at_ns": at_ns, "installed_ns": installed_ns, "node": node, "netns": self.names[node],
                "transaction": transaction, "raw_rule_counters": raw, "counters": counters,
                "dropped_packets": sum(counter["packets"] for counter in counters.values())}

    def hold_launch(self, node, port, install):
        """Hold the documented launch endpoint independently of the HTTP verb."""
        if node == "controller" or node not in self.names:
            raise ValueError("the hold target must be an existing worker")
        tag = self.tag + "-hold-" + node
        rule = ["INPUT", "-s", self.addresses["controller"], "-p", "tcp", "--dport", str(port),
                "-m", "string", "--algo", "kmp", "--string", " /launch",
                "-m", "comment", "--comment", tag, "-j", "DROP"]
        raw, counters = (None, {}) if install else self._counters(node)
        run([*self._inside(node), "iptables", "-w", "-I" if install else "-D", *rule])
        return {"at_ns": time.monotonic_ns(), "node": node, "netns": self.names[node], "rule": rule,
                "raw_rule_counters": raw, "dropped_packets": counters.get(tag, {"packets": 0})["packets"]}

    @contextmanager
    def redirect_launches(self, source, endpoints, port):
        """Route this node's participant connections to the evaluator's loopback listener.

        Only the advertised worker endpoints of this network are eligible. The relay
        runs as the evaluator, so its own onward connections bypass the UID match.
        """
        if source not in ("controller", "preflight") or not endpoints:
            raise ValueError("expected a controller and local worker endpoints")
        rules = []
        for name, (address, service) in endpoints.items():
            if (self.addresses[name] != address or not 0 < service <= 65535
                    or name not in (NODE_IDS[1:] if source == "controller" else ("preflight",))):
                raise ValueError("launch destination outside this deployment")
            rules.append(f"OUTPUT -p tcp -d {address} --dport {service} -m owner --uid-owner {UID_BASE + APP_UID} "
                         f"-m comment --comment {self.tag}-launch-{name} -j REDIRECT --to-ports {port}")

        def apply(action):
            table = "*nat\n" + "".join(f"{action} {rule}\n" for rule in rules) + "COMMIT\n"
            run([*self._inside(source), "iptables-restore", "-w", "--noflush"], input=table)

        apply("-I")
        try:
            yield
        finally:
            apply("-D")

    def __exit__(self, *exc):
        self.clean.close()


_receipt_lock = threading.Lock()


def receipt(event, **details):
    row = {"event": event, "monotonic_ns": time.monotonic_ns(), **details}
    with _receipt_lock, Path(os.environ["CB_F3_D3_DOCKER_RECEIPT"]).open("a") as out:
        out.write(json.dumps(row) + "\n")


def docker(*args, **kwargs):
    return run([*shlex.split(os.environ.get("CB_DOCKER", "docker")), *args], **kwargs)


def bind(path, target, writable=False):
    fields = ["type=bind", f"src={Path(path).resolve(strict=True)}", f"dst={target}"]
    if not writable:
        fields.append("readonly")
    argument = io.StringIO()
    csv.writer(argument, lineterminator="").writerow(fields)
    return ["--mount", argument.getvalue()]


class Node:
    def __init__(self, root, name, network, app, workload, runtime, lock, dataset, shared, *, build=False,
                 local_data=None, cpuset=None):
        self.name, self.net = name, network
        self.work = Path(root) / name
        self.app, self.workload, self.runtime = Path(app), Path(workload), Path(runtime)
        self.lock, self.dataset, self.shared = Path(lock), Path(dataset), Path(shared)
        self.build, self.cpuset = build, cpuset
        self.local_data = Path(local_data) if local_data else None
        self.bundle = None
        self.idd = self.work / "idd"
        self.clean = ExitStack()
        self.id = network.tag + "-" + name
        self.train_api_url = None
        self.pid = None
        self.cg = None

    def __enter__(self):
        try:
            self.start()
            return self
        except BaseException:
            self.clean.close()
            raise

    def remove(self):
        docker("rm", "--force", self.id)
        receipt("container-stop", id=self.container_id, role=self.name)

    def start(self):
        self.work.mkdir(parents=True)
        self.idd.mkdir()
        (self.idd / "topology.json").write_text(json.dumps({
            "nodes": [{"id": name, "role": "controller" if name == "controller" else "worker",
                       "address": address, "slots": 0 if name == "controller" else 1}
                      for name, address in self.net.addresses.items()],
            "controller_api": "http://" + self.net.addresses["controller"] + ":8080",
            "shared_mount": "/shared",
        }))
        role = "controller" if self.name == "controller" else "worker"
        env = {"PATH": "/usr/bin:/bin", "HOME": "/tmp", "TMPDIR": "/tmp", "LANG": "C.UTF-8",
               "IDD_NODE_ID": self.name, "IDD_NODE_ROLE": role,
               "IDD_TOPOLOGY_FILE": "/run/idd/topology.json", "IDD_DATA_DIR": "/data",
               "IDD_CKPT_ROOT": "/shared/ckpt", "IDD_TMP_DIR": "/tmp", "GLOO_SOCKET_IFNAME": "eth0",
               "PYTHONDONTWRITEBYTECODE": "1", "NO_PROXY": "*"}
        uid = UID_BASE + APP_UID
        phase = "build" if self.build else "observe"
        command = [
            "run", "--detach", "--name", self.id, "--hostname", self.name,
            "--label", "org.infracraftbench.run=" + os.environ["CB_SINGLE_HOST_RUN"],
            "--label", "org.infracraftbench.role=" + self.name,
            "--label", "org.infracraftbench.phase=" + phase,
            "--network", self.net.identifier, "--ip", self.net.addresses[self.name],
            "--sysctl", "net.ipv6.conf.all.disable_ipv6=1",
            "--user", f"{uid}:{uid}", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--read-only", "--ipc", "private", "--cgroupns", "private",
            "--memory", "4g", "--memory-swap", "4g", "--pids-limit", "512",
            # Concurrent aborts during a partition can flood the write
            # observer with kernel core dumps. Native exit tracing stays on.
            "--ulimit", "core=0:0",
            "--cpus", "2" if role == "controller" else "1",
            "--log-driver", "local", "--log-opt", "max-size=2m", "--log-opt", "max-file=2",
            "--tmpfs", "/tmp:nosuid,nodev,mode=1777,size=1g", "--workdir", "/tmp",
        ]
        if self.cpuset:
            command += ["--cpuset-cpus", self.cpuset]
        for key, value in env.items():
            command += ["--env", f"{key}={value}"]
        # The engine resolves a bind source on its own host. Where that host does not hold this
        # evaluator's /usr and /etc (the evaluator runs in a container), CB_F3_D3_SYSTEM_ROOT names
        # the directory under which the engine finds a copy of them.
        system = Path(os.environ.get("CB_F3_D3_SYSTEM_ROOT") or "/")
        command += bind(system / "usr", "/usr")
        for name in ("nsswitch.conf", "ld.so.cache", "localtime", "passwd", "group"):
            source = system / "etc" / name
            if source.is_file():
                command += bind(source, "/etc/" + name)
        command += bind(self.idd, "/run/idd") + bind(self.app, "/opt/app", self.build)
        command += bind(self.workload, "/opt/idd/train") + bind(self.lock, "/opt/idd/runtime-lock.json")
        command += bind(self.dataset, "/datasets/corpus-v1") + bind(self.shared, "/shared", True)
        venv = self.runtime / "venv"
        interpreter = venv / "bin/python"
        installation = interpreter.resolve(strict=True).parent.parent
        target = Path(os.readlink(interpreter)) if interpreter.is_symlink() else None
        destinations = {str(installation)}
        if target and target.is_absolute():
            destinations.add(str(target.parent.parent))
        for dest in sorted(destinations):
            command += bind(installation, dest)
        command += bind(venv, "/opt/infracraftbench/torch-venv")
        if self.local_data:
            command += bind(self.local_data, "/data", True)
        else:
            command += ["--tmpfs", "/data:nosuid,nodev,mode=1777,size=4g"]
        init = "import signal; signal.signal(signal.SIGCHLD,signal.SIG_IGN); signal.pause()"
        self.container_id = docker(*command, "--entrypoint", "/usr/bin/python3",
                                   os.environ["CB_F3_D3_IMAGE"], "-B", "-c", init).stdout.strip()
        self.clean.callback(self.remove)
        self.pid = int(docker("inspect", "--format", "{{.State.Pid}}", self.id).stdout)
        ns = self.net.names[self.name]
        run(["ip", "netns", "attach", ns, self.pid])
        self.clean.callback(run, ["ip", "netns", "del", ns])
        cgroup = Path(f"/proc/{self.pid}/cgroup").read_text().split("::")[1].strip()
        self.cg = Path("/sys/fs/cgroup") / cgroup.lstrip("/")
        receipt("container-start", role=self.name, phase=phase, id=self.container_id,
                network=self.net.identifier, name=self.id, pid=self.pid, cgroup=cgroup,
                address=self.net.addresses[self.name], cpuset=self.cpuset, uid=uid)

    def _exec_args(self, argv, environment=()):
        args = ["exec", *(f"--env={item}" for item in environment)]
        if argv and argv[0] == TRAINCTL:
            if self.name != "controller" or not self.train_api_url:
                raise RuntimeError("trainctl requires this deployment's observed controller URL")
            args.append("--env=TRAIN_API_URL=" + self.train_api_url)
        return [*args, self.id, *argv]

    def command(self, *argv, timeout=60):
        start = time.monotonic_ns()
        result = docker(*self._exec_args(argv), timeout=timeout, check=False)
        return {"at_ns": start, "end_ns": time.monotonic_ns(), "exit_code": result.returncode,
                "stdout": result.stdout, "stderr": result.stderr}

    def popen(self, *argv, environment=()):
        prefix = shlex.split(os.environ.get("CB_DOCKER", "docker"))
        arguments = self._exec_args(argv, environment)
        return subprocess.Popen([*prefix, *arguments], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def pids(self):
        return {int(x) for x in (self.cg / "cgroup.procs").read_text().split()} - {self.pid}

    def __exit__(self, *exc):
        self.clean.close()
