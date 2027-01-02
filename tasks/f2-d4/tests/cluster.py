"""One-host F2 deployment backed by the native SimAccel and node agents."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from contextlib import contextmanager
import http.client
import ipaddress
import json
import os
import shlex
import shutil
import subprocess
import threading
import time

from cbtools.runtime.containers import APP_MOUNT, DEPLOY_COMMAND, NODE_IMAGE, SERVICE_UID
from native_grader.cluster import InferenceCluster
from native_grader.simaccel import SIM
from cbtools.runtime.namespace import AgentError, cpus_spec
from cbtools.runtime.containers import sh
from native_grader.context import InfraError, TestFailure

ENGINE = shlex.split(os.environ.get("CB_DOCKER", "docker"))
LABEL = "org.infracraftbench.run"


# POSIX shell builtins avoid starting a process per thread in a PID-limited node.
SERVICE_THREADS = r"""
for file in /proc/[0-9]*/task/[0-9]*/status; do
    [ -r "$file" ] || continue
    while read -r field value rest; do
        case "$field" in
            State:) state=$value ;;
            Tgid:) pid=$value ;;
            Pid:) tid=$value ;;
            Uid:)
                if [ "$value" = "$1" ] && [ "$state" != Z ]; then
                    printf '%s %s %s\n' "$pid" "$tid" "$state"
                fi
                break
                ;;
        esac
    done < "$file"
done
"""


def docker(*args, **kwargs):
    return sh(*ENGINE, *args, **kwargs)


@contextmanager
def sample_rss(ctx):
    """Sample the contestant's service trees without charging the simulator or agent."""
    quit_monitor = threading.Event()
    complete = []
    sampled = threading.Event()
    limit = ctx.cal["node_rss_budget_bytes"]
    deployment = ctx.cluster
    names = [node.name for node in deployment.nodes]

    def collect():
        with (ctx.out / "rss.jsonl").open("w") as stream:
            while not quit_monitor.is_set():
                started = time.monotonic()
                cluster = ctx.cluster
                # A check that redeploys has no cluster for a moment.
                for node in cluster.nodes if cluster else ():
                    if quit_monitor.is_set():
                        return
                    try:
                        stat = cluster.agent(node, "GET", "/grader/procstat", grader=True, timeout=.5)
                    except (AgentError, OSError, http.client.HTTPException, ValueError):
                        continue
                    size = stat["total_rss_bytes"]
                    complete.append((node.name, size))
                    stream.write(json.dumps({"node": node.name, **stat}) + "\n")
                stream.flush()
                sampled.set()
                quit_monitor.wait(max(0, 1 - (time.monotonic() - started)))
    monitor = threading.Thread(target=collect, name="f2d4-rss")
    monitor.start()
    sampled.wait(timeout=3)
    began = time.monotonic_ns()
    try:
        yield
    finally:
        quit_monitor.set()
        monitor.join()
        ctx.note("case_elapsed_ns", time.monotonic_ns() - began)
        # Preserve independently observed group/thread evidence even if a
        # pause or its cleanup failed before the checker could record a window.
        events = getattr(deployment, "fault_log", ())
        if events:
            ctx.note("node_events", list(events))
        ctx.note("rss_sample_count", len(complete))
        peaks = {node: max((size for name, size in complete if name == node), default=None)
                 for node in names}
        ctx.note("rss_peak_bytes", peaks)
    missing = [name for name, peak in peaks.items() if peak is None]
    if missing or not complete:
        raise InfraError(f"no service memory observations on {', '.join(missing) or 'any node'}")
    ctx.check(all(size <= limit for _, size in complete), "node RSS exceeded the 3 GiB software budget")


class Cluster(InferenceCluster):
    premature_readiness = None     # what `status` claimed before the model was loaded, judged by COMP-011

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.network = f"f2d4-{self.root.name}"
        self.label = f"{LABEL}={os.environ['CB_SINGLE_HOST_RUN']}"
        self.started = set()
        self.network_created = False
        self.commands = {}
        self.inert = {}
        self.paused = {}
        self.simulators = {}

    def start(self):
        self.root.mkdir(parents=True)
        self.before_start()
        salt_file = self.root / "oracle-salt"
        salt_file.write_bytes(self.salt)
        salt_file.chmod(0o400)
        net_id = docker("network", "create", "--internal", "--label", self.label, self.network).stdout.strip()
        self.network_created = True
        network_info = json.loads(docker("network", "inspect", net_id).stdout)[0]
        network = ipaddress.ip_network(network_info["IPAM"]["Config"][0]["Subnet"])
        self.nodes = [replace(n, address=str(network.network_address + 11 + n.index)) for n in self.nodes]
        self.archive.mkdir(parents=True, exist_ok=True)
        (self.archive / "network.json").write_text(json.dumps(network_info, indent=2))
        nodes_api = ",".join(f"{n.name}={n.agent_url}" for n in self.nodes)
        def start_node(node):
            for path in (node.data_dir, node.log_dir):
                path.mkdir(parents=True)
            os.chown(node.data_dir, 1000, 1000)
            args = ["--hostname", node.name, "--ip", node.address,
                    "--cpuset-cpus", cpus_spec(node.cpus), "--memory", f"{node.mem_mb}m",
                    "--memory-swap", f"{node.mem_mb}m", "--pids-limit", "256",
                    "--tmpfs", "/tmp:rw,size=256m,mode=1777,nosuid,nodev",
                    "-v", f"{node.data_dir}:/data",
                    "-v", f"{node.log_dir}:/var/log/idd",
                    "-v", f"{self.app_dir}:{APP_MOUNT}:ro",
                    "-v", f"{self.tools_bin / 'idnode'}:/usr/local/bin/idnode:ro",
                    "--cap-add", "SETUID", "--cap-add", "SETGID", "--cap-add", "KILL",
                    *self.node_mounts(node),
                    NODE_IMAGE, "/usr/local/bin/idnode", "--name", node.name,
                    "--listen", f"{node.address}:{node.agent_port}", "--address", node.address,
                    "--token", node.agent_token, "--deployment-token", self.deployment_token,
                    "--grader-token", node.grader_token, "--app-dir", APP_MOUNT, "--data-dir", "/data",
                    "--tmp-dir", "/tmp", "--log-dir", "/var/log/idd", "--cpus", str(len(node.cpus)),
                    "--mem-mb", str(node.mem_mb), "--cpuset", cpus_spec(node.cpus),
                    "--nodes-api", nodes_api, "--run-as", SERVICE_UID]
            self.commands[node.name] = args
            self.launch(node.container, node.name, args)

        def start_deployer():
            self.deploy_dir.mkdir()
            os.chown(self.deploy_dir, 1000, 1000)
            self.launch(self.deployer_name, "deployer", [
                "--user", SERVICE_UID, "--tmpfs", "/tmp:rw,size=64m,mode=1777",
                "-v", f"{self.app_dir}:{APP_MOUNT}:ro", "-v", f"{self.deploy_dir}:{self.deploy_dir}",
                "-w", APP_MOUNT, *self.deployer_mounts(), NODE_IMAGE, "sleep", "infinity"])

        with ThreadPoolExecutor(max_workers=5) as pool:
            deployment = pool.submit(start_deployer)
            list(pool.map(start_node, self.nodes))
            deployment.result()
            list(pool.map(self.await_agent, self.nodes))
        self.devices.sort(key=lambda device: device.node)

    def record_container(self, name, role, cid, network):
        record = {"role": role, "name": name, "id": cid, "network": network,
                  "time_ns": time.time_ns()}
        with (self.archive / "containers.jsonl").open("a") as stream:
            stream.write(json.dumps(record) + "\n")

    def _spawn(self, args, name, *, salt=False):
        if not salt or self.depth != 4:
            raise InfraError("unexpected simulator launch outside the D4 contract")
        control_root = self.root / "simaccel"
        salt_file = self.root / "oracle-salt"
        container = f"{self.root.name}-device-{name}"
        mounts = [
            (control_root, "rw"), (salt_file, "ro"), (SIM / "daemon/bin", "ro"),
            (SIM / "simtok/vocab", "ro"), (self.runtime / "models", "ro"),
        ]
        options = [option for path, mode in mounts for option in ("-v", f"{path}:{path}:{mode}")]
        device_nodes = [entry["node"] for entry in self.topology["devices"]]
        cpus = str(self.grader_cpus[device_nodes.index(name)])
        args[args.index("--cpuset") + 1] = cpus
        cid = docker("run", "-d", "--init", "--name", container, "--network", "none",
                     "--label", self.label, "--label", f"org.infracraftbench.role=device-{name}",
                     "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                     "--cpuset-cpus", cpus, "--memory", "2g", "--memory-swap", "2g",
                     "--pids-limit", "64", *options, NODE_IMAGE, "sh", "-c",
                     f'exec 3<"{salt_file}"; exec "$@" --salt-fd 3', "simulator", *args).stdout.strip()
        self.simulators[name] = container
        self.record_container(container, f"device-{name}", cid, "none")

        class DeviceState:
            def poll(self):
                status = docker("inspect", "-f", "{{.State.Running}}", container, check=False)
                return None if status.returncode == 0 and status.stdout.strip() == "true" else 1

        return DeviceState()

    def after_stop(self):
        for name, container in self.simulators.items():
            log = docker("logs", container, check=False)
            (self.root / "simaccel" / f"{name}.log").write_text(log.stdout + log.stderr)
            docker("rm", "-f", container)
        self.simulators.clear()
        super().after_stop()

    def launch(self, name, role, args):
        cid = docker("run", "-d", "--init", "--name", name, "--network", self.network,
                     "--label", self.label, "--label", f"org.infracraftbench.role={role}",
                     "--read-only", "--cap-drop", "ALL",
                     "--security-opt", "no-new-privileges", *args).stdout.strip()
        self.started.add(name)
        self.record_container(name, role, cid, self.network)

    def await_agent(self, node):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                self.agent(node, "GET", "/v1/node", timeout=1)
                return
            except (AgentError, OSError):
                time.sleep(.1)
        raise InfraError(f"{node.name} agent did not start")

    def _active_services(self, node):
        services = self.services(node)[node.name]
        return {s["name"]: s["pid"] for s in services if s["state"] == "running" and s["pid"] > 1}

    def _stopped_threads(self, node, services):
        """Check each task in the service UID, including children in their own process groups."""
        # Read in the node's PID namespace. The root observer, init and idnode all keep running.
        snapshot = docker("exec", "--user", "0", node.container, "/bin/sh", "-c", SERVICE_THREADS,
                          "service-threads", SERVICE_UID.split(":")[0], timeout=2).stdout
        states = {}
        for line in snapshot.splitlines():
            pid, tid, state = line.split()
            states.setdefault(int(pid), {})[int(tid)] = state
        if (set(services.values()) <= states.keys()
                and all(state == "T" for threads in states.values() for state in threads.values())):
            return states
        return None

    def _signal_services(self, node, services, sig):
        # Signal all groups together. One failed group must not strand a peer in SIGSTOP.
        def send(name, pid):
            result = self.signal(name, sig, node=node, group=True)
            received = time.monotonic_ns()
            if result.get("signal") != sig or result.get("pid") != pid:
                raise InfraError("signal or process changed")
            return received

        times, errors = {}, []
        with ThreadPoolExecutor(max_workers=len(services)) as pool:
            pending = {name: pool.submit(send, name, pid) for name, pid in services.items()}
            for name, future in pending.items():
                try:
                    times[name] = future.result()
                except (InfraError, AgentError, OSError, http.client.HTTPException, ValueError) as exc:
                    errors.append(f"{name}: {exc}")
        if errors:
            self._event("service_signal_error", node=node.name, signal=sig, services=services,
                        signals_ns=times, errors=errors)
            raise InfraError(f"{node.name} SIG{sig} not confirmed: {', '.join(errors)}")
        return times

    def _release_services(self, node):
        services = self.paused.pop(node.name)
        return self._signal_services(node, services, "CONT")

    def pause_services(self, node):
        """Stop only the services of a device node. Neither its agent nor its device is paused."""
        if node.name not in ("n1", "n2", "n3") or self.paused:
            raise InfraError("expected one live device node for a service pause")
        services = self._active_services(node)
        if not services:
            raise InfraError(f"{node.name} has no running service to pause")
        self.paused[node.name] = services
        sent = None
        try:
            sent = self._signal_services(node, services, "STOP")
            stopped_ns = max(sent.values())
            # The five-second service deadline runs from the last signal, including our observation.
            deadline = stopped_ns + 2_000_000_000
            while time.monotonic_ns() < deadline:
                states = self._stopped_threads(node, services)
                if states is not None:
                    self._event("services_stopped", node=node.name, services=services, signals_ns=sent,
                                stopped_ns=stopped_ns, threads=states)
                    return stopped_ns
                time.sleep(.02)
            raise InfraError(f"{node.name}: could not confirm a stop of every service thread")
        except BaseException:
            if sent is not None:
                self._event("service_stop_unconfirmed", node=node.name, services=services, signals_ns=sent)
            released = self._release_services(node)
            self._event("service_pause_cleanup", node=node.name, services=services, signals_ns=released)
            raise

    def resume_services(self, node):
        """Witness the held state, release all groups and measure from the last SIGCONT."""
        services = self.paused[node.name]
        states = None
        try:
            states = self._stopped_threads(node, services)
        finally:
            sent = self._release_services(node)
            resumed_ns = max(sent.values())
            self._event("services_resumed", node=node.name, services=services, signals_ns=sent,
                        resumed_ns=resumed_ns, before_resume=states)
        if states is None:
            raise InfraError(f"{node.name}: service threads were not stopped at release")
        return resumed_ns

    def node_down(self, name, **kwargs):
        if name == "n4" or kwargs:
            raise InfraError("invalid single-host node fault")
        node = self.node(name)
        down_begin_ns, down_ns = self.stop_node(node)
        node.down = True
        inert = node.container + "-down"
        self.launch(inert, node.name, ["--ip", node.address, "--pids-limit", "16",
                                      NODE_IMAGE, "sleep", "infinity"])
        self.inert[node.name] = inert
        for device in self.devices:
            if device.node == name:
                device.rpc("Wipe")
        return self._event("node_down", node=name, mechanism="container removed",
                           down_begin_ns=down_begin_ns, down_ns=down_ns)

    def stop_node(self, node):
        log = docker("logs", node.container, check=False)
        with (node.root / "idnode.log").open("a") as stream:
            stream.write(log.stdout + log.stderr)
        before = time.monotonic_ns()
        docker("rm", "-f", node.container)
        removed = time.monotonic_ns()
        self.started.remove(node.container)
        return before, removed

    def node_up(self, name, **kwargs):
        node = self.node(name)
        inert = self.inert.pop(name)
        docker("rm", "-f", inert)
        self.started.remove(inert)
        self.launch(node.container, node.name, self.commands[node.name])
        self.await_agent(node)
        up_ns = time.monotonic_ns()
        node.down = False
        # Reapply inventory using the same participant deploy contract. Its up is idempotent.
        try:
            invocation = self.deploy_exec(["up", "--inventory", str(self.deploy_dir / "inventory.json"),
                                           "--out", str(self.deploy_dir / "endpoints.json")], 30)
        except subprocess.TimeoutExpired:
            raise TestFailure(f"the second deploy.sh up did not end within 30 s after {name} came back") from None
        if invocation.returncode:
            raise TestFailure(f"the second deploy.sh up exited {invocation.returncode} after {name} came back: "
                              f"{invocation.stderr.decode(errors='replace')[-300:]}")
        return self._event("node_up", node=name, up_ns=up_ns)

    def deployer(self, args, timeout):
        return self.deploy_exec(args, timeout)

    def deploy_exec(self, args, timeout):
        return subprocess.run([*ENGINE, "exec", "-u", SERVICE_UID, "-w", APP_MOUNT, "-e", "HOME=/tmp",
                               "-e", f"IDD_APP_DIR={APP_MOUNT}", self.deployer_name,
                               *DEPLOY_COMMAND, *args], capture_output=True, timeout=timeout)

    def discard(self):
        """Remove what a stop that failed has left."""
        docker("rm", "-f", *self.started, *self.simulators.values(), check=False)
        docker("network", "rm", self.network, check=False)
        shutil.rmtree(self.root, ignore_errors=True)
        self.oracle.close()

    def stop(self):
        try:
            for node in self.nodes:
                if node.container in self.started:
                    self.stop_node(node)
            for name in sorted(self.started):
                docker("rm", "-f", name)
                self.started.remove(name)
        finally:
            try:
                self.after_stop()
                self._archive()
            finally:
                if self.network_created:
                    docker("network", "rm", self.network)
                    self.network_created = False
                if self.root.is_dir() and not self.started:
                    shutil.rmtree(self.root)
