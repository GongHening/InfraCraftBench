"""Container "nodes" backend for the grading VM (spec §19.3, §19.4).

Runs as root on an isolated Linux grading host. Each node is a container of the node image on
the bridge idd-br with a fixed address 10.77.0.(11+i), its own cpuset and memory.max, a read-only
root file system, and only these writable mounts:

  /data            the node's data directory; for nodes with a fault volume, idfs (power loss, torn
                   writes, EIO, fill, flip) on an ext4 file system of its own on a dm stack
                   linear -> delay -> flakey, cut from the pool disk /dev/vdc (one slot per node), so
                   that nodes never share a journal and slow or failing disks can
                   be injected below the file system (spec §19.4)
  /tmp             a 1 GiB tmpfs of its own (emptied on power loss)
  /var/log/idd     service logs, written by idnode

idnode runs in the container as root with only the capabilities it needs (SETUID, SETGID, KILL,
SYS_PTRACE, DAC_OVERRIDE) and starts services as uid 1000 without capabilities (--run-as). The built work tree is
mounted read-only at /opt/app on every node and in the deployer container, where `deploy.sh
up/status/down` run as uid 1000 (spec §2.6.1).

The cluster's working files (inventory, endpoints, logs) live on the VM's scratch disk while the
deployment exists; stop() copies the small ones to the archive directory under the grader's --out.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cbtools.runtime.namespace import AgentError, LocalCluster, Node, cpus_spec

NODE_IMAGE = os.environ.get("CB_NODE_IMAGE", "infracraftbench-node:dev")
BASE = Path(os.environ.get("CB_IDD_BASE", "/var/lib/idd"))
POOL = os.environ.get("CB_VOLUME_POOL", "/dev/vdc")
# Mount the node volumes with online discard, so that blocks a SUT frees (old snapshots, truncated logs) go back to
# the host at once: the pool is a sparse file on the host, and a test that snapshots every few seconds would otherwise
# grow it towards the full volume size per node. Set CB_VOLUME_DISCARD=0 where the pool is preallocated (a
# calibration host), since discards would only fragment it there.
VOLUME_DISCARD = os.environ.get("CB_VOLUME_DISCARD", "1") != "0"
SLOT_BYTES = 24 << 30          # one pool slot per node index (D3/D4 volumes are <= 16 GiB)
SECTOR = 512
APP_MOUNT = "/opt/app"
SERVICE_UID = "1000:1000"
# Execute the same entry point for build and deployment. A non-executable
# shell script remains usable when an archive did not retain its mode.
DEPLOY_COMMAND = (
    "bash", "-c",
    'mkdir -p "$HOME" && if [ -x ./deploy.sh ]; then exec ./deploy.sh "$@"; '
    'else exec bash ./deploy.sh "$@"; fi',
    "deploy.sh",
)


def sh(*args: str, check: bool = True, timeout: float = 120, input: str | None = None) -> subprocess.CompletedProcess:
    p = subprocess.run(list(args), capture_output=True, text=True, timeout=timeout, input=input)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(args)[:200]}: exit {p.returncode}: {p.stderr.strip()[-400:]}")
    return p


@dataclass
class ContainerNode(Node):
    container: str = ""
    disk_mount: Path | None = None   # ext4 on the node's dm stack (fault volume only)
    down: bool = False                # node_down() in effect
    slow_ms: int = 0                  # slow_disk() in effect
    clock_ms: int = 0                 # clock_offset() in effect

    @property
    def volume_dir(self) -> Path:
        """idfs backing directory: a subdirectory, so lost+found stays out of /data."""
        return (self.disk_mount or self.root / "disk") / "volume"

    @property
    def dm(self) -> dict[str, str]:
        return {k: f"idd-{self.name}-{k}" for k in ("lin", "dly", "flk")}


class ContainerCluster(LocalCluster):
    parallel_node_start = False

    def __init__(self, root: Path, topology: dict[str, Any], app_dir: Path, tools_bin: Path,
                 sut_cpus: list[int], agent_port: int, deployment_id: str):
        super().__init__(root, topology, app_dir, tools_bin, sut_cpus, agent_port, deployment_id)
        self.archive = root                                  # under the grader's --out (9p share)
        self.root = BASE / "run" / deployment_id             # VM-local working directory
        self.deployer_name = f"idd-{deployment_id}-deployer"
        self.blocked: set[tuple[str, str]] = set()     # (from node, to node) pairs whose packets are dropped
        self._thaw_ns: list[int] = []                  # durations of the `docker unpause` calls so far
        self.netem: dict[str, dict[str, Any]] = {}     # node -> netem parameters on its links to other nodes
        self.fault_log: list[dict[str, Any]] = []      # every applied and removed fault (spec §19.4 rule 3)
        nodes = []
        for n in self.nodes:
            nodes.append(ContainerNode(**{**n.__dict__, "address": f"10.77.0.{11 + n.index}",
                                          "root": self.root / n.name,
                                          "container": f"idd-{deployment_id}-{n.name}"}))
        self.nodes = nodes

    # ------------------------------------------------------------ lifecycle
    def start(self) -> None:
        if self.root.exists():
            raise RuntimeError(f"{self.root} exists: a previous deployment was not cleaned up")
        self.root.mkdir(parents=True)
        self.before_start()
        nodes_api = ",".join(f"{n.name}={n.agent_url}" for n in self.nodes)
        if self.parallel_node_start:
            with ThreadPoolExecutor(max_workers=len(self.nodes)) as workers:
                results = [workers.submit(self._start_node, node, nodes_api) for node in self.nodes]
                for result in results:
                    result.result()
        else:
            for node in self.nodes:
                self._start_node(node, nodes_api)
        # The deployer sees only the work tree and deploy_dir (inventory in, endpoints out), at the same
        # paths as the grader; deploy_dir belongs to uid 1000, which writes endpoints.json there.
        self.deploy_dir.mkdir()
        os.chown(self.deploy_dir, 1000, 1000)
        sh("docker", "run", "-d", "--init", "--name", self.deployer_name, "--network", "idd-br",
           "--user", SERVICE_UID, "--read-only", "--tmpfs", "/tmp:size=512m,mode=1777", "--cap-drop", "ALL",
           "-v", f"{self.app_dir}:{APP_MOUNT}:ro", "-v", f"{self.deploy_dir}:{self.deploy_dir}", "-w", APP_MOUNT,
           *self.deployer_mounts(), NODE_IMAGE, "sleep", "infinity")
        deadline = time.monotonic() + 30
        for n in self.nodes:
            while True:
                try:
                    self.agent(n, "GET", "/v1/node")
                    break
                except (AgentError, OSError):
                    if time.monotonic() > deadline:
                        logs = sh("docker", "logs", "--tail", "20", n.container, check=False)
                        raise RuntimeError(f"node agent {n.name} did not start: {logs.stdout[-300:]}{logs.stderr[-300:]}")
                    time.sleep(0.1)

    def _start_node(self, n: ContainerNode, nodes_api: str) -> None:
        for d in (n.root, n.log_dir, n.tmp_dir, n.data_dir):
            d.mkdir(parents=True, exist_ok=True)
        sh("mount", "-t", "tmpfs", "-o", "size=1g,mode=1777,nosuid,nodev", "tmpfs", str(n.tmp_dir))
        if n.fault_volume:
            self._fault_volume(n)
        else:
            self.prepare_data(n)
        args = ["docker", "run", "-d", "--init", "--name", n.container, "--hostname", n.name,
                "--network", "idd-br", "--ip", n.address,
                "--cpuset-cpus", cpus_spec(n.cpus), "--memory", f"{n.mem_mb}m", "--memory-swap", f"{n.mem_mb}m",
                "--pids-limit", "16384", "--ulimit", "nofile=1048576:1048576",
                "--read-only", "--cap-drop", "ALL"]
        # SYS_PTRACE and DAC_OVERRIDE let idnode's clock helper open and patch the services'
        # /proc/<pid>/mem (owned by uid 1000, mode 0600); services themselves run without capabilities.
        for cap in ("SETUID", "SETGID", "KILL", "SYS_PTRACE", "DAC_OVERRIDE"):
            args += ["--cap-add", cap]
        args += ["-v", f"{n.data_dir}:/data", "-v", f"{n.tmp_dir}:/tmp", "-v", f"{n.log_dir}:/var/log/idd",
                 "-v", f"{self.app_dir}:{APP_MOUNT}:ro", "-v", f"{self.tools_bin / 'idnode'}:/usr/local/bin/idnode:ro",
                 *self.node_mounts(n),
                 NODE_IMAGE, "/usr/local/bin/idnode", "--name", n.name, "--listen", f"{n.address}:{n.agent_port}",
                 "--address", n.address, "--token", n.agent_token, "--deployment-token", self.deployment_token,
                 "--grader-token", n.grader_token, "--app-dir", APP_MOUNT, "--data-dir", "/data",
                 "--tmp-dir", "/tmp", "--log-dir", "/var/log/idd", "--cpus", str(len(n.cpus)),
                 "--mem-mb", str(n.mem_mb), "--cpuset", cpus_spec(n.cpus), "--nodes-api", nodes_api,
                 "--run-as", SERVICE_UID, *self.node_flags(n)]
        sh(*args)

    def before_start(self) -> None:
        """Optional family runtime, kept outside submission containers."""

    def node_mounts(self, node: ContainerNode) -> list[str]:
        return []

    def prepare_data(self, node: ContainerNode) -> None:
        os.chown(node.data_dir, 1000, 1000)

    def node_flags(self, node: ContainerNode) -> list[str]:
        return []

    def deployer_mounts(self) -> list[str]:
        return []

    def after_stop(self) -> None:
        pass

    def _fault_volume(self, n: ContainerNode) -> None:
        sectors = n.volume_bytes // SECTOR
        offset = n.index * SLOT_BYTES // SECTOR
        if n.volume_bytes > SLOT_BYTES:
            raise RuntimeError(f"{n.name}: volume {n.volume_bytes} B exceeds the pool slot")
        lin, dly, flk = n.dm["lin"], n.dm["dly"], n.dm["flk"]
        for name in (flk, dly, lin):   # leftovers of an aborted deployment
            sh("dmsetup", "remove", "--retry", name, check=False)
        sh("dmsetup", "create", lin, "--table", f"0 {sectors} linear {POOL} {offset}")
        # Return the slot's old blocks to the host (the pool is a sparse file there). Discard through the node's
        # own linear device: blkdiscard opens its target exclusively, which fails on the pool itself while other
        # nodes' volumes are mapped on it, so a discard of the pool range silently did nothing for most nodes.
        sh("blkdiscard", f"/dev/mapper/{lin}", check=False)
        # delay: reads, writes and flushes 0 ms until a slow-disk fault reloads the table (spec §19.4).
        sh("dmsetup", "create", dly, "--table", f"0 {sectors} delay /dev/mapper/{lin} 0 0 /dev/mapper/{lin} 0 0 "
                                               f"/dev/mapper/{lin} 0 0")
        # flakey: always up (up interval 1 day, down 0) until a disk-failure fault reloads it.
        sh("dmsetup", "create", flk, "--table", f"0 {sectors} flakey /dev/mapper/{dly} 0 86400 0")
        dev = f"/dev/mapper/{flk}"
        sh("mkfs.ext4", "-q", "-F", "-E", "nodiscard,lazy_itable_init=0,lazy_journal_init=0", "-L", n.name, dev,
           timeout=600)
        n.disk_mount = n.root / "disk"
        n.disk_mount.mkdir(parents=True, exist_ok=True)
        sh("mount", "-o", "noatime,discard" if VOLUME_DISCARD else "noatime", dev, str(n.disk_mount))
        n.volume_dir.mkdir()
        os.chown(n.volume_dir, 1000, 1000)
        log = open(n.root / "idfs.log", "ab")
        n.fs_proc = subprocess.Popen([
            str(self.tools_bin / "idfs"), "--backing", str(n.volume_dir), "--mount", str(n.data_dir),
            "--control", str(n.fs_sock), "--token", n.fs_token, "--quota-bytes", str(n.volume_bytes), "--allow-other",
        ], stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        log.close()
        deadline = time.monotonic() + 15
        while not (self._mounted(n.data_dir) and n.fs_sock.exists()):
            if time.monotonic() > deadline or n.fs_proc.poll() is not None:
                raise RuntimeError(f"idfs on {n.name} did not mount (see {n.root / 'idfs.log'})")
            time.sleep(0.05)

    def stop(self) -> None:
        names = [n.container for n in self.nodes] + [self.deployer_name]
        for n in self.nodes:
            out = sh("docker", "logs", n.container, check=False)
            n.root.mkdir(parents=True, exist_ok=True)
            (n.root / "idnode.log").write_text(out.stdout + out.stderr)
        sh("docker", "rm", "-f", *names, check=False, timeout=300)
        for n in self.nodes:
            if n.fs_proc and n.fs_proc.poll() is None:
                n.fs_proc.terminate()
                try:
                    n.fs_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    n.fs_proc.kill()
            for mnt in (n.data_dir, n.disk_mount, n.tmp_dir):
                if mnt and self._mounted(mnt):
                    sh("umount", "-l", str(mnt), check=False)
            if n.fault_volume:
                for name in (n.dm["flk"], n.dm["dly"]):
                    sh("dmsetup", "remove", "--retry", name, check=False)
                sh("blkdiscard", f"/dev/mapper/{n.dm['lin']}", check=False)   # see _fault_volume
                sh("dmsetup", "remove", "--retry", n.dm["lin"], check=False)
        self.after_stop()
        self._archive()

    def _archive(self) -> None:
        """Copy the deployment's small files and logs to the grader's --out (the 9p share)."""
        self.archive.mkdir(parents=True, exist_ok=True)
        for f in ("inventory.json", "endpoints.json", "up.log"):
            if (self.deploy_dir / f).exists():
                shutil.copy2(self.deploy_dir / f, self.archive / f)
        for n in self.nodes:
            dst = self.archive / n.name
            dst.mkdir(parents=True, exist_ok=True)
            for f in ("idnode.log", "idfs.log"):
                if (n.root / f).exists():
                    shutil.copy2(n.root / f, dst / f)
            if n.log_dir.is_dir():
                shutil.copytree(n.log_dir, dst / "logs", dirs_exist_ok=True)

    def wipe(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def discard_data(self) -> None:
        if os.environ.get("CB_KEEP_NODE_DATA") == "1":
            return
        shutil.rmtree(self.root, ignore_errors=True)

    # ------------------------------------------------------------ inventory and deployer
    @property
    def deploy_dir(self) -> Path:
        return self.root / "deploy"

    def inventory(self, task: str, variant: str, config: dict[str, Any]) -> dict[str, Any]:
        inv = super().inventory(task, variant, config)
        for node in inv["nodes"]:
            node["data_dir"], node["tmp_dir"] = "/data", "/tmp"
        return inv

    def deployer(self, args: list[str], timeout: float) -> subprocess.CompletedProcess:
        """`deploy.sh ARGS` as uid 1000 in the deployer container (spec §2.6.1)."""
        cmd = ["docker", "exec", "-u", SERVICE_UID, "-w", APP_MOUNT, "-e", "HOME=/tmp/home", "-e", "LANG=C.UTF-8",
               "-e", f"IDD_APP_DIR={APP_MOUNT}", "-e", "PATH=/usr/local/bin:/usr/bin:/bin", self.deployer_name,
               *DEPLOY_COMMAND, *args]
        try:
            return subprocess.run(cmd, capture_output=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            # The exec'd process outlives the client; stop it before reporting the timeout.
            sh("docker", "exec", "-u", SERVICE_UID, self.deployer_name, "pkill", "-KILL", "-f", "deploy.sh", check=False)
            raise

    # ------------------------------------------------------------ fault primitives (spec §19.4)
    # Every primitive acts outside the SUT's processes, on the medium (links, volume, node), logs an
    # event with the grader VM's CLOCK_MONOTONIC, and verifies that it took effect; a failed
    # verification raises RuntimeError, which the grader turns into infra_error (rule 4).

    def node(self, name: str) -> ContainerNode:
        return next(n for n in self.nodes if n.name == name)

    def _event(self, kind: str, **detail: Any) -> dict[str, Any]:
        ev = {"t_mono_ns": time.monotonic_ns(), "t_wall_ms": int(time.time() * 1000), "fault": kind, **detail}
        self.fault_log.append(ev)
        return ev

    def _pid(self, n: ContainerNode) -> str:
        return sh("docker", "inspect", "-f", "{{.State.Pid}}", n.container).stdout.strip()

    def _netns(self, n: ContainerNode, *cmd: str, check: bool = True, input: str | None = None,
               timeout: float = 30) -> subprocess.CompletedProcess:
        return sh("nsenter", "-t", self._pid(n), "-n", *cmd, check=check, input=input, timeout=timeout)

    def _connects(self, n: ContainerNode, addr: str, port: int, timeout: float = 0.5) -> bool:
        """Can node n open a TCP connection to addr:port (probe from inside its network namespace)?"""
        p = self._netns(n, "timeout", str(timeout), "bash", "-c", f"</dev/tcp/{addr}/{port}", check=False,
                        timeout=timeout + 10)
        return p.returncode == 0

    def _render_rules(self, n: ContainerNode) -> None:
        """Rewrite the node's fault table: dropped peers, and everything while the node is down."""
        out = sorted(self.node(b).address for a, b in self.blocked if a == n.name)
        inp = sorted(self.node(a).address for a, b in self.blocked if b == n.name)
        rules = ["table inet idd_fault {", " chain out { type filter hook output priority 0; policy accept;",
                 '  oifname "lo" accept;']
        if n.down:
            rules.append("  drop;")
        elif out:
            rules.append(f"  ip daddr {{ {', '.join(out)} }} drop;")
        rules += [" }", " chain in { type filter hook input priority 0; policy accept;", '  iifname "lo" accept;']
        if n.down:
            rules.append("  drop;")
        elif inp:
            rules.append(f"  ip saddr {{ {', '.join(inp)} }} drop;")
        rules += [" }", "}"]
        self._netns(n, "nft", "delete", "table", "inet", "idd_fault", check=False)
        self._netns(n, "nft", "-f", "-", input="\n".join(rules) + "\n")

    def partition(self, *groups: list[str], one_way: bool = False) -> dict[str, Any]:
        """Cut traffic between nodes of different groups; nodes not named form one more group.

        one_way=True with two groups drops only packets from the first group to the second (as with
        any one-way cut, TCP connections in both directions then fail). Clients and the grader keep
        reaching every node (FAQ-15)."""
        names = [n.name for n in self.nodes]
        named = {x for g in groups for x in g}
        gs = [list(g) for g in groups] + ([[x for x in names if x not in named]] if set(names) - named else [])
        if one_way:
            if len(groups) != 2:
                raise ValueError("a one-way partition takes exactly two groups")
            pairs = {(a, b) for a in groups[0] for b in groups[1]}
        else:
            pairs = {(a, b) for i, ga in enumerate(gs) for j, gb in enumerate(gs) if i != j for a in ga for b in gb}
        self.blocked |= pairs
        for n in self.nodes:
            self._render_rules(n)
        for a, b in sorted(pairs)[:6]:   # verification samples
            na, nb = self.node(a), self.node(b)
            if not (na.down or nb.down) and self._connects(na, nb.address, nb.agent_port):
                raise RuntimeError(f"partition not effective: {a} still reaches {b}")
        return self._event("partition", groups=gs, one_way=one_way)

    def heal_partitions(self) -> dict[str, Any]:
        self.blocked.clear()
        for n in self.nodes:
            self._render_rules(n)
        return self._event("heal_partitions")

    def set_netem(self, nodes: list[str] | None = None, loss: float = 0.0, delay_ms: int = 0, jitter_ms: int = 0,
                  reorder: float = 0.0, seed: int = 0) -> dict[str, Any]:
        """Loss, delay and reordering on the links from each given node to the other nodes (not to the
        grader): a prio qdisc sends packets for node addresses through netem, everything else around it."""
        if loss > 0.2 or delay_ms > 200:
            raise ValueError("beyond the D4 fault model (loss <= 20%, delay <= 200 ms)")
        for name in nodes or [n.name for n in self.nodes]:
            n = self.node(name)
            self._netns(n, "tc", "qdisc", "del", "dev", "eth0", "root", check=False)
            self._netns(n, "tc", "qdisc", "add", "dev", "eth0", "root", "handle", "1:", "prio", "bands", "4",
                        "priomap", *(["0"] * 16))
            args = ["tc", "qdisc", "add", "dev", "eth0", "parent", "1:4", "handle", "40:", "netem", "limit", "100000"]
            if delay_ms:
                args += ["delay", f"{delay_ms}ms"] + ([f"{jitter_ms}ms"] if jitter_ms else [])
                if reorder:
                    args += ["reorder", f"{reorder * 100:g}%"]
            if loss:
                args += ["loss", "random", f"{loss * 100:g}%"]
            self._netns(n, *args)
            for m in self.nodes:
                if m is not n:
                    self._netns(n, "tc", "filter", "add", "dev", "eth0", "parent", "1:", "protocol", "ip", "prio", "1",
                                "u32", "match", "ip", "dst", f"{m.address}/32", "flowid", "1:4")
            self.netem[name] = {"loss": loss, "delay_ms": delay_ms, "jitter_ms": jitter_ms, "reorder": reorder}
            shown = self._netns(n, "tc", "qdisc", "show", "dev", "eth0").stdout
            if "netem" not in shown:
                raise RuntimeError(f"netem not installed on {name}: {shown.strip()}")
        return self._event("netem", nodes=nodes or "all", loss=loss, delay_ms=delay_ms, jitter_ms=jitter_ms,
                           reorder=reorder, seed=seed)

    def clear_netem(self) -> dict[str, Any]:
        for name in list(self.netem):
            self._netns(self.node(name), "tc", "qdisc", "del", "dev", "eth0", "root", check=False)
        self.netem.clear()
        return self._event("clear_netem")

    def pause(self, name: str) -> dict[str, Any]:
        """Freeze every process of the node (cgroup freezer), its agent included. The freeze begins after
        the event's t_cmd_start_mono_ns, which is taken before the first docker command; t_mono_ns is
        taken after the freeze was verified."""
        n = self.node(name)
        t0 = time.monotonic_ns()
        sh("docker", "pause", n.container)
        if sh("docker", "inspect", "-f", "{{.State.Paused}}", n.container).stdout.strip() != "true":
            raise RuntimeError(f"{name} did not freeze")
        return self._event("pause", node=name, t_cmd_start_mono_ns=t0)

    def resume(self, name: str) -> dict[str, Any]:
        """Thaw the node. The thaw happens before the event's t_mono_ns (taken after the command returned),
        so [pause.t_cmd_start_mono_ns, resume.t_mono_ns] encloses the whole freeze."""
        n = self.node(name)
        t0 = time.monotonic_ns()
        sh("docker", "unpause", n.container, check=False)
        ev = self._event("resume", node=name, t_cmd_start_mono_ns=t0)
        self._thaw_ns.append(ev["t_mono_ns"] - t0)
        return ev

    def pause_for(self, name: str, ms: int) -> dict[str, Any]:
        """Freeze the node and thaw it so that the whole freeze, enclosed by the two docker commands, lasts
        at most `ms` (<= 10000, the D4 fault model) on the grader's monotonic clock. The thaw command is
        issued early by the longest `docker unpause` seen so far (150 ms before the first one) plus 25 ms. Returns the
        resume event with `enclosing_ms`; overshooting `ms` raises RuntimeError (an infrastructure error:
        the fault left its bounds)."""
        if ms > 10000:
            raise ValueError("beyond the D4 fault model (pause <= 10000 ms)")
        start = self.pause(name)["t_cmd_start_mono_ns"]
        wake = start + ms * 1_000_000 - max(self._thaw_ns, default=150_000_000) - 25_000_000
        while (left := wake - time.monotonic_ns()) > 0:
            time.sleep(min(left / 1e9, 0.05))
        ev = self.resume(name)
        ev["enclosing_ms"] = (ev["t_mono_ns"] - start) / 1e6
        if ev["enclosing_ms"] > ms:
            raise RuntimeError(f"{name}: the freeze took {ev['enclosing_ms']:.0f} ms, more than the {ms} ms asked for")
        return ev

    def _service_pids(self, n: ContainerNode) -> list[int]:
        """PIDs (in the VM's namespace) of every process of the node except its init and idnode."""
        top = sh("docker", "top", n.container, "-eo", "pid,ppid,comm").stdout.splitlines()[1:]
        rows = [ln.split(None, 2) for ln in top]
        agent = {int(pid) for pid, _, comm in rows if comm.strip() == "idnode"}
        init = {int(pid) for pid, _, comm in rows if comm.strip() in ("docker-init", "tini")}
        return [int(pid) for pid, _, _ in rows if int(pid) not in agent | init]

    def _empty_tmp(self, n: ContainerNode) -> None:
        for p in n.tmp_dir.iterdir():
            if p.is_dir() and not p.is_symlink():
                shutil.rmtree(p, ignore_errors=True)
            else:
                p.unlink(missing_ok=True)

    def node_down(self, name: str, torn: bool = False, seed: int = 0) -> dict[str, Any]:
        """The node goes down: frozen first (so nothing restarts or answers), unsynced data lost as in a
        power loss, every service process killed, its network cut (agent included), tmp emptied."""
        n = self.node(name)
        sh("docker", "pause", n.container)
        crash = self.fs(n, "POST", "/crash", {"mode": "torn" if torn else "drop", "seed": seed}) if n.fault_volume else {}
        for pid in self._service_pids(n):
            try:
                os.kill(pid, 9)
            except ProcessLookupError:
                pass
        n.down = True
        self._render_rules(n)
        self._empty_tmp(n)
        if any(self._alive(pid) for pid in self._service_pids(n)):
            raise RuntimeError(f"processes of {name} survived node_down")
        return self._event("node_down", node=name, torn=torn, volume=crash)

    @staticmethod
    def _alive(pid: int) -> bool:
        try:
            with open(f"/proc/{pid}/stat") as f:
                return f.read().split()[2] != "Z"
        except FileNotFoundError:
            return False

    def node_up(self, name: str, timeout: float = 30) -> dict[str, Any]:
        """The node comes back: network restored, thawed; the grader restarts its stopped services."""
        n = self.node(name)
        n.down = False
        self._render_rules(n)
        sh("docker", "unpause", n.container, check=False)
        end = time.monotonic() + timeout
        while True:
            try:
                svcs = self.agent(n, "GET", "/v1/services", timeout=2)
                break
            except (AgentError, OSError):
                if time.monotonic() > end:
                    raise RuntimeError(f"agent of {name} unreachable after node_up")
                time.sleep(0.1)
        for v in svcs:
            if v["state"] in ("exited", "failed"):
                try:
                    self.restart_service(n, v["name"])
                except AgentError:
                    pass   # restarted meanwhile by its own policy
        return self._event("node_up", node=name)

    def power_loss_node(self, name: str, torn: bool = False, seed: int = 0) -> dict[str, Any]:
        """Power loss of one node: every service killed, unsynced data lost, tmp emptied; the node stays up
        (its agent restarts on-failure services, the grader restarts the others)."""
        n = self.node(name)
        sh("docker", "pause", n.container)
        crash = self.fs(n, "POST", "/crash", {"mode": "torn" if torn else "drop", "seed": seed}) if n.fault_volume else {}
        for pid in self._service_pids(n):
            try:
                os.kill(pid, 9)
            except ProcessLookupError:
                pass
        self._empty_tmp(n)
        sh("docker", "unpause", n.container)
        return self._event("power_loss", node=name, torn=torn, volume=crash)

    def slow_disk(self, name: str, delay_ms: int) -> dict[str, Any]:
        """Delay every read, write and flush of the node's data volume (dm-delay table swap)."""
        n = self.node(name)
        if not n.fault_volume:
            raise RuntimeError(f"{name} has no fault volume")
        if delay_ms > 100:
            raise ValueError("beyond the D4 fault model (<= 100 ms)")
        lin, dly = n.dm["lin"], n.dm["dly"]
        sectors = n.volume_bytes // SECTOR
        table = f"0 {sectors} delay /dev/mapper/{lin} 0 {delay_ms} /dev/mapper/{lin} 0 {delay_ms} /dev/mapper/{lin} 0 {delay_ms}"
        sh("dmsetup", "suspend", "--nolockfs", dly)
        try:
            sh("dmsetup", "reload", dly, "--table", table)
        finally:
            sh("dmsetup", "resume", dly)
        shown = sh("dmsetup", "table", dly).stdout.split()
        if shown[2] != "delay" or shown[5] != str(delay_ms):
            raise RuntimeError(f"slow disk not in effect on {name}: {' '.join(shown)}")
        n.slow_ms = delay_ms
        return self._event("slow_disk", node=name, delay_ms=delay_ms)

    def clock_offset(self, name: str, offset_ms: int) -> dict[str, Any]:
        """Shift CLOCK_REALTIME (clock_gettime, gettimeofday, time) of every server process of the node
        by offset_ms; 0 restores it. idnode patches each process's vDSO through ptrace and re-applies the
        offset to services it (re)starts while it is in effect (infrastructure/internal/clockskew). A process
        that could not be patched makes this an infrastructure error (spec §19.4 rule 4)."""
        if abs(offset_ms) > 200:
            raise ValueError("beyond the D4 fault model (|offset| <= 200 ms)")
        n = self.node(name)
        rep = self.agent(n, "POST", "/grader/clock", {"offset_ms": offset_ms}, grader=True, timeout=60)
        procs = [r for rs in (rep.get("services") or {}).values() for r in rs]
        bad = [r for r in procs if r.get("error") or not r.get("patched")]
        if bad or not procs:
            raise RuntimeError(f"clock offset not applied on {name}: {bad or 'no service process'}")
        n.clock_ms = offset_ms
        return self._event("clock_offset", node=name, offset_ms=offset_ms, processes=len(procs),
                           max_stop_ms=max((r.get("stop_ms") or 0) for r in procs))

    def heal_all(self) -> dict[str, Any]:
        """End every fault: partitions, netem, slow disks, pauses, down nodes, clock offsets."""
        self.heal_partitions()
        self.clear_netem()
        for n in self.nodes:
            if n.slow_ms:
                self.slow_disk(n.name, 0)
            if n.down:
                self.node_up(n.name)
            elif sh("docker", "inspect", "-f", "{{.State.Paused}}", n.container, check=False).stdout.strip() == "true":
                self.resume(n.name)
        for n in self.nodes:   # the agents answer again: set the clocks back (also for services started later)
            if n.clock_ms:
                rep = self.agent(n, "POST", "/grader/clock", {"offset_ms": 0}, grader=True, timeout=60)
                bad = [r for rs in (rep.get("services") or {}).values() for r in rs if r.get("error")]
                if bad:
                    raise RuntimeError(f"clock offset not removed on {n.name}: {bad}")
                n.clock_ms = 0
        return self._event("heal_all")
