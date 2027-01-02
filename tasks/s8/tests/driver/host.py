"""Evaluator-side network and lifecycle primitives for disposable S8 guests."""

from concurrent.futures import Future
import json
import os
from pathlib import Path
import shlex
import signal
import socket
import struct
import subprocess
import threading
import time

RUN = os.environ.get("CB_SINGLE_HOST_RUN", "s8-development")
DOCKER = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
LABEL = f"org.infracraftbench.run={RUN}"
BRIDGE = f"s8-{RUN}"


def docker(*args, **kwargs):
    return subprocess.run([*DOCKER, *args], check=True, **kwargs)


def isolated_bridge(bridge, host_address):
    docker("network", "create", "--internal", "--subnet", "192.0.2.0/24",
           "--gateway", host_address.split("/")[0], "--label", LABEL, bridge,
           stdout=subprocess.DEVNULL)


class Guest:
    def __init__(self, work, machine, name, bridge, address, cpus, ram_mib, volume_bytes, role="sut", peer=None):
        self.work = Path(work).resolve() / name
        self.work.mkdir(mode=0o700)
        self.machine = Path(machine).resolve()
        self.address = address
        self.role = role
        self.cpus = tuple(cpus)
        self.peer = peer
        self.ram_mib = ram_mib
        self.socket = self.work / "control"
        self.disk = self.work / "data"
        self.disk.mkdir()
        self.disk.chmod(0o755)
        self.budget = volume_bytes
        self.name = f"{BRIDGE}-{name}"
        self.bridge = bridge
        self.boots = 0
        self.active = False
        self.pidfd = None
        self.control = None
        self.control_io = None
        self.reader = None
        self.requests = threading.Lock()
        self.pending = {}
        self.sequence = 0

    def boot(self):
        if self.active:
            raise RuntimeError(f"{self.work.name} is already running")
        self.boots += 1
        self.socket.unlink(missing_ok=True)
        args = ["run", "-d", "--pull=never", "--name", self.name, "--label", LABEL,
                "--label", f"org.infracraftbench.role={self.work.name}", "--network", self.bridge,
                "--ip", self.address.split("/")[0], "--read-only", "--cap-drop=ALL",
                "--cap-add=CHOWN", "--cap-add=SETUID", "--cap-add=SETGID", "--cap-add=KILL",
                "--cap-add=DAC_OVERRIDE", "--security-opt=no-new-privileges",
                "--pids-limit", "512", "--ulimit", "fsize=4294967296:4294967296", "--cpuset-cpus", ",".join(map(str, self.cpus)),
                "--memory", f"{self.ram_mib}m", "--user", "0:0",
                "--tmpfs", "/run:rw,mode=0755,size=256m", "--tmpfs", "/tmp:rw,mode=1777,size=256m",
                "-e", f"S8_NODE={self.work.name}", "-e", f"S8_ROLE={self.role}", "-e", f"S8_ADDR={self.address}",
                "-e", f"S8_POWER_ENABLED={os.environ.get('S8_POWER_ENABLED', '')}",
                "-e", f"S8_CLOCK_ENABLED={os.environ.get('S8_CLOCK_ENABLED', '')}",
                "-e", f"S8_PEER={self.peer or ''}", "-e", f"S8_BOOT_LOGS=logs-{self.boots}",
                "-v", f"{self.machine / 'submission'}:/s8/submission:ro",
                "-v", f"{self.machine / 'clock.so'}:/s8/clock.so:ro",
                "-v", f"{self.machine / 'durable.so'}:/s8/durable.so:ro",
                "-v", f"{self.machine / 'wall-probe'}:/s8/wall-probe:ro",
                "-v", f"{self.machine / 'guest.py'}:/s8/guest.py:ro",
                "-v", f"{self.work}:/s8/control:rw", "-v", f"{self.disk}:/data:rw",
                "--entrypoint", "python3"]
        if self.role == "sut" and os.environ.get("S8_TIMING_STORAGE") == "tmpfs":
            args[-4:-2] = ["--tmpfs", f"/data:rw,mode=0755,size={self.budget}"]
        if self.role == "sut" and os.environ.get("S8_POWER_ENABLED"):
            # Flush images count against the overall work budget, outside
            # each participant data volume and its physical byte accounting.
            images = self.work / "snapshots"
            images.mkdir(mode=0o700, exist_ok=True)
            args[-2:-2] = ["-v", f"{images}:/s8/snapshots:rw"]
        if self.peer:
            args[2:2] = ["--cap-add=NET_ADMIN"]
        if self.role == "client":
            if size := os.environ.get("S8_PERF_PIPE_SIZE"):
                args[2:2] = ["--cap-add=SYS_RESOURCE", "-e", f"S8_PERF_PIPE_SIZE={size}"]
            args[-2:-2] = ["-v", f"{self.machine / 'client'}:/s8/evaluator:ro"]
        try:
            created = docker(*args, os.environ["S8_IMAGE"], "-B", "/s8/guest.py",
                             stdout=subprocess.PIPE, text=True)
            self.active = True
            self.boot_at_ns = time.monotonic_ns()
            inspect = docker("inspect", created.stdout.strip(), capture_output=True, text=True)
            info = json.loads(inspect.stdout)[0]
            if (pid := info["State"]["Pid"]) > 0:
                descriptor = os.pidfd_open(pid)
                try:
                    cgroup = Path(f"/proc/{pid}/cgroup").read_text()
                    if info["Id"] not in cgroup:
                        raise RuntimeError(f"container PID {pid} is outside the expected Docker cgroup")
                except BaseException:
                    os.close(descriptor)
                    raise
                self.pidfd = descriptor
            (self.work / f"boot-{self.boots}.json").write_text(json.dumps({
                "id": info["Id"], "name": self.name, "pid": info["State"]["Pid"],
                "address": self.address, "started": info["State"]["StartedAt"],
                "image": info["Image"], "monotonic_ns": self.boot_at_ns,
                "tmpfs": info["HostConfig"]["Tmpfs"], "mounts": info["Mounts"]
            }) + "\n")
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if self.socket.exists():
                    self.control = socket.socket(socket.AF_UNIX)
                    self.control.settimeout(10)
                    fd = os.open(self.work, os.O_RDONLY | os.O_DIRECTORY)
                    try:
                        self.control.connect(f"/proc/self/fd/{fd}/{self.socket.name}")
                    except ConnectionRefusedError:
                        self.control.close()
                        self.control = None
                        time.sleep(0.025)
                        continue
                    finally:
                        os.close(fd)
                    self.control.settimeout(None)
                    self.control_io = self.control.makefile("rb")
                    self.reader = threading.Thread(target=self.read_replies, daemon=True)
                    self.reader.start()
                    return
                time.sleep(0.025)
            raise RuntimeError(f"{self.work.name} supervisor did not boot")
        except BaseException:
            self.power_cut()
            raise

    def read_replies(self):
        try:
            for line in self.control_io:
                reply = json.loads(line)
                sequence = reply.pop("sequence")
                with self.requests:
                    waiting = self.pending.pop(sequence, None)
                if waiting is not None:
                    waiting.set_result(reply)
        finally:
            with self.requests:
                for waiting in self.pending.values():
                    waiting.set_exception(RuntimeError(f"{self.work.name}: serial control closed"))
                self.pending.clear()

    def request(self, action, **args):
        timeout = args.get("timeout", 16) + 2 if action == "call" else 10
        waiting = Future()
        with self.requests:
            self.sequence += 1
            sequence = self.sequence
            self.pending[sequence] = waiting
            try:
                request = {"sequence": sequence, "action": action, **args}
                self.control.sendall((json.dumps(request) + "\n").encode())
            except BaseException:
                self.pending.pop(sequence, None)
                raise
        try:
            reply = waiting.result(timeout)
        except TimeoutError:
            with self.requests:
                self.pending.pop(sequence, None)
            raise
        if not reply.pop("ok"):
            raise RuntimeError(f"{self.work.name}: {reply['error']}")
        return reply

    def clock_alignment(self, attempts=24):
        """Estimate host monotonic minus guest monotonic; retain the RTT bound."""
        samples = []
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as clock:
            clock.settimeout(0.1)
            clock.connect((self.address.split("/")[0], 29548))
            for _ in range(attempts):
                before = time.monotonic_ns()
                clock.send(struct.pack(">Q", before))
                try:
                    echoed, observed = struct.unpack(">QQ", clock.recv(16))
                except (TimeoutError, ConnectionRefusedError):
                    continue
                after = time.monotonic_ns()
                if echoed == before:
                    samples.append((after - before, (after + before) // 2 - observed))
        if not samples:
            raise RuntimeError(f"{self.work.name}: no matching client clock response")
        rtt, offset = min(samples)
        return {"round_trip_ns": rtt, "offset_ns": offset}

    def close(self):
        self.power_cut()

    def power_cut(self):
        if not self.active:
            return None
        request_at, cut_at = self.begin_cut()
        self.finish_cut(request_at, cut_at)
        return cut_at

    def begin_cut(self):
        request_at = time.monotonic_ns()
        try:
            if self.pidfd is not None:
                signal.pidfd_send_signal(self.pidfd, signal.SIGKILL)
            else:
                docker("kill", self.name, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            cut_at = time.monotonic_ns()
        except (ProcessLookupError, subprocess.CalledProcessError):
            cut_at = None
        return request_at, cut_at

    def finish_cut(self, request_at, cut_at):
        # Wait for the labelled container's entire PID namespace to terminate.
        docker("wait", self.name, stdout=subprocess.DEVNULL, timeout=30)
        stopped = docker("inspect", "--format", "{{json .State}}", self.name, capture_output=True, text=True)
        (self.work / f"stop-{self.boots}.json").write_text(json.dumps({
            "request_monotonic_ns": request_at, "observed_stop_monotonic_ns": cut_at,
            "state": json.loads(stopped.stdout),
        }) + "\n")
        try:
            with (self.work / f"boot-{self.boots}.log").open("wb") as stream:
                docker("logs", self.name, stdout=stream, stderr=subprocess.STDOUT)
        except subprocess.CalledProcessError:
            pass
        docker("rm", "-f", self.name, stdout=subprocess.DEVNULL)
        self.active = False
        if self.pidfd is not None:
            os.close(self.pidfd)
            self.pidfd = None
        if self.control is not None:
            try:
                self.control.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            if self.reader is not None:
                self.reader.join(timeout=5)
                self.reader = None
            if self.control_io is not None:
                self.control_io.close()
                self.control_io = None
            self.control.close()
            self.control = None
