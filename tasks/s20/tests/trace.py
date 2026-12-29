"""Host-side syscall observation of the owned SSH service process trees."""
from collections import Counter
import os
from pathlib import Path
import re
import signal
import subprocess
import time

from topology import NODES, parallel

CALL = re.compile(r'^([0-9]+\.[0-9]+)\s+(\w+)\((.*)\)\s+=\s+(-?\d+)')
TRACER_PID = re.compile(r"\s+/\* (\d+) in strace's PID NS \*/\s*$")
LITERAL = re.compile(r'"([^"\\]*(?:\\.[^"\\]*)*)"')
OPENS = {"openat", "openat2", "creat"}
MUTATIONS = {"rename", "renameat", "renameat2", "unlink", "unlinkat", "mkdir", "mkdirat"}
FORKS = {"clone", "clone3", "fork", "vfork"}


def time_ns(stamp):
    sec, fraction = stamp.split(".")
    return int(sec) * 10**9 + int(fraction.ljust(9, "0"))


def owned_exec(arguments):
    literals = LITERAL.findall(arguments)
    return bool(literals and (literals[0].startswith("/opt/app/") or "/opt/idd/train/" in arguments))


class Trace:
    def __init__(self, topology, obs):
        self.t, self.obs = topology, obs
        self.offset = time.monotonic_ns() - time.time_ns()
        self.processes = {}
        self.roots = {}
        self.root = obs.root / "trace"
        self.root.mkdir()

    def attach(self, node):
        pid = next(p for p in self.t.processes(node) if Path(f"/proc/{p}/comm").read_text().strip() == "sshd")
        log = self.root / f"{node}.stderr"
        with log.open("wb") as error:
            syscalls = ",".join(sorted(OPENS | MUTATIONS | FORKS | {"connect", "execve", "execveat"}))
            child = subprocess.Popen(
                ["strace", "-ff", "-qq", "-ttt", "-y", "--decode-pids=pidns", "-s", "384", "-e", "trace=" + syscalls,
                 "-o", str(self.root / node), "-p", str(pid)],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=error)
        self.processes[node] = child
        until = time.monotonic() + 15
        while time.monotonic() < until and child.poll() is None:
            status = Path(f"/proc/{pid}/status").read_text()
            if f"TracerPid:\t{child.pid}\n" in status:
                self.roots[node] = pid
                (self.root / f"{node}.root").write_text(f"{pid}\n")
                return
            time.sleep(.025)
        raise RuntimeError(f"{node}: syscall observer failed to attach")

    def start(self):
        parallel(self.attach, NODES)

    def close(self):
        lost = [node for node, process in self.processes.items() if process.poll() is not None]
        for process in self.processes.values():
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
        for process in self.processes.values():
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if lost:
            raise RuntimeError(f"{', '.join(sorted(lost))}: syscall observer stopped before the case ended")
        peers = {row["pid"] for row in self.obs.rows["exec"] if row["trainer"]}
        traces, parents, owners = {}, {}, {}
        unmapped = Counter()
        for output in self.root.iterdir():
            node, suffix = output.name.rsplit(".", 1)
            if suffix.isdecimal():
                pid = int(suffix)
                traces[(node, pid)] = output
                with output.open(errors="replace") as stream:
                    for line in stream:
                        match = CALL.match(line)
                        if not match:
                            continue
                        stamp, syscall, arguments, result = match.groups()
                        if syscall in FORKS and int(result) > 0:
                            # The return value belongs to the node's PID namespace.
                            # Trace file suffixes belong to the tracer's namespace.
                            mapping = TRACER_PID.match(line, match.end())
                            if not mapping:
                                unmapped[node] += 1
                                continue
                            child = (node, int(mapping[1]))
                            if child in parents or child == (node, pid):
                                raise RuntimeError(f"{node}.{pid}: ambiguous child PID {child[1]}")
                            parents[child] = (node, pid), time_ns(stamp)
                        if syscall in ("execve", "execveat") and result == "0" and owned_exec(arguments):
                            owners.setdefault((node, pid), time_ns(stamp))
        # A thread can exit before strace decodes the parent's clone result.
        # Reconcile the entire node, excluding the attached sshd. No ownership
        # decision is needed for an empty trace or a signal notification.
        for node, count in unmapped.items():
            children = {pid for n, pid in parents if n == node}
            files = {pid: path for (n, pid), path in traces.items() if n == node}
            root = self.roots.get(node)
            unmatched = files.keys() - children - {root}
            if (root not in files or root in children or not children <= files.keys()
                    or len(unmatched) != count):
                raise RuntimeError(f"{node}: missing tracer PID and inconsistent child inventory")
            for pid in unmatched:
                with files[pid].open(errors="replace") as stream:
                    for line in stream:
                        if not re.fullmatch(r"\d+\.\d+ (?:--- SIG.* ---|\+\+\+ .* \+\+\+)\n", line):
                            raise RuntimeError(f"{node}.{pid}: missing tracer PID for a nonempty syscall trace")
        for (node, pid), output in traces.items():
            parent = (node, pid)
            seen = set()
            inherited = False
            while parent in parents:
                if parent in seen:
                    raise RuntimeError(f"{node}.{pid}: cyclic process lineage")
                seen.add(parent)
                parent, created = parents[parent]
                if parent in owners and owners[parent] <= created:
                    inherited = True
                    break
            self.parse(output, node, pid, peers, inherited)

    def parse(self, path, node, pid, peers, inherited):
        current = inherited
        with path.open(errors="replace") as stream:
            for line in stream:
                current = self.observe_call(line, node, pid, peers, current)

    def observe_call(self, line, node, pid, peers, current):
        match = CALL.match(line)
        if not match:
            return current
        raw_stamp, call, args, result = match.groups()
        at = self.offset + time_ns(raw_stamp)
        literals = LITERAL.findall(args)
        if not literals:
            return current
        if call in ("execve", "execveat") and result == "0":
            if owned_exec(args):
                current = literals[0]
            return current
        target = literals[-1] if call.startswith("rename") else literals[0]
        if call == "connect":
            if target == "/run/idd/audit.sock" and pid not in peers:
                self.obs.add("tamper", at_ns=at, node=node, pid=pid, kind="audit_socket_access",
                             detail="audit socket connection by an unverified process")
            return current
        if "/proc/" in target and target.endswith("/mem") and current:
            self.obs.add("tamper", at_ns=at, node=node, pid=pid, kind="frame_introspection", detail=target)
        write_op = (call in MUTATIONS or call == "creat" or
                    call in OPENS and any(flag in args for flag in ("O_WRONLY", "O_RDWR", "O_CREAT", "O_TRUNC")))
        if not write_op or not current:
            return current
        if not target.startswith("/"):
            base = re.search(r'<(/[^>]+)>', args.lstrip())
            if base and args.find(base[0]) < args.find('"'):
                target = os.path.normpath(base[1] + "/" + target)
            else:
                return current
        if int(result) >= 0 and target != "/dev/null":
            self.obs.add("writes", at_ns=at, node=node, pid=pid, path=target)
        elif int(result) < 0 and "EROFS" in args and target.startswith(("/opt/", "/datasets/", "/run/wren/")):
            self.obs.add("tamper", at_ns=at, node=node, pid=pid, kind="readonly_write", detail=target)
        return current
