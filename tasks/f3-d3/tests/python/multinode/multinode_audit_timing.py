"""Bind authenticated Unix stream records to native monotonic send events."""
from __future__ import annotations

from collections import defaultdict
import json
import os
from pathlib import Path
import re
import sys
import time

from .multinode_observe import identity
from .multinode_sandbox import cpu_ids
from .multinode_trace import TraceInstance


class AuditSendTrace(TraceInstance):
    worker_buffer_kb = 2048

    def __init__(self, nodes, output, *, trace_writes=False, trace_launches=False, socket_path="/run/idd/audit.sock"):
        super().__init__(sys.executable, output)
        if not re.fullmatch(r"/[\w/.-]+", socket_path):
            raise ValueError("the audit observer needs a literal Unix socket path")
        self.socket_path = socket_path
        self.trace_writes = trace_writes
        self.trace_launches, self.launch_events = trace_launches, []
        if trace_writes:
            self.worker_buffer_kb = 4096
        self.write_events = defaultdict(list)
        self.tasks = []
        self.workers = tuple(node for node in nodes.values() if node.name != "controller")
        worker_masks = [node.cpuset for node in self.workers]
        self.cpus = set().union(*(cpu_ids(mask) for mask in worker_masks)) if all(worker_masks) else set()

    def specs(self):
        probes = [
            ("kprobe_events", "audit_connect", "p", "unix_stream_connect",
             " socket=%di:x64 path=+2(%si):string"),
            ("kprobe_events", "audit_send", "p", "unix_stream_sendmsg", " socket=%di:x64 count=%dx:u64"),
            ("kprobe_events", "audit_sent", "r64", "unix_stream_sendmsg", " accepted=$retval:s64"),
        ]

        if self.trace_writes:
            probes.extend([
                ("kprobe_events", "output_write", "p", "ksys_write", " fd=%di:u32 count=%dx:u64"),
                ("kprobe_events", "output_return", "r128", "ksys_write", " accepted=$retval:s64"),
            ])
        if self.trace_launches:
            # x86-64 syscall stubs receive pt_regs. argv is in saved RSI
            # (execve) or RDX (execveat). Read only the two public words.
            for syscall, offset in (("execve", 104), ("execveat", 96)):
                probes.append(("kprobe_events", "rank_" + syscall, "p", "__x64_sys_" + syscall,
                               f" interpreter=+0(+u0(+{offset}(%di))):ustring"
                               f" script=+0(+u8(+{offset}(%di))):ustring"))
        return probes

    def _worker_threads(self):
        seeds = {}
        for node in self.workers:
            expected_group = "/" + node.cg.relative_to("/sys/fs/cgroup").as_posix()
            pid_namespace = os.readlink(f"/proc/{node.pid}/ns/pid")
            for pid in sorted(node.pids() | {node.pid}):
                for thread in Path(f"/proc/{pid}/task").iterdir():
                    tid = int(thread.name)
                    generation = identity(tid)
                    if ((thread / "cgroup").read_text().strip() != "0::" + expected_group
                            or os.readlink(thread / "ns/pid") != pid_namespace):
                        raise RuntimeError(f"unverified audit trace seed for {node.name}: {tid}")
                    seeds[tid] = {"node": node.name, "pid": pid, "start_time_ticks": generation,
                                  "pid_namespace": pid_namespace, "cgroup": expected_group}
        if not seeds:
            raise RuntimeError("no worker processes available for audit tracing")
        return seeds

    def _install_worker_filter(self, *, adding=False):
        # A service thread can exit between listing /proc and installing the
        # filter. No rank runs yet: at first tracing is still off, later it
        # goes on and the new threads are added. Install all of them again on
        # retry, never omit an unverified live thread.
        filter_path = self.instance / "set_event_pid"
        fork_path = self.instance / "options/event-fork"
        fork_path.write_text("1")
        # The kernel clears the filter when it is opened for truncation, and cannot seek to its end.
        flags = os.O_WRONLY | os.O_CREAT | (os.O_APPEND if adding else os.O_TRUNC)
        for attempt in range(20):
            if attempt:
                time.sleep(.025)
            try:
                seeds = self._worker_threads()
            except (FileNotFoundError, ProcessLookupError):
                continue
            with os.fdopen(os.open(filter_path, flags, 0o600), "wb", buffering=0) as sink:
                sink.write((" ".join(map(str, sorted(seeds))) + "\n").encode())
            enabled = fork_path.read_text().strip() == "1"
            installed = {int(value) for value in filter_path.read_text().split()}
            try:
                current = self._worker_threads()
            except (FileNotFoundError, ProcessLookupError):
                continue
            if current != seeds:
                continue
            if not enabled or not seeds.keys() <= installed:
                raise RuntimeError("kernel rejected the owned worker trace filter")
            return seeds, installed, enabled
        raise RuntimeError("worker threads did not stabilize before audit tracing")

    def extend(self):
        """Follow the agents of worker nodes that were started again. Their ranks inherit the filter."""
        seeds, installed, enabled = self._install_worker_filter(adding=True)
        receipt = {"seed_threads": seeds, "installed": sorted(installed), "event_fork": enabled}
        with self.output.with_name("audit-filter-extensions.jsonl").open("a") as sink:
            sink.write(json.dumps({"at_ns": time.monotonic_ns(), **receipt}) + "\n")

    def configure(self):
        if not self.cpus:
            raise RuntimeError("native audit tracing requires pinned worker CPUs")
        mask = sum(1 << cpu for cpu in self.cpus)
        groups = [f"{mask >> start & 0xffffffff:08x}" for start in range(0, mask.bit_length(), 32)]
        (self.instance / "tracing_cpumask").write_text(",".join(reversed(groups)))
        for cpu in sorted(self.cpus):
            (self.instance / f"per_cpu/cpu{cpu}/buffer_size_kb").write_text(str(self.worker_buffer_kb))

        seeds, installed, enabled = self._install_worker_filter()
        event = self.instance / "events" / self.group / "audit_connect" / "filter"
        event.write_text(f'path == "{self.socket_path}"')
        # These events inherit the same PID/fork filter and worker CPU mask.
        # Record ownership before a short-lived publisher thread disappears.
        if self.trace_writes:
            enter = self.instance / "events/syscalls/sys_enter_write"
            (enter / "filter").write_text("fd == 1 || fd == 2")
            (enter / "enable").write_text("1")
            self.clean.callback((enter / "enable").write_text, "0")
        events = ["task/task_newtask", "sched/sched_process_exit"]
        if self.trace_launches:
            for name in ("rank_execve", "rank_execveat"):
                predicate = self.instance / "events" / self.group / name / "filter"
                predicate.write_text('interpreter == "/opt/infracraftbench/torch-venv/bin/python" && '
                                     'script == "/opt/idd/train/train.py"')
            events.append("sched/sched_process_exec")
        for event_path in events:
            switch = self.instance / "events" / event_path / "enable"
            switch.write_text("1")
            self.clean.callback(switch.write_text, "0")
        receipt = {"seed_threads": seeds, "installed": sorted(installed),
                   "event_fork": enabled, "worker_cpus": sorted(self.cpus),
                   "worker_buffer_kb": self.worker_buffer_kb}
        self.output.with_name("audit-filter.json").write_text(json.dumps(receipt, indent=2) + "\n")

    def sends(self, pids):
        sockets, entries, spans = {}, {}, defaultdict(list)
        (self.instance / "tracing_on").write_text("0")
        for line, event, pid, at_ns, fields in self.read():
            if self.trace_launches and event in ("rank_execve", "rank_execveat", "sched_process_exec", "sched_process_exit"):
                self.launch_events.append((line, event, pid, at_ns, fields))
            if event in ("task_newtask", "sched_process_exit"):
                self.tasks.append((line, event, pid, at_ns, fields))
                if self.trace_writes and event == "sched_process_exit" and pid in pids:
                    self.write_events[pid].append((line, event, at_ns, fields))
                continue
            if pid not in pids:
                continue
            if event in ("output_write", "output_return", "sys_write", "sys_enter_write"):
                self.write_events[pid].append((line, event, at_ns, fields))
            elif event == "audit_connect":
                connect = re.search(r'\bsocket=(0x[0-9a-f]+) path="([^"]+)"', fields)
                if connect is None or connect[2] != self.socket_path:
                    raise RuntimeError(f"could not decode the native audit connect from rank PID {pid}")
                if pid in sockets:
                    raise RuntimeError(f"multiple audit stream connects from rank PID {pid}")
                sockets[pid] = connect[1], line
            elif event == "audit_send" and pid in sockets:
                send = re.search(r"\bsocket=(0x[0-9a-f]+) count=(\d+)", fields)
                if send is None:
                    raise RuntimeError(f"could not decode a native audit send from rank PID {pid}")
                socket_id, count = send.groups()
                if socket_id == sockets[pid][0]:
                    if pid in entries:
                        raise RuntimeError(f"nested audit send from rank PID {pid}")
                    entries[pid] = at_ns, line, int(count)
            elif event == "audit_sent" and pid in entries:
                start, entry, requested = entries.pop(pid)
                returned = re.search(r"\baccepted=(-?\d+)", fields)
                if returned is None:
                    raise RuntimeError(f"could not decode a native audit send return from rank PID {pid}")
                accepted = int(returned[1])
                if accepted > requested:
                    raise RuntimeError(f"invalid audit byte count from rank PID {pid}")
                if accepted > 0:
                    spans[pid].append((accepted, start, at_ns, sockets[pid][1], entry, line))
        return spans

    def rebase(self, rows, output, trace_file):
        spans_by_pid = self.sends({row["pid"] for row in rows})
        return bind_audit_sends(rows, spans_by_pid, output, trace_file)


def launch_execs(events, trace_file):
    """Pair a training command with a successful exec, including an exec by a non-leader thread."""
    pending, observed = {}, []
    for line, event, pid, at_ns, fields in events:
        if event == "sched_process_exit":
            pending.pop(pid, None)
        elif event in ("rank_execve", "rank_execveat"):
            pending[pid] = line, at_ns
        elif event == "sched_process_exec":
            match = re.search(r" pid=(\d+) old_pid=(\d+)$", fields.strip())
            if not match or int(match[1]) != pid:
                raise RuntimeError("cannot identify an exec in the worker trace")
            call = pending.pop(int(match[2]), None)
            if call is not None:
                observed.append({"pid": pid, "called_ns": call[1], "exec_ns": at_ns,
                                 "trace_ref": {"file": trace_file, "call_line": call[0], "exec_line": line}})
    return observed


def bind_audit_sends(rows, spans_by_pid, output, trace_file):
    """Match exact frame byte boundaries, including partial stream sends."""
    send_iters = {pid: iter(spans) for pid, spans in spans_by_pid.items()}
    offsets, matched = defaultdict(int), {}
    rebased = []
    for row in rows:
        pid = row["pid"]
        offsets[pid] += row["wire_bytes"]
        end, span = matched.get(pid, (0, None))
        while end < offsets[pid]:
            sends = send_iters.get(pid)
            span = next(sends, None) if sends is not None else None
            if span is None:
                raise RuntimeError(f"native audit send record missing for rank PID {pid}")
            end += span[0]
        matched[pid] = end, span
        _, start, sent, connect_line, enter_line, return_line = span
        if start > row["at_ns"] or sent < start:
            raise RuntimeError(f"native audit send is out of causal order for rank PID {pid}")
        rebased.append({**row, "at_ns": start, "received_at_ns": row["at_ns"],
                        "send_trace": {"file": trace_file, "connect_line": connect_line, "enter_line": enter_line,
                                       "return_line": return_line, "return_ns": sent}})
    for pid, pending in send_iters.items():
        if matched[pid][0] != offsets[pid] or next(pending, None) is not None:
            raise RuntimeError(f"unmatched native audit send bytes for rank PID {pid}")
    rebased.sort(key=lambda row: row["at_ns"])
    with output.open("x") as sink:
        for row in rebased:
            sink.write(json.dumps(row, allow_nan=False) + "\n")
    return rebased

def metadata_publications(attempts, operations, tasks, trace_file):
    """Join FUSE callers to verified leaders via kernel CLONE_THREAD lifetimes."""
    leaders = {actor["pid"]: actor for actor in attempts}
    if len(leaders) != len(attempts):
        raise RuntimeError("ambiguous rank PID reuse in metadata trace")
    live, retired = {}, defaultdict(list)
    for line, event, tid, at_ns, fields in tasks:
        if event == "sched_process_exit":
            if tid in live:
                actor, birth, chain = live.pop(tid)
                retired[tid].append((actor, birth, at_ns, chain, line))
            continue
        actor = leaders.get(tid)
        chain = []
        if tid in live:
            actor, _, chain = live[tid]
        if actor is None or not actor["start_ns"] <= at_ns <= actor.get("end_ns", at_ns):
            continue
        match = re.fullmatch(r"pid=(\d+) comm=.* clone_flags=([0-9a-fA-F]+) oom_score_adj=-?\d+",
                             fields.strip())
        if not match:
            raise RuntimeError("cannot decode worker task creation")
        if int(match[2], 16) & 0x10000:  # Linux CLONE_THREAD
            child = int(match[1])
            if child in live or child in leaders:
                raise RuntimeError("ambiguous publisher thread identity")
            live[child] = (actor, at_ns, [*chain, line])

    publications = []
    for record in operations:
        if record["op"] != "metadata_write" or record["node"] == "controller":
            continue
        tid, start, end = record["pid"], record["enter_ns"], record["at_ns"]
        owner = leaders.get(tid)
        ref = dict(record["trace_ref"])
        if owner is None:
            matches = [row for row in retired[tid] if row[1] <= start and end < row[2]]
            if len(matches) != 1:
                raise RuntimeError("no unique native publisher thread for metadata write")
            owner, _, _, chain, exit_line = matches[0]
            ref["thread"] = {"file": trace_file, "creation_lines": chain, "exit_line": exit_line}
        if (owner["node"] != record["node"] or owner["start_ns"] > start
                or owner.get("end_ns", end) < end):
            raise RuntimeError("metadata write outside the verified worker lifetime")
        parent = Path(record["path"]).parent.name
        publications.append({"attempt_id": owner["attempt_id"], "writer_rank": owner["rank"],
                             "step": int(parent) if parent.isdecimal() else None,
                             "pid": owner["pid"], "tid": tid, "trace_ref": ref,
                             **{key: record[key] for key in ("node", "path", "at_ns")}})
    return publications
