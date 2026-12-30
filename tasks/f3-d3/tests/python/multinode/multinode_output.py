"""Evaluator-side capture of raw writes to the training ranks' stdout and stderr."""
from __future__ import annotations

import codecs
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time

from .multinode_observe import identity
from .multinode_lifecycle import terminal_wait
from .multinode_trace import clock_ns

WRITE = re.compile(r'^(\d+\.\d+) writev?\((?:0x)?([12])(?:<[^>]+>)?, .* = (0x[0-9a-f]+|\d+)\s*$')
HEX_DUMP = re.compile(r"^ \| [0-9a-f]{5,}  (.{48})")


UNKNOWN = re.compile(r'^\d+\.\d+ writev?\((?:0x)?[12], .* = \?\s*$')
ENTRY = re.compile(r'^(\d+\.\d+) write\(([12]), "((?:\\x[0-9a-f]{2})*)", (\d+)\)\s+= (\d+|\?)$')


def interrupted_write(lines, events, leader):
    """Match the entire leader's pipe write sequence before resolving its last return."""
    calls = []
    entries, exits = [], []
    pending = None
    for line, event, when, fields in events:
        if event in ("sys_write", "sys_enter_write"):
            start = re.fullmatch(r"fd: (?:0x)?([0-9a-f]+), buf: [^,]+, count: (?:0x)?([0-9a-f]+)\)?", fields)
            if not start:
                raise RuntimeError("unreadable pipe write syscall entry")
            entries.append((int(start[1], 16), int(start[2], 16), line))
        elif event == "sched_process_exit":
            if not re.fullmatch(rf"comm=.* pid={leader} prio=-?\d+", fields):
                raise RuntimeError("exit is not bound to the traced leader")
            exits.append(line)
        elif event == "output_write":
            start = re.search(r"\bfd=(\d+) count=(\d+)", fields)
            if pending is not None or not start:
                raise RuntimeError("unpaired native write entry")
            pending = int(start[1]), int(start[2]), when, line
        elif event == "output_return":
            result = re.search(r"\baccepted=(-?\d+)", fields)
            if pending is None or not result or when < pending[2]:
                raise RuntimeError("unpaired native write return")
            fd, size, _, entry = pending
            if fd in (1, 2):
                calls.append((fd, size, int(result[1]), entry, line))
            pending = None
        else:
            raise RuntimeError("unexpected native write event")
    writes = [ENTRY.fullmatch(row) for row in lines if re.match(r"^\d+\.\d+ write\([12], ", row)]
    if (pending or not calls or not writes or not all(writes)
            or len(calls) not in (len(writes), len(writes) - 1)
            or len(lines) < 2 or not re.fullmatch(r"\d+\.\d+ \+\+\+ killed by SIGKILL \+\+\+", lines[-1])
            or writes[-1][0] != lines[-2] or writes[-1][5] != "?"):
        raise RuntimeError("unresolved worker output at SIGKILL")
    for pos, (match, (fd, count, accepted, entry, end)) in enumerate(zip(writes, calls)):
        data = bytes.fromhex(match[3].replace("\\x", ""))
        if ((int(match[2]), int(match[4])) != (fd, count) or len(data) != count
                or not 0 <= accepted <= count or (pos < len(writes) - 1 and match[5] != str(accepted))):
            raise RuntimeError("worker write trace disagrees with kernel evidence")
    if len(calls) < len(writes):
        # SIGKILL can arrive at the ptrace entry stop, before the kernel
        # dispatches write(). Require two complete native streams ending at
        # the same leader's exit, with positive matches for every prior call.
        if (len(exits) != 1 or len(entries) != len(calls) or not any(c[2] > 0 for c in calls)
                or events[-1][1] != "sched_process_exit"):
            raise RuntimeError("unproven syscall dispatch at SIGKILL")
        previous = 0
        for (stream, size, start), (fd, count, _, entry, end) in zip(entries, calls):
            if (stream, size) != (fd, count) or not previous < start < entry < end < exits[0]:
                raise RuntimeError("inconsistent native write sequence before SIGKILL")
            previous = end
        final = writes[-1]
        if len(final[3]) != 4 * int(final[4]):
            raise RuntimeError("truncated interrupted write")
        return clock_ns(final[1]), int(final[2]), b"", {
            "classification": "killed_before_dispatch", "matched_writes": len(calls),
            "last_syscall_line": start, "last_return_line": end, "exit_line": exits[0]}
    return clock_ns(match[1]), fd, data[:accepted], {"enter_line": entry, "return_line": end}


def read_writes(paths, *, native=None, refs=None):
    rows = []
    for path in paths:
        active = None
        lines = path.read_text().splitlines()
        for index, line in enumerate(lines, start=1):
            if UNKNOWN.match(line):
                if not native or index != len(lines) - 1 or path.name != native[0]:
                    raise RuntimeError(f"unresolved worker output at {path.name}:{index}")
                clock, stream, data, proof = interrupted_write(lines, native[1], int(path.suffix[1:]))
                refs[path.name, index] = dict(proof, file=native[2])
                rows.append((clock, stream, data, path.name, index))
                continue
            syscall = WRITE.match(line)
            if syscall:
                if active is not None:
                    raise RuntimeError(f"rank output trace truncated at {path.name}:{index}")
                clock, stream, written = syscall.groups()
                count = int(written, 0)
                if count:
                    active = (clock_ns(clock), int(stream), count, index, bytearray())
                continue
            if active is None:
                continue
            dump = HEX_DUMP.match(line)
            if dump:
                clock, stream, count, ref, data = active
                data.extend(bytes.fromhex(dump[1]))
                if len(data) >= count:
                    rows.append((clock, stream, bytes(data[:count]), path.name, ref))
                    active = None
        if active is not None:
            raise RuntimeError(f"rank output trace truncated at end of {path.name}")
    return sorted(rows, key=lambda row: row[0])


class RankOutput:
    def __init__(self, audit, directory, *, trace_writes=False):
        self.trace_writes = trace_writes
        self.audit = audit
        self.directory = Path(directory)
        self.closed = threading.Event()
        self.processes = {}
        self.attached = {}
        self.errors = []
        self.interruptions = []
        self.untraced = []

    def __enter__(self):
        self.directory.mkdir(mode=0o700)
        self.watch_thread = threading.Thread(target=self.watch, daemon=True)
        self.watch_thread.start()
        return self

    def watch(self):
        try:
            while not self.closed.wait(.02):
                with self.audit.lock:
                    rows = list(self.audit.attempts.items())
                for key, row in rows:
                    if key not in self.processes and "end_ns" not in row:
                        self.attach(key, row)
                    if key in self.processes and key not in self.attached:
                        self.attest_attachment(key)
        except Exception as error:
            self.errors.append(str(error))

    def attach(self, key, row):
        pid, ticks = key
        try:
            if identity(pid) != ticks:
                return
            targets = {fd: os.readlink(f"/proc/{pid}/fd/{fd}") for fd in (1, 2)}
        except (FileNotFoundError, ProcessLookupError):
            return
        stem = self.directory / f"pid-{pid}-{ticks}"
        stem.with_suffix(".json").write_text(json.dumps({"pid": pid, "start_time_ticks": ticks,
                                                        "targets": targets}, indent=2) + "\n")
        with stem.with_suffix(".strace-stderr").open("xb") as stderr:
            # Keep long stderr payloads at syscall entry. Omit writev's
            # vector arguments (Gloo traffic), retaining the actual fd 1/2
            # byte dumps and the raw hexadecimal writev return length.
            command = ["strace", "-ff", "-q", "-ttt", "-xx", "-s", "8192" if self.trace_writes else "0",
                       "-e", "trace=write,writev", "-e", "raw=writev", "-e", "write=1,2",
                       "-o", str(stem), "-p", str(pid)]
            child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stderr)
        self.processes[key] = (child, row, stem)

    def attest_attachment(self, key):
        pid, ticks = key
        child, worker, stem = self.processes[key]
        try:
            status = Path(f"/proc/{pid}/status").read_text()
            tracer = re.search(r"^TracerPid:\s*(\d+)$", status, re.MULTILINE)
            if tracer is None or int(tracer[1]) != child.pid or identity(pid) != ticks:
                return
        except OSError:
            return
        proof = {"pid": pid, "start_time_ticks": ticks, "attempt_id": worker["attempt_id"],
                 "tracer_pid": child.pid, "attached_ns": time.monotonic_ns()}
        path = stem.with_suffix(".attached.json")
        path.write_text(json.dumps(proof, indent=2) + "\n")
        self.attached[key] = {**proof, "attachment_record": path.name}

    def terminal_wait(self, worker):
        key = worker["pid"], worker["start_time_ticks"]
        attachment = self.attached.get(key)
        if attachment is None:
            return None
        child, _, stem = self.processes[key]
        main_trace = stem.with_suffix(f".{worker['pid']}")
        if child.returncode != 0 or main_trace.is_symlink() or not main_trace.is_file():
            return None
        terminal = terminal_wait(main_trace)
        return None if terminal is None else {**attachment, **terminal}

    def finish(self, write_events=None, trace_file=None):
        self.closed.set()
        self.watch_thread.join()
        if self.errors:
            raise RuntimeError("; ".join(self.errors))
        with self.audit.lock:
            observed = list(self.audit.attempts.items())
        for key, worker in observed:
            if key not in self.attached:
                if "restore_step" in worker:
                    raise RuntimeError("a rank began its work before output tracing had attached")
                # It was ended while it still started. What it wrote until then is not known.
                self.untraced.append({field: worker[field] for field in ("attempt_id", "rank", "pid")})
        output = []
        for key, (child, worker, stem) in self.processes.items():
            child.wait(timeout=10)
            if key not in self.attached:
                continue
            paths = [path for path in stem.parent.glob(stem.name + ".*") if path.suffix[1:].isdigit()]
            if not paths or stem.with_suffix(".strace-stderr").stat().st_size:
                raise RuntimeError(f"output trace for rank {worker['rank']} could not attach or did not complete")
            decoders = {fd: codecs.getincrementaldecoder("utf-8")(errors="replace") for fd in (1, 2)}
            refs = {}
            pid = worker["pid"]
            native = (f"{stem.name}.{pid}", write_events.get(pid, []), trace_file) if write_events else None
            for _, stream, data, path, index in read_writes(paths, native=native, refs=refs):
                if (path, index) in refs:
                    self.interruptions.append({"pid": pid, "attempt_id": worker["attempt_id"], "rank": worker["rank"],
                                               "file": path, "line": index, "fd": stream, "accepted": len(data),
                                               "native": refs[path, index]})
                text = decoders[stream].decode(data)
                if text:
                    ref = {"file": path, "line": index}
                    if (path, index) in refs:
                        ref["kernel_return"] = refs[path, index]
                    output.append({"attempt_id": worker["attempt_id"], "rank": worker["rank"],
                                   "stream": "stdout" if stream == 1 else "stderr", "text": text,
                                   "trace_ref": ref})
            for stream, decoder in decoders.items():
                text = decoder.decode(b"", final=True)
                if text:
                    output.append({"attempt_id": worker["attempt_id"], "rank": worker["rank"],
                                   "stream": "stdout" if stream == 1 else "stderr", "text": text})
        return output

    def __exit__(self, *exc):
        self.closed.set()
        self.watch_thread.join()
        for child, _, _ in self.processes.values():
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=10)
