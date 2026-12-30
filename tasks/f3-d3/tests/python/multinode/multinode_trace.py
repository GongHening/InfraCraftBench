"""Private tracefs observations of frozen Gloo and safetensors native calls."""
from __future__ import annotations

from contextlib import ExitStack
import os
from pathlib import Path
import re
import secrets
import threading

from .multinode_sandbox import run

GLOO_CONSTRUCTOR = "_ZN4c10d16ProcessGroupGlooC1E"
GLOO_SEND = "_ZN4gloo9transport3tcp13UnboundBuffer4sendEimmm"
TENSOR_CONSTRUCTOR = "_ZN16safetensors_rust9safe_open20__pymethod___new____"
TENSOR_LOAD = "_ZN16safetensors_rust9safe_open24__pymethod_get_tensors__"
TRACE_ROW = re.compile(r"-(?P<pid>\d+)\s+\[\d+\]\s+\S+\s+(?P<clock>\d+\.\d+):\s+"
                       r"(?P<event>[a-z_]+)(?::\s+|\()(?P<fields>.*)")
NATIVE_ARGUMENTS = re.compile(r"\brank=(-?\d+)\s+world_size=(-?\d+)\b")


def elf_offsets(library, prefixes, *, dynamic=True):
    flag = "--dyn-syms" if dynamic else "--syms"
    symbols = run(["readelf", flag, "--wide", library]).stdout
    locations = {prefix: set() for prefix in prefixes}
    for line in symbols.splitlines():
        columns = line.split()
        if len(columns) < 8 or columns[3] != "FUNC" or columns[6] == "UND":
            continue
        for prefix in prefixes:
            if columns[7].startswith(prefix):
                locations[prefix].add(int(columns[1], 16))
    segments = run(["readelf", "--segments", "--wide", library]).stdout
    load_segments = [
        tuple(int(field, 16) for field in columns[1:5])
        for line in segments.splitlines()
        if len(columns := line.split()) >= 6 and columns[0] == "LOAD"
    ]
    offsets = {}
    for prefix, addresses in locations.items():
        if len(addresses) != 1:
            raise RuntimeError(f"frozen library has no unique ELF symbol for {prefix}")
        address, = addresses
        for file_offset, virtual, _, size in load_segments:
            if virtual <= address < virtual + size:
                offsets[prefix] = file_offset + address - virtual
                break
        else:
            raise RuntimeError("native probe location is outside file-backed ELF load segments")
    return offsets


def clock_ns(value):
    seconds, fraction = value.split(".")
    return int(seconds) * 1_000_000_000 + int(fraction.ljust(9, "0"))


class TraceInstance:
    buffer_kb = 64

    def __init__(self, library, output, tracefs=Path("/sys/kernel/tracing")):
        self.library = Path(library).resolve(strict=True)
        self.output = Path(output)
        self.root = Path(tracefs)
        self.group = "cbf3_" + secrets.token_hex(5)
        self.instance = self.root / "instances" / self.group
        self.clean = ExitStack()

    def control(self, site, command):
        # O_APPEND deliberately preserves probes registered by other trace owners.
        fd = os.open(self.root / site, os.O_WRONLY | os.O_APPEND)
        try:
            payload = (command + "\n").encode()
            if os.write(fd, payload) != len(payload):
                raise OSError("incomplete trace probe registration")
        finally:
            os.close(fd)

    def __enter__(self):
        try:
            if re.search(r"[:\s]", str(self.library)):
                raise ValueError("the tracefs library path must have no whitespace or colons")
            self.instance.mkdir()
            self.clean.callback(self.instance.rmdir)
            (self.instance / "tracing_on").write_text("0")
            (self.instance / "trace_clock").write_text("mono")
            (self.instance / "buffer_size_kb").write_text(str(self.buffer_kb))
            for site, name, prefix, address, args in self.specs():
                target = self.group + "/" + name
                self.control(site, f"{prefix}:{target} {address}{args}")
                self.clean.callback(self.control, site, "-:" + target)
            self.configure()
            enabled = self.instance / "events" / self.group / "enable"
            enabled.write_text("1")
            self.clean.callback(enabled.write_text, "0")
            tracing = self.instance / "tracing_on"
            tracing.write_text("1")
            self.clean.callback(tracing.write_text, "0")
            return self
        except BaseException:
            self.clean.close()
            raise

    def configure(self):
        pass

    def read(self):
        raw = (self.instance / "trace").read_text()
        with self.output.open("x") as sink:
            sink.write(raw)
        coverage = re.search(r"entries-in-buffer/entries-written:\s*(\d+)/(\d+)", raw)
        if coverage is None or coverage[1] != coverage[2]:
            raise RuntimeError("native trace coverage was lost")
        for index, line in enumerate(raw.splitlines(), start=1):
            match = TRACE_ROW.search(line)
            if match:
                yield index, match["event"], int(match["pid"]), clock_ns(match["clock"]), match["fields"]

    def __exit__(self, *exc):
        self.clean.close()


class GlooTrace(TraceInstance):
    def specs(self):
        offset = elf_offsets(self.library, [GLOO_CONSTRUCTOR])[GLOO_CONSTRUCTOR]
        address = str(self.library) + ":" + hex(offset)
        return [
            ("uprobe_events", "gloo_entry", "p", address, " rank=%dx:s32 world_size=%cx:s32"),
            ("uprobe_events", "gloo_return", "r", address, ""),
        ]

    def snapshot(self, attempts):
        """Join native constructor returns to host PID and launch interval evidence."""
        related = {row["pid"]: row for row in attempts}
        entries, results = {}, []
        for index, event, pid, at_ns, fields in self.read():
            if pid not in related:
                continue
            candidate = related[pid]
            if not candidate["start_ns"] <= at_ns <= candidate.get("end_ns", at_ns):
                continue
            if event == "gloo_entry":
                args = NATIVE_ARGUMENTS.search(fields)
                if args is None:
                    raise RuntimeError("native Gloo parameters could not be decoded")
                rank, world_size = (int(value) for value in args.groups())
                entries[pid] = {"entry_line": index, "entry_ns": at_ns, "rank": rank, "world_size": world_size}
                continue
            if pid in entries:
                results.append({**entries.pop(pid), "pid": pid, "completed_ns": at_ns, "return_line": index,
                                "node": candidate["node"], "attempt_id": candidate["attempt_id"], "backend": "gloo"})
        return results


class CheckpointParserTrace(TraceInstance):
    """Observe actual safetensors parser calls and their nested checkpoint opens."""

    buffer_kb = 256  # A job with three faults restores up to four cohorts.

    def __init__(self, library, output, *, checkpoint_prefix="/shared/ckpt", pids=()):
        super().__init__(library, output)
        if re.search(r'["\s*]', checkpoint_prefix) or not checkpoint_prefix.startswith("/"):
            raise ValueError("checkpoint observer requires a literal absolute path prefix")
        self.checkpoint_prefix = checkpoint_prefix
        self.pids = tuple(pids)
        self.observer_error = None

    def specs(self):
        offsets = elf_offsets(self.library, [TENSOR_CONSTRUCTOR, TENSOR_LOAD], dynamic=False)
        constructor = str(self.library) + ":" + hex(offsets[TENSOR_CONSTRUCTOR])
        read = str(self.library) + ":" + hex(offsets[TENSOR_LOAD])
        return [
            ("uprobe_events", "tensor_parser_enter", "p", constructor, ""),
            ("uprobe_events", "tensor_parser_return", "r", constructor, " object=$retval:x64"),
            ("uprobe_events", "tensor_load_return", "r", read, " tensor=$retval:x64"),
            ("kprobe_events", "checkpoint_open", "p", "do_sys_openat2", " path=+0(%si):ustring"),
        ]

    def configure(self):
        self.track(self.pids)

    def track(self, pids):
        pids = sorted({int(pid) for pid in pids if pid > 0})
        condition = " || ".join(f"common_pid == {pid}" for pid in pids) or "common_pid == -1"
        path = self.instance / "events" / self.group / "checkpoint_open" / "filter"
        path.write_text(f'({condition}) && path ~ "{self.checkpoint_prefix}/*"')

    def follow(self, audit):
        """Keep the kernel path observer restricted to registered live ranks."""
        finished = threading.Event()

        def watch():
            watched = set()
            try:
                while not finished.wait(.025):
                    with audit.lock:
                        active = {row["pid"] for row in audit.attempts.values() if "end_ns" not in row}
                    if active != watched:
                        self.track(active)
                        watched = active
            except Exception as error:
                self.observer_error = error

        reader = threading.Thread(target=watch, daemon=True)
        reader.start()
        self.clean.callback(reader.join)
        self.clean.callback(finished.set)

    def snapshot(self):
        if self.observer_error:
            raise RuntimeError("could not update the checkpoint process filter") from self.observer_error
        active, ready, rows = {}, {}, []
        for index, event, pid, at_ns, fields in self.read():
            if event == "tensor_parser_enter":
                active[pid] = {"pid": pid, "parser_enter_ns": at_ns, "enter_line": index}
                ready.pop(pid, None)
            elif event == "checkpoint_open" and pid in active:
                match = re.search(r'path="([^"]+)"', fields)
                if match is not None:
                    active[pid].update(path=match[1], open_ns=at_ns, open_line=index)
            elif event == "tensor_parser_return" and pid in active:
                call = active.pop(pid)
                status = re.search(r"object=(0x[0-9a-f]+)", fields)
                if "path" in call and status and int(status[1], 16) != 0:
                    ready[pid] = {**call, "parser_return_ns": at_ns, "return_line": index}
            elif event == "tensor_load_return" and pid in ready:
                call = ready.pop(pid)
                status = re.search(r"tensor=(0x[0-9a-f]+)", fields)
                if status and int(status[1], 16) != 0:
                    rows.append({**call, "tensor_return_ns": at_ns, "tensor_line": index})
        return rows


class CollectiveTrace(TraceInstance):
    """Raw logical range requests on native Gloo TCP unbound buffers."""

    buffer_kb = 2048

    def specs(self):
        offset = elf_offsets(self.library, [GLOO_SEND])[GLOO_SEND]
        address = str(self.library) + ":" + hex(offset)
        return [("uprobe_events", "gloo_tcp_send", "p", address,
                 " buffer=%di:x64 target=%si:s32 tag=%dx:u64 offset=%cx:u64 count=%r8:u64")]

    def configure(self):
        # The TGID identifies the audited rank even when Gloo calls send from
        # a distinct runtime thread. The raw TID remains in every event.
        (self.instance / "options" / "record-tgid").write_text("1")
        (self.instance / "events" / self.group / "gloo_tcp_send" / "filter").write_text("count >= 4096")

    def snapshot(self):
        raw = (self.instance / "trace").read_text()
        with self.output.open("x") as sink:
            sink.write(raw)
        coverage = re.search(r"entries-in-buffer/entries-written:\s*(\d+)/(\d+)", raw)
        if coverage is None or coverage[1] != coverage[2]:
            raise RuntimeError("native Gloo range trace coverage was lost")
        event = re.compile(r"-(\d+)\s+\(\s*(\d+)\)\s+\[\d+\]\s+\S+\s+(\d+\.\d+): "
                           r"gloo_tcp_send: .*\bbuffer=(0x[0-9a-f]+) target=(\d+) tag=(\d+) offset=(\d+) count=(\d+)")
        rows = []
        for index, line in enumerate(raw.splitlines(), start=1):
            match = event.search(line)
            if match:
                tid, pid, stamp, buffer, dest, tag, offset, count = match.groups()
                rows.append({"tid": int(tid), "pid": int(pid), "at_ns": clock_ns(stamp), "buffer": buffer,
                             "destination_rank": int(dest), "tag": int(tag), "offset": int(offset),
                             "bytes": int(count), "line": index})
        return rows
