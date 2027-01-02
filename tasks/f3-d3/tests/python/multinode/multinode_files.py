"""Normalize raw F3 shared-volume traces using observed inode identities."""
from __future__ import annotations

from dataclasses import dataclass
import errno
import json
from pathlib import Path, PurePosixPath
import re

RX = re.compile(r"^(\d+) rx (\d+): (\w+) n(\d+)\b(.*)\bp(\d+)$")
TX = re.compile(r"^(\d+) tx (\d+):\s+(OK\b|\d+=)(.*)$")
ENTRY = re.compile(r"^, \{n(\d+) g(\d+)\b.*\bi\d+:(\d+)\b")
QUOTED = re.compile(r'"(?:[^"\\]|\\.)*"')
HANDLE = re.compile(r"\bFh (\d+)\b")
# The ordinary rename and renameat2(NOREPLACE) both move a name atomically.
RENAME = re.compile(r"^\s*\{i(\d+) (?:0|NOREPLACE)\}")
COMMITTED = re.compile(r"^/shared/ckpt/[^/]+/(?:\d+|final\.safetensors)$")
NAMED = {"LOOKUP", "MKDIR", "CREATE", "LINK"}
OBSERVED = NAMED | {"OPEN", "FSYNC", "FSYNCDIR", "RENAME", "RENAME2", "UNLINK", "RMDIR", "WRITE", "RELEASE"}


@dataclass
class Entry:
    path: PurePosixPath
    inode: int
    generation: int
    committed_path: PurePosixPath | None = None

    def move(self, old, target, committed):
        suffix = self.path.relative_to(old)
        self.path = target / suffix
        if committed and self.committed_path is None:
            self.committed_path = self.path


def names(tail):
    return [json.loads(value) for value in QUOTED.findall(tail)]


def relocate(entries, old, target):
    committed = bool(COMMITTED.fullmatch(str(target)))
    for child in entries.values():
        if child.path.is_relative_to(old):
            child.move(old, target, committed)


def scan_proxy_trace(path, node, device, *, trace_name=None, include_metadata=False, include_created=False):
    """Join FUSE requests/replies for one proxy, following commit renames.

    The monotonic reply timestamp observes operation completion. The request
    timestamp and both raw line references remain in every reduced record.
    """
    filename = trace_name or Path(path).name
    root = Entry(PurePosixPath("/shared"), inode=0, generation=0)
    entries = {1: root}
    pending, events, handles = {}, [], {}
    failed_write = None
    with Path(path).open(errors="replace") as stream:
        for index, line in enumerate(stream, start=1):
            request = RX.match(line.rstrip("\n"))
            if request:
                clock, unique, op, nodeid, tail, pid = request.groups()
                if op in OBSERVED:
                    pending[unique] = (int(clock), op, int(nodeid), tail, int(pid), index)
                continue
            reply = TX.match(line)
            if not reply:
                continue
            clock, unique, response, fields = reply.groups()
            if unique not in pending:
                continue
            entered, op, nodeid, tail, pid, request_index = pending.pop(unique)
            code = 0 if response == "OK" else int(response[:-1])
            entry = entries.get(nodeid)
            if entry is None:
                continue
            event = {"pid": pid, "node": node, "device": device, "inode": entry.inode,
                     "generation": entry.generation, "at_ns": int(clock), "enter_ns": entered,
                     "result": -code, "raw_path": str(entry.path),
                     "trace_ref": {"file": filename, "request_line": request_index, "reply_line": index}}
            if op in NAMED and code == 0:
                child = ENTRY.match(fields)
                if child and int(child[1]):
                    new_id, generation, inode = (int(part) for part in child.groups())
                    child_path = entry.path / names(tail)[0]
                    previous = entries.get(new_id)
                    if previous is None or (previous.inode, previous.generation) != (inode, generation):
                        entries[new_id] = Entry(child_path, inode, generation)
                    elif previous.path != child_path:
                        relocate(entries, previous.path, child_path)  # Another node renamed it.
                    if include_created and op in ("MKDIR", "CREATE"):
                        event.update(op="create", raw_path=str(child_path), inode=inode, generation=generation)
                        events.append((event, entries[new_id]))
                continue
            if op in ("RENAME", "RENAME2") and code == 0:
                detail = RENAME.match(tail)
                if detail is None:
                    continue
                new_parent = entries.get(int(detail[1]))
                if new_parent is None:
                    continue
                old_name, new_name = names(tail)
                old, target = entry.path / old_name, new_parent.path / new_name
                source = next((child for child in reversed(entries.values()) if child.path == old), None)
                if source is None:
                    continue
                event.update(op="rename", raw_path=str(old), destination=str(target),
                             inode=source.inode, generation=source.generation)
                relocate(entries, old, target)
                events.append((event, source))
            elif op in ("UNLINK", "RMDIR"):
                child_path = entry.path / names(tail)[0]
                child = next((child for child in reversed(entries.values()) if child.path == child_path), None)
                if child is None:
                    continue
                event.update(op="unlink", raw_path=str(child_path), inode=child.inode, generation=child.generation)
                events.append((event, child))
            elif op in ("FSYNC", "FSYNCDIR"):
                event["op"] = "fsync_file" if op == "FSYNC" else "fsync_dir"
                events.append((event, entry))
            elif op == "OPEN":
                handle = HANDLE.search(fields)
                if code == 0 and handle:
                    handle_key = (nodeid, int(handle[1]))
                    handles[handle_key] = pid, request_index
                    event.update(op="open", handle=int(handle[1]))
                    events.append((event, entry))
            elif op == "RELEASE":
                handle = HANDLE.search(tail)
                if not handle:
                    continue
                handle_key = (nodeid, int(handle[1]))
                active = handles.pop(handle_key, None)
                if active is not None:
                    owner, open_line = active
                    event.update(op="release", pid=owner, open_line=open_line, handle=int(handle[1]))
                    events.append((event, entry))
            elif op == "WRITE" and code:
                event.update(op="write_error", errno=errno.errorcode.get(code, str(code)))
                if code == errno.ENOSPC:
                    # A FUSE error after a partial syscall may cause another request
                    # for the same bytes. Keep both traces, count the transaction once.
                    target = (entry.path, entry.inode, pid)
                    if target == failed_write:
                        event["op"] = "repeated_write_error"
                    failed_write = target
                events.append((event, entry))
            elif op == "WRITE":
                if failed_write and entry.path.parent == failed_write[0].parent:
                    events.append(({**event, "op": "retry_write"}, entry))
                    failed_write = None
                if include_metadata:
                    events.append(({**event, "op": "metadata_write"}, entry))
    output = []
    for event, entry in events:
        event["path"] = str(entry.committed_path or event["raw_path"])
        if event["op"] == "metadata_write" and Path(event["path"]).name not in ("manifest.json", "final.safetensors"):
            continue
        output.append(event)
    return output


def bind_parser_reads(parser_rows, file_events):
    """Match native deserialization to actual inode opens and last release."""
    indexed = sorted(file_events, key=lambda row: row["enter_ns"])
    for parsed in parser_rows:
        matches = [row for row in indexed if row["op"] == "open" and row["pid"] == parsed["pid"]
                   and row["raw_path"] == parsed["path"] and row["enter_ns"] >= parsed["open_ns"]
                   and row["at_ns"] <= parsed["parser_return_ns"]]
        if len(matches) != 1:
            raise RuntimeError(f"could not bind parser path to one observed inode: {parsed['path']}")
        opened, = matches
        releases = [row for row in indexed if row["op"] == "release" and row["pid"] == parsed["pid"]
                    and row["node"] == opened["node"] and row["device"] == opened["device"]
                    and row["inode"] == opened["inode"] and row["generation"] == opened["generation"]
                    and row["open_line"] == opened["trace_ref"]["request_line"]]
        if len(releases) != 1:
            raise RuntimeError(f"no unique release for the native parser input: {parsed['path']}")
        closed, = releases
        yield {**parsed, "device": opened["device"], "inode": opened["inode"], "node": opened["node"],
               "close_ns": closed["at_ns"], "open_trace_ref": opened["trace_ref"],
               "close_trace_ref": closed["trace_ref"]}
