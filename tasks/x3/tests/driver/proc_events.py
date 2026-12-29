"""Read Linux process-connector transitions in the evaluator PID namespace."""
from __future__ import annotations

import errno
import json
import os
from pathlib import Path
import re
import socket
from struct import Struct
import subprocess
import time

from cgroups import CGROUPS, process


NLMSG = Struct('=IHHII')
CNMSG = Struct('=IIIIHH')
EVENT = Struct('=IIQ')
PID_PAIR = Struct('=ii')
EXIT_DATA = Struct('=iiIIii')
NETLINK_CONNECTOR = 11
SO_RCVBUFFORCE = 33
NLMSG_ERROR, NLMSG_DONE, NLMSG_OVERRUN = 2, 3, 4
PROC_FORK, PROC_EXEC, PROC_EXIT = 1, 2, 0x80000000
PROCESS_EVENTS = PROC_FORK | PROC_EXEC | PROC_EXIT
POD_SCOPE = re.compile(r'(?:^|-)pod([0-9a-f]{8}(?:_[0-9a-f]{4}){3}_[0-9a-f]{12})\.slice$')


class ProcEvents:
    def __init__(self):
        self.socket = socket.socket(socket.AF_NETLINK, socket.SOCK_DGRAM, NETLINK_CONNECTOR)

    def __enter__(self):
        try:
            # Unlike SO_RCVBUF this is not cut to net.core.rmem_max, so a busy host does not overrun the socket.
            self.socket.setsockopt(socket.SOL_SOCKET, SO_RCVBUFFORCE, 64 * 1024 * 1024)
            self.socket.bind((0, 1))
            self.configure(1)
            self.socket.settimeout(0.15)
            self.check()
            return self
        except BaseException:
            self.socket.close()
            raise

    def check(self):
        child = subprocess.Popen(['/bin/sh', '-c', 'exit 23'])
        child.wait(timeout=10)
        seen = {}
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                for event in self.receive():
                    if event.get('pid') == child.pid:
                        seen[event['event']] = event
            except TimeoutError:
                continue
            if seen.keys() == {'fork', 'exec', 'exit'} and seen['exit']['exit_code'] == 23:
                self.probe = seen
                return
        raise RuntimeError(f'process-connector lifecycle probe did not observe fork, exec and exit: {seen!r}')

    def configure(self, operation):
        request = (Struct('=I').pack(operation) if os.environ.get('CB_X3_LEGACY_PROC_EVENTS') == '1'
                   else Struct('=II').pack(operation, PROCESS_EVENTS))
        connector = CNMSG.pack(1, 1, 0, 0, len(request), 0)
        header = NLMSG.pack(NLMSG.size + len(connector) + len(request), NLMSG_DONE, 0, 0,
                            self.socket.getsockname()[0])
        self.socket.sendto(header + connector + request, (0, 0))

    def receive(self):
        payload, _, flags, sender = self.socket.recvmsg(65_536)
        if sender[0] != 0:
            raise RuntimeError('process events did not originate from the kernel')
        if flags & socket.MSG_TRUNC:
            raise RuntimeError('process-connector datagram was truncated')
        rows = []
        cursor = 0
        while cursor + NLMSG.size <= len(payload):
            size, kind, _, _, _ = NLMSG.unpack_from(payload, cursor)
            if size < NLMSG.size or cursor + size > len(payload):
                raise RuntimeError('invalid process-connector datagram length')
            data = payload[cursor + NLMSG.size:cursor + size]
            cursor += (size + 3) & ~3
            if kind == NLMSG_OVERRUN:
                raise OSError(errno.ENOBUFS, os.strerror(errno.ENOBUFS))
            if kind == NLMSG_ERROR:
                code, = Struct('=i').unpack_from(data)
                if code:
                    raise OSError(-code, os.strerror(-code))
                continue
            if kind != NLMSG_DONE or len(data) < CNMSG.size:
                continue
            idx, val, sequence, _, length, _ = CNMSG.unpack_from(data)
            if (idx, val) != (1, 1):
                continue
            if len(data) != CNMSG.size + length:
                raise RuntimeError('process-connector payload length differs from its header')
            what, cpu, at_ns = EVENT.unpack_from(data, CNMSG.size)
            event_data = data[CNMSG.size + EVENT.size:]
            row = {'cpu': cpu, 'sequence': sequence, 'at_ns': at_ns}
            if what == 0:
                error, = Struct('=I').unpack_from(event_data)
                if error:
                    raise OSError(error, os.strerror(error))
                rows.append(row | {'event': 'ack'})
            elif what == PROC_FORK:
                parent_pid, parent_tgid, pid, tgid = Struct('=iiii').unpack_from(event_data)
                rows.append(row | {'event': 'fork', 'pid': pid, 'tgid': tgid,
                                   'parent_pid': parent_pid, 'parent_tgid': parent_tgid})
            elif what == PROC_EXEC:
                pid, tgid = PID_PAIR.unpack_from(event_data)
                rows.append(row | {'event': 'exec', 'pid': pid, 'tgid': tgid})
            elif what == PROC_EXIT:
                pid, tgid, wait_status, notify_signal, parent_pid, parent_tgid = EXIT_DATA.unpack_from(event_data)
                rows.append(row | {'event': 'exit', 'pid': pid, 'tgid': tgid,
                                   'exit_code': os.waitstatus_to_exitcode(wait_status), 'wait_status': wait_status,
                                   'notify_signal': notify_signal, 'parent_pid': parent_pid, 'parent_tgid': parent_tgid})
        return rows

    def __exit__(self, *_):
        try:
            self.configure(2)
        finally:
            self.socket.close()


class PodTransitions:
    """Keep process transitions scoped to the participant worker Pod UIDs."""

    def __init__(self, cgroups, output, participant_pods):
        self.nodes = {str(path.relative_to(CGROUPS)): node for node, path in cgroups.items()}
        self.output = output
        self.participant_pods = participant_pods
        self.live = {}
        self.pending = {}

    def owner(self, pid):
        try:
            path = next(line[3:] for line in Path(f'/proc/{pid}/cgroup').read_text().splitlines()
                        if line.startswith('0::'))
        except (FileNotFoundError, ProcessLookupError, StopIteration):
            return None
        for root, node in self.nodes.items():
            relative = path.lstrip('/')
            if not relative.startswith(root + '/'):
                continue
            for component in Path(relative[len(root) + 1:]).parts:
                scope = POD_SCOPE.search(component)
                if scope:
                    return node, scope.group(1).replace('_', '-'), relative
        return None

    def record(self, stream, event):
        pid = event.get('pid')
        if pid is None or pid != event['tgid']:
            return
        kind = event['event']
        if kind == 'exit':
            identity = self.live.pop(pid, None)
            if identity is None:
                return
            owner, details = identity
        else:
            owner = self.owner(pid)
            if owner is None and kind == 'fork':
                parent = self.live.get(event['parent_tgid'])
                if parent is not None:
                    owner, _ = parent
            if owner is None:
                return
            if not any(root == owner[2] or owner[2].startswith(root + '/') for root in self.nodes):
                raise RuntimeError('process transition resolved outside the assigned Pod cgroup')
            # Keep the transition even if the task exits before /proc metadata is available.
            observed = process(pid, ['/' + owner[2]])
            details = observed[1] if observed else None
            self.live[pid] = (owner, details)
        node, uid, path = owner
        row = event | {'node': node, 'pod_uid': uid, 'cgroup': '/' + path, 'process': details}
        pod = self.participant_pods.get(uid)
        if pod is None:
            self.pending.setdefault(uid, []).append(row)
        else:
            for prior in self.pending.pop(uid, []):
                self.write(stream, prior, pod)
            self.write(stream, row, pod)

    @staticmethod
    def write(stream, row, pod):
        stream.write(json.dumps(row | {'pod': pod}, separators=(',', ':')) + '\n')

    def flush(self, stream):
        oldest = time.monotonic_ns() - 3_000_000_000
        for uid, rows in list(self.pending.items()):
            pod = self.participant_pods.get(uid)
            if pod is not None:
                for row in rows:
                    self.write(stream, row, pod)
                del self.pending[uid]
            elif rows[-1]['at_ns'] < oldest:
                del self.pending[uid]

    def watch(self, source, stopped):
        with self.output.open('x', buffering=1) as stream:
            drained = None
            while drained is None or time.monotonic() < drained:
                if drained is None and stopped.is_set():
                    drained = time.monotonic() + 2  # events queued before the end still belong to the case
                try:
                    for event in source.receive():
                        self.record(stream, event)
                except TimeoutError:
                    pass
                self.flush(stream)
