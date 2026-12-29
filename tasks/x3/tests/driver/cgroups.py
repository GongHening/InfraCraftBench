"""Sample actual X3 Pod cgroups and record process identities seen by the sampler."""
from __future__ import annotations

import errno
import json
import os
from pathlib import Path
import time


CGROUPS = Path('/sys/fs/cgroup')
ENVIRONMENT = {b'OMP_NUM_THREADS', b'MKL_NUM_THREADS', b'MKL_CBWR', b'ATEN_CPU_CAPABILITY',
               b'ONEDNN_MAX_CPU_ISA', b'PYTHONHASHSEED'}
WORKLOAD_SCRIPTS = {'rollout_worker.py', 'trainer.py'}


# Pods come and go while the driver walks a node's cgroup tree. pathlib's glob raises FileNotFoundError when a
# directory disappears under it; os.walk skips such a directory, which then counts as absent.
def find_pod_slices(root, uid):
    """Directories at or below root whose name ends with '<uid>.slice'."""
    suffix = f'{uid}.slice'
    return [Path(parent) / name for parent, dirs, _ in os.walk(root) for name in dirs if name.endswith(suffix)]


def procs_files(group):
    """cgroup.procs files of group and of its descendants."""
    return [Path(parent) / 'cgroup.procs' for parent, _, files in os.walk(group) if 'cgroup.procs' in files]


def read_cgroup_file(path):
    """Removal during open raises ENOENT, removal after open can raise ENODEV."""
    try:
        return path.read_text()
    except OSError as error:
        if error.errno not in (errno.ENOENT, errno.ENODEV):
            raise
        return None


def read_pids(path):
    """PIDs listed in a cgroup.procs file; none if its cgroup was removed."""
    return [int(value) for value in (read_cgroup_file(path) or '').splitlines()]


def node_cgroup(pid):
    relative = next(line[3:] for line in Path(f'/proc/{pid}/cgroup').read_text().splitlines() if line.startswith('0::'))
    path = CGROUPS / relative.lstrip('/')
    if path.name != 'init.scope' or not path.parent.name.startswith('docker-'):
        raise RuntimeError(f'unexpected kind cgroup for node PID {pid}')
    return path.parent / 'kubelet.slice' / 'kubelet-kubepods.slice'


def process(pid, groups):
    source = Path('/proc') / str(pid)
    try:
        cgroup = (source / 'cgroup').read_text()
        if not any(group in cgroup for group in groups):
            return None
        argv = (source / 'cmdline').read_bytes().rstrip(b'\x00').split(b'\x00')
        executable = str((source / 'exe').readlink())
        raw = (source / 'stat').read_text()
        ticks = int(raw[raw.rfind(')') + 2:].split()[19])
        environment = {}
        for entry in (source / 'environ').read_bytes().split(b'\x00'):
            name, _, value = entry.partition(b'=')
            if name in ENVIRONMENT:
                environment[name.decode()] = value.decode(errors='replace')
    except (OSError, ValueError, IndexError):
        return None
    argv = [arg.decode(errors='replace') for arg in argv]
    script = None
    if Path(executable).name.startswith('python'):
        for arg in argv[1:]:
            if arg in ('-c', '-m'):
                break
            if not arg.startswith('-'):
                script = arg if Path(arg).name in WORKLOAD_SCRIPTS else None
                break
    return (pid, ticks), {'pid': pid, 'start_ticks': ticks, 'exe': executable, 'argv': argv, 'script': script,
                           'environment': environment}


def record(stream, row):
    stream.write(json.dumps(row, separators=(',', ':')) + '\n')


class Sampler:
    def __init__(self, nodes, resources, processes):
        self.nodes = nodes
        self.resources = resources
        self.processes = processes
        self.known = {}

    def sample(self, pods):
        observed = {}
        at = time.monotonic_ns()
        for pod in pods:
            node = pod['spec'].get('nodeName')
            name = pod['metadata']['name']
            uid = pod['metadata']['uid'].replace('-', '_')
            if node not in self.nodes:
                continue
            root = self.nodes[node]
            directories = find_pod_slices(root, uid)
            if len(directories) != 1:
                continue
            group = directories[0]
            row = {'at_ns': at, 'node': node, 'pod': name}
            for field, filename in {'memory_bytes': 'memory.current', 'memory_peak_bytes': 'memory.peak'}.items():
                value = read_cgroup_file(group / filename)
                if value is not None:
                    row[field] = int(value)
            if 'memory_bytes' in row:
                record(self.resources, row)
            for procs in procs_files(group):
                for pid in read_pids(procs):
                    item = process(pid, [str(group.relative_to(CGROUPS))])
                    if item is None:
                        continue
                    identity, details = item
                    observed[identity] = details | {'node': node, 'pod': name}
        for identity in observed.keys() - self.known.keys():
            record(self.processes, observed[identity] | {'observation': 'first_seen', 'at_ns': at})
        for identity in self.known.keys() - observed.keys():
            record(self.processes, self.known[identity] | {'observation': 'no_longer_seen', 'at_ns': at})
        self.known = observed
