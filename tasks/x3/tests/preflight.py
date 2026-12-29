"""Check what this host must provide before anything of a submission is read. Runs as root."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS / 'driver'))
from proc_events import ProcEvents

GIB = 1 << 30
X86_64_V3 = {'avx', 'avx2', 'bmi1', 'bmi2', 'f16c', 'fma', 'abm', 'movbe', 'xsave'}
INOTIFY_INSTANCES = 8192
DOCKER_FREE_GIB, OUTPUT_FREE_GIB = 36, 4


def process_connector():
    try:
        with ProcEvents():
            return True
    except (OSError, RuntimeError):
        return False


def observe(out):
    cgroups = Path('/sys/fs/cgroup')
    engine = subprocess.run(['docker', 'info', '--format', '{{.DockerRootDir}}'], capture_output=True, text=True)
    # The engine's root need not be mounted in the grader container, which shares the host's PID namespace.
    root = Path('/proc/1/root') / engine.stdout.strip().lstrip('/')
    memory = int(re.search(r'^MemTotal:\s+(\d+) kB', Path('/proc/meminfo').read_text(), re.M)[1]) * 1024
    return {
        'kernel': tuple(map(int, re.match(r'(\d+)\.(\d+)', os.uname().release).groups())),
        'cpu_flags': set(re.search(r'^flags\s*:(.*)$', Path('/proc/cpuinfo').read_text(), re.M)[1].split()),
        'cpus': len(os.sched_getaffinity(0)), 'memory_bytes': memory,
        'inotify': int(Path('/proc/sys/fs/inotify/max_user_instances').read_text()),
        'cgroup_files': {name for name in ('memory.peak', 'cgroup.kill') if next(cgroups.glob('*/' + name), None)},
        'btf': Path('/sys/kernel/btf/vmlinux').is_file(),
        'tracefs': any(Path(path, 'events').is_dir() for path in ('/sys/kernel/tracing', '/sys/kernel/debug/tracing')),
        'process_connector': process_connector(),
        'tools': {name for name in ('kind', 'kubectl', 'openssl', 'nsenter', 'ss') if shutil.which(name)},
        'docker_free': shutil.disk_usage(root).free if engine.returncode == 0 else None,
        'output_free': shutil.disk_usage(out).free,
    }


def missing(seen, topology):
    """What the host lacks, as text; empty when it can run the task."""
    nodes = [topology['control_plane'], *topology['workers']]
    cpus, memory = sum(n['vcpus'] for n in nodes), sum(n['memory_bytes'] for n in nodes)
    problems = []

    def need(satisfied, text):
        if not satisfied:
            problems.append(text)
    need(seen['inotify'] >= INOTIFY_INSTANCES, 'fs.inotify.max_user_instances is %d, at least %d needed'
         % (seen['inotify'], INOTIFY_INSTANCES))
    need(seen['kernel'] >= (5, 19), 'Linux %d.%d, at least 5.19 needed' % seen['kernel'])
    need(X86_64_V3 <= seen['cpu_flags'], 'an x86-64-v3 CPU')
    need(seen['cpus'] >= cpus, '%d CPUs, at least %d needed' % (seen['cpus'], cpus))
    need(seen['memory_bytes'] >= memory, '%.1f GiB of memory, at least %.0f GiB needed'
         % (seen['memory_bytes'] / GIB, memory / GIB))
    for name in ('memory.peak', 'cgroup.kill'):
        need(name in seen['cgroup_files'], 'cgroup v2 with ' + name)
    need(seen['btf'], 'kernel BTF (/sys/kernel/btf/vmlinux)')
    need(seen['tracefs'], 'tracefs')
    need(seen['process_connector'], 'the kernel process connector (older kernels: CB_X3_LEGACY_PROC_EVENTS=1)')
    for name in ('kind', 'kubectl', 'openssl', 'nsenter', 'ss'):
        need(name in seen['tools'], 'the program ' + name)
    need(seen['docker_free'] is not None, 'a reachable Docker engine')
    need(seen['docker_free'] is None or seen['docker_free'] >= DOCKER_FREE_GIB * GIB,
         '%d GiB free below the Docker root' % DOCKER_FREE_GIB)
    need(seen['output_free'] >= OUTPUT_FREE_GIB * GIB, '%d GiB free for the output' % OUTPUT_FREE_GIB)
    return problems


def main():
    import jsonschema  # noqa: F401  the assets supply it; the evidence cannot be read without it
    sys.path.insert(0, str(TESTS))
    from grading.matrix_config import validate

    validate(json.loads((TESTS / 'profile.json').read_bytes()), json.loads((TESTS / 'grading/checks.json').read_bytes()))
    problems = missing(observe(Path(sys.argv[1])),
                       json.loads((TESTS.parent / 'environment/app/task/topology.json').read_bytes()))
    if problems:
        sys.exit('missing: ' + '; '.join(problems))


if __name__ == '__main__':
    main()
