"""Single-host offline SDK process isolation with a private scripted HTTP socket."""
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import socket
from socketserver import BaseRequestHandler, ThreadingMixIn, UnixStreamServer
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
import time


BUILD_LIMIT_S = 900  # task/interfaces/environment.md
SELFTEST_LIMIT_S = 900  # task/interfaces/deploy.md


def docker(*args, **kwargs):
    env = dict(os.environ, CB_X3_DOCKER_ROLE='sdk-matrix')
    return subprocess.run(['docker', *args], env=env, **kwargs)


def bind(source, destination, readonly=True):
    return ['--mount', f'type=bind,src={source},dst={destination}' + (',readonly' if readonly else '')]


def limits(name, filesystem):
    return ['--name', name, '--network=none', '--user=x3build', '--cap-drop=ALL',
            '--security-opt=no-new-privileges', '--read-only', '--memory=2g', '--pids-limit=128',
            '--cpus=2', '--tmpfs', filesystem]


def build(run_process, source, output, environment, log):
    work = source.parent
    sdk_uid = 21101  # x3build in the builder image
    for private in (work, Path(environment['HOME']), source, *source.rglob('*')):
        os.chown(private, sdk_uid, sdk_uid, follow_symlinks=False)
    name = 'cbx3-sdk-build-' + secrets.token_hex(8)
    command = ['docker', 'run', '--rm', *limits(name, '/tmp:rw,exec,mode=1777'),
               *bind(work, work, False), '--workdir', str(source)]
    # Go 1.23 detects host CPUs before container CPU limits. Keep its process
    # fan-out within this two-CPU sandbox and its shared PID budget.
    environment = environment | {'GOMAXPROCS': '2', 'GOFLAGS': environment['GOFLAGS'] + ' -p=2'}
    for key, value in environment.items():
        if key != 'PATH':
            command.extend(['--env', f'{key}={value}'])
    command.extend([os.environ['CB_X3_SDK_IMAGE'], 'bash', 'build.sh', 'sdk', '--out', str(output)])
    host_environment = dict(os.environ, CB_X3_DOCKER_ROLE='sdk-matrix')
    try:
        result = run_process(command, source, host_environment, BUILD_LIMIT_S, log=log)
        if result[0] == 125:  # Docker's own code: the container did not start
            result = run_process(command, source, host_environment, BUILD_LIMIT_S, log=log)
        return result
    finally:
        docker('rm', '-f', name, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)


def stage_node(builder, work, out):
    """Copy the builder image's Node.js to `work` and record its digest."""
    source = subprocess.check_output(['docker', 'create', '--network=none', '--label', 'infracraftbench.task=X3',
                                      builder, '/bin/true'], text=True, timeout=120).strip()
    node = work / 'node'
    try:
        subprocess.run(['docker', 'cp', '-L', f'{source}:/usr/local/bin/node', str(node)], check=True, timeout=120)
    finally:
        subprocess.run(['docker', 'rm', source], check=True, stdout=subprocess.DEVNULL, timeout=120)
    node.chmod(0o555)
    with node.open('rb') as binary, (out / 'sdk-node-execution.json').open('w') as receipt:
        json.dump({'builder_image': builder, 'node_sha256': sha256(binary.read()).hexdigest(),
                   'mode': oct(node.stat().st_mode & 0o777)}, receipt, indent=2)
        receipt.write('\n')
    return node


class Forwarder(BaseRequestHandler):
    def handle(self):
        with socket.create_connection(self.server.target, timeout=30) as upstream:
            self.server.bridge(self.request, upstream)


class SocketServer(ThreadingMixIn, UnixStreamServer):
    daemon_threads = True


def selftest(run_process, source, output, environment, log):
    """Run selftest.sh in the source copy that build() prepared."""
    name = 'cbx3-selftest-' + secrets.token_hex(8)
    command = ['docker', 'run', '--rm', *limits(name, '/tmp:rw,exec,mode=1777'), *bind(source.parent, source.parent, False),
               '--workdir', str(source), '--env', 'HOME=' + environment['HOME'], '--env', 'PYTHONDONTWRITEBYTECODE=1',
               os.environ['CB_X3_SDK_IMAGE'], 'bash', 'selftest.sh', '--out', str(output)]
    try:
        return run_process(command, source, dict(os.environ, CB_X3_DOCKER_ROLE='sdk-matrix'), SELFTEST_LIMIT_S, log=log)
    finally:
        docker('rm', '-f', name, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)


@contextmanager
def testee(path, target, node, root=None):
    """Serve `target` to a container that mounts `root` (default: the program's directory) and runs `path`."""
    root = root or path.parent
    relay = Path(os.environ['CB_X3_SDK_RELAY']).resolve()
    # The deployment commands of the driver use the same small byte relay.
    import importlib.util
    spec = importlib.util.spec_from_file_location('x3_sdk_relay', relay)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    name = 'cbx3-sdk-matrix-' + secrets.token_hex(8)
    with TemporaryDirectory(prefix='cbx3-matrix-', dir='/tmp') as tmp:
        sock = Path(tmp) / 'http.sock'
        with SocketServer(str(sock), Forwarder) as server:
            sock.chmod(0o666)
            server.target, server.bridge = target, module.bridge
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
            thread.start()
            try:
                port = target[1]
                tool = bind(node, '/usr/local/bin/node') if node is not None else []
                docker('run', '-d', *limits(name, '/tmp:rw,mode=1777'), *bind(sock, '/http.sock'), *tool,
                       *bind(relay, '/relay.py'), *bind(root, '/sdk'), '--workdir', '/sdk',
                       '--env', 'HOME=/tmp', '--env', 'PYTHONDONTWRITEBYTECODE=1', '--env', 'GOMAXPROCS=2',
                       os.environ['CB_X3_SDK_IMAGE'], 'python3', '/relay.py', '/http.sock', str(port),
                       check=True, stdout=subprocess.DEVNULL, timeout=120)
                for _ in range(300):
                    if docker('exec', name, 'python3', '-c',
                              f'import socket; socket.create_connection(("127.0.0.1", {port}), 1).close()',
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10).returncode == 0:
                        break
                    time.sleep(0.1)
                else:
                    raise RuntimeError('offline SDK matrix relay did not become ready')
                yield ['docker', 'exec', '-i', name, f'/sdk/{path.relative_to(root)}']
            finally:
                docker('rm', '-f', name, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)
                server.shutdown()
                thread.join(timeout=10)
