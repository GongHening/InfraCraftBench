"""Run participant deployment commands with only a scoped Kubernetes connection."""
from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import secrets
import socket
from socketserver import BaseRequestHandler, ThreadingMixIn, UnixStreamServer
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
import time
from urllib.parse import urlsplit

from sdk_relay import bridge


PORT = 38113


class KubeHandler(BaseRequestHandler):
    def handle(self):
        with socket.create_connection(self.server.upstream, timeout=5) as conn:
            bridge(self.request, conn, timeout=300)


class KubeProxy(ThreadingMixIn, UnixStreamServer):
    daemon_threads = True


@contextmanager
def isolated_deploy(builder, submission, app, inventory, kubeconfig):
    config = json.loads(kubeconfig.read_text())
    cluster, = config['clusters']
    server = urlsplit(cluster['cluster']['server'])
    if server.scheme != 'https' or server.hostname != '127.0.0.1' or not server.port or server.path:
        raise RuntimeError('deployment relay requires the owned loopback kind API')
    cluster['cluster']['server'] = f'https://127.0.0.1:{PORT}'
    # AF_UNIX bind paths must fit even when the grader output is deeply nested.
    with TemporaryDirectory(prefix='cbx3-deploy-', dir='/tmp') as temp:
        private = Path(temp)
        config_path = private / 'kubeconfig'
        config_path.write_text(json.dumps(config))
        inventory_copy = private / 'inventory.json'
        inventory_copy.write_bytes(inventory.read_bytes())
        sock = private / 'kube.sock'
        name = 'cbx3-deploy-cli-' + secrets.token_hex(8)
        with KubeProxy(str(sock), KubeHandler) as proxy:
            proxy.upstream = (server.hostname, server.port)
            serving = Thread(target=proxy.serve_forever)
            serving.start()
            started = False
            try:
                relay = Path(__file__).with_name('sdk_relay.py').resolve()
                mounts = []
                for src, dst in [(submission, '/submission'), (app, str(app)),
                                 (config_path, str(kubeconfig)), (inventory_copy, str(inventory)),
                                 (sock, '/x3-kube.sock'), (relay, '/relay.py')]:
                    mounts.extend(['--mount', f'type=bind,src={src.resolve()},dst={dst},readonly'])
                subprocess.run(['docker', 'run', '-d', '--name', name, '--label', 'infracraftbench.task=X3',
                                '--network=none', '--read-only', '--security-opt=no-new-privileges',
                                '--cap-drop=ALL', '--pids-limit=128', '--memory=1g', '--cpus=1',
                                '--tmpfs', '/tmp:rw,mode=1777', '--workdir', '/submission', '-e', 'HOME=/tmp',
                                *mounts, builder, 'python3', '/relay.py', '/x3-kube.sock', str(PORT), '300'],
                               stdout=subprocess.DEVNULL, check=True, timeout=60)
                started = True
                check = ['docker', 'exec', name, 'python3', '-c',
                         f'import socket; socket.create_connection(("127.0.0.1", {PORT}), 1).close()']
                for _ in range(50):
                    if subprocess.run(check, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                        break
                    time.sleep(0.1)
                else:
                    raise RuntimeError('deployment relay did not become ready')
                yield ['docker', 'exec', name, 'bash', '/submission/deploy.sh']
            finally:
                try:
                    if started:
                        subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, check=True, timeout=30)
                finally:
                    proxy.shutdown()
                    serving.join(timeout=10)
