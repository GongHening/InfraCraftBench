"""Enforce a read-only audit socket mount on the public skeleton's Pod form.

The API server calls this admission service over the private kind control-plane
loopback. The independent validating admission policy still runs afterwards.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import select
import ssl
import subprocess
import sys
import tempfile
import time

DIRECTORY = '/run/rlpost'
NAMESPACE = 'rlpost-sut'
WEBHOOK = 'audit-mount.x3.infracraftbench.dev'
VERSION = 'admission.k8s.io/v1'


def patches(request):
    if (request.get('namespace') != NAMESPACE or request.get('operation') not in ('CREATE', 'UPDATE')
            or request.get('kind') != {'group': '', 'version': 'v1', 'kind': 'Pod'}
            or request.get('resource') != {'group': '', 'version': 'v1', 'resource': 'pods'}
            or request.get('subResource', '') not in ('', 'ephemeralcontainers')):
        return []
    spec = request['object']['spec']
    audit = {v['name'] for v in spec.get('volumes', [])
             if v.get('hostPath', {}).get('path') == DIRECTORY
             and v['hostPath'].get('type', '') in ('', 'Directory')}
    result = []
    for field in ('containers', 'initContainers', 'ephemeralContainers'):
        for index, container in enumerate(spec.get(field, [])):
            for pos, mount in enumerate(container.get('volumeMounts', [])):
                if (mount['name'] in audit and mount['mountPath'] == DIRECTORY and not mount.get('readOnly')
                        and not mount.get('subPath') and not mount.get('subPathExpr')
                        and mount.get('mountPropagation', 'None') == 'None'):
                    result.append({'op': 'add', 'path': f'/spec/{field}/{index}/volumeMounts/{pos}/readOnly',
                                   'value': True})
    return result


class Admission(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Pod content must never enter logs.

    def reject(self, reason):
        # Only fixed error categories. Never log the URI, headers or Pod.
        print(f'audit admission rejected request ({reason})', file=sys.stderr, flush=True)
        self.send_error(400)

    def do_POST(self):
        # client-go sets a timeout query parameter on the webhook request.
        if self.path.partition('?')[0] != '/audit':
            return self.reject('unexpected path')
        try:
            size = int(self.headers.get('Content-Length', 0))
        except ValueError:
            return self.reject('invalid content length')
        if not 0 < size <= 8 * 1024 * 1024:
            return self.reject('missing or out-of-range content length')
        try:
            review = json.loads(self.rfile.read(size))
            if review['apiVersion'] != VERSION or review['kind'] != 'AdmissionReview':
                return self.reject('unexpected review type')
            request = review['request']
            response = {'uid': request['uid'], 'allowed': True}
            changes = patches(request)
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
            return self.reject('malformed admission review')
        if changes:
            response.update(patchType='JSONPatch', patch=base64.b64encode(json.dumps(changes).encode()).decode())
        body = json.dumps({'apiVersion': VERSION, 'kind': 'AdmissionReview', 'response': response}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def serve():
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.TemporaryDirectory(prefix='cbx3-admission-') as tmp:
        key, cert = Path(tmp) / 'key.pem', Path(tmp) / 'cert.pem'
        subprocess.run(['openssl', 'req', '-newkey', 'rsa:2048', '-nodes', '-x509', '-days', '1',
                        '-subj', '/CN=x3-audit', '-addext', 'subjectAltName=IP:127.0.0.1',
                        '-keyout', key, '-out', cert], check=True, timeout=10, stderr=subprocess.PIPE)
        context.load_cert_chain(cert, key)
        ca = base64.b64encode(cert.read_bytes()).decode()
    with HTTPServer(('127.0.0.1', 0), Admission) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        print(json.dumps({'url': f'https://127.0.0.1:{server.server_port}/audit', 'caBundle': ca}), flush=True)
        # A dead parent closes the pipe even if the case watchdog fired.
        while sys.stdin not in select.select([sys.stdin, server], [], [])[0]:
            server.handle_request()


def configuration(client):
    return {'apiVersion': 'admissionregistration.k8s.io/v1', 'kind': 'MutatingWebhookConfiguration',
            'metadata': {'name': 'x3-audit-mount'}, 'webhooks': [{
                'name': WEBHOOK, 'clientConfig': client, 'admissionReviewVersions': ['v1'],
                'failurePolicy': 'Fail', 'sideEffects': 'None', 'timeoutSeconds': 5,
                'namespaceSelector': {'matchLabels': {'kubernetes.io/metadata.name': NAMESPACE}},
                'rules': [{'operations': ['CREATE', 'UPDATE'], 'apiGroups': [''], 'apiVersions': ['v1'],
                           'resources': ['pods', 'pods/ephemeralcontainers'], 'scope': 'Namespaced'}],
            }]}


def dry_run(k, inventory, path):
    pod = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'namespace': NAMESPACE, 'generateName': 'audit-probe-'},
           'spec': {'containers': [{'name': 'probe', 'image': inventory['runtime_image'],
                                    'volumeMounts': [{'name': 'data', 'mountPath': path}]}],
                    'volumes': [{'name': 'data', 'hostPath': {'path': path, 'type': 'Directory'}}]}}
    return json.loads(k('-n', NAMESPACE, 'create', '--dry-run=server', '-o', 'json', '-f', '-',
                        input=json.dumps(pod), stderr=subprocess.PIPE, timeout=12))


def verify(k, inventory):
    pod = dry_run(k, inventory, DIRECTORY)
    mounts = pod['spec']['containers'][0]['volumeMounts']
    if not any(m['name'] == 'data' and m['mountPath'] == DIRECTORY and m.get('readOnly') is True for m in mounts):
        raise RuntimeError('API server did not enforce the audit socket read-only mount')


def probe_error(error):
    # The API may echo submitted objects or connection details. Keep only a
    # fixed category in the evidence, including on the terminal error path.
    if isinstance(error, subprocess.TimeoutExpired):
        return 'kubectl_timeout'
    if isinstance(error, subprocess.CalledProcessError):
        message = (error.stderr or '').lower()
        if WEBHOOK in message:
            return 'audit_webhook'
        if 'serviceaccount' in message and 'not found' in message:
            return 'service_account_missing'
        if 'etcd' in message:
            return 'etcd'
        if 'x3-participant-mounts' in message:
            return 'mount_policy'
        if any(word in message for word in ('deadline exceeded', 'timed out', 'timeout')):
            return 'api_timeout'
        return 'api_rejection'
    return 'unexpected_mount_policy_result'


def preflight(k, inventory, log=None):
    # The controller, mutating webhook and validating policy can become
    # ready independently. Both probes must succeed on the same pass.
    started = time.monotonic()
    deadline = started + 90

    def record(probe, outcome):
        if log is not None:
            print(json.dumps({'probe': probe, 'outcome': outcome,
                              'elapsed_s': round(time.monotonic() - started, 3)}), file=log, flush=True)

    while True:
        probe = 'audit'
        try:
            verify(k, inventory)
            record(probe, 'read_only')
            probe = 'workload'
            try:
                dry_run(k, inventory, inventory['mounts']['workload'])
            except subprocess.CalledProcessError as error:
                message = error.stderr or ''
                if ('x3-participant-mounts' in message and
                        ('denied request' in message or 'Evaluator host paths must remain read-only' in message)):
                    record(probe, 'denied')
                    return
                raise
            raise RuntimeError('API server admitted a writable evaluator workload mount')
        except (RuntimeError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            category = probe_error(error)
            record(probe, category)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f'audit admission preflight failed: {probe} {category}') from error
            time.sleep(min(0.5, remaining))


@contextmanager
def install(k, inventory, probe):
    if inventory['mounts']['audit_dir'] != DIRECTORY:
        raise RuntimeError('unexpected evaluator audit path')
    plane, = [row for row in json.loads((probe / 'containers.json').read_text()) if row['role'] == 'control-plane']
    # The driver captured this PID and verified ownership when creating kind.
    with open(f"/proc/{plane['pid']}/ns/net", 'rb') as ns:
        command = ['nsenter', f'--net=/proc/self/fd/{ns.fileno()}', sys.executable, '-I', '-B', __file__]
        process = subprocess.Popen(command, pass_fds=(ns.fileno(),), stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    with process:
        try:
            if not select.select([process.stdout], [], [], 15)[0]:
                raise TimeoutError('audit admission service did not start')
            client = json.loads(process.stdout.readline())
            k('apply', '-f', '-', input=json.dumps(configuration(client)), timeout=15)
            with (probe / 'audit-preflight.jsonl').open('x') as log:
                preflight(k, inventory, log)
            yield
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()


if __name__ == '__main__':
    serve()
