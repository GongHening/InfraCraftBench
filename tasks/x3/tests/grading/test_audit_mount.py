"""Offline regression for the starter's audit volume and the admission boundary."""
import base64
import http.client
import io
import json
import os
from pathlib import Path
import select
import ssl
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

DRIVER = Path(__file__).resolve().parents[1] / 'driver'
sys.path.insert(0, str(DRIVER))
import audit_mount as admission


def request(**changes):
    return {'uid': 'fixture', 'namespace': 'rlpost-sut', 'operation': 'CREATE',
            'resource': {'group': '', 'version': 'v1', 'resource': 'pods'},
            'kind': {'group': '', 'version': 'v1', 'kind': 'Pod'},
            'object': {'spec': {'containers': [{'name': 'trainer', 'volumeMounts': [
                {'name': 'app', 'mountPath': '/opt/rlpost/app'},
                {'name': 'audit', 'mountPath': '/run/rlpost', **changes}]}],
                'volumes': [{'name': 'audit', 'hostPath': {'path': '/run/rlpost', 'type': 'Directory'}},
                            {'name': 'app', 'hostPath': {'path': '/opt/rlpost/app'}}]}}}


class AuditMount(unittest.TestCase):
    def test_exact_mount_only(self):
        for field in ('containers', 'initContainers', 'ephemeralContainers'):
            for options in ({}, {'readOnly': False}):
                review = request(**options)
                spec = review['object']['spec']
                spec[field] = spec.pop('containers')
                self.assertEqual(admission.patches(review), [
                    {'op': 'add', 'path': f'/spec/{field}/0/volumeMounts/1/readOnly', 'value': True}])
        for options in ({'readOnly': True}, {'mountPropagation': 'HostToContainer'}, {'subPath': 'audit.sock'},
                        {'subPathExpr': '$(SUBDIR)'}, {'mountPath': '/other'}, {'name': 'app'}):
            self.assertEqual(admission.patches(request(**options)), [])
        for changes in ({'namespace': 'rlpost-eval'}, {'operation': 'DELETE'}, {'subResource': 'status'},
                        {'kind': {'group': '', 'version': 'v1', 'kind': 'Secret'}},
                        {'resource': {'group': 'apps', 'version': 'v1', 'resource': 'deployments'}}):
            self.assertEqual(admission.patches(request() | changes), [])
        for source in ({'hostPath': {'path': '/run/rlpost/../etc'}}, {'emptyDir': {}},
                       {'hostPath': {'path': '/run/rlpost', 'type': 'DirectoryOrCreate'}}):
            review = request()
            review['object']['spec']['volumes'][0] = {'name': 'audit', **source}
            self.assertEqual(admission.patches(review), [])

    def test_fail_closed_and_scoped(self):
        webhook, = admission.configuration({})['webhooks']
        self.assertEqual(webhook['failurePolicy'], 'Fail')
        self.assertEqual(webhook['namespaceSelector']['matchLabels'], {'kubernetes.io/metadata.name': 'rlpost-sut'})
        rule, = webhook['rules']
        self.assertEqual(rule['resources'], ['pods', 'pods/ephemeralcontainers'])
        self.assertEqual(rule['scope'], 'Namespaced')

    def test_dry_runs_require_both_mutation_and_independent_denial(self):
        inventory = {'runtime_image': 'fixture', 'mounts': {'workload': '/opt/rlpost/workload'}}
        def k(*args, **kwargs):
            self.assertIn('--dry-run=server', args)
            pod = json.loads(kwargs['input'])
            mount, = pod['spec']['containers'][0]['volumeMounts']
            if mount['mountPath'] == '/run/rlpost' and mutation:
                mount['readOnly'] = True
            elif mount['mountPath'] == '/opt/rlpost/workload' and denial:
                raise subprocess.CalledProcessError(1, args, stderr='x3-participant-mounts denied request')
            return json.dumps(pod)
        mutation = denial = True
        admission.preflight(k, inventory)
        for mutation, denial in [(True, False), (False, True)]:
            with patch.object(admission.time, 'monotonic', side_effect=[0, 91]), self.assertRaises(RuntimeError):
                admission.preflight(k, inventory)

    def test_preflight_retries_transient_errors_before_deploy(self):
        inventory = {'runtime_image': 'fixture', 'mounts': {'workload': '/opt/rlpost/workload'}}
        output = io.StringIO()
        attempts = iter(['timeout', 'not_ready', 'pass', 'unrelated_denial', 'pass', 'deny'])

        def k(*args, **kwargs):
            step = next(attempts)
            if step == 'timeout':
                raise subprocess.TimeoutExpired(args, 12)
            if step == 'not_ready':
                raise subprocess.CalledProcessError(1, args, stderr='serviceaccount "default" not found PRIVATE')
            if step == 'unrelated_denial':
                raise subprocess.CalledProcessError(1, args, stderr='failed to look up x3-participant-mounts')
            if step == 'deny':
                raise subprocess.CalledProcessError(1, args, stderr='x3-participant-mounts denied request')
            pod = json.loads(kwargs['input'])
            mount, = pod['spec']['containers'][0]['volumeMounts']
            self.assertEqual(mount['mountPath'], admission.DIRECTORY)
            mount['readOnly'] = True
            return json.dumps(pod)

        with patch.object(admission.time, 'sleep') as sleep:
            admission.preflight(k, inventory, output)
        self.assertEqual(sleep.call_count, 3)
        self.assertNotIn('PRIVATE', output.getvalue())
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([(r['probe'], r['outcome']) for r in rows], [
            ('audit', 'kubectl_timeout'), ('audit', 'service_account_missing'),
            ('audit', 'read_only'), ('workload', 'mount_policy'),
            ('audit', 'read_only'), ('workload', 'denied')])

    def test_permanent_timeout_never_admits_a_probe(self):
        def k(*args, **kwargs):
            raise subprocess.TimeoutExpired(args, 12)
        with patch.object(admission.time, 'monotonic', side_effect=[0, 91]):
            with self.assertRaisesRegex(RuntimeError, 'audit kubectl_timeout'):
                admission.preflight(k, {'runtime_image': 'fixture'})

    def test_loopback_https_and_private_key_lifetime(self):
        with tempfile.TemporaryDirectory() as tmp:
            with subprocess.Popen([sys.executable, '-I', '-B', DRIVER / 'audit_mount.py'],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  env=dict(os.environ, TMPDIR=tmp)) as service:
                try:
                    self.assertTrue(select.select([service.stdout], [], [], 15)[0])
                    client = json.loads(service.stdout.readline())
                    url = urlsplit(client['url'])
                    self.assertEqual((url.scheme, url.hostname), ('https', '127.0.0.1'))
                    self.assertEqual(list(Path(tmp).iterdir()), [])
                    ca = base64.b64decode(client['caBundle']).decode()
                    context = ssl.create_default_context(cadata=ca)
                    def post(path, body, status):
                        connection = http.client.HTTPSConnection(url.hostname, url.port, context=context, timeout=5)
                        try:
                            connection.request('POST', path, body)
                            response = connection.getresponse()
                            self.assertEqual(response.status, status)
                            return response.read()
                        finally:
                            connection.close()

                    review = {'apiVersion': admission.VERSION, 'kind': 'AdmissionReview',
                              'request': request(readOnly=False)}
                    for path in (url.path, url.path + '?timeout=5s'):
                        response = json.loads(post(path, json.dumps(review), 200))['response']
                        self.assertEqual(response['uid'], 'fixture')
                        self.assertTrue(response['allowed'])
                        self.assertEqual(response['patchType'], 'JSONPatch')
                        self.assertEqual(json.loads(base64.b64decode(response['patch'])), admission.patches(request()))
                    post('/audit/other?secret=private-query', json.dumps(review), 400)
                    post('/audit?timeout=5s', '{"private-body": 1}', 400)
                    service.stdin.close()
                    self.assertEqual(service.wait(timeout=5), 0)
                    logs = service.stderr.read().decode()
                    self.assertIn('unexpected path', logs)
                    self.assertIn('malformed admission review', logs)
                    self.assertNotIn('private-', logs)
                    self.assertNotIn('fixture', logs)
                    self.assertNotIn('CERTIFICATE', logs)
                finally:
                    if service.poll() is None:
                        service.kill()
