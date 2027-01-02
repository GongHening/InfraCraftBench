"""Offline RBAC, attribution and partial-coverage regressions."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

TESTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(TESTS / 'driver'), str(TESTS / 'grading')]
import deploy_health as dh
import grader
import lifecycle
from case_evidence import collect_case
from context import Context
from evidence import Evidence
from matrix_config import FAMILIES
from offline_build import artifact, save
from smoke import namespaced_config


def rules():
    return {'incomplete': False, 'resourceRules': [
        {'apiGroups': [group], 'resources': list(resources), 'verbs': list(dh.VERBS)}
        for group, resources in dh.RESOURCES.items()]}


class DeploymentTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)

    def test_namespace_role_and_cleanup(self):
        docs = []
        def k(*args, **kwargs):
            if args[0] == 'apply':
                docs.extend(json.loads(kwargs['input'])['items'])
            elif args[0] == 'config':
                return '{"contexts":[{"context":{}}]}'
            else:
                return 'fixture'
        namespaced_config(k, SimpleNamespace(out=self.out))
        self.assertEqual([d['kind'] for d in docs], ['ServiceAccount', 'Role', 'RoleBinding'])
        self.assertTrue(all(d['metadata']['namespace'] == 'rlpost-sut' for d in docs))
        self.assertEqual(docs[-1]['roleRef']['kind'], 'Role')
        apps, core = docs[1]['rules']
        self.assertEqual(apps['apiGroups'], ['apps'])
        self.assertEqual(set(apps['resources']), {'deployments', 'statefulsets', 'daemonsets'})
        self.assertNotIn('statefulsets', core['resources'])
        self.assertEqual(set(apps['verbs']), {'get', 'list', 'watch', 'create', 'update', 'patch',
                                             'delete', 'deletecollection'})
        def inventory(*args, **_):
            self.assertIn('statefulset', args[3].split(','))
            return '{"items":[{"kind":"StatefulSet","metadata":{"name":"left"}}]}'
        cycle = lifecycle.Lifecycle(inventory, [], '', [], None, 100)
        cycle.command = lambda action: {}
        cycle.down()
        self.assertEqual(cycle.record['down_runs'][0]['remaining'][0]['kind'], 'StatefulSet')

    def test_health_rejects_forbidden_and_mount_policy_errors(self):
        status = rules()
        events = []
        def k(*args, **kwargs):
            if args[1] == '--raw=/readyz':
                return 'ok'
            if args[1] == 'nodes':
                node = {'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
                return json.dumps({'items': [node] * 7})
            return json.dumps({'items': events})
        def review(cmd, **kwargs):
            self.assertEqual(cmd[:5], ['docker', 'exec', '-i', 'sandbox', 'kubectl'])
            self.assertEqual(json.loads(kwargs['input'])['spec']['namespace'], 'rlpost-sut')
            return SimpleNamespace(stdout=json.dumps({'status': status}))
        with patch.object(dh.subprocess, 'run', review):
            def probe():
                return dh.health(k, ['docker', 'exec', 'sandbox'], 'participant')
            self.assertTrue(probe()['api_ready'])
            events.append({'reason': 'FailedCreate', 'message': 'x3-participant-mounts ' + dh.AUDIT_DENIAL})
            with self.assertRaisesRegex(RuntimeError, 'audit socket'):
                probe()
            events.clear()
            status['resourceRules'][0]['resources'].remove('statefulsets')
            with self.assertRaisesRegex(RuntimeError, 'statefulsets'):
                probe()
            status['incomplete'] = True
            with self.assertRaisesRegex(RuntimeError, 'incomplete'):
                probe()

    def test_api_denial_counter_includes_unlisted_resources(self):
        metrics = ('process_start_time_seconds 1.777e9\n'
                   'apiserver_request_total{code="200",resource="services"} 5000\n'
                   'apiserver_request_total{code="403",resource="configmaps"} 2\n'
                   'apiserver_request_total{group="",code="401"} 1\n')
        self.assertEqual(dh.authorization_snapshot(lambda *a, **kw: metrics),
                         {"process_started": 1.777e9, "denied": 3})
        self.assertIsNone(dh.authorization_snapshot(lambda *a, **kw: ''))
        self.assertIsNone(dh.authorization_snapshot(lambda *a, **kw: metrics.replace("code=", "missing=")))

    def test_wrapper_separates_docker_errors_and_exit_codes(self):
        for rc in [0, 1, 42]:
            with tempfile.TemporaryDirectory() as capture:
                code = dh.deploy_up(['bash', '-c', f'exit {rc}'], [], Path(capture), 10)
                self.assertEqual(code, rc)
        with patch.object(dh.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1)):
            with self.assertRaises(subprocess.CalledProcessError):
                dh.deploy_up(['docker', 'exec', 'sandbox', 'bash'], [], self.out, 10)


class ProofTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.root = self.out / 'native/evidence'
        self.capture = self.root / 'cases/clean-29/capture'
        self.capture.mkdir(parents=True)
        save(self.capture, 'inventory.json', {})
        self.receipt = {'authorization': rules(), 'api_authorization': {'process_started': 123, 'denied': 0},
                        'namespace': 'rlpost-sut', 'api_ready': True, 'ready_nodes': 7}
        save(self.capture, 'deploy-preflight.json', self.receipt | {'at_ns': 1})
        save(self.capture, 'deploy-postflight.json', self.receipt | {'at_ns': 4})
        save(self.capture, 'deploy-timing.json', {'up_started_ns': 2, 'up_ended_ns': 3, 'up_exit_code': 1})
        case = collect_case(self.root, self.capture.parent, {'family': 'clean', 'seed': 29})
        self.case = case | {'case_id': 'clean:29'}
        self.checks = json.loads((TESTS / 'grading/checks.json').read_bytes())
        sha = 'a' * 64
        lock = save(self.out, 'runtime-lock.json', {})
        seeds = json.loads((TESTS / 'profile.json').read_bytes())['seeds']
        plan = save(self.out, 'native/plan.json', {'cases': [{'family': f, 'seed': s} for f in FAMILIES for s in seeds]})
        self.binding = dict(nonce=sha, submission_sha256=sha, evaluator_materials_sha256=sha, plan_sha256=plan['sha256'])
        save(self.out, 'native/driver-request.json', self.binding)
        env = dict(runtime_lock_sha256=lock['sha256'], dataset_manifest_sha256=sha, clock='host CLOCK_MONOTONIC',
                   observed_wheel_sha256=dict.fromkeys(('torch', 'numpy', 'safetensors'), sha),
                   runtime_image_digest='sha256:' + sha, kind_node_image_digest='sha256:' + sha,
                   driver_version='x3-kind-v1', nodes=[dict(name=str(i), role=role) for i, role in enumerate(
                       ['control-plane', 'control', 'trainer', 'rollout', 'rollout', 'rollout', 'rollout'])])
        ref = save(self.root, 'inventory.json', {})
        self.envelope = dict(self.binding, format='x3-evidence-v1', environment=env, inventory=ref,
                             build=dict(exit_code=0, duration_s=1, egress_attempts=0, log=ref, tree=ref),
                             cases={'clean:29': self.case})
        self.rows = [dict(id=c['id'], gate=c['gate'], status='BLOCKED') for c in self.checks]
        self.rows[0].update(status='PASS', seeds=[dict(status='PASS', seed=0)])
        self.rows[1].update(status='FAIL', seeds=[dict(status='FAIL', seed=29)])
        self.native = dict(source_sha256=sha, status='FAIL', stage={'driver': 'ok'}, checks=self.rows)

    def normalize(self):
        save(self.root, 'evidence.json', self.envelope)
        save(self.out, 'native/result.json', self.native)
        save(self.out, 'native.exit', 1)
        p = subprocess.run([sys.executable, '-B', TESTS / 'normalize.py', TESTS / 'profile.json', self.out])
        result = json.loads((self.out / 'result.json').read_bytes())
        self.assertFalse(result['score_valid'])
        self.assertFalse(result['complete'])
        expected = (2, 'INCONCLUSIVE', None) if 'verified_failure' in result else (1, 'FAIL', False)
        self.assertEqual((p.returncode, result['status'], result['success']), expected)
        self.assertEqual(result['platform_cases'], 0)
        self.assertEqual(result['checks'][2]['status'], 'INCONCLUSIVE')
        proof = result.get('verified_failure')
        if proof:
            self.assertTrue(set(proof['evidence']).issubset(result['evidence']))
        return proof

    def test_native_blocked_and_adapter_proof(self):
        evidence = Evidence(self.root, self.envelope, self.binding)
        ctx = Context(None, self.out, None, None)
        ctx.evidence = evidence
        for check, expected in zip(self.checks[1:3], ['FAIL', 'BLOCKED']):
            self.assertEqual(grader.evaluate(check | {'seeds': [29]}, ctx, None)['status'], expected)
        self.assertEqual(self.normalize()['check'], 'X3-DEP-001')
        (self.capture / 'deploy-preflight.json').write_text('{}')
        self.assertIsNone(self.normalize())

    def test_unlisted_denial_api_restart_or_unavailable_counters_block_proof(self):
        for snapshot in ({"process_started": 123, "denied": 1},
                         {"process_started": 456, "denied": 0}, None):
            ref = save(self.root, 'cases/clean-29/capture/deploy-postflight.json',
                       self.receipt | {'at_ns': 4, 'api_authorization': snapshot})
            self.case['up_proof']['postflight'] = ref
            self.assertIsNone(self.normalize())

    def test_rbac_mismatch_and_old_unverified_failures(self):
        self.receipt['authorization']['resourceRules'][0]['resources'].remove('statefulsets')
        ref = save(self.root, 'cases/clean-29/capture/deploy-postflight.json', self.receipt | {'at_ns': 4})
        self.case['up_proof']['postflight'] = ref
        self.assertIsNone(self.normalize())
        self.case.pop('up_proof')
        self.assertIsNone(self.normalize())

    def test_build_needs_independent_exit_and_submission(self):
        self.native['stage']['driver'] = 'build_failed'
        self.envelope.update(cases={})
        self.envelope['build']['exit_code'] = 1
        self.rows[0].update(status='FAIL', seeds=[dict(status='FAIL', seed=0)])
        self.rows[1].update(status='BLOCKED', seeds=[])
        trace = self.root / 'build/build-network.strace'
        trace.parent.mkdir()
        trace.write_text('123 exit_group(0) = ?\n')
        self.envelope['build']['trace'] = artifact(self.root, trace)
        self.assertIsNone(self.normalize())
        trace.write_text('123 exit_group(1) = ?\n')
        self.assertIsNone(self.normalize())
        self.envelope['build']['trace'] = artifact(self.root, trace)
        self.assertEqual(self.normalize()['check'], 'X3-BLD-001')
        save(self.out, 'reference-source.json', {})
        self.assertIsNone(self.normalize())
