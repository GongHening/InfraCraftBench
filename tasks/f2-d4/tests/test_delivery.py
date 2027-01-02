"""Contract checks for transport retries and native case coverage."""
import http.client
import json
from pathlib import Path
import random
import socket
import subprocess
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import cluster
import evaluate
from native_grader import run
from native_grader.f2 import context, wire
from native_grader.grade import Grader


class DeployTests(unittest.TestCase):
    def test_build_and_deployer_use_the_entry_point_and_preserve_arguments(self):
        python = '#!/usr/bin/env python3\nimport sys\nprint(*sys.argv[1:], sep="|")\n'
        shell = '#!/bin/bash\nIFS="|"\necho "$*"\n'
        for script, mode in ((python, 0o755), (shell, 0o755), (shell, 0o644)):
            with self.subTest(script=script, mode=mode), tempfile.TemporaryDirectory() as root:
                source, out = Path(root) / "source", Path(root) / "out"
                source.mkdir()
                out.mkdir()
                entry = source / "deploy.sh"
                entry.write_text(script)
                entry.chmod(mode)
                deployer = object.__new__(cluster.Cluster)
                deployer.deployer_name = "test-deployer"
                execute = subprocess.run

                def local(command, **options):
                    if "inspect" in command:
                        return subprocess.CompletedProcess(command, 0, stdout="test-image")
                    container = run.BUILD_IMAGE if "run" in command else deployer.deployer_name
                    arguments = command[command.index(container) + 1:]
                    return execute(arguments, cwd=out / "app", **options)

                with patch.object(subprocess, "run", side_effect=local), patch.object(run.os, "geteuid", return_value=1000):
                    self.assertEqual(run.docker_build(source, out)["exit"], 0)
                    self.assertEqual((out / "build.log").read_text(), "build\n")
                    for action in ("up", "status", "down"):
                        argv = [action, "--inventory", "a file.json"]
                        if action == "up":
                            argv += ["--out", "output.json"]
                        result = deployer.deployer(argv, 5)
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stdout.decode().strip(), "|".join(argv))


class DeliveryTests(unittest.TestCase):
    def wire_response(self, payload):
        # A local socket pair exercises HTTPResponse.begin without networking.
        client, server = socket.socketpair()
        with client, server:
            conn = http.client.HTTPConnection('unused')
            conn.sock = client
            pool = Mock()
            pool.take.return_value = conn
            server.sendall(payload)
            server.shutdown(socket.SHUT_WR)
            return wire.request('unused', '/', {}, pool=pool)

    def test_only_pre_byte_eof_is_retryable(self):
        self.assertTrue(self.wire_response(b'').undelivered)
        self.assertFalse(self.wire_response(b'HTTP/1.1').undelivered)
        response = self.wire_response(b'HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n')
        self.assertEqual(response.status, 503)
        self.assertFalse(response.undelivered)

    def chat(self, first, endpoints=('one', 'two'), address=None):
        ctx = object.__new__(context.InferenceContext)
        ctx.params = {'headers': {'request_id': 'tag'}}
        ctx.rng = random.Random(1)
        ctx.seed = 123
        ctx.endpoints = {'services': {'llm': endpoints}}
        ctx._lock = threading.Lock()
        ctx.records = []
        ctx.headers = Mock(return_value=[('Auth', 'example')])
        second = wire.Response(endpoint='two', sent_ns=12, undelivered=True)
        with patch.object(context, 'wire', wire), patch.object(wire, 'request', side_effect=[first, second]) as send:
            result = ctx.chat({'messages': []}, address=address, verify=False)
        self.assertEqual(ctx.records, [result])
        return send.call_args_list, result

    def test_single_retry_same_tag_body_schedule(self):
        calls, result = self.chat(wire.Response(endpoint='one', sent_ns=3, undelivered=True))
        first, second = calls
        self.assertEqual([first.args[0], second.args[0]], ['one', 'two'])
        self.assertEqual(first.args[1:], second.args[1:])
        self.assertEqual(first.kwargs, second.kwargs)
        self.assertTrue(first.kwargs['tag'])
        self.assertEqual(result.scheduled_ns, 3)
        self.assertEqual(result.initial_sent_ns, 3)
        self.assertEqual(result.sent_ns, 12)
        self.assertEqual(result.first_attempt['endpoint'], 'one')

    def test_no_retry_for_cancelled_or_delivered_or_single_address(self):
        for response in (wire.Response(cancelled=True, undelivered=True), wire.Response(status=500),
                         wire.Response(error='TimeoutError')):
            self.assertEqual(len(self.chat(response)[0]), 1)
        self.assertEqual(len(self.chat(wire.Response(undelivered=True), ('one',))[0]), 1)
        calls, _ = self.chat(wire.Response(undelivered=True), address='one')
        self.assertEqual([call.args[0] for call in calls], ['one'])

    def test_orphan_tokens_count_under_same_tag_only_after_completed_send(self):
        ctx = object.__new__(context.InferenceContext)
        ctx.depth = 4
        ctx._get_cluster = Mock(return_value=Mock())
        ctx.oracle.expected.return_value = ({'tokens': [4], 'completion_tokens': 1, 'prompt_tokens': 3}, [])
        ctx.oracle.model_id.return_value = 1
        ctx.faults = []
        evidence = [dict(position=2, token=4, produced_ns=i, model_release=1, lora_release=0)
                    for i in [3, 10]]
        ctx.tokens = Mock(return_value=evidence)
        reply = wire.Response(status=200, tag='same', body={'model': 'm'}, sent_ns=8, ended_ns=15,
                              first_attempt={'sent_ns': 1, 'sent_complete_ns': 2})
        with patch.object(context.wire, 'completion'):
            ctx.verify(reply)
            reply.first_attempt['sent_complete_ns'] = 0
            with self.assertRaisesRegex(context.TestFailure, 'extra sampled'):
                ctx.verify(reply)
            reply.first_attempt['sent_complete_ns'] = 2
            evidence.append(evidence[0])
            with self.assertRaisesRegex(context.TestFailure, 'extra sampled'):
                ctx.verify(reply)


class SeedTests(unittest.TestCase):
    def test_fast_plan_covers_one_native_run_for_each_check(self):
        plan_path = Path(__file__).with_name("package") / "tests" / "tests.yaml"
        plan = evaluate.yaml.safe_load(plan_path.read_text())
        grader = object.__new__(Grader)
        grader.a = SimpleNamespace(quick=False, tests=None)
        cases = []
        for check in plan:
            with self.subTest(check=check["id"]):
                [(index, seed)] = grader.case_seeds(check)
                self.assertEqual(index, 0)
                cases.append(f"{check['id']}:{seed}")
        self.assertCountEqual(cases, evaluate.PROFILE["coverage"]["case_ids"])

    def test_inconclusive_runs_remaining_seeds_and_retains_status(self):
        grader = object.__new__(Grader)
        grader.a = SimpleNamespace(quick=False, tests=None)
        grader.family = 'F2'
        grader.shared = True
        grader.endpoints = {}
        grader.pkg = grader.schema = grader.hidden = grader.constants = None
        grader.grader_cpus = grader.tools_bin = None
        grader.out = Path('.')
        grader.load_entry = Mock(return_value=Mock(side_effect=[context.Inconclusive('missing'), None, None]))
        def fixture(**kwargs):
            return SimpleNamespace(notes={'case_seed': kwargs['seed']})
        with patch('native_grader.f2.context.InferenceContext', fixture):
            row = grader.run_test({'id': 'F2-D4-FLT-003', 'entry': 'test', 'method': 'tokens', 'seeds': 3})
        self.assertEqual(row['status'], 'INCONCLUSIVE')
        self.assertEqual(row['passes'], 2)
        self.assertEqual([note['case_seed'] for note in row['notes']], [1992, 2992, 3992])

    def test_retry_preserves_fault_evidence_without_a_second_vote(self):
        grader = object.__new__(Grader)
        grader.a = SimpleNamespace(quick=False, tests=None)
        grader.shared, grader.endpoints = True, {}
        grader.pkg = grader.schema = grader.hidden = grader.constants = None
        grader.grader_cpus = grader.tools_bin = grader.logf = None
        grader.out = Path('.')
        grader.deploy = Mock()
        first = [{'fault': 'service_stop_unconfirmed'}]

        def observe(ctx):
            if not grader.deploy.called:
                ctx.notes.update(node_events=first, requirement_results={'r': {'status': 'FAIL'}})
                raise context.InfraError('no thread view')

        grader.load_entry = Mock(return_value=observe)

        def fixture(**kwargs):
            return SimpleNamespace(notes={'case_seed': kwargs['seed']})

        with patch('native_grader.f2.context.InferenceContext', fixture), patch('native_grader.run.log'):
            row = grader.run_test({'id': 'F2-D4-FLT-022', 'entry': 'test', 'method': 'tokens'})
        self.assertEqual(row['status'], 'PASS')
        self.assertNotIn('requirements', row)
        scored, = row['notes']
        self.assertEqual(row['interrupted_node_observations'], [
            {'seed': scored['case_seed'], 'attempt': 1, 'error': 'no thread view', 'node_events': first}])

    def test_plan_is_not_proof_of_seed_execution(self):
        profile = {'checks': [{'id': 'c', 'gate': True}], 'coverage': {'case_ids': ['c:1', 'c:2']},
                   'task': 'x', 'profile': 'fixture', 'seeds': [1, 2]}
        with tempfile.TemporaryDirectory() as tmp, patch.object(evaluate, 'PROFILE', profile):
            out = Path(tmp)
            (out/'native').mkdir()
            for seeds, expected in (([1], 2), ([1, 1], 2), ([1, 2], 0)):
                notes = [{'case_identity': f'c:{i}', 'case_seed': i} for i in seeds]
                (out/'native/tests.json').write_text(json.dumps(
                    [{'id': 'c', 'status': 'PASS', 'runs': 2, 'notes': notes}]))
                self.assertEqual(evaluate.report(out), expected)
