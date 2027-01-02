# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A part of the trial that could not be observed costs only the checks that need it."""
import hashlib
import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import jsonschema

import evidence
import grader
from performance import FLOORS
import predicates
import seal_evidence
from synthetic import ORACLE

TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS / 'grading/driver'))
from capture_process import PrefixUnavailable
import facility
import incident
import partition
from ledger import ledger_rows
from load import LoadClient, drain_all
import physical
import probes_run
import topology
from wire import Capture

SEED, PLAN = 82021, 'burst-slow-billing-restart'


def empty_run(**gaps):
    """A run with a sound capture of a platform that got no calls."""
    nodes = [dict(name=name, cpus=2, mem_mb=6144, device_socket=None if name == 'gw' else 's', simaccel_version='0.3',
                  hbm_bytes=25769803776) for name in ('gw', 'n1', 'n2', 'n3', 'n4', 'n5')]
    run = dict(plan=PLAN, seed=SEED, duration_ms=600000, clock_offset_error_ms=0, topology=nodes, capture_begin_ms=0,
               capture_end_ms=700000, gaps=gaps, fault_samples=[], device_steps=[], device_errors=[], retry_after_pairs=[],
               settlement_replays=[], legacy_ledger=[], device_counters=[
                   dict(device=f'n{i}', generated_start=0, generated_end=0, opened_start=0, opened_end=0, log_dropped=0)
                   for i in range(1, 6)])
    run['channel_seals'] = {}
    for name in evidence.CHANNELS:
        run[name] = []
        run['channel_seals'][name] = dict(records=0, dropped=0, sha256=hashlib.sha256(b'[]').hexdigest())
    return run


class ScopeTest(unittest.TestCase):
    def test_private_incident_conditions_are_paired(self):
        def draw(secret, plan=PLAN, seed=SEED):
            with patch.dict(os.environ, ICB_PAIR_SEED=secret):
                key = incident.take_trial_key(plan, seed)
                self.assertNotIn('ICB_PAIR_SEED', os.environ)
            with patch.object(facility, 'OraclePool'):
                system = facility.Facility('.', '.', '.', '.', list(range(12)), list(range(12, 19)), trial_key=key)
            prefixes = {sdk: partition.prefix_length(system.trial_key, sdk) for sdk in partition.PLAN['sdks']}
            self.assertTrue(all(128 <= value <= 256 for value in prefixes.values()))
            return system.salt, prefixes
        a = draw('ab'*32)
        self.assertEqual(a, draw('ab'*32))
        self.assertNotEqual(a[0], draw('cd'*32)[0])
        self.assertNotEqual(a[1], draw('cd'*32)[1])
        self.assertNotEqual(a[0], draw('ab'*32, seed=1)[0])
        self.assertNotEqual(a[0], draw('ab'*32, plan='other')[0])
        with self.assertRaises(ValueError):
            draw('malformed')
        with patch.object(partition.secrets, 'randbelow', return_value=128) as random_draw:
            self.assertEqual(partition.prefix_length(None, 'python'), 256)
            random_draw.assert_called_once_with(129)

    def test_missing_parts_are_named_and_the_rest_is_still_judged(self):
        gaps = evidence.validate(empty_run(**{'engine-continuation': 'TimeoutError'}))
        self.assertEqual(set(gaps), {'engine-continuation', 'incident', 'slowdown', 'billing-kill'})
        with patch.dict(predicates.PREDICATES, {name: lambda view: {'seen': 1} for name in predicates.PREDICATES}):
            passed = {name for name in predicates.PREDICATES if predicates.judge(name, None, gaps)[0] == 'PASS'}
            self.assertEqual(passed, {'S2-REG-001', 'S2-KEY-001', 'S2-SET-001', 'S2-MIG-001', 'S2-LIM-001', 'S2-FENCE-001',
                                      'S2-ISO-001', 'S2-DIAG-001'})
            status, detail = predicates.judge('S2-RES-001', None, gaps)
        self.assertEqual((status, detail), ('INCONCLUSIVE', 'not observed: engine-continuation: TimeoutError'))

    def test_every_need_is_a_part_that_the_collector_can_report(self):
        parts = {'incident', 'slowdown', 'billing-kill', 'selftest', 'status-and-down', *probes_run.PHASES}
        self.assertEqual(predicates.NEEDS.keys(), predicates.PREDICATES.keys())
        self.assertLessEqual({part for needs in predicates.NEEDS.values() for part in needs}, parts)

    def test_the_plan_names_the_subtrials_in_their_order(self):
        self.assertEqual(evidence.PLAN_DOCUMENT['mandatory_subtrials'], list(probes_run.PHASES))

    def test_a_broken_channel_stays_a_defect_of_all(self):
        run = empty_run()
        run['channel_seals']['wire']['dropped'] = 1
        with self.assertRaisesRegex(evidence.Missing, 'dropped records'):
            evidence.validate(run)
        with self.assertRaisesRegex(evidence.Missing, 'device audit of n1'):
            evidence.validate(empty_run(all='device audit of n1'))

    def test_unexpected_exceptions_stay_in_their_check(self):
        for error, status in ((AssertionError('wrong'), 'FAIL'), (AttributeError('x'), 'INCONCLUSIVE'),
                              (StopIteration(), 'INCONCLUSIVE')):
            def predicate(view, error=error):
                raise error
            with patch.dict(predicates.PREDICATES, {'S2-LIM-001': predicate}):
                self.assertEqual(predicates.judge('S2-LIM-001', None, {})[0], status)

    def test_failed_deployment_fails_the_deployment_check(self):
        records = {}
        with patch.object(evidence, 'load', return_value=({}, 'deploy.sh up exited 1')):
            grader.topology_checks(SimpleNamespace(topology_evidence=None, evidence_key_file=None), 'a', lambda name, status, detail:
                                   records.update({name: (status, detail)}), lambda: None)
        self.assertEqual({name for name, row in records.items() if row[0] == 'FAIL'}, {'S2-REG-001'})
        self.assertTrue(all('exited 1' in row[1][0]['detail'] for name, row in records.items() if name != 'S2-DIAG-001'))

    def test_capture_error_belongs_to_the_part_that_was_running(self):
        summary = {'expired-backlog': {'started_ms': 610000}, 'quota-retry': {'started_ms': 640000}}
        self.assertEqual([topology.phase_at(at, summary) for at in (-5, 500000, 620000, 900000)],
                         ['incident', 'incident', 'expired-backlog', 'quota-retry'])

    def test_a_failed_subtrial_keeps_its_calls_and_the_later_subtrials_run(self):
        def quota(facility, capture, out, seed, origin_ns, clock, cpus, record):
            out.mkdir()
            record([{'id': 'one'}], {})
            raise PrefixUnavailable('0/20')

        def overload(*_):
            return iter([{'id': 'two', 'case': 'overload'}])

        def calls(rows, *_):
            return [{'id': row['id']} for row in rows]

        with tempfile.TemporaryDirectory() as directory, patch.object(probes_run, 'diagnostic_calls', calls), \
                patch.object(probes_run.limiter, 'execute_quota', quota), \
                patch.object(probes_run.limiter, 'overload_rows', overload), \
                patch.object(probes_run, 'run_sdk_probes', return_value={}):
            args = SimpleNamespace(out=Path(directory), seed=SEED, client_cpus=[], phases=('quota-retry', 'overload-retry'))
            summary, retries = probes_run.run_phases(None, SimpleNamespace(await_idle=lambda timeout: True), args, 0, None)
            self.assertEqual(summary['quota-retry']['collection_error'], 'PrefixUnavailable: 0/20')
            self.assertNotIn('collection_error', summary['overload-retry'])
            self.assertEqual(retries, {'overload-retry': ['two']})
            for phase, name in (('quota-retry', 'one'), ('overload-retry', 'two')):
                self.assertEqual(json.loads((Path(directory) / phase / 'logical-calls.json').read_text()), [{'id': name}])


class RoundTripTest(unittest.TestCase):
    """From the files of the collector over the signature to the verdicts, with failed subtrials."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.out = Path(temporary.name)

    def judge(self, payload):
        topology.dump(self.out / 'raw.json', payload)
        (self.out / 'key').write_bytes(bytes(range(32)))
        argv = ['seal_evidence.py', '--raw', str(self.out / 'raw.json'), '--key-file', str(self.out / 'key'),
                '--out', str(self.out / 'signed.json')]
        with patch('sys.argv', argv):
            seal_evidence.main()
        records = {}
        args = SimpleNamespace(topology_evidence=self.out / 'signed.json', evidence_key_file=self.out / 'key')
        grader.topology_checks(args, 'a' * 64, lambda name, status, rows: records.update({name: (status, rows[0]['detail'])}),
                               lambda: None)
        return records

    def test_failed_subtrials(self):
        nodes, info, devices = [], {}, {}
        for index, name in enumerate(('gw', 'n1', 'n2', 'n3', 'n4', 'n5')):
            nodes.append(dict(name=name, devices=[dict(socket='/s')] if index else []))
            info[name] = dict(kernel_cgroup=(f'{2 * index}-{2 * index + 1}', str(6144 << 20)))
            if index:
                devices[name] = dict(sequences=[], steps=[], native_errors=[], counters=dict(
                    device=name, generated_start=5, generated_end=5, opened_start=1, opened_end=1, log_dropped=0))
                facility.write(self.out / f'{name}-device-info.json', dict(
                    interface_version=dict(major=0, minor=3), core_semantics='simaccel-core/v0', hbm_bytes=str(24 << 30)))
        services = {name: ['h:1'] for name in facility.ENDPOINTS}
        platform = SimpleNamespace(
            nodes=nodes, info=info, devices=devices,
            deployment=dict(start_ns=0, ready_ns=10**9, exit_code=0, endpoints={'services': services}, unreachable=[],
                            selftest_exit_code=0, selftest_xml='<a><testcase/></a>', status_output='{"ready": true, "services": [1]}',
                            running_after_down=[]))
        (self.out / 'incident-calls.jsonl').touch()
        (self.out / 'settlement-wire.jsonl').write_text(json.dumps(dict(
            method='POST', path='/internal/usage', request_body='{"tenant":"a","key":"b"}',
            sent_ms=3, ended_ms=7, status=0, refused=True)) + '\n')
        (self.out / 'incident-wire.jsonl').write_text(json.dumps(dict(
            id='w', logical_id='', parent=None, layer='sdk', node='gw', tag=None, method='GET', path='/', sent_ms=1, ended_ms=2,
            headers={}, request_body='', status=200, response_headers={}, body_b64='', chunks=[])) + '\n')
        phases = {}
        for index, phase in enumerate(topology.FULL_PHASES):
            (self.out / 'subtrials' / phase).mkdir(parents=True)
            (self.out / 'subtrials' / phase / 'logical-calls.json').write_text('[]')
            phases[phase] = dict(started_ms=600000 + index)
        facility.write(self.out / 'legacy-ledger.json', [dict(
            tenant='legacy-python', key='job-0', request_id='r', model='sim-7b-v1', admitted_ms=1, prompt_tokens=2, completion_tokens=3)])
        phases['engine-continuation']['collection_error'] = 'TimeoutError: x'
        wire = dict(records=2, dropped=1, errors=[dict(at_ms=600000.5, detail='lost')])
        run = topology.from_capture(platform, self.out, SEED, PLAN, 10**9, 0, 700000, 0.1, 1.0, 600000, [], [], wire, devices,
                                    phases, {}, {'incident': 'RuntimeError: y'})
        self.assertTrue(run['settlement_attempts'][0]['refused'])
        self.assertEqual(run['channel_seals']['settlement_attempts']['records'], 1)
        records = self.judge(topology.payload('a' * 64, [run]))
        self.assertEqual(records['S2-RES-001'], ('INCONCLUSIVE', 'not observed: engine-continuation: TimeoutError: x'))
        self.assertIn('expired-backlog: lost', records['S2-DL-001'][1])
        # Observed parts reach their own predicate, which here misses its calls.
        for name in ('S2-REG-001', 'S2-KEY-001', 'S2-SET-001', 'S2-MIG-001', 'S2-LIM-001', 'S2-FENCE-001', 'S2-ISO-001'):
            self.assertNotIn('not observed', records[name][1])
            self.assertNotIn('capture', records[name][1])

    def test_failed_deployment(self):
        records = self.judge(topology.payload('a' * 64, [], deployment_failure='exit 1'))
        self.assertEqual(records['S2-REG-001'], ('FAIL', 'platform not deployed: exit 1'))
        self.assertEqual(records['S2-GW-001'][0], 'INCONCLUSIVE')


class DeviceAuditTest(unittest.TestCase):
    def test_a_watched_sample_leaves_the_token_count_alone(self):
        events = [dict(incarnation=1, epoch=5, seq=7, produced_ns=2000 + i, model_release=9, token=40 + i, step_id=i,
                       position=3 + i) for i in range(2)]
        device = Mock(node='n1', _events={'watched': events}, entries=[(1, (i, 7, 3 + i, 1, 0)) for i in range(2)],
                      sequences={(1, 5, 7): dict(tag='watched', closed=None, seed=1, temp_bits=0, top_p_bits=0)},
                      steps={(1, i): (i, 5, 1900, 0, 2000 + i) for i in range(2)})
        device.rpc.return_value = {'records_dropped_total': 0}
        with patch.object(physical, 'sequence_releases', return_value={(1, 5, 7): (1500, 9, 0)}), \
                patch.object(physical, 'normalized_step', return_value={}):
            audit = physical.normalize(device, {9: ('r1', None)}, 1000, (10, 4, 500), (12, 5, 3000), position_tags=['watched'])
            self.assertEqual([token['pos_last'] for token in audit['sequences'][0]['tokens']], [3, 4])
            with self.assertRaisesRegex(ValueError, 'native counters disagree'):
                physical.normalize(device, {9: ('r1', None)}, 1000, (10, 4, 500), (13, 5, 3000), position_tags=['watched'])


class NormalizeTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.out = Path(temporary.name)
        (self.out / 'native').mkdir()
        self.trial = self.out / 'trials' / f'{SEED}-{PLAN}'
        (self.trial / 'evidence').mkdir(parents=True)
        self.profile = json.loads((TESTS / 'profile.json').read_text())
        self.rows = {}
        for row in self.profile['checks']:
            plan = {} if row['id'].startswith('S2-SDK-') else {'plan': PLAN}
            detail = {'log': 'build.log'} if row['id'] == 'S2-BLD-001' else [dict(seed=SEED, status='PASS', detail={}, **plan)]
            self.rows[row['id']] = dict(row, status='PASS', detail=detail)
        self.rows['S2-DIAG-001'].update(status='INCONCLUSIVE', detail='not collected')
        for name, text in (('execution.log', 'log\n'), ('status-yaml.json', '[]'), ('remaining-containers', ''),
                           ('remaining-networks', '')):
            (self.out / name).write_text(text)
        (self.trial / 'exit').write_text('0\n')
        (self.trial / 'evidence/topology-raw.json').write_text('{}')
        (self.trial / 'topology-raw.sha256').write_text(hashlib.sha256(b'{}').hexdigest() + '  raw')
        (self.trial / 'evidence/incident-facts.json').write_text(json.dumps(dict(
            seed=SEED, plan=PLAN, source_sha256='a', fault_samples=[1], gaps={}, clock_offset_error_ms=0,
            wire_capture={'records': 5, 'errors': [], 'dropped': 0})))

    def normalize(self, code, mode="submission"):
        (self.out / 'native/result.json').write_text(json.dumps(dict(source_sha256='a', checks=list(self.rows.values()))))
        rc = subprocess.run([sys.executable, '-B', TESTS / 'normalize.py', TESTS / 'profile.json', self.out,
                             mode]).returncode
        self.assertEqual(rc, code)
        result = json.loads((self.out / 'result.json').read_text())
        self.assertEqual([row['id'] for row in result['checks']], [row['id'] for row in self.profile['checks']])
        self.assertTrue(all(row['detail'] for row in result['checks']))
        return result, {row['id']: row['status'] for row in result['checks']}

    def test_only_a_confirmed_reference_can_report_no_burst_rejections(self):
        metric = 'rejected_p99_ms'
        row = self.rows['S2-GP-001']['detail'][0]
        good = dict(accepted=4320, rejected=0, rejected_p99_ms=None)
        row['detail'] = good
        self.assertNotIn('performance_exemptions', self.normalize(0)[0])
        report, _ = self.normalize(0, 'reference')
        self.assertNotIn(metric, report['performance_metrics'])
        self.assertTrue(report['performance_exemptions'][metric])
        for detail in ({}, dict(accepted=4320, rejected=0), dict(good, rejected=False),
                       dict(good, accepted=4319), dict(good, rejected=1, accepted=4319)):
            row['detail'] = detail
            self.assertNotIn('performance_exemptions', self.normalize(0, 'reference')[0])
        row['detail'] = dict(good, accepted=4319, rejected=1, rejected_p99_ms=0)
        report, _ = self.normalize(0, 'reference')
        self.assertEqual(report['performance_metrics'][metric], FLOORS[metric])
        self.assertNotIn('performance_exemptions', report)
        row['detail'] = good
        path = self.trial / 'evidence/incident-facts.json'
        facts = json.loads(path.read_text())
        facts['wire_capture']['dropped'] = 1
        path.write_text(json.dumps(facts))
        self.assertNotIn('performance_exemptions', self.normalize(0, 'reference')[0])
        path.unlink()
        self.assertNotIn('performance_exemptions', self.normalize(0, 'reference')[0])
        (self.trial / 'evidence/topology-raw.json').write_text('{ }')
        self.assertNotIn('performance_exemptions', self.normalize(2, 'reference')[0])

    def test_diagnostics_and_teardown_do_not_touch_the_verdicts(self):
        (self.out / 'remaining-networks').write_text('left over')
        result, status = self.normalize(0)
        self.assertEqual((result['status'], result['complete'], result['score_valid'], result['success']),
                         ('PASS', True, True, True))
        self.assertEqual(status['S2-DIAG-001'], 'INCONCLUSIVE')

    def test_one_doubtful_row_costs_one_check(self):
        self.rows['S2-LIM-001']['detail'] = []
        self.rows['S2-GP-001']['detail'][0]['status'] = 'FAIL'
        self.rows['S2-REC-001'].update(status='BLOCKED', detail='x')
        del self.rows['S2-GW-002']
        result, status = self.normalize(2)
        self.assertEqual({name for name, value in status.items() if value != 'PASS'},
                         {'S2-LIM-001', 'S2-GP-001', 'S2-REC-001', 'S2-GW-002', 'S2-DIAG-001'})
        self.assertEqual((result['score_valid'], result['success']), (False, None))

    def test_a_capture_of_something_else_costs_the_topology_checks(self):
        (self.trial / 'evidence/topology-raw.json').write_text('{ }')
        _, status = self.normalize(2)
        self.assertEqual({name for name, value in status.items() if value == 'PASS'},
                         {'S2-BLD-001', *(f'S2-SDK-00{i}' for i in range(1, 6))})

    def test_failures_and_status_yaml(self):
        (self.out / 'status-yaml.json').write_text('["REQ-S2-OPS-001: 0 claims"]')
        result, status = self.normalize(1)
        self.assertEqual((status['S2-BLD-001'], status['S2-REG-001'], result['success']), ('FAIL', 'PASS', False))
        (self.out / 'status-yaml.json').unlink()
        self.assertEqual(self.normalize(2)[1]['S2-BLD-001'], 'INCONCLUSIVE')


class CollectorTest(unittest.TestCase):
    def test_schedules_are_in_order_and_use_known_tenants(self):
        known = {'bench', 'acme', *(tenant['id'] for tenant in probes_run.extra_tenants(probes_run.PHASES))}
        for name, rows in (
                ('quota', probes_run.limiter.quota_rows(SEED, 0)),
                ('shared keys', probes_run.shared_keys.shared_rows(SEED, b'key', ORACLE, 0)),
                ('outage', probes_run.outage.unit_rows(SEED, 'first', 0)),
                ('isolation', probes_run.cutoff.round_rows(SEED, b'key', ORACLE, 'outbound', 0)),
                ('upgrade', probes_run.legacy.Predecessor(b'key', ORACLE).live_rows('billing-replay-and-restart', 0))):
            with self.subTest(name):
                rows = list(rows)
                times = [row['at_ms'] for row in rows]
                self.assertEqual(times, sorted(times))
                self.assertEqual(len({row['id'] for row in rows}), len(rows))
                self.assertLessEqual({row['tenant'] for row in rows}, known)

    def test_a_partition_cuts_the_chosen_direction(self):
        commands = []

        def shell(*command, **_):
            commands.append(command)
            outputs = {'inspect': b'42', '-L': b'Chain\nnum pkts bytes target\n1 5 300 DROP all\n'}
            return SimpleNamespace(stdout=next((text for word, text in outputs.items() if word in command), b''))

        platform = SimpleNamespace(name='t', gateway='127.0.0.1',
                                   agent=lambda *_, **__: dict(state='running', pid=7, started_at_ms=5))
        with tempfile.TemporaryDirectory() as directory, patch.object(partition, 'shell', shell):
            fault = partition.isolate(platform, dict(name='n1', address='127.0.0.1'), Path(directory), 0,
                                      direction='outbound', duration_ms=1)
        self.assertEqual((fault['direction'], fault['ingress_drops'], fault['egress_drops']), ('outbound', 0, 5))
        for action in ('-I', '-D'):
            self.assertEqual([command[command.index(action) + 1] for command in commands if 'iptables' in command and action in command],
                             ['OUTPUT'])

    def test_ledger_export_rows(self):
        row = dict(unit_id='1', tenant='a', key='k', model='m', admitted_ms=5, requests=1, prompt_tokens=2, completion_tokens=3)
        self.assertEqual(ledger_rows(json.dumps(row).encode() + b'\n'), [row])
        for bad in (dict(row, extra=1), dict(row, requests='1'), dict(row, prompt_tokens=-1), [], dict(row, requests=True),
                    dict(row, key='\ud800')):
            with self.assertRaises(ValueError):
                ledger_rows(json.dumps(bad).encode())

    def test_endpoints_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'endpoints.json'
            services = {name: ['10.0.0.1:80'] for name in facility.ENDPOINTS}
            path.write_text(json.dumps({'services': services}))
            self.assertEqual(facility.read_endpoints(path)['services'], services)
            for bad in ('', '[]', '{"services": {}}', json.dumps({'services': dict(services, llm=['no port'])}),
                        json.dumps({'services': dict(services, llm=[])}),
                        json.dumps({'services': services, 'note': '\ud800'}), json.dumps({'services': services, 'note': float('nan')})):
                path.write_text(bad)
                with self.assertRaises(facility.DeploymentFailed):
                    facility.read_endpoints(path)

    def test_device_error_with_a_tag_matches_the_schema(self):
        device = SimpleNamespace(node='n1', sequences={})
        with tempfile.NamedTemporaryFile('w') as audit:
            for reason in ({'reason': 7, 'reason_name': 'HBM'}, {}):
                audit.write(json.dumps(dict(kind='rpc-error', at_ns=2000000, tags=['s2:x'], code=8, **reason)) + '\n')
            audit.flush()
            errors = physical.native_observations(device, Path(audit.name), 0, 0)[1]
        schema = json.loads((TESTS / 'grading/evidence.schema.json').read_text())['$defs']['device_error']
        for error in errors:
            jsonschema.validate(error, schema)
        self.assertEqual([error['reason'] for error in errors], [7, 0])

    def test_capture_survives_unused_connections_and_late_dispatches(self):
        with tempfile.TemporaryDirectory() as directory:
            capture = Capture(SimpleNamespace(gateway='127.0.0.1'), time.monotonic_ns(), Path(directory), journal=True)
            capture.epoch_offset_ns = time.time_ns() - time.monotonic_ns()
            closed = False
            try:
                port = capture.proxy('backend', 'n1', '127.0.0.1:1')
                unused = http.client.HTTPConnection('127.0.0.1', port, timeout=3)
                unused.connect()
                time.sleep(.2)
                capture.await_idle(2)
                # The SDK edge of this call has already ended.
                capture.latest_edge['one'] = 'edge'
                for name in ('one', 'stranger'):
                    late = http.client.HTTPConnection('127.0.0.1', port, timeout=3)
                    late.request('POST', '/generate', b'{}', {'X-IDD-Request-Id': name})
                    with self.assertRaises((OSError, http.client.HTTPException)):
                        late.getresponse()
                    late.close()
                capture.await_idle(3)
                began = time.monotonic()
                capture.close()
                closed = True
                self.assertLess(time.monotonic() - began, 5)
                unused.close()
            finally:
                if not closed:
                    capture.close()
            self.assertEqual(capture.errors, [])
            rows = [json.loads(line) for line in (Path(directory) / 'incident-wire.jsonl').read_text().splitlines()]
            self.assertEqual({row['logical_id']: row['parent'] for row in rows}, {'one': 'edge', 'stranger': None})
            schema = json.loads((TESTS / 'grading/evidence.schema.json').read_text())
            for row in rows:
                jsonschema.validate(row, {**schema, '$ref': '#/$defs/wire', 'type': 'object', 'required': [], 'properties': {},
                                          'additionalProperties': True})


ADAPTER = '''
import json, sys
for line in sys.stdin:
    command = json.loads(line)
    if command["cmd"] == "connect":
        print(json.dumps({"result": "connected"}), flush=True)
    elif command["cmd"] == "submit" and command["id"] != "lost":
        print(json.dumps({"id": command["id"], "sdk_result": {"result": "ok"}}), flush=True)
    elif command["cmd"] == "submit":
        sys.exit(1)
'''


class AdapterTest(unittest.TestCase):
    def test_a_crashed_adapter_leaves_unsuccessful_calls(self):
        with tempfile.TemporaryDirectory() as directory:
            failures = []
            client = LoadClient(SimpleNamespace(name='t', app=Path(directory), sdk_image='x', adapter_failures=failures),
                                'c', 'python', Path(directory), cpus=[0])
            client.adapter_argv = [sys.executable, '-c', ADAPTER]
            with patch.object(client, 'restrict_egress'), patch('load.subprocess.run'):
                try:
                    client.connect({})
                    client.submit('first', {}, 0)
                    client.wait('first', 5)
                    client.submit('lost', {}, 0)
                    client.process.wait(5)
                    client.submit('after', {}, 0)
                    results = drain_all({'c': client}, 5)
                finally:
                    client.__exit__()
        self.assertEqual({name: row['sdk_result']['result'] for name, row in results.items()},
                         {'first': 'ok', 'lost': 'no_result', 'after': 'no_result'})
        self.assertTrue(results['lost']['submitted'])
        self.assertFalse(results['after']['submitted'])
        self.assertEqual(len(failures), 1)
        for row in results.values():
            self.assertLessEqual(row['submitted_ns'], row['received_ns'])


if __name__ == '__main__':
    unittest.main()
