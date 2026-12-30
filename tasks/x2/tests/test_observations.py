# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regression fixtures for the Docker adapter and the trusted proxy."""
import base64
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
TASK = HERE.parent
sys.path.insert(0, str(HERE / "grading"))

from blobstore import ObjectStore
from cluster import Cluster, roles
from common import NS, Incomplete, InfraError, Violation
from evidence import Evidence
import faults
import load
import operations
from quality import frozen_devices
from recording import Recorder, ref
import stateful
from stateful import verified_deletion_failure
from telemetry import Collector, alerts
from world import workload


class Observations(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()

    def retry_trace(self, drops, *, retries=3, peer="live"):
        recorder = Recorder.__new__(Recorder)
        recorder.credentials = {"tenants": {"beta": "test"}}
        recorder.seed, recorder.lock, recorder.pending = 5, threading.Lock(), {}
        recorder.http, recorder.ops = SimpleNamespace(server_port=0), Mock()
        trace = []

        def send(method, path, payload, headers):
            attempt = headers.pop("X-Evaluator-Exchange")
            context, done = recorder.pending[attempt]
            trace.append((context["meta"]["endpoint"], context["fault"], payload, headers))
            done.set()
            if len(trace) <= drops:
                raise ConnectionResetError

        client = Mock()
        client.request.side_effect = send
        client.getresponse.return_value = SimpleNamespace(status=201, getheaders=lambda: [], read=lambda: b"{}")
        with patch("recording.HTTPConnection", return_value=client), patch("recording.time.sleep"):
            status, _, _ = recorder.request(
                "ingest", "billing:load", "beta", "PUT", "/doc", b"payload", endpoint="original",
                key="bill-18", rid="request-fixture", fault="proxy_reset_before_forward",
                retries=retries, final_retry_endpoint=peer)
        self.assertEqual(status, 201 if drops <= retries else None)
        recorder.ops.write.assert_called_once()
        op = recorder.ops.write.call_args.args[0]
        self.assertEqual(len(op["attempts"]), len(trace))
        self.assertEqual(len(set(op["attempts"])), len(trace))
        return trace

    def test_billing_write_last_retry_preserves_request_identity(self):
        trace = self.retry_trace(3)
        self.assertEqual([x[0] for x in trace], ["original"] * 3 + ["live"])
        self.assertEqual([x[1] for x in trace], ["proxy_reset_before_forward", None, None, None])
        self.assertTrue(all(x[2:] == trace[0][2:] for x in trace))
        self.assertEqual(trace[0][2], b"payload")
        self.assertEqual(trace[0][3]["Idempotency-Key"], "bill-18")
        self.assertEqual(trace[0][3]["X-Quarry-Request-Id"], "request-fixture")
        self.assertIn("X-Quarry-Deadline-Ms", trace[0][3])

    def test_billing_write_failover_does_not_add_attempts_or_change_other_requests(self):
        self.assertEqual([x[0] for x in self.retry_trace(0, retries=0)], ["original"])
        self.assertEqual([x[0] for x in self.retry_trace(1)], ["original"] * 2)
        self.assertEqual([x[0] for x in self.retry_trace(4)], ["original"] * 3 + ["live"])
        self.assertEqual([x[0] for x in self.retry_trace(4, peer=None)], ["original"] * 4)

    def test_load_coverage_counts_each_operation_only_once(self):
        from performance import load_coverage
        def op(*spans, purpose="load"):
            return SimpleNamespace(purpose=purpose, attempts=[SimpleNamespace(start=a, end=b) for a, b in spans])
        rows = [op((0, 5), (8, 12), (20, 24)), op((12, 20)), op((8, 8)), op((4, 9)),
                op((11, 25), purpose="other"), op()]
        case = SimpleNamespace(ops=dict(enumerate(rows)), attempts=lambda row: row.attempts)
        windows = [(8, 12), (20, 25)]
        self.assertEqual(load_coverage(case, {"load"}, windows),
                         {"operations": 5, "overlapping": 2, "retries": 2,
                          "unobserved": 1, "windows_ns": windows})

    def test_selftest_inputs_and_exit(self):
        fixture = Mock(control=self.root, path=self.root, endpoints={"gateway":["gw:7070"]},
                       credentials=dict(tenants={"alpha":"a"}, health="h", operator="o", internal="secret"))
        fixture.command.return_value.returncode = 0
        _, code, xml = operations.run_selftest(fixture, self.root)
        credentials = json.loads((self.root / "selftest/credentials.json").read_text())
        self.assertEqual(credentials, dict(tenants={"alpha":"a"}, health="h", operator="o"))
        with self.assertRaises(Violation):
            operations.check_selftest(code, xml)
        xml.write_text("<testsuite>" + "<testcase/>"*20 + "</testsuite>")
        self.assertEqual(operations.check_selftest(code, xml), 20)
        with self.assertRaises(Violation):
            operations.check_selftest(1, xml)
        for data in ("<bad", "<testsuite>" + "<testcase/>"*20 + "<skipped/></testsuite>"):
            xml.write_text(data)
            with self.assertRaises(Violation):
                operations.check_selftest(0, xml)

    def test_invalid_configuration_uses_bash(self):
        fixture = Mock(control=self.root)
        script = self.root / "deploy.sh"
        script.write_text("""#!/usr/bin/env bash
set -euo pipefail
[[ $1 == up && $2 == --inventory ]]
echo '{"error":{"code":"CONFIG_INVALID","message":"max_byte"}}'
exit 3
""")
        def command(*args, **kw):
            return subprocess.run(args[args.index(operations.BUILDER)+1:], cwd=self.root, capture_output=True, **kw)
        fixture.command = command
        config = {"chunk":{"max_bytes":768}}
        self.assertEqual(operations.probe_invalid_config(fixture,self.root,config)[0], 3)
        self.assertEqual(json.loads((self.root/"invalid.json").read_text())["config"]["chunk"], {"max_byte":768})
        self.assertEqual(config["chunk"], {"max_bytes":768})
        with self.assertRaises(Violation):
            operations.check_config_error(SimpleNamespace(returncode=3, stdout=b"CONFIG_INVALID"))
        with self.assertRaises(Incomplete):
            operations.check_config_error(SimpleNamespace(returncode=125, stdout=b""))

    @patch("cluster.time.sleep")
    @patch("cluster.HTTPConnection")
    def test_ready_receipts(self, connection, sleep):
        fixture = Mock(credentials={"health":"secret"})
        fixture.names = {"gateway-0":"container"}
        fixture.address.return_value = "host:7070"
        state = dict(Running=True, ExitCode=0, OOMKilled=False)
        fixture.inspect.return_value = {"State":state}
        http = connection.return_value
        response = http.getresponse.return_value.__enter__.return_value
        response.status = 503
        with patch("cluster.time.monotonic", side_effect=[0,31]):
            with self.assertRaisesRegex(Incomplete, "watchdog.*503"):
                Cluster.ready(fixture)
        self.assertNotIn("secret", str(fixture.lifecycle.write.call_args))
        state.update(Running=False, ExitCode=137, OOMKilled=True)
        http.request.side_effect = ConnectionRefusedError()
        with self.assertRaisesRegex(Incomplete, "exited.*ConnectionRefusedError.*137.*True"):
            Cluster.ready(fixture)
        http.request.side_effect = None
        response.status = 200
        Cluster.ready(fixture)
        self.assertEqual(fixture.lifecycle.write.call_args.args[0]["status"], 200)

    def test_usage_marker_deadline(self):
        old, new = {"ingest_bytes":"1"}, {"ingest_bytes":"2"}
        self.assertEqual(load.marker_visibility([(9,old),(10.001,new)],2), (10.001,new))
        with self.assertRaises(Violation):
            load.marker_visibility([(9,new),(10,old)],2)
        with self.assertRaises(Incomplete):
            load.marker_visibility([(9,old)],2)

    def test_snapshot_survives_late_export_but_rejects_tampering(self):
        collector = Collector("127.0.0.1", self.root)
        self.addCleanup(collector.stop)
        span = dict(traceId="abc",spanId="s",name="apply",startTimeUnixNano=1,endTimeUnixNano=2)
        payload = json.dumps(dict(resourceSpans=[dict(scopeSpans=[dict(spans=[span])])])).encode()
        self.assertEqual(collector.record(payload,"application/json",1), 200)
        frozen = [ref(p,self.root) for p in collector.snapshot()]
        self.assertEqual(collector.record(payload,"application/json",2), 200)
        def evidence():
            return Evidence(self.root,dict(format="x2-evidence-v1",environment={}),None,None,None,None)
        for item in frozen:
            self.assertEqual([r["received_ns"] for r in evidence().jsonl(item)], [1])
            (self.root/item["path"]).write_text("tampered")
            with self.assertRaises(InfraError):
                list(evidence().jsonl(item))

    @patch("telemetry.time.sleep")
    def test_lag_fault_does_not_assume_reference_sharding(self, sleep):
        work = Mock(config={"index":{"shards":4}})
        cluster = work.cluster
        cluster.names = {f"shard-{i}-0":f"s{i}" for i in range(4)}
        cluster.inspect.return_value = {"NetworkSettings":{"Networks":{}}}
        work.ok.side_effect = [{"alerts":[]},{"alerts":[{"name":"QuarryShardDegraded","state":"firing"}]},
                               {"alerts":[]},{"alerts":[{"name":"QuarryFreshnessLagHigh","state":"firing"}]},
                               {"alerts":[]}]
        work.put.return_value = (201,{},b"{}")
        self.assertIn("alert_fire_s", alerts(work))
        self.assertEqual([c.args[-1] for c in cluster.dc.call_args_list if c.args[1] == "disconnect"],
                         ["s0","s0","s1","s2","s3"])
        work.ok.side_effect = [{"alerts":[]},{"alerts":[{"name":"QuarryShardDegraded","state":"firing"}]},
                              {"alerts":[]}]
        work.put.return_value = (503,{},b"")
        with self.assertRaisesRegex(Incomplete, "not acknowledged"):
            alerts(work)


def reply(status, body=None, **headers):
    return status, headers, json.dumps(body).encode() if body is not None else b""


class Requirements(unittest.TestCase):
    """Each assertion accepts the documented behavior and rejects a violation of it."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()

    def worker_loss(self, *rows):
        """Rows of (seconds after the fault, status, partial, recall), repeated to 100 operations."""
        rows = [rows[i % len(rows)] for i in range(100)] if len(rows) < 100 else rows
        ops = {str(i):SimpleNamespace(id=str(i), purpose="fault", kind="retrieve") for i in range(len(rows))}
        exchanges = {str(i):SimpleNamespace(ok=row[1] == 200, complete=True) for i,row in enumerate(rows)}
        case = SimpleNamespace(ops=ops, attempts=lambda op:[exchanges[op.id]])
        analyses = [SimpleNamespace(x=SimpleNamespace(id=str(i), start=int(at*NS)), violations=[], partial=partial, recall=recall)
                    for i,(at,status,partial,recall) in enumerate(rows) if status == 200]
        return faults.check_worker_loss(case, analyses, "fault", 0)

    def test_worker_loss_allows_ten_seconds_and_a_mean(self):
        good = (11, 200, False, 1)
        self.worker_loss((1, 200, True, None), (2, 200, False, .9), good, good)
        self.worker_loss(*[good]*99, (1, 503, False, None))
        for bad in ([(11, 200, True, None), good], [(1, 200, False, .9), (11, 200, False, .9)],
                    [good]*98 + [(1, 503, False, None)]*2):
            with self.assertRaises(Violation):
                self.worker_loss(*bad)

    def topology(self):
        plan = {spec[0]:spec for spec in roles()}
        shards = [dict(shard=i, replicas=[dict(pod=f"shard-{i}-{j}", worker=plan[f"shard-{i}-{j}"][2], state="serving")
                                          for j in range(2)]) for i in range(4)]
        return plan, dict(shards=shards, appliers=[dict(pod="ingest", worker="w3")])

    def test_topology_report(self):
        plan, report = self.topology()
        self.assertEqual(set(faults.check_report(report, plan).values()), {"serving"})
        for change in (lambda r:r["appliers"].clear(), lambda r:r["appliers"][0].update(worker="w1"),
                       lambda r:r["appliers"][0].update(pod="indexer-0"), lambda r:r["shards"].pop(),
                       lambda r:r["shards"][0]["replicas"][0].update(worker="w6"),
                       lambda r:r["shards"][0]["replicas"][0].update(state="ok")):
            _, broken = self.topology()
            change(broken)
            with self.assertRaises(Violation):
                faults.check_report(broken, plan)

    @patch("faults.time")
    def test_topology_follows_an_isolation(self, clock):
        now = [0]
        clock.monotonic.side_effect = lambda:now[0]
        clock.sleep.side_effect = lambda seconds:now.__setitem__(0, now[0]+seconds)
        plan, report = self.topology()
        def admin(*_):
            state = "down" if now[0] >= self.detected else "serving"
            report["shards"][0]["replicas"][0]["state"] = state
            return report
        work = Mock(cluster=SimpleNamespace(plan=plan), admin=admin, ok=lambda value,_:value)
        self.detected = 5
        self.assertEqual(faults.follow_topology(work, ["shard-0-0"]), 5)
        now[0], self.detected = 0, 1000
        with self.assertRaisesRegex(Violation, "30 s after the change"):
            faults.follow_topology(work, ["shard-0-0"])

    def test_deploy_commands_without_a_cluster(self):
        config = json.loads((HERE/"grading/plan.json").read_text())["config"]
        source = self.root / "source"
        for part in ("environment/app/deploy.sh", "solution/app/deploy.sh", "claims success"):
            subprocess.run(["rm","-rf",source],check=True)
            source.mkdir()
            if part == "claims success":
                (source/"deploy.sh").write_text('echo "{}"; touch "/${4#/}" 2>/dev/null || true\n')
            else:
                root = TASK / part.removesuffix("deploy.sh")
                (source/"deploy.sh").write_bytes((root/"deploy.sh").read_bytes())
                (source/"platform").symlink_to(TASK/"solution/app/platform")
                (source/"task").symlink_to(TASK/"environment/app/task")
            control = Path(tempfile.mkdtemp(dir=self.root))

            def command(*args, check, timeout):
                script = list(args[args.index(operations.BUILDER)+1:])
                output = next(a for a in args if ",dst=/out" in a).split("src=")[1].split(",")[0]
                script = [a.replace("/inventory.json", str(control/"deploy-commands/inventory.json")).replace("/out/", output+"/")
                          for a in script]
                environment = {"PATH":"/usr/bin:/bin","PYTHONDONTWRITEBYTECODE":"1"}
                return subprocess.run(script,cwd=source,capture_output=True,timeout=timeout,env=environment)
            work = Mock(cluster=Mock(control=control, command=command, network="n", run_id="r"), config=config)
            operations.deploy_commands(work, source)
            for name in operations.UNREACHABLE:
                with self.subTest(part=part, command=name):
                    if part.startswith("solution"):
                        operations.check_unreachable(work.deploy_replies, name)
                    else:
                        with self.assertRaises(Violation):
                            operations.check_unreachable(work.deploy_replies, name)

    def test_deploy_command_replies(self):
        def check(command, code, stdout, wrote=False):
            operations.check_unreachable({command:(SimpleNamespace(returncode=code, stdout=stdout), wrote)}, command)
        error = b'{"error":{"code":"DEPLOY_FAILED","message":"no cluster"}}'
        check("status", 1, b'{"ready":false,"binary_version":"mixed","pods":[]}')
        check("ledger-export", 1, error)
        for bad in (("status", 1, b'{"ready":true}'), ("down", 1, b'{"ready":false}'), ("down", 0, b""), ("up", 1, error, True),
                    ("up", 2, error), ("upgrade", None, b""), ("rollback", 1, error + error)):
            with self.assertRaises(Violation):
                check(*bad)
        with self.assertRaises(Incomplete):
            check("up", 125, b"")

    def test_ledger_sums_equal_usage(self):
        def row(key, count, request="r"):
            return dict(tenant="beta", op="ingest", idempotency_key=key, request_id=request, units={"ingest_bytes":str(count)})
        usage = {"beta":{"ingest_bytes":"7","embed_chunks":"0"}, "gamma":{"ingest_bytes":"0"}}
        self.assertEqual(load.check_ledger([row("a",3), row(None,4)], usage), 2)
        lacking = row("b", 4)
        del lacking["request_id"]
        for rows in ([row("a",3)], [row("a",3), row("a",4,"other")], [row("a",3), lacking]):
            with self.assertRaises(Violation):
                load.check_ledger(rows, usage)

    def exchange(self, version="1", token="s1.abc", route="retrieve"):
        headers = {"x-quarry-version":version, "x-quarry-session":token}
        return SimpleNamespace(id="x", tenant="alpha", complete=True, ok=True, route=route,
                               header=lambda name,default=None:headers.get(name) or default)

    def test_session_tokens_name_their_version(self):
        self.assertEqual(stateful.check_tokens([self.exchange(), self.exchange("2","s2.abc"), self.exchange(route="other",token=None)]), 2)
        for bad in (self.exchange(token=None), self.exchange("2"), self.exchange(token="s1.a=b"), self.exchange(token="s1."+"a"*1022)):
            with self.assertRaises(Violation):
                stateful.check_tokens([bad])

    def test_mixed_versions(self):
        both = [self.exchange(), self.exchange("2","s2.abc")]
        first = reply(201, {"version":"7"})
        again = (first[0], {"idempotent-replay":"true"}, first[2])
        operations.check_mixed_versions(both, {1:first,2:first}, {1:again,2:again})
        for exchanges, replayed in ((both[:1], again), (both, first), (both, reply(201, {"version":"8"}))):
            with self.assertRaises(Violation):
                operations.check_mixed_versions(exchanges, {1:first}, {1:replayed})

    @patch("operations.time.sleep")
    def test_failed_rebuild_can_be_repeated_once(self, _):
        def run(*states):
            polls = iter(states)
            calls = []
            def admin(route, purpose, *_):
                calls.append(purpose)
                return reply(202, {"operation_id":"i"}) if purpose == "rebuild:start" else reply(200, {"state":next(polls)})
            work = Mock(admin=admin, body=lambda r:json.loads(r[2]))
            operations.settle_rebuild(work, operations.request_rebuild(work))
            starts = [SimpleNamespace(purpose=p, kind="admin", id=str(i)) for i,p in enumerate(calls)]
            polls = iter(states)
            exchanges = {op.id:SimpleNamespace(start=i, end=i, status=202, ok=True,
                                               obj=lambda state=next(polls) if op.purpose == "rebuild:poll" else None:{"state":state})
                         for i,op in enumerate(starts)}
            return operations.pred._rebuild_switch(SimpleNamespace(ops={op.id:op for op in starts}, attempts=lambda op:[exchanges[op.id]]))
        self.assertEqual(run("RUNNING","SWITCHED"), (0, 2))
        self.assertEqual(run("RUNNING","FAILED","RUNNING","SWITCHED"), (0, 5))
        with self.assertRaises((Violation, Incomplete)):
            run("FAILED","FAILED")

    def test_bucket_inspection(self):
        marker = "QX2-{:024x}".format
        def version(number, removed=None):
            return SimpleNamespace(marker=marker(number), removed=None if removed is None else (removed-1, removed))
        versions = [version(i, 5) for i in range(20)] + [version(50), version(51, 9*NS)]
        store = ObjectStore(self.root / "objects.sqlite")
        work = SimpleNamespace(cluster=SimpleNamespace(path=self.root, facility=SimpleNamespace(store=store)))
        store.put("docs/50", f'{{"text":"live {marker(50)}"}}'.encode())
        store.put("docs/51", f'{{"text":"just removed {marker(51)}"}}'.encode())
        store.put("docs/0", b'{"deleted":true}')
        found = stateful.bucket_markers(work, versions)
        self.assertEqual((stateful.check_purged(versions, found, 601*NS), stateful.check_live_markers(versions, found)), (20, 1))
        with self.assertRaises(Incomplete):
            stateful.check_purged(versions, found, 600*NS)
        store.put("receipts/1", base64.b64encode(f"cached {marker(3)}".encode()))
        store.put("docs/50", base64.b64encode(f"live {marker(50)}".encode()))
        found = stateful.bucket_markers(work, versions)
        with self.assertRaises(Violation):
            stateful.check_purged(versions, found, 601*NS)
        with self.assertRaises(Violation):
            stateful.check_live_markers(versions, found)


class Isolation(unittest.TestCase):
    """One failed part must leave the results of the others in place."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.out = self.root / "out"
        self.out.mkdir()
        (self.root/"submission").mkdir()
        self.run = runpy.run_path(str(HERE/"driver.py"))["main"].__globals__

    def main(self, **replaced):
        """Run the whole program with its container stages replaced."""
        replaced = {"preflight":lambda *_:None, "provenance":lambda *_:{}, "teardown":lambda *_:True, **replaced}
        arguments = ["run","--repo",str(self.root),"--out",str(self.out),"--submission",str(self.root/"submission")]
        with patch.dict(self.run, replaced), patch.object(sys,"argv",arguments), patch.object(sys,"path",list(sys.path)), \
                patch("sys.stdout"), patch("sys.stderr") as stderr:
            code = self.run["main"]()
        path = self.out / "result.json"
        result = json.loads(path.read_text()) if path.is_file() else None
        return code, result, "".join(c.args[0] for c in stderr.write.call_args_list)

    def statuses(self, result):
        self.assertEqual({c["id"] for c in result["checks"]}, {c["id"] for c in self.run["PROFILE"]["checks"]})
        self.assertTrue(result["evidence"] and all(o["detail"] for c in result["checks"] for o in c["observations"]))
        return {c["id"]:c["status"] for c in result["checks"]}

    def test_unfit_host_has_no_result(self):
        def preflight(*_):
            raise RuntimeError("8 GiB of free disk are required")
        code, result, output = self.main(preflight=preflight)
        self.assertEqual((code, result), (3, None))
        self.assertIn("8 GiB of free disk", output.splitlines()[-1])

    def test_failed_build_fails_every_check_with_its_reason(self):
        code, result, _ = self.main(build=lambda *_:"offline build exited 1; see build.log")
        self.assertEqual((code, result["status"], result["success"]), (1, "FAIL", False))
        statuses = self.statuses(result)
        self.assertEqual(set(statuses.values()), {"FAIL"})
        self.assertIn("offline build exited 1", str(result["checks"]))

    def test_lost_collector_keeps_the_finished_checks(self):
        def build(out, *_):
            for version in (1,2):
                (out/f"image-v{version}.txt").write_text("sha256:0\n")
            return ""
        def collector(args, out, *_):
            self.run["Results"](out/"check-observations.jsonl",5).record("X2-GEN-001","PASS",{"answers":100})
            with (out/"check-observations.jsonl").open("a") as log:
                log.write('{"id":"X2-GEN-002","se')
            raise RuntimeError("collector exited 137")
        code, result, _ = self.main(build=build, run_collector=collector)
        statuses = self.statuses(result)
        self.assertEqual((code, statuses["X2-GEN-001"], statuses["X2-GEN-002"]), (1, "PASS", "INCONCLUSIVE"))

    def test_every_deployed_check_belongs_to_a_phase(self):
        declared = json.loads((HERE/"grading/checks.json").read_text())
        owned = {"X2-"+check for _,checks,_ in self.run["phases"](None,None) for check in checks}
        self.assertEqual(owned, {c["id"] for c in declared if c["case"] not in ("local","sdk")})

    def test_broken_phase_loses_only_its_unfinished_checks(self):
        result = self.run["Results"](self.out/"check-observations.jsonl",5)
        def broken():
            result.record("X2-BIL-001","PASS",{})
            raise Incomplete("gateway-0 readiness watchdog expired")
        def violated():
            raise Violation("no gateway became ready")
        with patch("sys.stdout"):
            result.phase("billing",broken,("X2-BIL-001","X2-BIL-002"))
            result.phase("cluster",violated,("X2-BIL-002","X2-UPG-001"))
        self.assertEqual([(r["id"],r["status"]) for r in self.run["observations"](self.out)],
                         [("X2-BIL-001","PASS"),("X2-BIL-002","INCONCLUSIVE"),("X2-UPG-001","FAIL")])

    def test_gates_alone_decide_the_status(self):
        (self.out/"authored-checks.json").write_bytes((HERE/"grading/checks.json").read_bytes())
        profile = self.run["PROFILE"]
        rows = [dict(id=c["id"],seed=s,status="PASS" if c["gate"] else "INCONCLUSIVE",detail="measured")
                for c in json.loads((self.out/"authored-checks.json").read_text()) for s in c["seeds"]]
        finish = self.run["finish"]
        self.assertEqual(finish(self.out,rows,False,profile), 0)
        self.assertEqual(finish(self.out,rows[1:],True,profile), 2)
        self.assertIsNone(json.loads((self.out/"result.json").read_text())["success"])
        self.assertEqual(finish(self.out,[dict(rows[0],status="FAIL"),*rows[2:]],True,profile), 1)

    def test_device_log_is_read_twice_and_then_left_out(self):
        cluster = Mock(path=self.out)
        with patch("quality.time.sleep"), patch("quality.capture_devices", side_effect=[InfraError("short device log"),[{"a":1}]]):
            self.assertTrue(frozen_devices(Mock(cluster=cluster),"one").is_file())
        with patch("quality.time.sleep"), patch("quality.capture_devices", side_effect=InfraError("unhealthy")):
            self.assertIsNone(frozen_devices(Mock(cluster=cluster),"two"))

    def test_heal_restores_what_a_phase_left_behind(self):
        fixture = Mock(network="net", plan=dict.fromkeys(("a","b","c","d")), names={"a":"n-a","b":"n-b","c":"n-c","d":"n-d"})
        def info(name, running=True, paused=False, attached=True):
            return dict(Name="/"+name, State=dict(Running=running,Paused=paused),
                        NetworkSettings=dict(Networks={"net":{}} if attached else {}))
        found = [info("n-a"), info("n-b",running=False,attached=False), info("n-c",paused=True)]
        fixture.command.return_value.stdout = json.dumps(found).encode()
        fixture.ready.side_effect = Incomplete("n-b exited")
        Cluster.heal(fixture)
        self.assertEqual([c.args for c in fixture.dc.call_args_list],
                         [("network","connect","--alias","b","net","n-b"),("start","n-b"),("unpause","n-c")])
        fixture.bring_up.assert_called_once_with(["d"])
        self.assertEqual([c.args[0] for c in fixture.ready.call_args_list], [["b"],["c"]])

    def test_start_continues_past_a_role_that_does_not_become_ready(self):
        fixture = Mock()
        fixture.start_role.side_effect = [None, subprocess.CalledProcessError(125,"docker"), None]
        fixture.ready.side_effect = [Incomplete("container exited"), None]
        problems = Cluster.bring_up(fixture, ["a","b","c"])
        self.assertEqual(set(problems), {"a","b"})


class DeletionProof(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name).resolve()
        self.run = runpy.run_path(str(HERE/"driver.py"))
        seed, = self.run["PROFILE"]["seeds"]
        self.seed = self.out / f"seed-{seed}"
        self.seed.mkdir()
        self.rows = [dict(id="X2-DEL-001", seed=seed, status="FAIL", detail="stale document in retrieval")]
        (self.out/"authored-checks.json").write_bytes((HERE/"grading/checks.json").read_bytes())
        doc = workload.document(seed,"alpha",301000,1)
        identity = dict(collection=doc.collection, doc_id=doc.doc_id)
        target = f"/v1/collections/{doc.collection}/documents/{doc.doc_id}"
        cases = [
            ("session:write","PUT",target,0,10,workload.ingest_body(doc),dict(identity,version="123")),
            ("cache-remove","DELETE",target,20,30,None,dict(identity,deleted_version="123")),
            ("cache-after","POST","/v1/retrieve",2000000030,2000000040,
             {"query":"new","filter":{"doc_id_prefix":doc.doc_id}},
             {"partial":True,"results":[dict(identity,doc_version="123",chunk_id=f"{doc.doc_id}~123~0",ordinal=0)]})]
        self.ops, self.exchanges = [], []
        for purpose, method, path, start, end, request, response in cases:
            uid = purpose+"-1"
            kind = {"PUT":"overwrite","DELETE":"delete","POST":"retrieve"}[method]
            self.ops.append(dict(op=purpose, kind=kind, purpose=purpose, tenant="alpha", seed=seed,
                                 doc={"tenant":"alpha","index":doc.index,"revision":doc.revision} if method=="PUT" else None,
                                 attempts=[uid], request_id=uid, idempotency_key=uid))
            raw = request if method == "PUT" else json.dumps(request).encode() if request else b""
            self.exchanges.append(dict(op=purpose,id=uid,credential="tenant:alpha",method=method,target=path,
                req_headers={"Idempotency-Key":uid,"X-Quarry-Request-Id":uid},req_sha256=hashlib.sha256(raw).hexdigest(),
                req_b64=base64.b64encode(raw).decode(),resp_b64=base64.b64encode(json.dumps(response).encode()).decode(),
                status=200,sut_status=200,sut_complete=True,outcome="complete",start_ns=start,head_ns=start+1,end_ns=end))
        self.write()

    def write(self):
        for name, entries in [("ops",self.ops), ("exchanges",self.exchanges)]:
            (self.seed/f"{name}.jsonl").write_text("".join(json.dumps(r)+"\n" for r in entries))

    def test_proof_only_for_incomplete_clean_candidate(self):
        finish, profile = self.run["finish"], self.run["PROFILE"]
        for candidate,clean in ((False,True),(True,False),(True,True)):
            self.assertEqual(finish(self.out,self.rows,clean,profile,candidate=candidate),2 if candidate and clean else 1)
            result=json.loads((self.out/"result.json").read_text())
            self.assertEqual("verified_failure" in result, candidate and clean)
        self.assertIsNone(result["success"])
        self.assertFalse(result["score_valid"])
        proof=result["verified_failure"]
        self.assertIn("2000000000 ns",proof["reason"])
        self.assertEqual(len(proof["evidence"]),2)
        self.assertTrue(set(proof["evidence"]) <= set(result["evidence"]))
        gate=next(c for c in result["checks"] if c["id"]==proof["check"])
        self.assertEqual(gate["status"],"FAIL")
        self.assertEqual([o["status"] for o in gate["observations"]],["FAIL"])
        all_rows = [dict(id=r["id"], seed=seed, status="FAIL",detail="measured")
                    for r in json.loads((self.out/"authored-checks.json").read_text()) for seed in r["seeds"]]
        self.assertEqual(finish(self.out,all_rows,True,profile,candidate=True),1)
        self.assertNotIn("verified_failure", json.loads((self.out/"result.json").read_text()))

    def test_no_proof_without_matching_complete_observations(self):
        for index, field, value in [(2,"start_ns",2000000029),(1,"status",503),(1,"sut_complete",False),
                                    (2,"credential","tenant:beta"),(0,"req_sha256","invalid"),(2,"resp_b64","e30=")]:
            row = self.exchanges[index]
            prev = row[field]
            row[field] = value
            self.write()
            self.assertIsNone(verified_deletion_failure(self.out,self.rows))
            row[field] = prev
        (self.seed/"ops.jsonl").unlink()
        self.assertIsNone(verified_deletion_failure(self.out,self.rows))


if __name__ == "__main__":
    unittest.main()
