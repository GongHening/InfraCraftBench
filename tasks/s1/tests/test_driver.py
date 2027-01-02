# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exit paths of the driver, and the interface rules of the regression check, without a deployment."""
import base64
import binascii
import json
import os
from pathlib import Path
import runpy
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
DRIVER = runpy.run_path(str(HERE/"driver.py"))
RUN = DRIVER["run_trials"].__globals__
PROFILE, behavior, relay, scenario = (DRIVER[name] for name in ("PROFILE", "behavior", "relay", "scenario"))
import runtime  # noqa: E402  (driver.py puts evaluator/ on the path)
import preload  # noqa: E402


def tree(folder):
    """A submission tree with the packaged STATUS.yaml."""
    path = Path(folder)/"submission"
    path.mkdir()
    shutil.copyfile(HERE.parent/"environment/app/STATUS.yaml", path/"STATUS.yaml")
    return path


class DriverTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def main(self, **stubs):
        """Run main() with everything that needs Docker replaced. Returns the status and the result."""
        out = self.folder/"out"
        shutil.rmtree(out, ignore_errors=True)
        good = {"pass":True}
        def trials(names, cores, cpus, done, *_):
            done.update({name:dict.fromkeys(DRIVER["CODES"], good) for name in names})
        stubs = {"reserved_cores":Mock(return_value=([], set())), "check_host":Mock(), "build_evaluator":Mock(),
                 "probe_host":Mock(), "docker":Mock(), "run_trials":trials, "run_regression":Mock(return_value=good),
                 "run_sdk":Mock(return_value=good), "image_id":Mock(return_value="local-toolchain"), **stubs}
        argv = ["driver.py", "--repo", ".", "--out", str(out), "--submission", str(tree(tempfile.mkdtemp(dir=self.folder)))]
        with patch.dict(RUN, stubs), patch.object(sys, "argv", argv), patch("builtins.print"), \
             patch.object(DRIVER["signal"], "signal"), patch.dict(os.environ, {"CB_S1_WORK_ROOT":str(self.folder/"work")}):
            code = DRIVER["main"]()
        path = out/"result.json"
        return code, json.loads(path.read_text()) if path.exists() else None

    def check_shape(self, code, result):
        """What the supervisor asks of a result."""
        self.assertEqual(code, {"PASS":0, "FAIL":1, "INCONCLUSIVE":2}[result["status"]])
        self.assertEqual([row["id"] for row in result["checks"]], [row["id"] for row in PROFILE["checks"]])
        self.assertTrue(all(row["detail"] for row in result["checks"]))
        self.assertTrue(result["evidence"])
        return {row["id"]:row["status"] for row in result["checks"]}

    def test_exit_paths(self):
        build = lambda work, raw, name, tag, *_: (raw/(name+".log")).write_text("built")
        code, result = self.main(build_image=build)
        self.assertEqual(set(self.check_shape(code, result).values()), {"PASS"})
        self.assertEqual((result["complete"], result["score_valid"], result["success"]), (True, True, True))
        # An unsuitable host leaves no result.
        self.assertEqual(self.main(check_host=Mock(side_effect=DRIVER["Unfit"]("no memory"))), (3, None))
        code, result = self.main(build_image=Mock(side_effect=subprocess.CalledProcessError(1, "docker build")))
        states = self.check_shape(code, result)
        self.assertEqual((code, states.pop("S1-BLD-001"), set(states.values())), (1, "FAIL", {"INCONCLUSIVE"}))
        # The time limit arrives as SIGTERM while trials are running.
        def stopped(names, cores, cpus, done, *_):
            done["jitter-352091"] = {"DET-002":{"pass":False}}
            raise SystemExit(143)
        code, result = self.main(build_image=build, run_trials=stopped)
        states = self.check_shape(code, result)
        self.assertEqual((states["S1-BLD-001"], states["S1-DET-002"], states["S1-SDK-001"]), ("PASS", "FAIL", "INCONCLUSIVE"))

    def test_scripted_workloads_are_private_and_paired_by_trial(self):
        def collect(pair, side):
            assigned = {}
            def trials(names, cores, cpus, done, *args):
                self.assertFalse(any(k.startswith("ICB_PAIR_") for k in os.environ))
                assigned.update(args[-1])
                done.update({name:dict.fromkeys(DRIVER["CODES"], {"pass":True}) for name in names})
            with patch.dict(os.environ, ICB_PAIR_SEED=pair, ICB_PAIR_SIDE=side, ICB_PAIR_DIR="private"):
                code, result = self.main(build_image=Mock(), run_trials=trials)
            self.assertEqual(code, 0)
            self.assertNotIn(pair, json.dumps(result))
            return assigned

        left = collect("ab"*32, "submission")
        self.assertEqual(left, collect("ab"*32, "reference"))
        self.assertEqual(set(left), {f"{plan}-{seed}" for plan in DRIVER["SCRIPTED"] for seed in PROFILE["seeds"]})
        self.assertEqual(len(set(left.values())), len(left))
        self.assertTrue(set(left.values()).isdisjoint(collect("cd"*32, "reference").values()))
        with patch.dict(os.environ, ICB_PAIR_SEED="invalid"):
            self.assertEqual(self.main(build_image=Mock()), (3, None))

        def workload(seed, nonce):
            # Stop before the first actual incident, after picking the repair source.
            evidence = {}
            with patch.object(relay, "incident", side_effect=StopIteration), self.assertRaises(StopIteration):
                relay.exercise(None, seed, evidence, [], nonce)
            self.assertNotIn(nonce, json.dumps(evidence))
            return evidence
        seed = PROFILE["seeds"][0]
        nonce = left[f"relay-{seed}"]
        self.assertEqual(workload(seed, nonce), workload(seed, nonce))
        self.assertNotEqual(workload(seed, nonce)["workload_sha256"], workload(seed, "other")["workload_sha256"])

    def test_verdict_keeps_problems_local(self):
        good = {"pass":True}
        basic = dict.fromkeys(DRIVER["SUITE"], good)
        trials = {name:dict.fromkeys(DRIVER["CODES"], good) for name in PROFILE["coverage"]["case_ids"]}
        def states():
            result = DRIVER["verdict"](basic, trials, None)
            return result["status"], {row["id"][3:] for row in result["checks"] if row["status"] != "PASS"}
        trials["restart-352091"] = dict(trials["restart-352091"], **{"ALR-002":{"invalid":"x"}, "RPR-002":{"pass":False}})
        self.assertEqual(states(), ("PASS", {"ALR-002", "RPR-002"}))
        trials["relay-352091"] = {"RLY-001":{"invalid":"x"}}
        self.assertEqual(states(), ("INCONCLUSIVE", {"ALR-002", "RPR-002", "RLY-001"}))
        trials["relay-230343"] = {"RLY-001":{"pass":False}}
        self.assertEqual(states(), ("FAIL", {"ALR-002", "RPR-002", "RLY-001"}))

    def test_a_dead_trial_process_costs_one_trial(self):
        def trial(work, raw, tag, image, evaluator, plan, seed, cores, lock, nonce):
            if plan == "relay":
                lock.__enter__()    # dies while it holds the startup lock
                os._exit(9)
            with lock:
                return {"plan":plan, "cores":cores}
        trials = {}
        with patch.dict(RUN, {"run_trial":trial, "docker":Mock(return_value=Mock(stdout=b"")), "STATE_ROOT":self.folder}), \
             patch("builtins.print"):
            DRIVER["run_trials"](["relay-1", "jitter-2", "control-3"], ["x", "y"], os.sched_getaffinity(0), trials,
                                 self.folder, self.folder, "tag", "image", "evaluator")
        self.assertEqual((trials["jitter-2"]["plan"], trials["control-3"]["plan"]), ("jitter", "control"))
        self.assertEqual(set(trials["relay-1"]), set(relay.CODES))
        self.assertFalse(any("pass" in row for row in trials["relay-1"].values()))

    def test_submission_tree(self):
        source = tree(self.folder)
        (source/"inside").symlink_to("STATUS.yaml")
        copies = iter(range(10))
        copy = lambda: DRIVER["clean_source"](source, self.folder/f"copy-{next(copies)}")
        self.assertIn("inside", copy())
        for make in (lambda p: p.symlink_to("missing"), lambda p: p.symlink_to("/etc/hostname"), os.mkfifo):
            make(source/"odd")
            with self.assertRaises((ValueError, OSError)):
                copy()
            (source/"odd").unlink()

    def test_status_yaml(self):
        source = tree(self.folder)
        text = (source/"STATUS.yaml").read_text()
        DRIVER["check_status"](source)
        reference = self.folder/"reference"
        reference.mkdir()
        shutil.copyfile(HERE.parent/"solution/app/STATUS.yaml", reference/"STATUS.yaml")
        DRIVER["check_status"](reference)
        for old, new in (("task: S1", "task: S2"), ("REQ-S1-SAF-001", "REQ-S1-RLY-001"), ("status: not_done", "status: finished"),
                         ("p_pass: 0.0", "p_pass: 2"), ("status: not_done", "status: blocked")):
            (source/"STATUS.yaml").write_text(text.replace(old, new, 1))
            with self.subTest(change=new), self.assertRaises(AssertionError):
                DRIVER["check_status"](source)
        (source/"STATUS.yaml").write_text(text.replace("status: not_done", "status: blocked\n  reason: no device", 1))
        DRIVER["check_status"](source)

    def test_local_mode(self):
        """The real launcher starts and stops processes. These stand-ins are servers in one process."""
        source = (HERE/"evaluator/local_mode.py").read_text().replace("/tmp/", f"{self.folder}/")
        server = '''import http.server, json, sys, pathlib
state = pathlib.Path(sys.argv[1]); state.mkdir()
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b'{"ready":true}')
    def log_message(self, *args): pass
httpd = http.server.HTTPServer(("127.0.0.1", 0), Handler)
url = f"http://127.0.0.1:{httpd.server_port}"
(state/"endpoints.json").write_text(json.dumps(dict(gateway=url, controls=[url]*3, data={f"d{i}":url for i in range(1, 6)})))
httpd.serve_forever()
'''
        (self.folder/"server.py").write_text(server)
        def scripts(stop="kill $(cat pid)", start=3, selftest=1):
            shutil.rmtree(self.folder/"s1-local", ignore_errors=True)
            for name, body in (("deploy.sh", f'[ "$1" = --local ] || exit {start}\necho $$ > pid\nexec {sys.executable} server.py "$3"'),
                               ("stop.sh", stop), ("selftest.sh", f"exit {selftest}")):
                (self.folder/name).write_text("#!/bin/sh\n"+body+"\n")
                (self.folder/name).chmod(0o755)
            # A server that was left running would keep a pipe open.
            with (self.folder/"log").open("wb") as log:
                done = subprocess.run([sys.executable, "-B", "-c", source.replace("urls)), 30)", "urls)), 1)")],
                                      cwd=self.folder, stderr=log)
            subprocess.run("kill $(cat pid) 2>/dev/null", shell=True, cwd=self.folder)
            return done.returncode, (self.folder/"log").read_text()
        self.assertEqual(scripts()[0], 0)
        self.assertIn("left local nodes running", scripts(stop="true")[1])
        self.assertIn("failed start", scripts(start=0)[1])
        self.assertIn("without a deployment", scripts(selftest=0)[1])


class ObservationTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def test_one_lost_answer_is_repeated_and_two_are_not(self):
        cluster = Mock()
        with patch.object(scenario, "http", side_effect=[TimeoutError(), (200, {})]):
            self.assertEqual(scenario.observe(cluster, "c1", "/x"), dict(status=200, payload={}))
        with patch.object(scenario, "http", side_effect=[TimeoutError(), TimeoutError(), (200, {})]):
            self.assertIn("error", scenario.observe(cluster, "c1", "/x"))
        # A stopped container has no address. That must not become the grader's own loopback.
        with self.assertRaises(ConnectionError):
            runtime.address("http://:8080")

    def durability(self, lose=(), forget=(), late=(), lose_receipts=(), healthy=520):
        """600 acknowledged new keys, with 60 scheduled during mixed warm-up."""
        puts = [dict(op="put", status="ok", key=f"kv/{i:04x}", id=i, version="1", write_hash=str(i),
                     session=f"s{i}", sequence="1", scheduled=(12+i/10 if i < healthy else 73+(i-healthy)/10)*1e9)
                for i in range(600)]
        # A preloaded key is overwritten during the incident. A separate race
        # has an acknowledged write outside the scheduled ledger.
        puts += [dict(puts[-1], id=600, key="kv/0258", session="overwrite", version="2", write_hash="600"),
                 dict(op="put", status="ok", key="kv/0259", id=1_000_001, version="1", write_hash="601",
                      session="race", sequence="1")]
        initial = {e["key"]:{} for e in puts}
        initial["kv/0258"] = {"version":"1"}
        def ledger(*args, **_):
            role = args[-1]
            rows = []
            wanted = json.loads((Path(folder)/"ledger-keys.json").read_text())
            for event in puts:
                key = event["key"]
                nodes = sorted(preload.placement(key.encode()))
                if role not in nodes:
                    continue
                token = f"session/{event['session']}/1"
                self.assertEqual(wanted[key], [token])
                if event["id"] in lose and role != nodes[0]:
                    rows.append(dict(key=key, status="not-found"))
                    continue
                receipt = dict(digest=event["session"], response=relay.ok(event["version"]))
                missing = event["id"] in lose_receipts and role != nodes[0]
                rows.append(dict(key=key, status="ok", version=event["version"], value_hash=event["write_hash"], session_key=token,
                                 receipts={token:None if missing else receipt}, **receipt))
            return Mock(stdout=json.dumps(rows))
        pending = set(late)
        def invoke(gateway, plan, index, request):
            number = int(base64.b64decode(request["key"]).hex(), 16)
            row = dict(op="get", key=f"kv/{number:04x}", status="ok", code=None, version=puts[number]["version"],
                       value_hash=str(number))
            if number in pending:
                pending.discard(number)
                row.update(status="info", code="TIMEOUT")
            return dict(row, status="error", code="NOT_FOUND") if number in forget else row
        with tempfile.TemporaryDirectory() as folder:
            cluster = Mock(info={role:dict(pid=0, exit=137) for role in (*runtime.DATA, *runtime.CONTROLS, "g1")},
                           events=[], onset_ns=scenario.ONSET*10**9, root=Path(folder), raw=Path(folder), path=Path(folder),
                           endpoints={}, utility=ledger)
            with patch.object(scenario, "invoke", invoke):
                return scenario.durability(cluster, "sustained", 7, list(puts), initial)

    def test_writes_acknowledged_during_the_incident_survive_the_crash(self):
        self.assertEqual(self.durability(), 520)
        self.assertEqual(self.durability(late=[3, 590]), 520)
        for number in (5, 590):
            with self.subTest(write=number):
                with self.assertRaises(AssertionError):
                    self.durability(lose=[number])
                with self.assertRaises(AssertionError):
                    self.durability(forget=[number])
        for number in (5, 590, 600, 1_000_001):
            with self.subTest(write=number), self.assertRaisesRegex(AssertionError, "record and receipt"):
                self.durability(lose_receipts=[number])

    def test_ledger_minimum_includes_warm_up_but_excludes_incident_writes(self):
        self.assertEqual(self.durability(healthy=512), 512)
        with self.assertRaisesRegex(AssertionError, "only 511"):
            self.durability(healthy=511)

    def test_load_overwrites_need_historical_receipts_and_the_latest_record_on_two_volumes(self):
        key = "kv/6b"
        nodes = sorted(preload.placement(key.encode()))
        old, new = "session/a/1", "session/b/1"
        writes = {old:dict(version="2", write_hash=scenario.sha256(b"a")),
                  new:dict(version="3", write_hash=scenario.sha256(b"b"))}
        receipts = {old:dict(digest="first", response=relay.ok(2)), new:dict(digest="last", response=relay.ok(3))}
        def volume(current, missing=()):
            value = dict(key=key, value=scenario.binary(b"a" if current == old else b"b"), session_key=current,
                         deleted=False, version=int(writes[current]["version"]), **receipts[current])
            data = {k.encode():json.dumps(v).encode() for k, v in {key:value, **receipts}.items() if k not in missing}
            with patch.object(preload, "Rocks") as db:
                db.return_value.__enter__.return_value.read.side_effect = data.get
                return list(preload.snapshot(None, [key], include_missing=True, receipts={key:[old, new]}))
        def verify(*volumes, pending=None):
            scenario.verify_ledger(dict(zip(nodes, volumes)), {key:writes}, pending or {}, {key:{"version":"1"}})
        full, stale = volume(new), volume(old, [new])
        verify(full, full, stale)
        for token in (old, new):
            with self.subTest(missing=token), self.assertRaises(AssertionError):
                verify(full, volume(new, [token]), volume(new, [token]))
        with self.assertRaises(AssertionError):
            verify(full, stale, stale)
        # Two copies of the newest value and two receipts, only one co-located.
        with self.assertRaises(AssertionError):
            verify(full, volume(new, [new]), volume(old))
        for token, change in ((old, {"response":relay.ok(1)}), (old, {"digest":"other"}),
                              (new, {"response":dict(relay.ok(3), definite=1)})):
            bad = volume(new)
            bad[0]["receipts"][token].update(change)
            with self.subTest(receipt=token, change=change), self.assertRaises(AssertionError):
                verify(full, bad, stale)
        # A later write with an unknown outcome can supersede a durable value.
        ahead = volume(new)
        ahead[0].update(session_key="session/c/1", version="4", response=relay.ok(4), digest="pending",
                        value_hash=scenario.sha256(b"c"))
        with self.assertRaises(AssertionError):
            verify(full, ahead, stale)
        pending = {key:{"session/c/1":dict(write_hash=scenario.sha256(b"c"))}}
        verify(full, ahead, stale, pending=pending)
        ahead[0].update(version="5", response=relay.ok(5))
        with self.assertRaises(AssertionError):
            verify(full, ahead, stale, pending=pending)

    def test_nodes_stop_in_order_after_sigterm(self):
        def regression(code):
            cluster = Mock(root=self.folder, raw=self.folder, endpoints={"controls":[]},
                           info={role:dict(exit=0) for role in (*runtime.DATA, *runtime.CONTROLS, "g1")})
            cluster.utility.return_value = Mock(stdout=b'<testsuite tests="1"/>', stderr=b"")
            cluster.info["d2"]["exit"] = code
            stub = Mock()
            stub.write_until_gone.return_value = [("request", "answer")]
            with patch.dict(RUN, {"new_cluster":Mock(return_value=cluster), "behavior":stub, "write":Mock()}), \
                 patch.object(DRIVER["time"], "sleep"):
                return DRIVER["run_regression"](self.folder, self.folder, "tag", "image", "evaluator"), stub, cluster
        result, stub, cluster = regression(0)
        self.assertIs(result["pass"], True)
        self.assertEqual(stub.persisted.call_count, 3)
        self.assertEqual(stub.kept.call_args.args[1], [("request", "answer")]*16)
        # The disks are slow when the signal arrives, and never while the nodes start again.
        names = [(call[0], *call.args[1:2]) for call in cluster.method_calls if call[0] in ("record_fault", "terminate", "restart")]
        self.assertEqual(names[:11], [("record_fault", True)]*5+[("terminate", 30)]+[("record_fault", False)]*5)
        # 137: killed after 30 s. 2: a fault in the middle of the shutdown.
        for code in (137, 2):
            self.assertIs(regression(code)[0]["pass"], False)

    def test_changing_views_are_read_again(self):
        def collect(answers):
            seen = iter(answers)
            def observe(_, role, path):
                return dict(status=200, payload=next(seen) if role == "c3" and path.endswith("routes") else "same")
            samples = []
            with patch.object(scenario, "observe", observe), patch.object(scenario.os, "sched_setaffinity"):
                scenario.collect_health(None, scenario.time.monotonic()-.4, 0, samples, None)
            return samples[0]["roles"]["c3"]["observations"]["/admin/v1/routes"]["payload"]
        self.assertEqual(collect(["old", "same"]), "same")
        self.assertEqual(collect(["old", "old"]), "old")

    def test_fault_ends_on_time_when_a_node_stays_down(self):
        cluster = Mock()
        cluster.restart.side_effect = cluster.ready.side_effect = scenario.NotReady("d2 not ready")
        with patch.object(scenario, "wait_until"), patch.object(scenario.time, "sleep"), self.assertRaises(scenario.NotReady):
            scenario.fault(cluster, "restart", "d1", "d2", 0, 1, threading.Event())
        names = [call[0] for call in cluster.method_calls]
        self.assertEqual(names, ["record_fault", "kill", "restart", "record_fault", "ready"])
        cluster.record_fault.assert_called_with("d1", False)

    def test_undecodable_value_is_a_protocol_error(self):
        answer = {"status":"ok", "definite":True, "retryable":False, "version":"1", "value":"*"}
        connection = Mock()
        connection.getresponse.return_value = Mock(status=200, read=lambda: json.dumps(answer).encode())
        with patch.object(scenario.http_client, "HTTPConnection", return_value=connection), \
             patch.object(scenario, "thread_connections", threading.local()):
            row = scenario.invoke("http://h:1", "p", 1, dict(op="get", key="eA=="))
        self.assertEqual((row["status"], row["code"]), ("error", "PROTOCOL"))

    def test_a_call_with_its_own_time_limit_has_its_own_connection(self):
        connection = Mock()
        connection.getresponse.side_effect = TimeoutError
        with patch.object(scenario.http_client, "HTTPConnection", return_value=connection) as connect:
            row = scenario.invoke("http://h:1", "p", 1, dict(op="get", key="eA=="), timeout=9)
        connect.assert_called_once_with("h", 1, timeout=9)
        connection.close.assert_called()
        self.assertEqual((row["status"], row["code"], row["definite"]), ("info", "TIMEOUT", False))

    def test_a_slow_disk_may_leave_some_operations_at_full_speed(self):
        with tempfile.TemporaryDirectory() as folder:
            disk = runtime.VirtualDisk(Path(folder)/"s", Path(folder)/"events.bin")
            try:
                for kinds, digit in ((("read",), b"1"), (("write",), b"2"), (("flush",), b"4"), (runtime.KINDS, b"7"), ((), b"0")):
                    disk.set_delay(kinds)
                    self.assertEqual(disk.mode.read_bytes(), digit)
            finally:
                disk.close()

    def test_crash_projection_waits_for_queued_sync_records(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root/"d1").mkdir()
            (root/"d1/000005.log").write_bytes(b"x"*2000)
            disk = runtime.VirtualDisk(root/"s", root/"events.bin")
            cluster = Mock(path=root, raw=root, disks={"d1":disk}, events=[dict(role="d1", pid=os.getpid())])
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
                for extent in range(1, 1501):
                    sender.sendto(runtime.EVENT.pack(1, 2, 0, 2, 0, 0, 1, 5, extent, 0), str(root/"s/events.sock"))
            runtime.Cluster.discard_unsynced_wal(cluster)
            disk.close()
            self.assertEqual((root/"d1/000005.log").stat().st_size, 1500)

    def test_close_reports_and_does_not_raise(self):
        with tempfile.TemporaryDirectory() as folder:
            cluster = runtime.Cluster.__new__(runtime.Cluster)
            vars(cluster).update(load_stderr=None, raw=Path(folder), up={"d1"}, names={"d1":"n"}, networks=["net"],
                                 events=[], disks={}, path=Path(folder)/"missing")
            with patch.object(runtime, "docker", side_effect=subprocess.CalledProcessError(1, "docker", stderr=b"busy")):
                cluster.close()
            self.assertIn("busy", (Path(folder)/"cleanup-problems.json").read_text())

    def test_engine_failure_is_retried_and_a_command_failure_is_not(self):
        for codes, calls in (([125, 0, 0], 3), ([0], 1)):
            with patch.object(runtime, "docker", side_effect=[Mock(returncode=code) for code in codes]) as docker:
                runtime.start("name", "image")
                self.assertEqual(docker.call_count, calls)

    def test_stopped_relay_member_is_unreachable(self):
        view = lambda **state: {"nodes":[dict(id="d1", health="isolated", **state)]}
        with patch.object(relay, "admin", return_value=view(reachable=False)):
            relay.stopped_view(None, "d1")
        with patch.object(relay, "admin", return_value=view(reachable=True)), self.assertRaises(relay.Violation):
            relay.stopped_view(None, "d1")


class Gateway:
    """http.md in memory. A defect named at construction changes one rule."""
    def __init__(self, defect=None):
        self.defect, self.records, self.receipts, self.lock = defect, {}, {}, threading.Lock()

    def __call__(self, _, body, timeout=20):
        with self.lock:
            return self.answer(body if isinstance(body, bytes) else json.dumps(body).encode())

    def error(self, code):
        return (400 if code == "INVALID_REQUEST" and self.defect != "http 200" else 200), \
            dict(status="error", code=code, definite=True, retryable=self.defect == "retryable")

    def decimal(self, text, low):
        if not isinstance(text, str) or not text.isdecimal() or not low <= int(text) < 1 << 64:
            return False
        return self.defect == "leading zero" or str(int(text)) == text

    def answer(self, payload):
        try:
            q, end = json.JSONDecoder().raw_decode(payload.decode())
            key, value = (base64.b64decode(q.get(field, ""), validate=True) for field in ("key", "value"))
        except (ValueError, binascii.Error):
            return self.error("INVALID_REQUEST")
        op, read = q["op"], q["op"].endswith("get")
        limit = (16 if op.startswith("object_") else 1) << 20
        session = q.get("session", "")
        if (end != len(payload) and self.defect != "trailing" or op.removeprefix("object_") not in ("get", "put", "delete")
                or not 1 <= len(key) <= 4096 or len(value) > limit or not read and not (
                    self.decimal(q.get("sequence"), 1) and 0 < len(session) <= 128 and not set("/\0") & set(session)
                    and ("expected_version" not in q or self.decimal(q["expected_version"], 0)))):
            return self.error("INVALID_REQUEST")
        name = (op.startswith("object_"), key)
        version, current = self.records.get(name, (0, None))
        if read:
            if current is None:
                return self.error("NOT_FOUND")
            if self.defect == "torn" and len(current) == len(base64.b64encode(bytes(1 << 20))):
                current = current[:-8]+"AAAAAAA="
            return 200, dict(status="ok", definite=True, retryable=False, version=str(version), value=current)
        token = session, q["sequence"]
        if token in self.receipts:
            digest, version = self.receipts[token]
            return (200, dict(status="ok", definite=True, retryable=False, version=version)) if digest == q else self.error("SESSION_CONFLICT")
        if q.get("expected_version", str(version)) != str(version):
            return self.error("CONFLICT")
        if op.endswith("delete") and self.defect == "no tombstone" and not version:
            return self.error("NOT_FOUND")
        self.records[name] = version+1, None if op.endswith("delete") else q.get("value", "")
        self.receipts[token] = q, str(version+1)
        return 200, dict(status="ok", definite=True, retryable=False, version=str(version+1))


class InterfaceTests(unittest.TestCase):
    def exercise(self, defect=None):
        gateway = Gateway(defect)
        with patch.object(behavior, "wire", gateway):
            behavior.boundaries("", 7)
            behavior.overwrite_race("", 7)
            for request in behavior.requests_of(7, 31):
                gateway("", request)
            behavior.persisted("", 7)
            if defect == "lost receipts":
                gateway.receipts.clear()
                behavior.persisted("", 7)

    def test_interface_rules(self):
        self.exercise()
        for defect in ("http 200", "retryable", "leading zero", "trailing", "torn", "no tombstone", "lost receipts"):
            with self.subTest(defect=defect), self.assertRaises(AssertionError):
                self.exercise(defect)

    def test_an_orderly_stop_keeps_what_was_acknowledged(self):
        def rows(gateway):
            left = iter(range(12))
            def wire(base, body, timeout):
                if next(left, None) is None:
                    raise ConnectionRefusedError
                return gateway(base, body)
            with patch.object(behavior, "wire", wire), patch.object(behavior.time, "sleep"):
                return behavior.write_until_gone("", 3)
        def kept(lose=None):
            gateway = Gateway()
            written = rows(gateway)
            self.assertEqual([answer is None for _, answer in written], [False]*12+[True])
            if lose:
                getattr(gateway, lose).popitem()
            with patch.object(behavior, "wire", gateway):
                behavior.kept("", written)
        kept()
        for lose in ("records", "receipts"):
            with self.subTest(lose=lose), self.assertRaises(AssertionError):
                kept(lose)

    def test_admin_views(self):
        members = [f"d{i}" for i in range(1, 6)]
        routes = [dict(shard=s, leader=members[s % 5], replicas=[members[(s+i) % 5] for i in range(3)], epoch="1") for s in range(16)]
        nodes = [dict(id=m, health="ok", reachable=True, leaders=[r["shard"] for r in routes if r["leader"] == m]) for m in members]
        def check(nodes=nodes, routes=routes, cluster="trial"):
            def urlopen(url, timeout):
                body = routes if url.endswith("routes") else dict(cluster_id=cluster, nodes=nodes)
                answer = Mock(read=lambda: json.dumps(body).encode())
                answer.__enter__, answer.__exit__ = lambda *_: answer, lambda *_: None
                return answer
            with patch.object(behavior, "urlopen", urlopen):
                behavior.admin_views(["http://c1"], "trial")
        check()
        for change in (dict(cluster="other"), dict(routes=[dict(r, epoch=1) for r in routes]),
                       dict(nodes=[dict(n, reachable="yes") for n in nodes]), dict(nodes=[dict(n, leaders=[]) for n in nodes])):
            with self.assertRaises(AssertionError):
                check(**change)


if __name__ == "__main__":
    unittest.main()
