"""Offline regression fixtures for the public launch and rank observation boundaries."""
from contextlib import contextmanager
import io
import json
from pathlib import Path
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    from plan import request
    import verify
    from multinode import multinode_loader as loader
    from multinode import multinode_probe as probe
    from multinode import multinode_queries as queries
    from multinode import multinode_resources as resources
    from multinode import multinode_sockets as sockets
    from multinode import multinode_sandbox as sandbox
    from multinode.multinode_observe import worker_job
finally:
    del sys.path[:2]


class ResourceObservationTests(unittest.TestCase):
    def test_role_containers_do_not_write_kernel_core_files(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            (path / "venv/bin").mkdir(parents=True)
            (path / "venv/bin/python").touch()
            net = SimpleNamespace(tag="sandbox", identifier="net", addresses={
                name: f"192.0.2.{i}" for i, name in enumerate(sandbox.NODE_IDS, 1)})
            for name in sandbox.NODE_IDS:
                node = sandbox.Node(root, name, net, *([root] * 6))
                with patch.dict(sandbox.os.environ, CB_SINGLE_HOST_RUN="test", CB_F3_D3_IMAGE="image"), \
                        patch.object(sandbox, "docker", side_effect=RuntimeError("captured")) as docker:
                    with self.assertRaisesRegex(RuntimeError, "captured"):
                        node.start()
                    args = docker.call_args.args
                    self.assertEqual(args[args.index("--ulimit") + 1], "core=0:0")

    def test_observer_failure_retains_the_original_cause(self):
        observer = resources.DeploymentResources({}, None, ".")
        observer.thread = SimpleNamespace(join=lambda: None)
        observer.error = RuntimeError("filesystem observation queue overflowed")
        with self.assertRaisesRegex(RuntimeError, "filesystem observation queue overflowed"):
            observer.finish()


class CliEndpointTests(unittest.TestCase):
    def test_cli_uses_this_controllers_observed_url(self):
        for address, port in (("192.0.2.1", 8090), ("192.0.2.2", 8011)):
            with self.subTest(address=address), tempfile.TemporaryDirectory() as root:
                network = SimpleNamespace(tag="test", addresses={"controller": address})
                node = sandbox.Node(root, "controller", network, *([root] * 6))
                url = f"http://{address}:{port}"
                with patch.object(sandbox, "docker") as docker, patch.object(node, "pids", return_value={1}), \
                        patch.object(probe, "http", return_value=(200, {"ok": True})), \
                        patch.object(sandbox.subprocess, "Popen") as popen:
                    with self.assertRaises(RuntimeError):
                        node.command(probe.TRAINCTL, "submit")
                    docker.return_value = SimpleNamespace(returncode=0, stdout=json.dumps({"api_url": url}), stderr="")
                    probe.readiness({"controller": node}, 0)
                    self.assertEqual(docker.call_args.args, ("exec", node.id, probe.DEPLOY, "status"))
                    node.command(probe.TRAINCTL, "status", "job", "--json")
                    self.assertEqual(docker.call_args.args, ("exec", "--env=TRAIN_API_URL=" + url, node.id,
                                                            probe.TRAINCTL, "status", "job", "--json"))
                    node.popen(probe.TRAINCTL, "submit", "spec", "--json", environment=("PYTHONUNBUFFERED=1",))
                    self.assertEqual(popen.call_args.args[0][-8:], ["exec", "--env=PYTHONUNBUFFERED=1",
                                     "--env=TRAIN_API_URL=" + url, node.id, probe.TRAINCTL, "submit", "spec", "--json"])

    def test_foreign_endpoint_cannot_be_passed_to_cli(self):
        node = SimpleNamespace(name="controller", net=SimpleNamespace(addresses={"controller": "192.0.2.2"}),
                               command=lambda *a, **k: dict(exit_code=0, stdout='{"api_url":"http://192.0.2.9:8080"}'))
        with self.assertRaisesRegex(RuntimeError, "outside its namespace"):
            probe.readiness({"controller": node}, 0)
        self.assertFalse(hasattr(node, "train_api_url"))


class DiagnosticRestartTests(unittest.TestCase):
    @staticmethod
    def reply(ready, pid):
        return {"exit_code": 0, "stdout": json.dumps({"ready": ready, "runner_pid": pid})}

    def test_waits_for_ready_after_successful_status_during_respawn(self):
        replies = [{"exit_code": 1}, self.reply(False, None), self.reply(False, 10), self.reply(True, 12)]
        sequence = iter(replies)
        controller = SimpleNamespace(command=lambda *a, **k: next(sequence))
        with patch.object(queries.time, "sleep"), patch.object(queries, "daemon_pid", return_value=1012) as resolve:
            pid, polls = queries._wait_for_replacement(controller, 1010, 30)
        self.assertEqual((pid, polls), (1012, replies))
        resolve.assert_called_once_with(controller, 12)

    def test_does_not_extend_restart_deadline(self):
        controller = SimpleNamespace(command=lambda *a, **k: self.reply(False, None))
        with patch.object(queries.time, "monotonic", side_effect=[0, 0, 29.99, 30]), \
                patch.object(queries.time, "sleep") as pause, patch.object(queries, "daemon_pid") as resolve:
            with self.assertRaisesRegex(RuntimeError, "did not become ready"):
                queries._wait_for_replacement(controller, 1010, 30)
        self.assertAlmostEqual(pause.call_args.args[0], .01)
        resolve.assert_not_called()

    def test_ready_still_requires_a_distinct_live_runner(self):
        for value in (None, False, 0, -1):
            with self.subTest(pid=value), self.assertRaisesRegex(RuntimeError, "invalid authoritative"):
                queries._wait_for_replacement(SimpleNamespace(command=lambda *a, **k: self.reply(True, value)), 1010, 30)
        controller = SimpleNamespace(command=lambda *a, **k: self.reply(True, 10))
        with patch.object(queries, "daemon_pid", return_value=1010), self.assertRaisesRegex(RuntimeError, "retained"):
            queries._wait_for_replacement(controller, 1010, 30)


class LoaderTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.canonical = HERE / "grading/oracle_workload"
        self.plan = request()
        self.spec = self.plan["cases"][1]["job"]
        self.assertEqual(self.spec["world_size"], 2)

    def cohort(self):
        actors = [{"rank": r, "node": f"worker-{r}", "job_id": "job-test", "attempt_id": "a",
                   "world_size": 2, "job_file": self.spec, "end_ns": 10, "pid": 42 + r,
                   "script": "/opt/idd/train/train.py", "script_sha256": "probe"}
                  for r in range(2)]
        return SimpleNamespace(attempts=dict(enumerate(actors)), lock=threading.Lock(), probe_hash="probe")

    def test_loader_mount_uses_the_second_public_entrypoint_digest_only_in_isolation(self):
        task = HERE.parent / "environment/app/task"
        manifest = json.loads((task / "immutable.json").read_text())["files"]
        staged = loader.probe_workload(self.canonical, self.root / "probe")
        self.assertNotEqual(loader.digest(staged / "train.py"), loader.digest(self.canonical / "train.py"))
        for relative, expected in manifest.items():
            name = Path(relative).name
            self.assertEqual(loader.digest(task.parent / relative), expected)
            self.assertEqual(loader.digest(self.canonical / name), expected)
            selected = "codebase/workload/loader_probe.py" if name == "train.py" else relative
            self.assertEqual(loader.digest(staged / name), manifest[selected])

    def test_submit_does_not_depend_on_worker_payload_or_status_method(self):
        # This controller accepts the public submit call only. There is no
        # evaluator-accessible worker POST /status or custom launch protocol.
        def command(*argv):
            self.assertEqual(argv, (loader.TRAINCTL, "submit", "/run/idd/inputs/loader.job", "--json"))
            self.assertEqual(json.loads((self.root / "inputs/loader.job").read_text()), self.spec)
            return {"exit_code": 0, "stdout": '{"job_id":"job-test"}'}

        controller = SimpleNamespace(idd=self.root, command=command)
        with patch.object(loader, "RankOutput") as trace:
            output = trace.return_value.__enter__.return_value
            output.directory = self.root
            output.terminal_wait.side_effect = lambda actor: {"trace": str(actor["pid"])}
            for pid in (42, 43):
                (self.root / str(pid)).write_text("123.000000 +++ exited with 0 +++\n")
            output.finish.return_value = [
                {"rank": r, "attempt_id": "a", "stream": "stdout", "text": json.dumps({"rank": r})}
                for r in (0, 1)]
            result = loader.run_probe(controller, self.cohort(), self.root, self.plan["loader_probes"][1], self.spec)
        self.assertEqual(result["records"], [{"rank": 0}, {"rank": 1}])
        self.assertEqual(result["exit_codes"], [0, 0])

    def test_missing_or_unbound_trace_never_establishes_coverage(self):
        for field, value in (("job_id", "other"), ("attempt_id", "other"), ("script_sha256", "train"),
                             ("node", "worker-0"), ("rank", 0), ("job_file", {}), ("world_size", 4)):
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                audit = self.cohort()
                audit.attempts[1][field] = value
                loader.wait_cohort(audit, "job-test", self.spec, timeout=0)
        audit = self.cohort()
        del audit.attempts[1]
        with self.assertRaises(TimeoutError):
            loader.wait_cohort(audit, "job-test", self.spec, timeout=0)

    def test_exit_barrier_only_pauses_after_all_outputs_and_always_resumes(self):
        events = []
        controller = SimpleNamespace(cg=self.root, container_id="probe-ctl")
        (self.root / "cgroup.events").write_text("populated 1\nfrozen 1\n")
        audit = self.cohort()
        actors = list(audit.attempts.values())
        for actor in actors:
            del actor["end_ns"]
            actor["start_time_ticks"] = actor["pid"] + 10

        @contextmanager
        def hold(_, actor):
            events.append(("hold", actor["rank"]))
            try:
                yield
            finally:
                events.append(("release", actor["rank"]))

        def command(verb, name, **kwargs):
            events.append((verb, name))

        with patch.object(loader, "hold_rank", hold), patch.object(loader, "docker", command), \
                patch.object(loader, "probe_rows", side_effect=[20, 19, 20]):
            with self.assertRaisesRegex(RuntimeError, "trace failed"):
                with loader.exit_barrier(controller, audit, None, self.root) as synchronize:
                    synchronize(actors)
                    self.assertEqual(events, [("hold", 0)])
                    synchronize(actors)
                    synchronize(actors)
                    self.assertEqual(events, [("hold", 0), ("hold", 1), ("pause", "probe-ctl"),
                                              ("release", 1), ("release", 0)])
                    raise RuntimeError("trace failed")
        self.assertEqual(events[-1], ("unpause", "probe-ctl"))
        proof = json.loads((self.root / "exit-barrier.json").read_text())
        self.assertEqual([r["pid"] for r in proof["ranks"]], [42, 43])

    def test_duplicate_attempts_cannot_reach_the_exit_barrier(self):
        audit = self.cohort()
        audit.attempts[2] = dict(audit.attempts[0], attempt_id="second")
        with self.assertRaisesRegex(RuntimeError, "ambiguous"):
            loader.wait_cohort(audit, "job-test", self.spec, timeout=0, synchronize=self.fail)

    def test_live_probe_counts_only_complete_leader_stdout_lines(self):
        path = self.root / "pid-42-10.42"
        actor = {"pid": 42, "start_time_ticks": 10}
        output = SimpleNamespace(directory=self.root)
        line = '123.000000 write(1, ""..., 3) = 3\n'
        path.write_text(line)
        self.assertEqual(loader.probe_rows(output, actor), 0)
        path.write_text(line + " | 00000  7b 7d 0a" + " " * 40 + "|\n")
        self.assertEqual(loader.probe_rows(output, actor), 1)

    def test_first_probe_failure_preserves_remaining_plan_and_real_workload(self):
        args = SimpleNamespace(out=self.root, canonical_workload=self.canonical)
        training = (self.canonical / "train.py").read_bytes()
        observed = []

        @contextmanager
        def nodes(staged, *unused, directory):
            self.assertNotEqual(staged.canonical_workload, self.canonical)
            for path in self.canonical.glob("*.py"):
                source = self.canonical / "loader_probe.py" if path.name == "train.py" else path
                self.assertEqual((staged.canonical_workload / path.name).read_bytes(), source.read_bytes())
            yield {"controller": object()}, SimpleNamespace(rejected=[]), SimpleNamespace()

        def run(controller, audit, directory, probe, spec):
            observed.append((spec["seed"], spec["world_size"]))
            if len(observed) == 1:
                raise RuntimeError("HTTP 400 invalid rank/world_size")
            return {"request": probe}

        capture = {"deployment": {"readiness": ["original"]}, "loader_probes": [], "tamper_events": []}
        with patch.object(loader, "started_nodes", nodes), patch.object(loader, "readiness", return_value=[]), \
                patch.object(loader, "run_probe", run):
            loader.collect_loaders(args, self.plan, capture, self.root / "private", None, None, None)
        self.assertEqual(observed, [(17, w) for w in (1, 2, 4)])
        self.assertEqual(len(capture["loader_probes"]), 2)
        self.assertEqual(capture["probe_errors"][0]["id"], "loader-0")
        self.assertEqual(capture["deployment"]["readiness"], ["original"])
        self.assertEqual((args.canonical_workload / "train.py").read_bytes(), training)
        self.assertEqual(self.plan, request())
        with self.assertRaisesRegex(verify.MissingEvidence, "2/3.*loader-0.*HTTP 400"):
            verify.loader_evidence(capture)

    def test_all_loader_exit_and_rank_bindings_are_mandatory(self):
        rows = [{"request": probe, "records": [{"rank": 0}], "source_ranks": [0],
                 "exit_codes": [0] * probe["world_size"], "exec_trace_ref": "audit/processes.jsonl"}
                for probe in self.plan["loader_probes"]]
        capture = {"loader_probes": rows}
        self.assertEqual(len(verify.loader_evidence(capture)), 3)
        for key, value in (("source_ranks", [1]), ("exit_codes", [1]), ("request", rows[1]["request"])):
            with self.subTest(field=key), patch.dict(rows[0], {key: value}), self.assertRaises(verify.Failure):
                verify.loader_evidence(capture)

    def test_inline_spec_still_requires_matching_actual_job_file(self):
        path = "/data/jobs/job-x/job.json"
        actual = self.root / path.lstrip("/")
        actual.parent.mkdir(parents=True)
        actual.write_text(json.dumps(self.spec))
        argv = ["python", "train.py", "--job", path]
        launch = {"IDTRAIN_JOB_ID": "job-x"}
        for context in (path, actual.read_text()):
            launch["IDTRAIN_JOB_SPEC"] = context
            self.assertEqual(worker_job(self.root, argv, launch), self.spec)
        actual.write_text("{}")
        with self.assertRaises(ValueError):
            worker_job(self.root, argv, launch)
        actual.unlink()
        actual.symlink_to(self.canonical / "train.py")
        with self.assertRaises(OSError):
            worker_job(self.root, argv, launch)


class ObserverTests(unittest.TestCase):
    def test_kernel_store_without_private_environment(self):
        host = "198.18.0.3"
        actors = {(pid, 100): {"pid": pid, "rank": rank, "node": f"worker-{rank}", "attempt_id": "a"}
                  for rank, pid in enumerate((42, 43))}
        node = SimpleNamespace(name="worker-0", net=SimpleNamespace(addresses={"worker-0": host}))
        audit = SimpleNamespace(lock=threading.Lock(), attempts=actors, nodes={"worker-0": node})
        store = sockets.RendezvousSockets(audit, "unused")
        store.stream = io.StringIO()
        server = {"state": "0A", "local": ("::", 22001), "inode": 99}
        client = {"state": "01", "peer": (host, 22001)}
        with patch.object(store.closed, "wait", side_effect=[False, True]), \
                patch.object(sockets, "socket_inventory", side_effect=[[server, client], [client]]):
            store.watch()
        groups = store.bind([dict(actor) for actor in actors.values()])
        self.assertEqual(groups[0]["rendezvous_id"], groups[1]["rendezvous_id"])
        self.assertEqual(groups[1]["socket_refs"], [1, 2])
        store.observed[43, 100]["target"] = (host, 1234)
        with self.assertRaises(RuntimeError):
            store.bind(groups)
        self.assertEqual(sockets.local_store([client], host), (None, None))
        self.assertEqual(sockets.local_store([server, client, server], host), (None, None))

    def network(self):
        network = object.__new__(sandbox.Network)
        network.names, network.addresses, network.tag = {"worker-3": "ns"}, {"controller": "198.18.0.2"}, "test"
        return network

    def test_slot_hold_matches_endpoint_and_counts_only_its_rule(self):
        counters = '[90:122] -A INPUT --comment "unrelated"\n[7:990] -A INPUT --comment "test-hold-worker-3"'
        with patch.object(sandbox, "run", return_value=SimpleNamespace(stdout=counters)):
            release = self.network().hold_launch("worker-3", 8000, False)
        self.assertEqual(release["dropped_packets"], 7)
        match = release["rule"][release["rule"].index("--string") + 1]
        for verb in ("PUT", "POST", "GET"):
            self.assertIn(match, f"{verb} /launch HTTP/1.1")
        self.assertNotIn(match, "POST /fence HTTP/1.1")
        self.assertNotIn(match, "GET /status HTTP/1.1")


if __name__ == "__main__":
    unittest.main()
