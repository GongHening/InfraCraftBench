# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regressions for service topology, fault targets and independent SDK evidence."""
import contextlib
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import deployment
from evidence import Violation
from fleet import DEVICES, Fleet, b64, write_json
from listeners import listener_ports
import sdk_checks
import trial


class Topology(unittest.TestCase):
    @patch("fleet.cpu_partition", return_value=([], [], [], [], []))
    def test_pair_reuses_salt_even_after_exhaustion(self, _partition):
        def salts(side, pair):
            plan = {"calls": [], "seed": 11}
            fleet = Fleet(self.root / side, None, None, plan, side, "image", pair)
            first = fleet.salt
            with patch("trial.full_length_bodies", side_effect=[trial.Exhausted(), {}]):
                trial.select_full_length(plan, fleet)
            self.assertEqual(len(first), 16)
            self.assertNotEqual(fleet.salt, first)
            return first, fleet.salt

        a = salts("submission", "pair")
        self.assertEqual(a, salts("reference", "pair"))
        self.assertNotEqual(a, salts("other", "another"))
        self.assertNotEqual(salts("standalone", None), salts("standalone-again", None))

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.fleet = f = Fleet.__new__(Fleet)
        f.root = f.built = f.runtime = self.root
        f.containers = {}
        f.stack = contextlib.ExitStack()
        f.container_lock = threading.Lock()
        f.namespace = "isolated"
        f.participant_cpus = (1, 2)
        f.run_id = "run"
        f.image = "toolchain"
        f.cli = Mock(return_value=SimpleNamespace(stdout="container-id"))
        f.started = Mock(return_value={"exit": None})
        f.kill = Mock(return_value=101)
        f.restart = Mock()
        self.agents = {node: SimpleNamespace(processes={"other": "svc-" + node}) for node in ("ctl", *DEVICES)}
        self.agents["ctl"].processes = {"usage": "u", "router": "r", "registry": "p"}
        self.agents["d1"].processes["aux"] = "aux"
        self.hosts = {node: f"192.0.2.{i}" for i, node in enumerate(self.agents, 1)}
        f.address = lambda label, port: (self.hosts[label.removeprefix("net-")], port)
        f.listener_ports = lambda node, label: {"r": [9000], "p": [8090], "u": [8095],
                                                 "svc-d1": [9333], "aux": [8500]}[label]
        f.endpoints = {"services": {"llm": ["ctl:9000"], "admin": ["192.0.2.1:7777"],
                                    "engine": [n + ":9333" for n in reversed(DEVICES)]}}
        self.trial = trial.Trial.__new__(trial.Trial)
        self.trial.fleet = f
        self.trial.clock = SimpleNamespace(now=lambda: 1, ns=lambda n: n, at=Mock())
        self.trial.faults = []
        self.trial.raw_faults = []

    @patch("deployment.client_mounts", return_value=[])
    def test_control_node_shared_network_private_service_ids(self, _mounts):
        f = self.fleet
        agent = deployment.Agent.__new__(deployment.Agent)
        agent.fleet, agent.node, agent.processes, agent.observations, agent.sealed = f, "ctl", {}, [], False
        for name in ("router", "registry", "usage", "../device-d1"):
            definition = dict(name=name, command=["./start"], env={}, restart="on-failure")
            self.assertEqual(agent.start_service(definition)["name"], name)
            argv = f.cli.call_args.args
            self.assertEqual(argv[argv.index("--network") + 1], "container:isolated-net-ctl")
            self.assertNotIn("--network-alias", argv)
            self.assertNotIn(name, argv)
            self.assertIn(f"type=bind,src={self.root}/ctl-data,dst=/data", argv)
            self.assertLessEqual(float(argv[argv.index("--cpus") + 1]) * len(agent.processes), 2)
        self.assertEqual(len(f.containers), 4)
        self.assertTrue(all("/" not in label for label in f.containers))
        with self.assertRaises(ValueError):
            agent.start_service(definition)
        with self.assertRaises(ValueError):
            f.container("test", "device-d1", ["x"], trusted=True, node_network="ctl")

    def test_real_listeners_only(self):
        for pid in ("1", "2"):
            (self.root / pid / "fd").mkdir(parents=True)
        (self.root / "1/fd/5").symlink_to("socket:[123]")
        (self.root / "2/fd/8").symlink_to("socket:[456]")
        (self.root / "net").mkdir()
        (self.root / "net/tcp").write_text("header\n0: 0:2000 - 0A - - - - - 123\n1: 0:2001 - 01 - - - - - 456\n"
                                          "2: 0:2002 - 0A - - - - - 789\n")
        self.assertEqual(listener_ports(self.root), [8192])

    def test_endpoints_and_faults(self):
        f = self.fleet
        deployment.bind_endpoints(f, self.agents)
        self.assertEqual(f.router, ("192.0.2.1", 9000))
        self.assertEqual(f.admin, [("192.0.2.1", 7777)])
        self.assertEqual(f.engines["d1"], ("192.0.2.2", 9333))
        self.assertEqual(f.owners["ctl"], "r")
        for i in range(3):
            self.trial.fault(dict(id=f"f-service-kill-{i}", kind="SERVICE_KILL", target="ctl"))
        self.assertEqual([x.args[0] for x in f.kill.call_args_list], ["p", "r", "u"])
        self.assertEqual([x.args[0] for x in f.restart.call_args_list], ["p", "r", "u"])
        self.trial.fault(dict(id="f-engine-kill", kind="ENGINE_KILL", target="d1"))
        f.kill.assert_called_with("svc-d1")
        f.restart.assert_called_with("svc-d1", "d1")
        f.rpc = Mock(return_value=dict(status={"code": "OK"}, epoch=2, t_ns=5))
        self.trial.fault(dict(id="f-node-down", kind="NODE_DOWN", target="d1", until_ms=20000))
        self.assertEqual([x.args[0] for x in f.kill.call_args_list[-2:]], ["svc-d1", "aux"])
        self.assertEqual([x.args[0] for x in f.restart.call_args_list[-2:]], ["svc-d1", "aux"])
        self.trial.clock.at.assert_called_once_with(20000)
        f.rpc.assert_called_once_with("d1", "Wipe")
        # Only the service that listens on the llm address holds client connections.
        self.assertEqual([row["detail"]["disruptions"][0]["front"] for row in self.trial.faults[:3]], [False, True, False])

    def test_busiest_device(self):
        self.fleet.rpc = Mock(return_value=dict(status={"code": "OK"}, epoch=2))
        counts = {"d1": 3, "d2": 5, "d3": 5, "d4": 0}
        with patch("trial.native.active_counts", return_value=counts):
            self.trial.fault(dict(id="f-reset", kind="RESET", target="busiest", at_ms=970000))
        self.trial.clock.at.assert_called_once_with(970000)
        self.fleet.rpc.assert_called_once_with("d2", "Reset", public=True)
        fault, = self.trial.faults
        self.assertEqual((fault["target"], fault["detail"]["open_sequences"], fault["detail"]["epoch"]), ("d2", counts, 2))

    def test_disturbed_transfers(self):
        self.trial.by_release = {"ja-1-r3": {"blob_prefix": "adapters/sim-7b-v1/ja-1/r3/"},
                                 "ja-2-r3": {"blob_prefix": "adapters/sim-7b-v1/ja-2/r3/"}}
        path = "/adapters/sim-7b-v1/ja-%d/r3/adapter-0000.bin"
        self.fleet.blob = Mock(heal=Mock(return_value=[(path % 2, "stalled", 7)]))
        self.trial.fault(dict(id="f-transfer", kind="TRANSFER", target="blobstore", at_ms=1, until_ms=946000,
                              transfers=[["ja-1-r3", "cut"], ["ja-2-r3", "stalled"]]))
        self.fleet.blob.disturb.assert_called_once_with({path % 1: "cut", path % 2: "stalled"})
        self.trial.clock.at.assert_called_once_with(946000)
        self.assertEqual(self.trial.faults[0]["detail"], {"transfers": [{"release": "ja-2-r3", "mode": "stalled", "at_ms": 7}]})

    def test_blob_transfers_are_attributed_to_the_originating_node(self):
        self.fleet.engines = {"d1": (self.hosts["d1"], 9333), "d2": (self.hosts["d2"], 9333)}
        self.trial.by_release = {"ja-1-r1": {"blob_prefix": "adapters/sim-7b-v1/ja-1/r1/"}}
        row = dict(peer=self.hosts["d2"], path="/adapters/sim-7b-v1/ja-1/r1/adapter-0000.bin", bytes=200,
                   status=200, started_ns=80, first_body_ns=90, ended_ns=102)
        self.fleet.blob_observations = [row, dict(row, status=401), dict(row, path="/other"), dict(row, ended_ns=99)]
        self.assertEqual(self.trial.downloads_at(100), [dict(node="d2", release="ja-1-r1", bytes=200,
                                                            started_ms=80, first_body_ms=90, ended_ms=102)])

    def test_reference_and_extended_fault_schedule(self):
        for names, expected in [(["router", "registry"], ["registry", "router", "registry"]),
                                (["combined"], ["combined"] * 3),
                                (["one", "two", "three", "four"], ["four", "one", "three", "two"])]:
            self.fleet.services = {"ctl": {name: name for name in names}}
            self.fleet.owners = {"ctl": names[0]}
            self.fleet.kill.reset_mock()
            for i in range(3):
                self.trial.fault(dict(id=f"f-service-kill-{i}", kind="SERVICE_KILL", target="ctl"))
            self.assertEqual([x.args[0] for x in self.fleet.kill.call_args_list], expected)

    def test_reject_foreign_host_and_ambiguous_listener(self):
        f = self.fleet
        for bad in ["127.0.0.1:8080", "outside:8080", "ctl:0", "d2:8080"]:
            f.endpoints["services"]["llm"] = [bad]
            with self.assertRaises(ValueError):
                deployment.bind_endpoints(f, self.agents)
        f.endpoints["services"]["llm"] = ["ctl:9000"]
        f.listener_ports = lambda node, label: [9000]
        with self.assertRaises(RuntimeError):
            deployment.bind_endpoints(f, self.agents)


def grammar_observations(seed, send_invalid=False):
    data = {"seed": seed}
    for lang in sdk_checks.LANGUAGES:
        rows = data[lang] = {"hello": {"lang": lang}}
        for name, case in sdk_checks.cases(sdk_checks.Fixture(seed)).items():
            if not name.startswith("g-"):
                continue
            args = case["args"]
            row = rows[name] = dict(started_ms=0, ended_ms=5, requests=[], reply={"result": "ok"})
            if name.startswith("g-invalid"):
                row["reply"] = dict(result="error", code="invalid_adapter_ref", attempts=0)
                if not (lang == "python" and send_invalid and args["adapter"] == "a\n"):
                    continue
            row["requests"].append(dict(peer="192.0.2.10", method="POST", path="/v1/chat/completions",
                                        headers={"x-juniper-request-id": args["request_id"]}, arrived_ms=2,
                                        body_b64=b64(json.dumps({"adapter": args["adapter"]}).encode())))
    return data


class SDK(unittest.TestCase):
    def test_each_budget_retry_wait_counts(self):
        for lang in sdk_checks.LANGUAGES:
            case = sdk_checks.cases(sdk_checks.Fixture(11))["r-budget"]
            args = case["args"]
            requests = [dict(headers={"idempotency-key": args["idempotency_key"],
                                     "x-juniper-request-id": args["request_id"]}, body_b64="",
                             arrived_ms=at, replied_ms=at + 5) for at in (0, 1005, 2410)]
            record = dict(reply={"attempts": 3}, requests=requests)
            with patch("sdk_checks._cases", return_value=[(lang, "r-budget", case, record)]):
                self.assertEqual(sdk_checks.retries({})["sdk_retry_max_ms"], 1400)
                for index in (1, 2):
                    with self.subTest(lang=lang, attempt=index), self.assertRaisesRegex(Violation, "before Retry-After"):
                        requests[index]["arrived_ms"] -= 500
                        try:
                            sdk_checks.retries({})
                        finally:
                            requests[index]["arrived_ms"] += 500

    def test_wire_proof_and_negatives(self):
        observations = grammar_observations(529177)
        sdk_checks.grammar(observations)
        self.assertIsNone(sdk_checks.invalid_request_proof(observations, "192.0.2.10"))
        observations = grammar_observations(529177, True)
        with self.assertRaises(Violation):
            sdk_checks.grammar(observations)
        self.assertIn("g-invalid-", sdk_checks.invalid_request_proof(observations, "192.0.2.10"))
        self.assertIsNone(sdk_checks.invalid_request_proof(observations, "192.0.2.11"))
        row = next(row for name, row in observations["python"].items()
                   if name.startswith("g-invalid") and row["requests"])
        row["requests"][0]["body_b64"] = b64(b'{"adapter":"a"}')
        self.assertIsNone(sdk_checks.invalid_request_proof(observations, "192.0.2.10"))

    def test_sdk_matrix_survives_deployment_error(self):
        seed = 529177
        grading = Path(__file__).parent
        profile = json.loads((grading.parent / "profile.json").read_text())

        def matrix(source, out, env, seed, **kwargs):
            observations = grammar_observations(seed, True)
            write_json(out / f"sdk-observations-{seed}.json", observations)
            return observations

        class BrokenDeployment(contextlib.AbstractContextManager):
            def __init__(self, path, *args):
                path.mkdir()
                self.gateway = "192.0.2.1"
                self.built = path

            def start(self, keys):
                raise failure

            def container(self, *args, **kwargs):
                return "sdk-client"

            def address(self, name, port):
                return "192.0.2.10", port

            salt = b""

            def __exit__(self, *exc):
                pass

        cases = [(True, RuntimeError("deploy failed"), "INCONCLUSIVE"), (False, RuntimeError("deploy failed"), "INCONCLUSIVE"),
                 (True, deployment.DeploymentFailure("deploy.sh up exited with 1"), "FAIL")]
        for submitted, failure, regression in cases:
            with tempfile.TemporaryDirectory() as root, patch("fleet.Fleet", BrokenDeployment), \
                    patch("trial.authored_plans", return_value={seed: {}}), patch("trial.select_full_length"), \
                    patch("sdk_checks.run", matrix):
                config = SimpleNamespace(out=Path(root), runtime=None, submission="source" if submitted else None)
                result = dict(seeds=[seed], evidence=[], status="INCONCLUSIVE", complete=False,
                              success=None, score_valid=False,
                              checks=[dict(row, status="INCONCLUSIVE") for row in profile["checks"]])
                trial.evaluate(config, grading, None, "digest", "image", "id", result)
                statuses = {row["id"]: row["status"] for row in result["checks"]}
                self.assertEqual(statuses["S12-REG-001"], regression)
                self.assertEqual(statuses["S12-NAM-001"], "INCONCLUSIVE")
                self.assertEqual(statuses["S12-SDK-003"], "FAIL")
                self.assertFalse(result["complete"])
                self.assertEqual("verified_failure" in result, submitted)
                if not submitted:
                    self.assertEqual((result["status"], result["success"]), ("FAIL", False))
                else:
                    self.assertIsNone(result["success"])
                    self.assertEqual(result["status"], "INCONCLUSIVE")
                    self.assertFalse(result["score_valid"])
                    proof, = result["verified_failure"]["evidence"]
                    self.assertIn(proof, result["evidence"])
                    self.assertTrue((config.out / proof).is_file())
