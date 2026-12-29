# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline coverage for the deployment endpoint and kernel partition receipts."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import single_host
from checks_core import regression
from evidence import Evidence, Failure, Missing, NS
from faults import Faults
from observe import Observer
from partition import Partition


class SelftestEndpoint(unittest.TestCase):
    def run_smoke(self, exit_code):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app = root / "app"
            app.mkdir()
            (app / "marker").write_text("built")
            controls = root / "controls"
            controls.mkdir()
            topology = root / "topology.json"
            endpoint = "http://controller:7400"
            topology.write_text(json.dumps({"controller_api": endpoint}))
            cluster = Mock(ids={"controller": "controller-test"}, topology=topology, controls=controls)
            cluster.start.return_value = []

            def docker_run(name, *args, **kwargs):
                self.assertEqual(args[args.index("--network") + 1], "container:controller-test")
                mounts = {v.split(":")[1]: Path(v.split(":")[0]) for i, v in enumerate(args) if args[i-1] == "-v"}
                self.assertEqual(json.loads(mounts["/endpoints.json"].read_text()), {"controller_api": endpoint})
                self.assertEqual((mounts["/opt/app"] / "marker").read_text(), "built")
                (mounts["/opt/app"] / "marker").write_text("changed")
                (mounts["/out"] / "junit.xml").write_text('<testsuite><testcase name="smoke"/></testsuite>')
                return exit_code, "smoke"

            with patch.object(single_host, "Cluster", return_value=cluster), patch.object(single_host, "Observer"):
                result = single_host.run_selftest(Mock(run=docker_run), None, app, root)
            self.assertEqual((app / "marker").read_text(), "built")
            self.assertTrue((root / result["junit"]).is_file())
            self.assertEqual(result["exit_code"], exit_code)
            return result

    def test_topology_address_and_private_workspace(self):
        self.run_smoke(0)

    def test_nonzero_exit_still_fails(self):
        result = self.run_smoke(1)
        with self.assertRaisesRegex(Failure, "selftest.sh exited 1"):
            e = Evidence({"cases": []}, capture={"selftest": result})
            with patch("checks_core.status_claims"):
                regression(e, 1907)


def ruleset(table, address):
    rows = [{"table": {"family": "ip", "name": table}}]
    for name, hook, field, packets in (("incoming", "input", "saddr", 0), ("outgoing", "output", "daddr", 13)):
        rows.append({"chain": {"family": "ip", "table": table, "name": name, "hook": hook,
                               "prio": -10, "type": "filter", "policy": "accept"}})
        expr = [{"match": {"op": "==", "left": {"payload": {"protocol": "ip", "field": field}},
                           "right": address}}, {"counter": {"packets": packets, "bytes": packets * 60}},
                {"drop": None}]
        rows.append({"rule": {"family": "ip", "table": table, "chain": name, "expr": expr}})
    return {"nftables": rows}


class LinkPartition(unittest.TestCase):
    def setUp(self):
        self.plan = {"kind": "partition", "id": "partition-1907", "seed": 1907, "spec": {},
                     "faults": [{"id": "f0", "kind": "link_drop", "duration_seconds": 75,
                                 "trigger_step": 4, "link": [1, 2]}]}
        self.addresses = {f"worker-{i}": f"10.19.0.{10 + i}" for i in range(4)}
        self.peers = [{"role": "stage", "env": {"HERON_STAGE": str(stage), "HERON_STAGES": "4",
                                               "HERON_JOB_ID": "job", "HERON_ATTEMPT_ID": "a1"},
                       "node": f"worker-{worker}", "pid": stage + 100, "start_ns": 10, "end_ns": None}
                      for stage, worker in enumerate([1, 3, 0, 2])]
        self.observer = Observer(SimpleNamespace(info={n: {"address": a} for n, a in self.addresses.items()}), None)
        self.observer.processes = dict(enumerate(self.peers))
        self.observer.audit = [{"record": {"event": "fwd_begin", "step": 4}, "pid": 100}]
        self.observer.process = Mock(return_value=True)
        self.detail = {"nodes": ["worker-3", "worker-0"], "addresses": ["10.19.0.13", "10.19.0.10"],
                       "table": "s19_test", "netns": 50001, "ruleset": ruleset("s19_test", "10.19.0.10"),
                       "sample_ns": 76 * NS, "dropped_packets": {"incoming": 0, "outgoing": 13}}

    def evaluate(self, detail):
        fault = {**self.plan["faults"][0], "attempt_id": "a1", "at_ns": NS, "release_ns": 76 * NS + 100,
                 "effective": True, "detail": json.dumps(detail)}
        case = {**self.plan, "job_id": "job", "outcome": "collected", "deployment": {"addresses": self.addresses},
                "processes": self.peers, "faults": [fault]}
        return Evidence({"cases": [self.plan]}, capture={"cases": [case]}).case(case["id"])

    def test_kernel_evidence_without_http_probe(self):
        self.assertEqual(self.evaluate(self.detail)["outcome"], "collected")

    def test_incomplete_or_wrong_receipts_are_missing(self):
        for mutation in ("old_proxy", "scope", "duration", "one_way", "wrong_peer", "no_drop", "different_count"):
            with self.subTest(mutation=mutation), self.assertRaises(Missing):
                detail = deepcopy(self.detail)
                rows = detail["ruleset"]["nftables"]
                if mutation == "old_proxy":
                    detail = {"blocked_calls": 8, "closed_peer_requests": 1}
                elif mutation == "scope":
                    detail["nodes"] = ["worker-1", "worker-2"]
                elif mutation == "duration":
                    detail["sample_ns"] -= 1
                elif mutation == "one_way":
                    del rows[2]
                elif mutation == "wrong_peer":
                    rows[-1]["rule"]["expr"][0]["match"]["right"] = "10.19.0.11"
                elif mutation == "no_drop":
                    rows[-1]["rule"]["expr"][1]["counter"]["packets"] = 0
                    detail["dropped_packets"]["outgoing"] = 0
                else:
                    detail["dropped_packets"]["outgoing"] = 10
                self.evaluate(detail)

    def test_trigger_uses_actual_placement_and_waits_for_release(self):
        faults = Faults(self.plan, self.observer, "job")
        with patch("faults.Partition") as factory:
            partition = factory.return_value
            partition.detail, partition.at_ns = self.detail, NS
            faults.visit([])
            factory.assert_called_once_with(self.observer, self.peers[1:3])
            partition.start.assert_called_once_with(75)
            self.assertFalse(faults.rows[0]["effective"])
            partition.released.done.return_value = True
            partition.released.result.return_value = 76 * NS + 100
            faults.visit([])
            self.assertTrue(faults.rows[0]["effective"])
            self.assertEqual(faults.rows[0]["release_ns"], 76 * NS + 100)

    def test_refuse_host_network(self):
        with patch("partition.open"), patch("partition.os.fstat", return_value=Path("/proc/self/ns/net").stat()):
            with self.assertRaises(RuntimeError):
                Partition(self.observer, self.peers[1:3])

    def test_bidirectional_install_and_cleanup_on_counter_error(self):
        with patch("partition.open"), patch("partition.os.path.samestat", return_value=False):
            partition = Partition(self.observer, self.peers[1:3])
        with patch.object(partition, "nft", side_effect=["", "bad JSON", ""]) as nft:
            partition.start(0)
            with self.assertRaises(ValueError):
                partition.close()
            script = nft.call_args_list[0].kwargs["script"]
            self.assertIn("ip saddr 10.19.0.10 counter drop", script)
            self.assertIn("ip daddr 10.19.0.10 counter drop", script)
            self.assertNotIn("7401", script)
            self.assertEqual(nft.call_args_list[-1].args, ("delete", "table", "ip", partition.table))
