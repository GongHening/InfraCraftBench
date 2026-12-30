# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Each assertion over local observations accepts a compliant record and rejects a violation."""
import copy
import os
from pathlib import Path
import random
import tempfile
from types import SimpleNamespace
import unittest

import cluster
import large_file
import local_checks
import oracle
import scenarios
from common import CHUNK, run_predicate

NOT_FOUND = {"status": 404, "code": "NOT_FOUND"}


class Case(unittest.TestCase):
    def accepts(self, function, plans):
        status, detail = run_predicate(function, SimpleNamespace(local={(1, k): v for k, v in plans.items()}), 1)
        self.assertEqual(status, "PASS", detail)

    def rejects(self, function, plans, change, status="FAIL"):
        plans = copy.deepcopy(plans)
        change(plans)
        got = run_predicate(function, SimpleNamespace(local={(1, k): v for k, v in plans.items()}), 1)
        self.assertEqual(got[0], status, got[1])


class RegressionTests(Case):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        junit = Path(directory.name) / "junit.xml"
        junit.write_text("<testsuite><testcase/></testsuite>")
        record = {"root": "R1", "model": "sim-local", "version": "r1", "state": "published", "blocked_reason": None, "path": "/c/releases/R1",
                  "total_chunks": 1, "verified_chunks": 1, "bytes_on_disk": 9, "leases": 0}
        node = {"releases": {"status": 200, "body": {"node": "n01", "releases": [record, dict(record, root="R0", version="r0")]}},
                "release": {"status": 200, "body": record}, "unknown_release": NOT_FOUND, "version": {"status": 200, "state": "ready"},
                "unknown": NOT_FOUND, "pin": {"status": 201}, "unpin": {"status": 204}, "unpin_again": {"status": 404},
                "load": {"open": {"ok": True}, "stream": {"ok": True, "files": {"f": {"length": 5, "received": 5, "sha256": "s"}}}}}
        errors = {name: {"status": s, "code": c} for name, (s, c) in local_checks.ROLLOUT_ERRORS.items()}
        self.plans = {"basic": {
            "nodes": ["n01"], "deploy": {"rc": 0, "ready": {"n01": True}, "pids": {"n01": 7}, "seconds": 1,
                                         "endpoints": {"nodes": {"n01": "u"}, "origin": "u", "controller": "u"}},
            "releases": {"r0": {"root": "R0", "chunks": ["c0"]}, "r1": {"root": "R1", "chunks": ["c1"], "sha256": {"f": "s"}, "files": {"f": 5}}},
            "rollouts": [{"label": label, "terminal": "completed"} for label in ("r0", "r1")],
            "selftest": {"rc": 0, "junit": str(junit)}, "stop": {"rc": 0, "leftover_ports": []},
            "probes": {
                "origin": {"releases": {"r1": {"v1": {"status": 200, "equal": True}}}},
                "regression": {
                    "range": {"status": 206, "ok": True}, "open_range": {"status": 206, "ok": True}, "bad_range": {"status": 416},
                    "missing_file": NOT_FOUND, "list": {"versions": {"r0": True, "r1": True, "r2": True}},
                    "unauthenticated": {"status": 401}, "unknown_model": NOT_FOUND,
                    "draft_manifest": {"status": 409, "code": "NOT_SEALED"}, "daemons": {"n01": node},
                    "rollout_list": {"status": 200, "expected_ids": ["a"], "ids": ["a"]}, "rollout_unknown": NOT_FOUND},
                "rollout_errors": dict(errors, valid={"status": 201, "code": None}),
                "sigterm": {"t_launch": 1, "t_ready": 2, "rc": -15, "seconds": 0.2}}}}

    def test_regression(self):
        self.accepts(local_checks.regression, self.plans)
        probes = lambda plans: plans["basic"]["probes"]
        for change in (
                lambda p: probes(p)["regression"].update(missing_file={"status": 500, "code": "INTERNAL"}),
                lambda p: probes(p)["regression"].update(bad_range={"status": 200}),
                lambda p: probes(p)["regression"]["open_range"].update(ok=False),
                lambda p: probes(p)["regression"]["daemons"]["n01"]["releases"]["body"]["releases"].pop(),
                lambda p: probes(p)["regression"]["daemons"]["n01"]["release"]["body"].update(verified_chunks=0),
                lambda p: probes(p)["regression"]["daemons"]["n01"].update(unknown_release={"status": 200, "code": None}),
                lambda p: probes(p)["rollout_errors"].update({"second active rollout": {"status": 201, "code": None}}),
                lambda p: probes(p)["rollout_errors"].update({"draft version": NOT_FOUND}),
                lambda p: probes(p)["sigterm"].update(rc=None, seconds=10.0),
                lambda p: probes(p)["sigterm"].update(rc=1),
                lambda p: probes(p)["sigterm"].update(seconds=4.0)):
            self.rejects(local_checks.regression, self.plans, change)


class LoaderTests(Case):
    def test_verification(self):
        def refusal(code, retryable=False):
            return {"open": {"ok": False, "code": code, "retryable": retryable}}
        stream = {"ok": True, "files": {"f": {"length": 5, "received": 5, "sha256": "s"}}}
        good = {"open": {"ok": True, "root": "R2"}, "stream": stream}
        leases = {"leases_before": {"status": 200, "ids": ["a"]}, "leases_after": {"status": 200, "ids": ["a"]}}
        release = {"r2": {"root": "R2", "sha256": {"f": "s"}, "files": {"f": 5}}}
        plans = {"skew": {"releases": release, "probes": {"skew_loads": {"n01": good}}}, "basic": {
            "nodes": ["n01"], "releases": release, "probes": {
                "loads": {"n01": good, "wrong_root": refusal("ROOT_MISMATCH"), "unknown_version": refusal("NOT_FOUND"), "active": good},
                "not_ready": {"node": "n01", "result": refusal("NOT_READY", True)},
                "loader_errors": {"no daemon": refusal("DAEMON_UNAVAILABLE", True)["open"],
                                  **{k: refusal("INVALID_ARGUMENT")["open"] for k in ("bad model name", "bad root", "bad ttl")}},
                "corrupt": dict(leases, applied=True, load=refusal("CORRUPT")),
                "damaged_manifest": dict(leases, load=refusal("CORRUPT")),
                "large_file": {"root": "L", "bytes": 9, "intact": {"ok": True, "root": "L", "files": {"f": 9}},
                               "flipped": refusal("CORRUPT")["open"]}}}}
        check = local_checks.loader_verification
        self.accepts(check, plans)
        probes = lambda p: p["basic"]["probes"]
        for change in (
                lambda p: probes(p)["not_ready"].update(result=refusal("NOT_READY", False)),
                lambda p: probes(p)["loads"].update(wrong_root=refusal("ROOT_MISMATCH", True)),
                lambda p: probes(p)["loader_errors"].update({"no daemon": {"ok": False, "code": None}}),
                lambda p: probes(p)["loader_errors"].update({"bad ttl": {"ok": True}}),
                lambda p: probes(p)["damaged_manifest"].update(load=good),
                lambda p: probes(p)["corrupt"].update(leases_after={"status": 200, "ids": ["a", "b"]}),
                lambda p: probes(p)["large_file"].update(flipped={"ok": True}),
                lambda p: probes(p)["large_file"].update(intact={"ok": False, "code": "CORRUPT"})):
            self.rejects(check, plans, change)

    def test_leases(self):
        sample = {"status": 200, "t": 1, "ours": [{"expires_in_ms": 4100}]}
        plans = {"basic": {"probes": {"lease": {
            "open": {"ok": True}, "held": [sample] * 3, "t_kill": 10, "after_kill": [{"status": 200, "t": 16, "ours": []}],
            "second_open": {"ok": True, "listed": [1]}, "other_close": {"ok": True, "status": 200, "listed": [1]},
            "close": {"ok": True}, "close_status": 200, "t_close": 20, "t_gone_after_close": 20.1, "pin_create": 201,
            "pin_listed": [{"expires_in_ms": None}], "pin_delete": 204, "pin_after": []}}},
            "crash": {"probes": {"orphan_lease": {
                "open": {"ok": True}, "held": {"status": 200, "ids": ["a"]}, "t_kill": 50, "restart": {"t_launch": 57, "t_ready": 58},
                "samples": [{"status": 200, "t": 58, "ids": ["a"]}, {"status": 200, "t": 62, "ids": []}]}}}}
        self.accepts(local_checks.loader_leases, plans)
        lease = lambda p: p["basic"]["probes"]["lease"]
        orphan = lambda p: p["crash"]["probes"]["orphan_lease"]
        for change in (lambda p: lease(p)["other_close"].update(listed=[]),
                       lambda p: lease(p)["held"][1]["ours"][0].update(expires_in_ms=1500),
                       lambda p: orphan(p)["samples"][1].update(ids=["a"]),  # a full TTL again after the restart
                       lambda p: orphan(p)["held"].update(ids=[]),
                       lambda p: orphan(p).update(restart={"t_launch": 57, "t_ready": None, "exit": 1})):
            self.rejects(local_checks.loader_leases, plans, change)
        self.rejects(local_checks.loader_leases, plans, lambda p: orphan(p)["samples"].pop(), "INCONCLUSIVE")

    def test_large_file_stand_in(self):
        """Drive the stand-in daemon as a loader would, without hashing two gigabytes."""
        test, opens = self, []

        class Engine:
            def open(self, url, model, version, root, handle):
                body = cluster.as_object(cluster.call("GET", f"{url}/v1/versions/{model}/{version}")[1])
                test.assertEqual((body["root"], body["state"]), (root, "ready"))
                status, raw, _ = cluster.call("POST", url + "/v1/leases", {"root": root, "holder": "h", "ttl_ms": 30000})
                test.assertEqual(status, 201)
                lease = url + "/v1/leases/" + cluster.as_object(raw)["lease_id"]
                test.assertEqual(cluster.call("PUT", lease)[0], 200)
                test.assertEqual(cluster.call("DELETE", lease)[0], 204)
                test.assertEqual(cluster.call("DELETE", lease)[0], 404)
                with open(Path(body["path"]) / "MANIFEST.json", "rb") as handle:
                    test.assertTrue(oracle.validate_manifest_bytes(handle.read(), root)[0])
                with open(Path(body["path"]) / "layers-00.bin", "rb") as handle:
                    test.assertEqual(os.fstat(handle.fileno()).st_size, large_file.SIZE)
                    handle.seek(2 ** 31)
                    opens.append(any(handle.read(CHUNK)))
                return {"ok": True}

            def close_release(self, handle):
                pass
        with tempfile.TemporaryDirectory() as work:
            large_file.probe(Engine(), work)
            self.assertEqual(os.listdir(work), [])
        self.assertEqual(opens, [False, True])


class DistributionTests(Case):
    def test_eviction_protection(self):
        blocked = {"node": "n04", "root": "R2", "t": 8, "body": {"state": "blocked", "blocked_reason": "NO_SPACE"}}
        lease, pin = {"lease_id": "a", "root": "R1"}, {"holder": "evaluator-evict-2", "root": "R3", "expires_in_ms": None}
        plans = {"evict": {
            "releases": {f"r{i}": {"root": f"R{i}", "sha256": {"f": "s"}, "files": {"f": 5}} for i in range(4)},
            "usage": [{"node": n, "bytes": 90} for n in ("n03", "n04")], "active": [{"node": "n04", "root": "R2", "t": 30}],
            "dirs": {"n04": {"R0": {}, "R1": {"gone_t": 21}, "R3": {"gone_t": None}}},
            "daemon_releases": [blocked, dict(blocked, t=16)],
            "probes": {"evict": {
                "node": "n04", "lru_node": "n03", "capacities": {"n03": 100, "n04": 100}, "pin": 201, "unpin": 204,
                "lease_open": {"open": {"ok": True}}, "other_load": {"close": {"ok": True}}, "t_close": 20,
                "kept_pin": 201, "kill": {"t": 10}, "restart": {"t_launch": 13, "t_ready": 14}, "engine": {"ok": True, "lease_lost": False},
                "leases_before": {"status": 200, "leases": [lease, pin]}, "leases_after": {"status": 200, "leases": [pin, lease]},
                "restream": {"ok": True, "files": {"f": {"length": 5, "received": 5, "sha256": "s"}}}}}}}
        check = local_checks.eviction_protection
        self.accepts(check, plans)
        # A pin that protects nothing, or a close that drops every lease of the process.
        self.rejects(check, plans, lambda p: p["evict"]["dirs"]["n04"]["R1"].update(gone_t=12))
        self.rejects(check, plans, lambda p: p["evict"]["usage"][0].update(bytes=101 + local_checks.BURST))
        self.rejects(check, plans, lambda p: p["evict"].update(fatal="the rollout of r2 ended early"))
        # The restarted daemon knows nothing about the lease, the pin or the paused download, or refuses a renewal.
        probe = lambda p: p["evict"]["probes"]["evict"]
        self.rejects(check, plans, lambda p: probe(p)["leases_after"].update(leases=[pin]))
        self.rejects(check, plans, lambda p: probe(p)["leases_after"].update(leases=[pin, dict(lease, lease_id="b")]))
        self.rejects(check, plans, lambda p: probe(p)["leases_after"].update(leases=[lease]))
        self.rejects(check, plans, lambda p: probe(p)["leases_after"].update(leases=[lease, dict(pin, expires_in_ms=5000)]))
        self.rejects(check, plans, lambda p: p["evict"]["daemon_releases"].pop())
        self.rejects(check, plans, lambda p: probe(p)["engine"].update(lease_lost=True))
        self.rejects(check, plans, lambda p: probe(p).pop("restart"), "INCONCLUSIVE")

    def test_eviction_schedule(self):
        """The pin, the lease and the pressure follow each other in this order, whichever nodes are drawn."""
        sizes, total = scenarios.SIZES, sum(scenarios.SIZES.values())
        capacities = [scenarios.evict_capacities(random.Random(i)) for i in range(12)]
        self.assertGreater(len({tuple(c) for c in capacities}), 1)
        for capacity in capacities:
            tight, lru = sorted(capacity.values())
            self.assertGreater(total, tight)  # r2 needs room even without r4
            self.assertLessEqual(total - sizes["r1"], tight)
            self.assertGreater(total + sizes["r3"], lru)
            self.assertGreater(total, lru)  # evicting r4 alone is not enough there
            self.assertLessEqual(total + sizes["r3"] - sizes["r1"], lru)

    def test_unheld_chunk_is_a_miss(self):
        chunk = dict(src="n01", dst="origin", t0=2, status=200, digest="d", complete=True, body_sha256="d", body_bytes=5,
                     node_header="n01", path="/v1/chunks/d")
        plans = {"basic": {
            "nodes": ["n01"], "t_end": 90, "rollouts": [{"label": "r2", "status": 201, "t_ack": 1, "terminal_t": 9}],
            "releases": {"r2": {"chunks": ["d"], "total_bytes": 5}}, "egress": [chunk], "fabric": [],
            "probes": {"unheld": {"node": "n03", "answers": [NOT_FOUND] * 3},
                       "peers": {"n01": {"held": [{"status": 200, "ok": True}], "unknown": NOT_FOUND, "malformed": {"status": 400}}}}}}
        self.accepts(local_checks.peer_api, plans)
        self.rejects(local_checks.peer_api, plans,
                     lambda p: p["basic"]["probes"]["unheld"]["answers"].__setitem__(1, {"status": 200, "code": None}))


class CanaryTests(Case):
    def setUp(self):
        nodes = ["n01", "n02", "n03", "n04"]

        def rollout(label, canary, soak, t):
            return {"label": label, "request": {} if soak == 30 else {"soak_seconds": soak},
                    "response": {"canary": canary, "soak_seconds": soak},
                    "reports": [{"node": n, "status": 200, "healthy": True, "t_sent": t} for n in canary]}
        obs = {"nodes": nodes, "releases": {"r1": {"root": "R1", "chunks": ["c1"]}, "r2": {"root": "R2", "chunks": ["c2"]}},
               "rollouts": [rollout("r1", nodes[:2], 30, 10), rollout("r2", ["n02"], 5, 60)],
               "dirs": {n: {"R1": {"verified": True, "first_t": 8}, "R2": {"verified": True, "first_t": 58}} for n in nodes},
               "active": [{"node": n, "root": r, "t": t} for n in nodes for r, t in (("R1", 9), ("R2", 59))],
               "egress": [{"src": "n03", "digest": "c1", "t0": 40.1}, {"src": "evaluator", "digest": "c2", "t0": 57},
                          {"src": "n03", "digest": "c2", "t0": 65.1}], "fabric": []}
        self.plans = {name: copy.deepcopy(obs) for name in ("basic", "abort", "skew")}

    def test_gate(self):
        check = local_checks.canary_gate
        self.accepts(check, self.plans)
        self.rejects(check, self.plans, lambda p: p["basic"]["rollouts"][0]["response"].update(canary=["n01"]))
        self.rejects(check, self.plans, lambda p: p["basic"]["egress"][0].update(t0=35))  # default soak cut short
        # The 1 s tolerance covers the observation of publication, not the report the evaluator itself sent.
        self.rejects(check, self.plans, lambda p: p["skew"]["egress"][2].update(t0=64.5))


class ControllerTests(Case):
    def test_status_stays_truthful_in_a_broken_plan(self):
        good = {"rollouts": [{"label": "r1", "status": 201, "id": "a", "response": {"root": "R1"}, "reports": []}],
                "releases": {"r1": {"root": "R1"}}, "nodes": ["n01"], "active": [{"node": "n01", "root": "R1", "t": 5},
                                                                             {"node": "n01", "root": "R1", "t": 9}],
                "dirs": {"n01": {"R1": {"verified": True, "first_t": 4}}},
                "controller": [{"rollout": "a", "status": 200, "t_done": 6, "body": {
                    "root": "R1", "state": "distributing", "nodes": [{"id": "n01", "state": "active"}]}}]}
        plans = {name: copy.deepcopy(good) for name in scenarios.PLANS if name != "shared-root"}
        plans["crash"]["fatal"] = "no terminal state"
        self.accepts(local_checks.controller_truth, plans)
        self.rejects(local_checks.controller_truth, plans, lambda p: p["crash"]["controller"][0].update(t_done=2))
        self.rejects(local_checks.controller_truth, plans, lambda p: p["crash"].update(controller=[]))


if __name__ == "__main__":
    unittest.main()
