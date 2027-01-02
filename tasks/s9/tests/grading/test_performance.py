"""Evaluator-only fixtures. No submission, processes or network required."""
import io
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

import cluster
import scenarios
from common import Missing, reduce, run_predicate
from evidence import NODES, PLANS
from local_checks import eviction_progress, plan, resume_local, rollback_common
from performance import collect, exemptions
from topology_checks import completion_one


class PerformanceTests(unittest.TestCase):
    def test_required_and_periodic_http_observations(self):
        url = "http://controller/healthz"
        for failure in (TimeoutError(), URLError(TimeoutError())):
            with patch("urllib.request.urlopen", side_effect=failure):
                self.assertEqual(run_predicate(cluster.call, "GET", url)[0], "INCONCLUSIVE")
                self.assertIsNone(cluster.sample_get(url, timeout=1)[0])
        with patch("urllib.request.urlopen") as request:
            request.return_value.read.side_effect = TimeoutError()
            with self.assertRaises(Missing):
                cluster.call("GET", url)
        rejected = HTTPError(url, 503, "Unavailable", {}, io.BytesIO(b"busy"))
        with patch("urllib.request.urlopen", side_effect=rejected):
            self.assertEqual(cluster.call("GET", url), (503, b"busy", {}))

    def test_deploy_requires_evidence_and_preserves_rejections(self):
        server = cluster.Cluster.__new__(cluster.Cluster)
        vars(server).update(build="", env={}, inventory_path="", state_dir="", logs="",
                            origin_port=1, controller_port=2, ids=[])
        for rc, second, expected in ((0, True, "INCONCLUSIVE"), (0, False, "FAIL"), (1, True, "FAIL")):
            with self.subTest(rc=rc, second=second), patch("cluster.run", return_value=(rc, 4)), \
                    patch("cluster.open", side_effect=FileNotFoundError), patch("urllib.request.urlopen") as request:
                run = scenarios.Run.__new__(scenarios.Run)
                run.cluster, run.obs = server, {"fatal": None}
                response = request.return_value
                response.status, response.headers = 200, {}
                response.read.return_value = json.dumps({"ready": second}).encode()
                request.side_effect = [URLError(TimeoutError())] * 3 + [response]
                try:
                    self.assertFalse(run.deploy())
                except Missing as exc:
                    run.obs["infra"] = str(exc)  # scenarios.execute records an incomplete observation.
                self.assertEqual(run.obs["deploy"]["ready"], {"origin": None, "controller": second})
                ctx = SimpleNamespace(local={(1, "basic"): run.obs})
                self.assertEqual(run_predicate(plan, ctx, 1, "basic")[0], expected)

    def test_all_nodes_in_every_seed(self):
        release = {"root": "root", "chunks": ["d"], "model": "m", "version": "v"}
        run = {"rollout": {"t_ack": 4, "terminal": {"state": "completed", "root": "root"}, "terminal_t": 906,
                           "response": {"canary": list(NODES[:2]), "strategy": "canary", "soak_seconds": 30}},
               "canary_reports": [{"node": n, "status": 200, "healthy": True, "t_sent": 110, "t_ack": 111,
                                   "body": {"accepted": True}}
                                  for n in NODES[:2]],
               "origin_requests": [], "fabric_requests": [{"src": "n03", "digest": "d", "t0": 141}],
               "completions": [{"node": n, "t_published": 5, "t_active": 100 if n in NODES[:2] else 905, "verified": True}
                               for n in NODES]}
        self.assertEqual(run_predicate(completion_one, release, run),
                         ("PASS", {"elapsed_s": 901, "gate": 140, "first_bulk": 141}))
        run["completions"][0]["verified"] = False
        failure, _ = run_predicate(completion_one, release, run)
        self.assertEqual(reduce(["PASS", failure, "PASS"]), "FAIL")
        run["completions"].pop(0)
        self.assertEqual(run_predicate(completion_one, release, run)[0], "INCONCLUSIVE")
        run["canary_reports"][0]["status"] = 409
        self.assertIn("healthy report", run_predicate(completion_one, release, run)[1])

    def test_export_only_complete_finite_samples(self):
        manifest = json.loads((Path(__file__).resolve().parents[1] / "performance.json").read_text())
        checks = json.loads(Path(__file__).with_name("checks.json").read_text())
        gates = {c["id"] for c in checks if c["gate"]}
        for spec in manifest.values():
            self.assertIn(spec["check"], gates)
            self.assertEqual(spec["direction"], "lower")
        seeds = (1, 2, 3)
        trials = {f"{plan}:{seed}": {"status": "PASS", "detail": {"elapsed_s": t}}
                  for plan in PLANS for seed, t in zip(seeds, (900, 800, 1000))}
        samples = [{"seed": seed, "status": "PASS", "detail": {"deploy_s": t}}
                   for seed, t in zip(seeds, (38, 39, 48))]
        rows = {"S9-ROL-001": {"gate": True, "status": "PASS", "detail": {"trials": trials}},
                "S9-REG-001": {"gate": True, "status": "PASS", "seeds": samples}}
        expected = {"rollout_" + plan.replace("-", "_") + "_s": 900 for plan in PLANS}
        self.assertEqual(collect(rows, seeds, manifest), dict(expected, deploy_s=39))
        del trials[f"healthy:{seeds[0]}"]
        del expected["rollout_healthy_s"]
        for invalid in (None, -1, False, float("inf"), float("nan")):
            samples[0]["detail"]["deploy_s"] = invalid
            self.assertEqual(collect(rows, seeds, manifest), expected)

    def test_durations_below_the_resolution_are_equal(self):
        rule = {"lease_close_s": {"check": "S9-LDR-002", "direction": "lower"}}
        for measured, exported in ((0, 2.0), (0.004, 2.0), (1.99, 2.0), (2.01, 2.01)):
            sample = {"seed": 1, "status": "PASS", "detail": {"lease_close_s": measured}}
            rows = {"S9-LDR-002": {"gate": True, "status": "PASS", "seeds": [sample]}}
            self.assertEqual(collect(rows, [1], rule), {"lease_close_s": exported})

    def test_eviction_and_restart(self):
        published = {"first_t": 123, "verified": True}
        obs = {"probes": {"evict": {"node": "n", "t_close": 3, "lru_node": "m", "lru_open": {"close": {"ok": True}}}},
               "dirs": {"n": {"old": {"gone_t": 33}, "new": published},
                        "m": {"old": {"gone_t": 20}, "opened": {"gone_t": None}, "new": published}},
               "rollouts": [{"label": "r2", "status": 201, "t_ack": 1, "terminal": "completed"}],
               "releases": {"r1": {"root": "old"}, "r2": {"root": "new", "chunks": ["d"], "total_bytes": 100},
                            "r4": {"root": "opened"}}}
        damaged = {"node": "m", "root": "new", "kill": {"listener_down": True, "t": 0}, "restart": {"t_launch": 3, "t_ready": 4},
                   "status": 200, "releases": [], "intact": False}
        ctx = SimpleNamespace(local={(1, "evict"): obs, (1, "crash"): obs, (1, "basic"): {"probes": {"damaged_restart": damaged}}})
        self.assertEqual(eviction_progress(ctx, 1), {"eviction_s": 30, "eviction_publish_s": 120})
        # Evicting by publication order removes the release that was opened last.
        obs["dirs"]["m"]["opened"]["gone_t"] = 19
        self.assertIn("opened later", run_predicate(eviction_progress, ctx, 1)[1])
        obs["dirs"]["m"]["opened"]["gone_t"] = None
        obs["dirs"]["n"]["old"]["gone_t"] = None
        self.assertEqual(run_predicate(eviction_progress, ctx, 1)[0], "FAIL")
        obs["probes"]["crash"] = {"target": "n", "kills": [{"listener_down": True, "t": 5}],
                                   "restarts": [{"t_launch": 7, "t_ready": 60}]}
        obs.update(egress=[{"src": "n", "t0": 110, "digest": "d", "path": "chunk", "body_bytes": 100}], fabric=[])
        self.assertEqual(resume_local(ctx, 1)["resume_request_s"], 50)
        obs["egress"][0]["t0"] = 10  # Transfer preceded the first positive readiness poll.
        self.assertEqual(resume_local(ctx, 1)["resume_request_s"], 0)
        # A byte of a published file has changed on the disk of another node before its daemon starts again.
        for state, intact, expected in (("failed", False, "PASS"), ("published", True, "PASS"), ("published", False, "FAIL")):
            damaged.update(releases=[{"root": "old", "state": "published"}, {"root": "new", "state": state}], intact=intact)
            self.assertEqual(run_predicate(resume_local, ctx, 1)[0], expected)
        damaged.update(releases=[])
        obs["egress"][0]["t0"] = 6  # Prior to process launch.
        self.assertEqual(run_predicate(resume_local, ctx, 1)[0], "FAIL")
        obs["egress"].clear()
        self.assertEqual(run_predicate(resume_local, ctx, 1)[0], "FAIL")

        published["first_t"] = 55
        detail = resume_local(ctx, 1)
        self.assertNotIn("resume_request_s", detail)
        samples = [{"seed": 1, "status": "PASS", "detail": detail}]
        rows = {"S9-RES-001": {"gate": True, "status": "PASS", "seeds": samples}}
        result = dict(seeds=[1], status="PASS", complete=True, score_valid=True, performance_metrics={"restart_ready_s": 53})
        self.assertEqual(set(exemptions(rows, result, "reference")), {"resume_request_s"})
        self.assertEqual(exemptions(rows, result, "submission"), {})
        for change in ({"complete": False}, {"status": "FAIL"}, {"seeds": [1, 2]}, {"score_valid": False},
                       {"performance_metrics": {"restart_ready_s": 52}},
                       {"performance_metrics": {"resume_request_s": 0, "restart_ready_s": 53}}):
            self.assertEqual(exemptions(rows, dict(result, **change), "reference"), {})
        proof = detail["resume_evidence"]
        for change in ({"verified": False}, {"first_t": 65}, {"first_t": float("nan")}, {"gone_t": 58},
                       {"restarts": []}, {"restarts": [dict(proof["restarts"][0], t_launch=2)]}):
            detail["resume_evidence"] = dict(proof, **change)
            self.assertEqual(exemptions(rows, result, "reference"), {})
        # The readiness that is compared has the resolution as its minimum.
        detail.update(resume_evidence=dict(proof, restarts=[dict(proof["restarts"][0], t_launch=59.5)]), restart_ready_s=0.5)
        for exported, exempt in ((2.0, {"resume_request_s"}), (0.5, set())):
            quick = dict(result, performance_metrics={"restart_ready_s": exported})
            self.assertEqual(set(exemptions(rows, quick, "reference")), exempt)
        detail.update(resume_evidence=proof, restart_ready_s=53)
        for value in (0, None):
            detail["resume_request_s"] = value
            self.assertEqual(exemptions(rows, result, "reference"), {})

    def test_rollback_needs_roots_and_no_later_downloads(self):
        obs = {"rollouts": [{"label": "r2", "id": "r", "terminal": "rolled_back"}],
               "controller": [{"rollout": "r", "t_done": 92, "body": {"state": "rolled_back"}}],
               "releases": {"r1": {"root": "old", "chunks": ["o"]}, "r2": {"chunks": ["n"]}},
               "egress": [{"digest": "n", "t0": 50}], "active": [{"node": "n", "t": 95, "root": "old"}]}
        args = (obs, 5, ["n"], "operator")
        self.assertEqual(rollback_common(*args), {"operator_rollback_s": 90, "operator_stop_s": 45})
        obs["active"][0]["root"] = "new"
        self.assertEqual(run_predicate(rollback_common, *args)[0], "FAIL")
        obs["active"][0]["root"] = "old"
        obs["egress"][0]["t0"] = 93
        self.assertEqual(run_predicate(rollback_common, *args)[0], "FAIL")


if __name__ == "__main__":
    unittest.main()
