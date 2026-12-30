# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regression fixtures for the actual observers, predicates and reducer."""
import json
import os
import runpy
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import local_checks
import oracle
import scenarios
import topology_checks
import verified_egress
from common import Missing, Violation, run_predicate

TESTS = Path(__file__).resolve().parents[1]
with patch.dict(os.environ, {"CB_SINGLE_HOST_RUN": "s9-offline"}), patch.object(sys, "path", [str(TESTS), *sys.path]):
    import trials


def reduce_run(out, build_exit, mode="submission"):
    return subprocess.run([sys.executable, "-B", str(TESTS / "finish.py"), "--out", out, "--grader", str(TESTS / "grading"),
                           "--profile", str(TESTS / "profile.json"), "--sha256", "a" * 64, "--build-exit", str(build_exit),
                           "--mode", mode], capture_output=True, text=True)


class RolloutTests(unittest.TestCase):
    def test_warmup_and_real_canaries(self):
        for initial in (True, False):
            with self.subTest(initial=initial):
                trial = trials.Trial.__new__(trials.Trial)
                trial.observed = {"controller_samples": [], "canary_reports": []}
                trial.clock = SimpleNamespace(now=lambda: 1)
                trial.plan = "healthy"
                trial.proxy_totals = lambda: {}
                trial.nic = lambda n: 0
                trial.roles = SimpleNamespace(url=lambda role: "http://controller")
                trial.publication = None if initial else SimpleNamespace(published={"n01": (1, True)})
                trial.endpoint = Mock(side_effect=[
                    (201, b'{"id":"id","root":"r","canary":["n01","n02"]}', {}),
                    (200, b'{}', {})])
                release = SimpleNamespace(root="r", version="v1", manifest={"files": []})
                complete = {"state": "completed", "nodes": list(trials.NODES)}
                with patch.object(trials, "sample_get", side_effect=[
                        (200, b'{"state":"distributing"}', {}), (200, json.dumps(complete), {})]), \
                        patch.object(trials, "DockerEngine") as engine, patch("time.sleep"), \
                        patch.object(trials, "read_release", return_value={"root": "r", "ok": True, "files": {}}):
                    trial.rollout(release, initial=initial)
                self.assertEqual(len(trial.observed["canary_reports"]), int(not initial))
                self.assertEqual(trial.endpoint.call_count, 1 if initial else 2)
                self.assertEqual(engine.call_count, int(not initial))

    def test_local_all_strategy_ignores_default_canary(self):
        run = scenarios.Run.__new__(scenarios.Run)
        run.releases = {"r1": SimpleNamespace(root="r")}
        run.cluster = SimpleNamespace(controller="http://controller")
        run.clock = SimpleNamespace(now=lambda: 1)
        run.obs = {"fatal": None}
        run.begin = Mock(return_value={"id": "id", "request": {"strategy": "all"},
                                     "response": {"canary": ["n01"]}, "terminal": None})
        run.published = Mock()
        with patch.object(scenarios, "sample_get", side_effect=[
                (200, b'{"state":"distributing"}', {}), (200, b'{"state":"completed"}', {})]), patch("time.sleep"):
            run.rollout("r1", {"strategy": "all"})
        run.published.assert_not_called()


class LocalTests(unittest.TestCase):
    def test_sealed_upload_transport_and_rejection(self):
        p = {"root_a": "a", "root_b": "b", "seal_a": {"status": 200, "body": {"root": "a"}},
             "after_put": {"status": 200, "equal_a": True}, "reopen": {"status": 200},
             "during_draft": {"equal_a": True}, "put_draft": {"status": 201},
             "seal_b": {"status": 200, "body": {"root": "b"}}, "by_name": {"equal_b": True},
             "old_root": {"status": 200, "equal_a": True}, "old_chunks": [{"status": 200, "ok": True}]}
        ctx = SimpleNamespace(local={(1, "basic"): {"probes": {"immutability": p}}})
        for status, body, outcome in [(409, b'{"code":"SEALED"}', "PASS"), (409, b'[]', "FAIL"),
                                      (201, b'{}', "FAIL"), (0, b'broken pipe', "INCONCLUSIVE")]:
            with patch.object(scenarios, "call", return_value=(status, body, {})) as call:
                p["put_sealed"] = scenarios.sealed_upload("url", b"x" * 5000000, {})
                self.assertEqual(len(call.call_args.args[2]), 1024)
                self.assertEqual(run_predicate(local_checks.manifest_immutability, ctx, 1)[0], outcome)
        self.assertEqual(p["put_sealed"]["transport_error"], "broken pipe")
        p["after_put"]["equal_a"] = False
        self.assertEqual(run_predicate(local_checks.manifest_immutability, ctx, 1)[0], "FAIL")

    def test_chunk_budget_excludes_peer_metadata_but_enforces_progress(self):
        chunk = dict(src="n", t0=1, method="GET", status=503, digest="d", path="/v1/chunks/d")
        have = dict(chunk, digest=None, status=200, path="/v1/peer/have/root")
        obs = {"nodes": ["n"], "rollouts": [{"label": "r2", "status": 201, "t_ack": 1, "terminal_t": 5}],
               "egress": [chunk] * 9, "fabric": [have] * 27 + [dict(chunk, injected="503")]}
        ctx = SimpleNamespace(local={(1, plan): obs for plan in ("hostile", "basic")})
        self.assertEqual(local_checks.retry_budget(ctx, 1)["hostile/n"], {"requests": 10, "units": 1, "justified": 1})
        obs["fabric"].append(chunk)
        with self.assertRaisesRegex(Violation, "11 requests > budget 10"):
            local_checks.retry_budget(ctx, 1)
        obs["fabric"][-1] = dict(have, aborted=True, t_first=1, t_last=2)
        with self.assertRaisesRegex(Violation, "advancing"):
            local_checks.retry_budget(ctx, 1)

    def test_corruption_requires_a_complete_bad_release_chunk(self):
        row = dict(src="n1", dst="n2", t0=1, t1=2, digest="d", status=200, complete=True,
                   corrupted=True, body_sha256="bad")
        rows = [dict(row, **change) for change in ({"src": "evaluator"}, {"digest": "other"},
                {"dst": "n3"}, {"complete": False}, {"body_sha256": "d"})]
        obs = {"fabric": rows, "releases": {"r2": {"chunks": ["d"]}}}
        with self.assertRaisesRegex(Missing, "n2: chunk requests=2, HTTP 200=2, flipped=2"):
            local_checks.corrupt_times(obs, "n2")
        rows.append(row)
        self.assertEqual(local_checks.corrupt_times(obs, "n2"), {"n1": 2})
        rows.append(dict(row, digest=None, t0=5, t1=6, corrupted=False))
        with self.assertRaisesRegex(Violation, "contacted"):
            topology_checks.blacklist_ok({"fabric_requests": rows}, "n2", ["d"])


class IndependentFailureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.key = bytes(range(32))
        cls.release = oracle.local_release(oracle.derive_key(cls.key, 91019, "r2"), "r2")

    def setUp(self):
        rel = self.release
        digest = max(rel.chunks, key=lambda d: rel.chunks[d][2])
        size = rel.chunks[digest][2]
        row = dict(src="n01", dst="origin", t0=2, t1=3, status=200, method="GET", injected=None,
                   path="/v1/chunks/" + digest, digest=digest, length=size, body_bytes=size, complete=True,
                   body_sha256=digest, upstream_body_bytes=size)
        rows = [dict(row, seq=i) for i in range(17)]
        rows[-1].update(complete=False, body_bytes=size // 2, body_sha256=None)
        self.obs = dict(fatal=None, infra=None, deploy={"rc": 0}, nodes=["n01"], seed=91019, plan="crash", t_end=5,
                        rollouts=[dict(label="r2", t_ack=1, terminal_t=4, status=201, root=rel.root,
                                       request=dict(version="r2", model="sim-local"), response={"root": rel.root})],
                        releases={"r2": dict(root=rel.root, chunks=sorted(rel.chunks), total_bytes=rel.total_bytes)},
                        egress=rows, egress_bins={"n01>origin": {"250": sum(r["body_bytes"] for r in rows)}})

    def local_key(self, seed):
        """Start the local evaluator without Docker and return the key it reads."""
        from contextlib import nullcontext
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work)
            argv = ["local_run", work, str(folder / "built"), work, "toolchain", "run-id"]
            sandbox = Mock()
            sandbox.participant.return_value = nullcontext([])
            with patch.dict(os.environ, {"CB_DOCKER": "docker", "CB_S9_PAIR_SEED": seed}), patch.object(sys, "argv", argv), \
                    patch.object(sys, "path", sys.path.copy()), patch.dict(sys.modules, {"cb_sandbox": sandbox}), \
                    patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0)), \
                    self.assertRaises(SystemExit) as exit_code:
                runpy.run_path(str(TESTS / "local_run.py"), run_name="__main__")
            self.assertEqual(exit_code.exception.code, 0)
            key = folder / "local-corpus-key"
            self.assertEqual(len(key.read_bytes()), 32)
            self.assertEqual(key.stat().st_uid, os.getuid())
            self.assertEqual(key.stat().st_mode & 0o777, 0o600)
            self.assertFalse(key.is_relative_to(sandbox.participant.call_args.kwargs["exchange"]))
            return key.read_bytes()

    def test_both_halves_of_a_pair_share_the_private_key(self):
        first = self.local_key("a" * 64)
        self.assertEqual(first, self.local_key("a" * 64))
        self.assertNotEqual(first, self.local_key("b" * 64))
        self.assertNotEqual(first.hex(), "a" * 64)

    def test_paired_run_needs_the_seed_of_its_pair(self):
        """The driver checks the seed before it calls Docker, which this test replaces by a failing command."""
        env = {k: v for k, v in os.environ.items() if not k.startswith("ICB_PAIR_")}
        env.update(CB_DOCKER="false", CB_SINGLE_HOST_RUN="s9-offline")
        for pair, reason in (({}, "is missing"), ({"ICB_PAIR_SEED": "a" * 64, "ICB_PAIR_SIDE": "reference"}, "is missing"),
                             ({"ICB_PAIR_SIDE": "submission"}, "ICB_PAIR_SEED"), ({"ICB_PAIR_SEED": "A" * 64}, "ICB_PAIR_SEED")):
            with tempfile.TemporaryDirectory() as work:
                done = subprocess.run(["bash", str(TESTS / "test.sh"), "--repo", work, "--out", work], env=dict(env, **pair),
                                      capture_output=True, text=True)
            self.assertEqual(done.returncode, 3)
            self.assertIn(reason, done.stderr)

    def test_reducer_proof_and_reference_exclusion(self):
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work) / "local-native"
            path = folder / "local/91019/crash.json"
            path.parent.mkdir(parents=True)
            (folder / "local-corpus-key").write_bytes(self.key)
            gate = dict(id="S9-EGR-001", gate=True, status="FAIL", seeds=[dict(seed=91019, status="FAIL")])
            (folder / "checks.json").write_text(json.dumps([gate]))

            def finish(mode, code=1):
                path.write_text(json.dumps(self.obs))
                self.assertEqual(reduce_run(work, 0, mode).returncode, code)
                result = json.loads((Path(work) / "result.json").read_text())
                self.assertEqual("verified_failure" in result, code == 2)
                if code == 1:  # One observed failure decides the run, whatever else is missing.
                    self.assertEqual((result["status"], result["success"], result["score_valid"]), ("FAIL", False, True))
                return result

            finish("reference")
            finish("submission")  # Partial transfer below budget.
            self.obs["egress"][-1]["body_bytes"] = self.obs["egress"][-1]["length"] - 1
            finish("submission")  # Byte bins disagree.
            self.obs["egress_bins"]["n01>origin"]["250"] = sum(r["body_bytes"] for r in self.obs["egress"])
            finish("reference")
            result = finish("submission", 2)
            self.assertIsNone(result["success"])
            self.assertFalse(result["score_valid"] or result["complete"])
            self.assertEqual(result["status"], "INCONCLUSIVE")
            self.assertEqual(result["verified_failure"]["check"], gate["id"])
            self.assertEqual(result["verified_failure"]["evidence"],
                             ["local-native/local/91019/crash.json", "local-native/local-corpus-key"])
            self.assertTrue(set(result["verified_failure"]["evidence"]) <= set(result["evidence"]))
            self.assertIn("local-native/local/91019/crash.json", result["evidence"])

    def test_ignore_unrelated_traffic_and_reject_duplicate_sequences(self):
        rows = self.obs["egress"]
        baseline = verified_egress.chunk_bytes(self.obs, self.release)
        self.assertGreater(baseline, 0)
        rows.extend([dict(rows[0], seq=20, t0=0), dict(rows[0], seq=21, digest="other")])
        self.assertEqual(verified_egress.chunk_bytes(self.obs, self.release), baseline)
        rows.append(rows[0])
        self.assertEqual(verified_egress.chunk_bytes(self.obs, self.release), 0)
