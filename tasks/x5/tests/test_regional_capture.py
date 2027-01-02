# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regressions for independent regional observations and trusted failure proofs."""
from collections import defaultdict
from concurrent.futures import Future
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import regional
from native_reducer import reduce
from common import NS
from dr import switchover_continuity
from fixtures import SIZE_MIB
from platform_checks import isolation
from replication import control_priority
from serving_capture import Serving
from telemetry import alerts
from tenant_scope import implicit_inference, scope_probes


class RegistryProbeTests(unittest.TestCase):
    def test_registry_references_bind_each_manifest_object_version(self):
        from registry_probes import RegistryProbes

        client = Mock()
        client.tenants = {"alpha": "credential"}
        manifest = {"files": [{"name": "weights.bin", "sha256": "a" * 64}]}
        client.write.side_effect = [
            ({}, {"status": 200, "transport": None}, json.dumps({"version_id": version}).encode())
            for version in ("missing-blob-object", "bad-sha-object")
        ]
        probes = RegistryProbes(client, "alpha", 11, "east")
        requests = []

        def call(region, method, path, *, payload=None, label=None):
            if path.endswith("/MANIFEST.json"):
                return {"status": 200, "transport": None,
                        "response_headers": {"x-object-version": "release-object"}}, manifest
            if method == "POST":
                requests.append((label, payload["manifest"]))
                return {"id": label}, {"ref": "chat-small@3", "version": 3}
            return {"id": label, "status": 200}, {"ref": "chat-small@1"}

        with patch.object(probes, "call", side_effect=call):
            probes.run()
        versions = {label: reference["version_id"] for label, reference in requests}
        self.assertEqual(versions, {"version-ok": "release-object", "secondary-version": "release-object",
                                    "version-missing-blob": "missing-blob-object",
                                    "version-bad-sha": "bad-sha-object"})
        self.assertTrue(all(set(reference) == {"namespace", "key", "version_id"}
                            for _, reference in requests))


class ArchiveTests(unittest.TestCase):
    def test_an_observed_scope_failure_survives_a_later_abort(self):
        def execute(self, family, seed, raw):
            (raw / "http.jsonl").write_text("observed")
            self.scope_failures[("steady", 11)] = "confirmed"
            raise RuntimeError("unrelated later abort")

        def prepared(self):
            (self.out / "runtime.json").write_text("{}")

        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()), \
                patch.multiple(regional.Driver, preflight=prepared, build=lambda self: None,
                               native_local=lambda self: {}, execute_case=execute, docker=Mock()), \
                patch("regional.signal.signal"):
            submission, out = Path(tmp) / "submission", Path(tmp) / "out"
            submission.mkdir()
            with patch("sys.argv", ["regional", "--repo", tmp, "--out", str(out), "--submission", str(submission)]):
                self.assertEqual(regional.main(), 1)
            result = json.loads((out / "result.json").read_text())
            self.assertIs(result["success"], False)
            self.assertEqual([row["id"] for row in result["checks"] if row["status"] == "FAIL"], ["X5-SEC-002"])

    def test_readonly_corpus_with_external_symlink(self):
        with tempfile.TemporaryDirectory() as root:
            scratch = Path(root) / "raw"
            corpus = scratch / "tr/worker/dataset/corpus-v1"
            corpus.mkdir(parents=True)
            (corpus / "tokenizer.json").write_text("{}")
            outside = Path(root) / "outside"
            outside.mkdir()
            (corpus / "outside").symlink_to(outside)
            outside.chmod(0o555)
            corpus.chmod(0o555)
            remove = shutil.rmtree
            calls = []

            def fail_unlink(path):
                calls.append(path)
                if len(calls) == 1:  # Also exercise the retry when tests run as root.
                    raise PermissionError("tokenizer.json")
                self.assertEqual(corpus.stat().st_mode & 0o700, 0o700)
                remove(path)

            with patch.object(shutil, "rmtree", fail_unlink):
                regional.remove_scratch(scratch)
            self.assertFalse(scratch.exists())
            self.assertEqual(outside.stat().st_mode & 0o777, 0o555)

    def test_failed_cleanup_keeps_archives_and_later_draws(self):
        def execute(family, seed, raw):
            (raw / "measurement").write_text(str(seed))
            return dict(family=family, seed=seed, status="OBSERVED", checks={"id": {"status": "FAIL"}})

        driver = SimpleNamespace(execute_case=execute, scope_failures={})
        draws = [("steady", 11), ("steady", 47)]
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()), \
                patch.object(regional, "remove_scratch", side_effect=PermissionError("denied")), \
                regional.ThreadPoolExecutor(2) as pool:
            rows = list(regional.interleaved_results(
                pool, lambda draw: regional.collect_draw(driver, Path(tmp), draw), draws))
            self.assertEqual([r["seed"] for r in rows], [11, 47])
            for row in rows:
                self.assertEqual(row["cleanup_error"], "denied")
                data = (Path(tmp) / row["evidence"]).read_bytes()
                self.assertEqual(row["archive_sha256"], hashlib.sha256(data).hexdigest())
                self.assertEqual(row["checks"]["id"]["status"], "FAIL")

    def test_partial_proof_requires_archived_observation_and_actual_gate(self):
        def execute(family, seed, raw):
            (raw / "http.jsonl").write_text("observed")
            raise RuntimeError("unrelated later abort")

        draw = ("steady", 11)
        driver = SimpleNamespace(execute_case=execute, scope_failures={draw: "confirmed"})
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            row = regional.collect_draw(driver, Path(tmp), draw)
            self.assertEqual(row["status"], "INCONCLUSIVE")
            proof = regional.verified_scope_failure([row], driver.scope_failures)
            self.assertEqual(proof["evidence"], ["steady-11.tar.gz"])
            self.assertIsNone(regional.verified_scope_failure([row], {}))
            dirty = dict(row, cleanup_error="denied")
            self.assertIsNone(regional.verified_scope_failure([dirty], driver.scope_failures))
            check = dict(id="X5-SEC-002", gate=True, cases=["steady"])
            unresolved = dict(row, seed=47, checks={"X5-SEC-002": {"status": "INCONCLUSIVE"}})
            partial = regional.regional_check(check, [11, 47], [row, unresolved])
            self.assertEqual(partial["missing_draws"], [("steady", 47)])
            result = regional.regional_check(check, [11, 47, 83], [row])
            self.assertEqual(result["status"], "FAIL")
            self.assertEqual([i["status"] for i in result["detail"]], ["FAIL", "INCONCLUSIVE", "INCONCLUSIVE"])
            with patch.object(regional, "persist_case", side_effect=OSError("bad archive")):
                missing = regional.collect_draw(driver, Path(tmp), ("steady", 47))
            self.assertEqual(regional.regional_check(check, [47], [missing])["status"], "INCONCLUSIVE")
            self.assertIsNone(regional.verified_scope_failure([missing], {("steady", 47): "confirmed"}))


class BuildTrialTests(unittest.TestCase):
    def test_no_cache_and_unique_tags_with_both_images_offline(self):
        import platform_build_trial as trial

        with tempfile.TemporaryDirectory() as root, patch.object(
                regional.Driver, "preflight", lambda driver: setattr(driver, "base_id", "local-build")), \
                patch.object(regional.Driver, "docker", return_value=SimpleNamespace(stdout='["base"]')) as docker:
            source = Path(root) / "source"
            source.mkdir()
            for role in ("reference", "candidate"):
                value = trial.measure(Path(root) / role, source)
                self.assertEqual(value["cache_policy"], "no-cache")
                self.assertEqual(value["base_id"], "local-build")
            builds = [call.args for call in docker.call_args_list if call.args[0] == "build"]
            self.assertEqual(len(builds), 2)
            for args in builds:
                self.assertTrue({"--no-cache", "--network=none", "--pull=false"}.issubset(args))
            tags = [args[args.index("-t") + 1] for args in builds]
            self.assertNotEqual(*tags)
            self.assertEqual([c.args[-1] for c in docker.call_args_list if c.args[:2] == ("image", "rm")], tags)

    def test_failed_second_build_never_contributes_a_ratio(self):
        import platform_build_trial as trial

        with tempfile.TemporaryDirectory() as root, patch.object(regional, "assemble_reference"), \
                patch.object(trial, "measure", side_effect=[{"elapsed_s": 2}, RuntimeError("failed")]):
            out = Path(root) / "trial"
            with patch("sys.argv", ["trial", "--out", str(out), "--candidate-first"]):
                self.assertEqual(trial.main(), 1)
            data = json.loads((out / "platform-build-trial.json").read_text())
            self.assertIn("candidate", data["arms"])
            self.assertNotIn("candidate_over_reference", data)
            self.assertFalse((out / "result.json").exists())


class PairTests(unittest.TestCase):
    def concurrency(self, path, side, gib):
        args = SimpleNamespace(out=path, bootstrap=False, regional_only=False)
        with patch.dict(os.environ, ICB_PAIR_SIDE=side, ICB_PAIR_DIR=str(path)), \
                patch("regional.os.sched_getaffinity", create=True, return_value=set(range(36))), \
                patch("regional.shutil.disk_usage", return_value=SimpleNamespace(free=gib * 1024**3)):
            return regional.case_concurrency(args)

    def test_more_space_must_not_increase_reference_parallelism(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            self.assertEqual(self.concurrency(path, "submission", 59), 2)
            self.assertEqual(self.concurrency(path, "reference", 61), 2)
            self.assertEqual(self.concurrency(path, "reference", 61), 2)

    def test_insufficient_capacity_invalidates_reference(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            self.assertEqual(self.concurrency(path, "submission", 61), 3)
            with self.assertRaises(regional.Unprepared):
                self.concurrency(path, "reference", 59)
            self.assertEqual(self.concurrency(path, "reference", 60), 3)

    def test_paired_inputs_do_not_depend_on_client_interleaving(self):
        from private_draw import private_rng
        from simaccel import device_salt

        def inputs(pair, side):
            serving = Serving(SimpleNamespace(seed=11, family="partition", client=Mock(), sink=Mock()))
            if side == "reference":
                serving.region = serving.region[::-1]
            streams = {"east": [], "west": []}
            serving.request = lambda index, *args, fixed, original, **kw: streams[fixed].append((index, original))
            plan = dict(tenant="delta", content_bytes=7, hot_region_index=serving.region.index("west"), overlap_pairs=4)
            with patch.dict(os.environ, ICB_PAIR_SIDE=side, ICB_PAIR_SEED=pair):
                for after in (False, True):
                    serving.quota_round(plan, after_promotion=after)
                return (device_salt("partition", 11), streams, private_rng("recovery/kill/0").uniform(.2, 2))

        submission = inputs("first", "submission")
        self.assertEqual(submission, inputs("first", "reference"))
        other = inputs("second", "submission")
        self.assertTrue(all(a != b for a, b in zip(submission, other)))
        with patch.dict(os.environ, ICB_PAIR_SEED="first"):
            self.assertNotEqual(device_salt("upgrade", 11), submission[0])
            self.assertNotEqual(device_salt("partition", 12), submission[0])


class TrafficTests(unittest.TestCase):
    def test_first_write_is_independent_of_snapshot_and_blackout(self):
        case = regional.Case.__new__(regional.Case)
        case.steps, case.sink = {}, Mock()
        started = threading.Event()
        case.role = lambda *args: True
        case.write = lambda *args: (started.set() or {"status": 200}, b"")
        case.snapshot = lambda *args: self.assertTrue(started.wait(2))

        def paused(*args, **kwargs):
            self.assertTrue(started.wait(2))
            return {"transport": "timeout"}, b""

        case.read = paused
        case.promotion(blackout=True)
        self.assertEqual(case.steps["survivor-write"], "PASS")

    def test_transient_refusal_does_not_reuse_the_refused_object_key(self):
        case = regional.Case.__new__(regional.Case)
        case.promotion_deadline = regional.time.monotonic() + 180
        case.write = Mock(side_effect=[({"status": 421}, b""), ({"status": 200}, b"")])
        with patch.object(regional.time, "sleep"):
            case.survivor_write()
        first, second = case.write.call_args_list
        self.assertNotEqual(first.args[1], second.args[1])
        self.assertEqual(case.survivor_key, second.args[1])

    def test_failover_window_tracks_real_sends_from_first_cut(self):
        loss = 100 * NS
        rows = [None] + [{"scheduled_ns": loss + s * NS} for s in (29, 30, 31, 150, 151)]
        case = SimpleNamespace(diagnostics={}, serving=Mock())
        case.serving.burst.return_value = rows
        with patch.object(regional.time, "monotonic_ns", side_effect=[loss + 12*NS, loss + 31*NS]), \
                patch.object(regional.time, "sleep") as pause:
            regional.Case.survivor_inference(case, loss)
        pause.assert_called_once_with(19)
        case.serving.burst.assert_called_once_with(320, skip_unavailable=True)
        info = case.diagnostics["failover"]
        self.assertEqual((info["sent"], info["in_window"], info["outside_window"], info["no_target"]), (5, 3, 2, 1))
        case.serving.burst.return_value = []
        with patch.object(regional.time, "monotonic_ns", return_value=loss + 41*NS), \
                patch.object(regional.time, "sleep") as pause, self.assertRaises(RuntimeError):
            regional.Case.survivor_inference(case, loss)
        pause.assert_called_once_with(0)
        self.assertEqual(case.diagnostics["failover"]["no_route"], 320)
        self.assertEqual(case.diagnostics["failover"]["in_window"], 0)

    def test_promotion_cannot_push_back_inference(self):
        case = regional.Case.__new__(regional.Case)
        case.family, case.driver, case.serving = "regionloss", SimpleNamespace(bootstrap=False), Mock()
        case.steps, case.sink = {"models": "PASS", "before-fault": "PASS"}, Mock()
        started = threading.Event()
        case.inject_loss = lambda blackout, schedule: schedule(123)
        case.survivor_inference = lambda loss_ns: started.set() if loss_ns == 123 else None
        case.promotion = lambda blackout: self.assertTrue(started.wait(2))
        case.survivor_write, case.visible, case.before_body = Mock(), Mock(), b""
        with patch.object(regional.time, "sleep") as pause:
            self.assertEqual(case.takeover(True), (True, True))
        self.assertEqual(case.steps["survivor-inference"], "PASS")
        self.assertGreaterEqual(pause.call_args.args[0], 65)

    def test_platform_build_is_distinct_from_client_and_bootstrap(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            driver = regional.Driver.__new__(regional.Driver)
            driver.bootstrap, driver.out, driver.submission, driver.label = False, path, path, "owner"
            driver.image, driver.base, driver.docker = "test", "base", Mock()
            driver.base_id = "selected-local-id"
            with patch.object(regional.time, "monotonic_ns", side_effect=[NS, 3*NS]):
                self.assertIsNone(driver.build())
            self.assertEqual(driver.platform_build["elapsed_s"], 2)
            self.assertEqual(driver.platform_build["base_id"], driver.base_id)
            self.assertNotIn("--no-cache", driver.docker.call_args.args)
            driver.docker.side_effect = OSError("build failed")
            self.assertIsNotNone(driver.build(no_cache=True))
            self.assertIn("--no-cache", driver.docker.call_args.args)
            self.assertNotIn("elapsed_s", driver.platform_build)
            driver.bootstrap, driver.platform_build = True, None
            self.assertIsNone(driver.build())
            self.assertIsNone(driver.platform_build)

    def test_west_alert_waits_only_for_a_marker_round_already_in_transition(self):
        case = regional.Case.__new__(regional.Case)
        first, last = Future(), Future()
        case.lag_markers = (first, last)
        with patch.object(regional, "wait") as finish:
            case.finish_marker_round()
            finish.assert_not_called()
            first.set_result({"first_visible_ns": 172_628_090_000})
            case.finish_marker_round()
            finish.assert_called_once_with((first, last), timeout=.2)
            last.set_result({"first_visible_ns": 172_795_540_000})
            case.finish_marker_round()
            self.assertEqual(finish.call_count, 1)

    def test_partial_marker_round_keeps_both_alert_reads_and_cadence(self):
        order = []

        def capture(region, endpoint, credential, method, path, **kwargs):
            if path == "/geo/v1/alerts":
                order.append(region)
            return {"id": path}, b""

        case = Mock(family="steady", serving=None)
        case.client.keys = {"health": "health", "operator": "operator"}
        case.client.call.side_effect = capture
        case.monitor_stop.is_set.side_effect = [False, True]
        case.finish_marker_round.side_effect = lambda: order.append("markers")
        with patch.object(regional.time, "monotonic", side_effect=[0, .2]):
            regional.Case.sample(case)
        self.assertEqual(order, ["east", "markers", "west"])
        case.monitor_stop.wait.assert_called_once_with(.8)

    def test_recovery_alert_keeps_real_send_time_and_ambiguous_evidence(self):
        # Both endpoints of the bracket are real GET times. In the first
        # replay the alert is between them. The second uses a later GET,
        # never a shifted timestamp on an earlier observation.
        from telemetry import judge_alert, lag_conditions
        e = SimpleNamespace(holder_at=lambda c, t: (1, "east"))
        name = "GeoReplicationLagHigh"

        def replay(at):
            def lag(t, region):
                if t < 172_592_010_000:
                    return [t / NS]
                return [0, t / NS] if t < 172_795_540_000 else [0]

            reads = [("west", t * NS, {name} if t >= 40 else set()) for t in range(0, 171, 5)]
            reads += [("west", at, set()), ("west", 178 * NS, set())]
            times = [t for _, t, _ in reads]
            uncertain = []
            judge_alert(reads, "west", name, lag_conditions(e, {}, lag, "west", times, 7.5, True),
                        "lag", lag_conditions(e, {}, lag, "west", times, 7.5, False), uncertain)
            return uncertain

        self.assertTrue(replay(172_651_150_000))
        self.assertFalse(replay(172_800_000_000))

    def test_planned_release_and_full_marker_polling_during_lag(self):
        size = SIZE_MIB["sim-3b"]
        files = [{"name": f"block-{index}"} for index in range(size // 64)]
        with tempfile.TemporaryDirectory() as tmp:
            release = Path(tmp) / "sim-3b-v2"
            release.mkdir()
            (release / "MANIFEST.json").write_text(json.dumps({"total_bytes": size << 20, "files": files}))
            for seed in regional.PLAN["seeds"]:
                phase = regional.draw(regional.PLAN, regional.GENERATOR, "steady", seed)
                duration = phase["wan_throttle"]["duration_s"]
                case = Mock(seed=seed, phase=phase, family="steady", names={"wan": "wan"})
                case.simulator.weights = Path(tmp)
                rates = []

                def change(wan, link, update):
                    rates.append(update["bytes_per_second"])
                    return {"at_ns": NS if len(rates) == 1 else (1 + duration) * NS}

                def visible():
                    self.assertEqual(rates, [4_000_000, 50_000_000])
                    return [{"region": "west"}]

                case.driver.control.side_effect = change
                case.client.write.return_value = (dict(id="marker", key="marker"), dict(status=200), b"")
                with patch("fixtures.Seed.upload"), patch.object(regional, "ThreadPoolExecutor") as executor, \
                        patch.object(regional.time, "monotonic_ns", return_value=11 * NS), \
                        patch.object(regional.time, "sleep") as sleep:
                    pool = executor.return_value.__enter__.return_value
                    pool.submit.return_value.result.side_effect = visible
                    regional.Case.steady_lag(case)
                    executor.assert_called_once_with(len(files))
                    self.assertEqual(pool.submit.call_count, len(files))
                    self.assertEqual(case.sink.append.call_count, len(files))
                    sleep.assert_called_once_with(duration - 10)
                    self.assertGreater(duration, 7.5 + 30 + 60 + 2 * 5)
                    self.assertGreater((size << 20) / rates[0], duration)
                    self.assertGreater(pool.submit.call_args.args[-2], duration)

    def test_lag_alert_requires_a_real_read_after_both_grace_periods(self):
        # A series of independent marker GET brackets. East keeps reporting
        # throughout, including when west's alert reads are deliberately absent.
        def replay(lag_s, *, missing=False, silent=False):
            c = dict(family="steady", ended_ns=400 * NS, policy_reads=[{"http_id": "policy"}],
                     alert_reads=[], writes=[], markers=[])
            records = {"policy": {"rpo_bound_ms": 15000}}
            for i in range(100):
                key = str(i)
                c["writes"].append(dict(id=key, http_id=key))
                c["markers"].append(dict(write_id=key, visible=[dict(
                    region="west", http_id="get"+key, last_absent_http_id="absent"+key)]))
                records[key] = dict(end_ns=i * NS // 100)
                records["get"+key] = dict(first_byte_ns=lag_s * NS, path=key)
                records["absent"+key] = dict(send_ns=lag_s * NS - NS // 5, path=key,
                                              region="west", status=404, transport=None)
            for at in range(0, 400, 5):
                for region in ("east", "west"):
                    names = []
                    if region == "west" and 100 <= at < lag_s:
                        if silent:
                            continue
                        if not missing:
                            names.append("GeoReplicationLagHigh")
                    if 330 <= at < 370:
                        names.append("GeoPeerUnreachable")
                    key = f"{region}-{at}"
                    records[key] = dict(send_ns=at * NS, alerts=[dict(name=n) for n in names])
                    c["alert_reads"].append(dict(region=region, http_id=key))
            events = {"wan-partition-start": [{"at_ns": 240 * NS}], "wan-partition-end": [{"at_ns": 370 * NS}]}
            e = SimpleNamespace(http=lambda c, k: records[k], body=lambda c, r: b"x", sent=lambda c, r: b"x",
                                events=lambda c, k: events.get(k, []), json_body=lambda c, r: r,
                                holder_at=lambda c, t: (1, "east"), ok=lambda r: r.get("status", 200) == 200)
            return reduce(alerts, e, c)

        short = replay(84)
        self.assertEqual(short["status"], "INCONCLUSIVE")
        self.assertIn("alert condition lag not exercised", short["detail"])
        self.assertEqual(replay(165)["status"], "PASS")
        self.assertEqual(replay(165, missing=True)["status"], "FAIL")
        self.assertEqual(replay(165, silent=True)["status"], "INCONCLUSIVE")

    def test_slow_bursts_do_not_block_writes_or_the_next_tick(self):
        stop, release = Mock(), threading.Event()
        stop.is_set.side_effect = [False] * 8 + [True]
        calls, writes = [], []

        def burst(count, **kwargs):
            calls.append(count)
            if not release.wait(5):
                raise AssertionError("timed out waiting for other ticks")
            return [None, *([{}] * (count - 1))]

        def tick(delay):
            if stop.wait.call_count == 8:
                release.set()

        stop.wait.side_effect = tick
        case = SimpleNamespace(write=lambda *args: writes.append(args), serving=SimpleNamespace(burst=burst),
                               sink=Mock(), diagnostics={})
        regional.Case.transfer_traffic(case, stop)
        self.assertEqual(sum(calls), 72)
        self.assertEqual(case.diagnostics["transfer-live"], {"planned": 96, "sent": 66, "saturated": 24,
                                                            "no_target": 6, "no_route": 0, "complete": False,
                                                            "selection_failure_fraction": 6 / 72})
        self.assertEqual(len({key for _, key, _ in writes}), 48)

    def test_no_route_does_not_invent_an_observation(self):
        serving = Serving(SimpleNamespace(client=Mock(), sink=Mock(), record=Mock()))
        serving.get_route = Mock(return_value=None)
        serving.request = Mock()
        self.assertEqual(serving.burst(12, skip_unavailable=True), [])
        serving.request.assert_not_called()
        with self.assertRaises(RuntimeError):
            serving.burst(12)

    def test_switchover_reads_keep_cadence_and_client_deadline(self):
        workload = regional.PLAN["workload"]
        deadline = workload["client_timeout_ms"] / 1000
        # Simulate one GET still in flight on the next tick. Both responses
        # must be recorded, even if the sampler stops before the first ends.
        concurrent = threading.Barrier(2, timeout=5)
        polls = []

        def call(region, endpoint, credential, method, path, *, name, timeout_s):
            if name == "alias-poll":
                self.assertEqual(timeout_s, deadline)
                return {"id": concurrent.wait(), "transport": None, "status": 200}, b"{}"
            if "/registry/aliases/" in path:
                self.assertEqual(timeout_s, deadline)
            else:
                self.assertEqual(timeout_s, 2)
            return {"id": path, "transport": None, "status": 404}, b"{}"

        client = SimpleNamespace(tenants={"alpha": "a"}, keys={"operator": "op"}, call=call,
                                 sink=SimpleNamespace(append=lambda name, row: polls.append(row["http_id"])))
        case = regional.Case(SimpleNamespace(bootstrap=False), {}, client, None, None, 11,
                             "switchover", True, None, {})
        case.monitor_stop = Mock()
        case.monitor_stop.is_set.side_effect = [False, False, True]
        with patch.object(regional.time, "monotonic", return_value=0):
            case.sample_alias("alpha", "west")
        self.assertCountEqual(polls, [0, 1])
        self.assertEqual([args[0][0] for args in case.monitor_stop.wait.call_args_list],
                         [workload["alias_poll_ms"] / 1000] * 2)
        case.pointers.scan("west", "alpha", [])
        self.assertIn("/api/v1/registry/aliases/prod-small", polls)

    @patch("serving.verify_outputs")
    def test_real_switchover_window_and_minima(self, verify):
        start, end = 5 * NS, 16 * NS
        records = {i: dict(send_ns=start + i, status=200) for i in range(50)}
        records["timeout"] = dict(transport="timeout", status=None)
        e = SimpleNamespace(http=lambda c, k: records[k], ok=lambda r: r["status"] == 200)
        c = dict(switchovers=[dict(kind="planned")], writes=[dict(http_id=i) for i in range(40)],
                 transfer_ticks=[dict(label="transfer-live", at_ns=start, planned=60, sent=50,
                                      saturated=0, no_route=8, no_target=2)],
                 requests=[dict(kind="route", scheduled_ns=start + i,
                                attempt_http_ids=["timeout"]) for i in range(50)],
                 alias_polls=[dict(region=r, http_id=i) for i in range(5) for r in regional.REGIONS])
        with patch("dr.planned_outcome", return_value=dict(request_send_ns=start, completed_ns=end - 10 * NS)):
            self.assertEqual(reduce(switchover_continuity, e, c)["status"], "FAIL")
            c["requests"][-1]["scheduled_ns"] = end + 1
            self.assertEqual(reduce(switchover_continuity, e, c)["status"], "INCONCLUSIVE")
            c["requests"][-1]["scheduled_ns"] = end
            for request in c["requests"][11:]:
                request["attempt_http_ids"] = [0]
            self.assertEqual(reduce(switchover_continuity, e, c)["status"], "FAIL")
            c["requests"][10]["attempt_http_ids"] = [0]
            detail = reduce(switchover_continuity, e, c)["detail"]
            self.assertEqual((detail["success"], detail["selection_failure_fraction"]), (.8, 10 / 60))
            self.assertEqual(len(verify.call_args.args[2]), 40)
            c["transfer_ticks"][0].update(no_route=0, saturated=8)
            detail = reduce(switchover_continuity, e, c)["detail"]
            self.assertEqual((detail["success"], detail["selection_failure_fraction"]), (.8, 2 / 52))
            self.assertEqual((detail["complete"], detail["saturated"]), (False, 8))
            c["transfer_ticks"][0].update(no_route=8, saturated=0)
            # A send inside the window counts even when it finishes later.
            records["late"] = dict(send_ns=end, end_ns=end + NS, status=200)
            c["alias_polls"].append(dict(region="west", http_id="late"))
            self.assertEqual(reduce(switchover_continuity, e, c)["status"], "PASS")
            records["late"].update(status=503)
            self.assertEqual(reduce(switchover_continuity, e, c)["status"], "FAIL")
            records["late"].update(status=None, transport="timeout")
            self.assertEqual(reduce(switchover_continuity, e, c)["status"], "INCONCLUSIVE")
            c["alias_polls"].pop()
            c["writes"].pop()
            self.assertEqual(reduce(switchover_continuity, e, c)["status"], "INCONCLUSIVE")

    def test_throttle_cas_does_not_wait_for_secondary(self):
        client = Mock(tenants={"alpha": "a"})
        client.json.return_value = (None, {"ref": "chat-small@1"})
        case = SimpleNamespace(client=client, simulator=Mock())
        with patch("fixtures.Seed") as seed:
            regional.Case.alias_cycles(case, "east", 4, wait_for_replica=False)
            self.assertEqual(seed.return_value.push.call_count, 4)
            seed.return_value.visible.assert_not_called()
            regional.Case.alias_cycles(case, "east", 1)
            seed.return_value.visible.assert_called_once()

    def test_post_throttle_alias_visibility_is_not_a_pass(self):
        records = {i: dict(end_ns=i * NS, seq=str(i)) for i in range(1, 4)}
        records[4] = dict(send_ns=4 * NS, end_ns=5 * NS, seq="0")
        records[5] = dict(send_ns=10 * NS, end_ns=11 * NS, seq="3")
        e = SimpleNamespace(event=lambda c, k: dict(at_ns=0 if k.endswith("start") else 10 * NS),
                            events=lambda c, k: [dict(at_ns=NS, detail={"bytes": 320 << 20})],
                            http=lambda c, k: records[k], ok=lambda r: True,
                            holder_at=lambda c, t: (1, "east"), json_body=lambda c, r: r)
        c = dict(writes=[dict(kind="alias", tenant="alpha", alias="prod-small", http_id=i) for i in (1, 2, 3)],
                 alias_polls=[dict(region="west", tenant="alpha", alias="prod-small", http_id=i) for i in (4, 5)])
        self.assertEqual(reduce(control_priority, e, c)["status"], "FAIL")
        records[4]["seq"] = "3"
        self.assertEqual(reduce(control_priority, e, c)["detail"]["max_alias_s"], 4)
        c["alias_polls"].pop(0)
        self.assertEqual(reduce(control_priority, e, c)["status"], "INCONCLUSIVE")


class TenantTests(unittest.TestCase):
    def probe(self, status, transport=None):
        data = defaultdict(list)
        records = {}

        def call(region, endpoint, credential, method, path, **kwargs):
            payload = kwargs.get("payload")
            if credential == "owner":
                code = 200
            elif "?tenant=alpha" in path:
                code = 403
            else:
                code = 404
            error = None
            if kwargs["name"] == "foreign-implicit-inference":
                self.assertEqual((credential, method, path, payload["model"]),
                                 ("other", "POST", "/v1/chat/completions", "prod-small"))
                code, error = status, transport
            row = dict(id=len(records), status=code, transport=error, body=str(code).encode())
            records[row["id"]] = row
            return row, row["body"]

        client = SimpleNamespace(tenants={"alpha": "owner", "beta": "other"}, call=call)
        sink = SimpleNamespace(append=lambda name, row: data[name.split(".")[0]].append(row))
        case = SimpleNamespace(client=client, seed=11, job="job", sink=sink)
        violation = implicit_inference(case)
        scope_probes(case)
        data["listeners"] = [dict(region="east", pod="api", port=1)]
        data["listener_probes"] = [dict(**data["listeners"][0], result="refused-auth")]
        data["pod_logs"] = [{"bytes": 1}] * 10
        e = SimpleNamespace(http=lambda c, k: records[k], body=lambda c, r: r["body"],
                            ok=lambda r: r["transport"] is None and r["status"] == 200,
                            inventory=lambda c: dict(tenants={}, credentials=dict(
                                operator="op", health="health", replication={}, witness={})),
                            bytes=lambda ref: b"x")
        return violation, e, data

    def test_isolated_tenant_and_missing_control(self):
        violation, e, data = self.probe(404)
        self.assertIsNone(violation)
        self.assertEqual(reduce(isolation, e, data)["status"], "PASS")
        data["isolation_probes"].pop(0)
        self.assertEqual(reduce(isolation, e, data)["status"], "INCONCLUSIVE")

    def test_cross_tenant_success_and_incomplete_transport(self):
        violation, e, data = self.probe(200)
        self.assertIn("beta inference prod-small 200", violation)
        self.assertEqual(reduce(isolation, e, data)["status"], "FAIL")
        violation, e, data = self.probe(200, "partial")
        self.assertIsNone(violation)
        self.assertEqual(reduce(isolation, e, data)["status"], "INCONCLUSIVE")

    def test_hidden_device_work_is_a_failure(self):
        _, e, data = self.probe(404)
        data["device_sequences"] = [dict(tag="beta/" + data["isolation_probes"][0]["request_id"])]
        self.assertEqual(reduce(isolation, e, data)["status"], "FAIL")


if __name__ == "__main__":
    unittest.main()
