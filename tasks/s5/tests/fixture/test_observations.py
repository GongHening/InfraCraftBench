# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regressions for the authenticated relay, snapshot and skew observations."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import types
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
with patch.object(sys, "path", [str(HERE), str(HERE.parent / "grading"), *sys.path]):
    import client
    import codec
    import fast_crc
    import grader
    import local_checks
    from observations import (counter_totals, delayed_writes, fence_verdict, fragment_write, leader, misplaced_write,
                              stable_layouts, transitions_needed, view_problem)


def fixture_module():
    nodes = [{"id": name, "url": "http://" + name, "role": "meta"} for name in ("meta-a", "meta-b")]
    spec = importlib.util.spec_from_file_location("trial", HERE / "trial.py")
    module = importlib.util.module_from_spec(spec)
    with patch.object(fast_crc, "install"), patch.object(Path, "read_text", return_value=json.dumps({"nodes": nodes})), \
            patch.object(sys, "path", [str(HERE), str(HERE.parent / "grading"), *sys.path]), \
            patch.object(sys, "argv", ["trial.py", "node-loss", "52727"]):
        spec.loader.exec_module(module)
    return module


def response(doc):
    return client.Reply(200, {}, json.dumps(doc).encode())


def layout(state, epoch=1, **changes):
    """An admin view of a two-chunk object that agrees with its state."""
    encoded = state in ("EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING")
    replicas = [] if state in ("REPLICAS_RECLAIMED", "REHYDRATING") else [{"node": "c01"}]
    stripe = {"index": 0, "generation": 1, "data_count": 2, "fragments": []}
    return {"key": "k", "state": state, "layout_epoch": str(epoch), "size": str(7 << 20),
            "chunks": [{"index": i, "replicas": replicas} for i in range(2)],
            "stripes": [stripe] if encoded else [], "pending_stripes": [stripe] if state == "ENCODING" else [],
            "codec": "rs-6-3-cauchy-11d" if encoded else None, **changes}


class ObservationsTest(unittest.TestCase):
    def test_only_observed_restarts_carry_counters(self):
        def sample(value, phase="periodic"):
            return {"node": "c01", "phase": phase, "value": value}

        for after, final in [(0, 40), (60, 100)]:
            rows = [sample(60, "before-kill"), sample(after, "after-restart"), sample(final)]
            self.assertEqual(counter_totals(rows), {"c01": 100})
        self.assertEqual(counter_totals([sample(60), sample(40)]), {"c01": 40})

    def test_fragment_identity_is_not_an_exact_route(self):
        arm = {"object_id": "19", "fragments": {"0/1": hashlib.sha256(b"bytes").hexdigest()}}
        for path in ("/v1/fragments/19/0/1", "/internal/bg/v1/fragments/19/0/1?generation=2"):
            self.assertEqual(fragment_write(arm, "PUT", path, b""), "0/1")
        self.assertEqual(fragment_write(arm, "POST", "/other", b"bytes"), "0/1")
        self.assertIsNone(fragment_write(arm, "GET", "/healthz", b""))
        self.assertIsNone(fragment_write(arm, "PUT", "/v1/fragments/20/0/1", b""))
        layout = {"object_id": "19", "stripes": [{"index": 0, "fragments": [
            {"node": "c01", "frag_index": 0}, {"node": "c02", "frag_index": 1}]}]}
        # Fragment 0 is written locally. The relay can prove a write to fragment 1.
        event = {"source": "c01", "slow": "c02", "object_id": "19", "fragment": "0/1",
                 "status": 201, "method": "PUT", "seconds": .2401}
        def verify(row):
            return delayed_writes([row], arm, layout, ["c01", "c02"])
        self.assertEqual(verify(event), [event])
        for bad in ({"source": "core"}, {"slow": "c01"}, {"status": 500}, {"object_id": "20"},
                    {"seconds": .04}, {"fragment": None}, {"method": "GET"}):
            self.assertFalse(verify({**event, **bad}))

    def test_moving_cut_rescans_and_stable_missing_files_still_fail(self):
        t = fixture_module()
        old = {"19": {"object_id": "19", "state": "ENCODING", "layout_epoch": "1"}}
        new = {"19": {"object_id": "19", "state": "REPLICAS_RECLAIMED", "layout_epoch": "2",
                      "chunks": [], "stripes": [{"index": 0, "generation": 2, "fragments": [
                          {"node": "c02", "frag_index": 1}]}]}}
        self.assertFalse(stable_layouts(old, new))
        self.assertFalse(stable_layouts(new, {}))
        self.assertFalse(stable_layouts(new, {"19": {**new["19"], "stripes": []}}))
        with patch.object(t, "views", side_effect=[old, new, new, new]), patch.object(t, "dump"), \
                patch.object(t, "raw", return_value=response({})), \
                patch.object(t, "capture", side_effect=[{"present": set()}, {"present": {("c02", ("f", 19, 0, 2, 1))}}]):
            row = t.sample("post-repair")
        self.assertEqual(row["views"], new)
        self.assertTrue(t.verified_locations(row, new["19"]))
        self.assertEqual(len([s for s in t.SAMPLES if "present" in s]), 1)
        self.assertFalse(t.verified_locations({"present": set()}, new["19"]))

    def test_unstable_scans_never_become_a_successful_cut(self):
        t = fixture_module()
        old = {"19": {"layout_epoch": "1"}, "20": {"layout_epoch": "1"}}
        new = {"19": {"layout_epoch": "2"}, "20": {"layout_epoch": "1"}}
        with patch.object(t, "views", side_effect=[old, new] * 4), patch.object(t, "dump"), \
                patch.object(t, "raw", return_value=response({})), \
                patch.object(t, "capture", return_value={"present": set()}), \
                self.assertRaises(client.ObservationTimeout):
            t.sample("post-repair")
        self.assertEqual(t.SAMPLES[0]["stable_objects"], {"20"})

    def test_fence_measures_survivor_even_with_stale_former_role(self):
        t = fixture_module()
        new = {"self": "meta-b", "role": "primary", "meta_epoch": "2", "primary": "meta-b"}
        old = {"self": "meta-a", "role": "primary", "meta_epoch": "1", "primary": "meta-a"}
        self.assertFalse(leader(old, "meta-b"))
        rejected = client.Reply(503, {}, b'{"code":"NOT_PRIMARY","definite":true}')
        with patch.object(t, "raw", side_effect=[response(new), rejected, response(old)]) as call:
            fence = t.measure_fence("meta-a", 1, 0)
        self.assertEqual(call.call_args_list[0].args[1], "http://meta-b/admin/v1/cluster")
        self.assertEqual(call.call_args_list[1].args[1], "http://meta-a/v1/uploads")
        fence.update(initial_identity=True, rejoined=True, rejoin_status=200)
        self.assertTrue(fence_verdict(fence, True))
        self.assertTrue(fence_verdict({**fence, "new_epoch": 1}, False))
        for bad in ({"probe_status": 200}, {"new_epoch": 1}, {"leader_identity": False},
                    {"probe_definite": False}, {"rejoined": False}):
            self.assertFalse(fence_verdict({**fence, **bad}, True))
        self.assertIsNone(fence_verdict({**fence, "probe_status": 0}, True))
        self.assertIsNone(fence_verdict({**fence, "leader_status": 0, "rejoined": False}, True))
        self.assertFalse(fence_verdict({**fence, "leader_status": 0, "probe_status": 200}, True))

    def test_legacy_requires_a_real_poll_and_checks_identity_and_layout_leak(self):
        fake = local_checks.LegacyStandby("http://meta-b", "meta-a", "meta-b", 2)
        with self.assertRaises(client.Missing):
            fake.verify()
        doc = {"primary": "meta-b", "meta_epoch": "2", "records": [{"type": 1}]}
        fake.observe(response(doc))
        fake.verify()
        for bad in ({"primary": "meta-a"}, {"meta_epoch": "1"}, {"records": [{"type": 5}]}):
            with self.assertRaises(client.Violation):
                fake.observe(response({**doc, **bad}))

    def test_begin_watchdog_retries_once_with_same_token_only(self):
        cluster = client.Cluster({"meta": ["http://meta-b"], "chunk": {}})
        plan = response({"chunk_size": "4194304", "chunks": [], "upload_id": "4"})
        commit = response({"object_id": "37", "version": "1"})
        timeout = client.ObservationTimeout("missing")
        observed = []
        with patch.object(cluster, "meta", side_effect=[timeout, plan, commit]) as meta:
            result = cluster.put("k", b"", on_begin_timeout=observed.append)
            first, retry, last = meta.call_args_list
            self.assertEqual(first.args, retry.args)
            self.assertEqual(first.args[2]["upload_token"], result["token"])
            self.assertEqual(last.args[1], "/v1/uploads/4/commit")
            self.assertEqual(observed, [timeout])
        for effects, exc, retries in (([timeout, timeout], client.ObservationTimeout, 1),
                                     ([client.Violation("bad reply")], client.Violation, 0),
                                     ([plan, timeout], client.ObservationTimeout, 0)):
            observed.clear()
            with patch.object(cluster, "meta", side_effect=effects), self.assertRaises(exc):
                cluster.put("k", b"", on_begin_timeout=observed.append)
            self.assertEqual(len(observed), retries)

    def test_legacy_recovery_still_requires_incompatibility_and_another_pull(self):
        fake = local_checks.LegacyStandby("http://meta-b", "meta-a", "meta-b", 2)
        fake.space_once.set()
        wal = response({"primary": "meta-b", "meta_epoch": "2", "records": []})
        with patch.object(client, "request", return_value=wal) as request, \
                patch.object(fake.stop, "wait", return_value=False) as wait, \
                patch.object(fake.stop, "is_set", side_effect=[False, False, True]):
            fake.run()
        self.assertTrue(fake.resumed.is_set())
        self.assertEqual(wait.call_args_list[0].args[0], 3)
        self.assertEqual(request.call_args_list[0], request.call_args_list[1])
        self.assertEqual(fake.valid_polls, 2)
        member = {"id": "meta-a", "software_version": "1.4.2", "features": ["wal-v2"],
                  "replication": "incompatible"}
        doc = {"self": "meta-b", "primary": "meta-b", "meta_epoch": "2", "role": "primary",
               "members": [member], "migration": {"blocked_reason": "standby_incompatible"}}
        with patch.object(local_checks, "_cluster_doc", return_value=doc):
            local_checks.verify_legacy(fake)
            member["replication"] = "out_of_sync"
            with self.assertRaises(client.Violation):
                local_checks.verify_legacy(fake)

    def test_watchdog_is_diagnostic_not_a_contract_deadline(self):
        def blocked(ctx, progress):
            progress.update(stage="legacy client PUT", valid_polls=5)
            raise client.ObservationTimeout("HTTP watchdog")
        with patch.object(local_checks, "_fencing_skew_local", blocked), \
                self.assertRaisesRegex(client.Missing, "legacy client PUT.*valid_polls.*HTTP watchdog"):
            local_checks.fencing_skew_local(None)

    def test_every_legal_transition_costs_one_layout_epoch(self):
        for before, after, steps in (("REPLICATED", "REPLICAS_RECLAIMED", 3), ("ENCODING", "REPLICAS_RECLAIMED", 2),
                                     ("REPLICAS_RECLAIMED", "REPLICATED", 2), ("ENCODING", "ENCODING", 0)):
            self.assertEqual(transitions_needed(before, after), steps)
        t = fixture_module()
        for raised, passed in ((2, True), (1, False)):
            t.SAMPLES[:] = [{"name": "healthy", "present": set(), "views": {"9": layout("ENCODING", 5)}},
                            {"name": "final", "present": set(), "views": {"9": layout("EC_DURABLE", 5 + raised)}}]
            t.SAMPLES[1]["views"]["9"] = layout("REPLICAS_RECLAIMED", 5 + raised, stripes=[
                {"index": 0, "generation": 1, "data_count": -3, "fragments": []}])
            t.SEEN.update(healthy=t.SAMPLES[0], final=t.SAMPLES[1])
            self.assertIs(t.state_machine()[0], passed)

    def test_view_agrees_with_its_state(self):
        for state in ("REPLICATED", "ENCODING", "EC_DURABLE", "REPLICAS_RECLAIMED", "REHYDRATING"):
            self.assertIsNone(view_problem(layout(state)))
        stripes = layout("EC_DURABLE")["stripes"]
        for bad in (layout("REPLICATED", stripes=stripes), layout("ENCODING", pending_stripes=[]),
                    layout("EC_DURABLE", chunks=[{"replicas": []}]), layout("EC_DURABLE", codec=None),
                    layout("REPLICAS_RECLAIMED", chunks=[{"replicas": [{"node": "c01"}]}]), layout("GONE")):
            self.assertIsNotNone(view_problem(bad))

    def test_eligibility_covers_footprint_pause_coldness_and_rollback_hold(self):
        t = fixture_module()

        def bad(*states, size=7 << 20, begun=0, forced=()):
            rows = [{"name": "s", "t1": 20 + i, "views": {"9": layout(state, size=str(size))}}
                    for i, state in enumerate(states)]
            return [reason for *_, reason in t.ineligible_objects(rows, {9: {"begun": begun}}, forced, 10, 8)]

        self.assertEqual(bad("REPLICATED", "ENCODING", "REPLICAS_RECLAIMED", "REHYDRATING", "REPLICATED"), [])
        self.assertEqual(bad("ENCODING", size=5 << 20), ["encoding does not save space"])
        self.assertEqual(bad("ENCODING", begun=15), ["written less than cold_after_s ago"])
        self.assertEqual(bad("ENCODING", begun=15, forced={"9"}), [])
        self.assertEqual(bad("REPLICAS_RECLAIMED", "REPLICATED", "ENCODING"), ["within the rollback hold"])
        rows = [{"name": "s", "t1": 5, "views": {"9": layout("ENCODING")}}]
        self.assertEqual(t.ineligible_objects(rows, {}, (), 10, 8)[0][3], "migration was paused")

    def test_new_primary_still_counts_reads_older_than_ten_seconds(self):
        t = fixture_module()
        t.OPS[:] = [{"key": "small", "op": "get", "http_status": 200, "invoke": at, "return": at + 1}
                    for at in (30, 80, 85, 95)]
        with patch.object(t, "t", return_value=105), patch.object(t, "state_of", return_value={"reads_60s": 2}):
            self.assertEqual(t.replicated_reads(100), {"reported": 2, "expected": 2})

    def test_bandwidth_counts_both_directions_foreground_bytes_and_ports(self):
        t = fixture_module()
        caps = {"node": 40_000_000, "rack": 100_000_000}

        def verdict(out=30_000_000, into=0, foreground=0, records=()):
            buckets = {(1, "node", "c01", "out", "bg"): out, (1, "node", "c01", "in", "bg"): into,
                       (1, "node", "c01", "out", "fg_internode"): foreground}
            return t.traffic_verdict(buckets, list(records), 1000, caps)[0]

        self.assertTrue(verdict(into=15_000_000, foreground=268_000_000))
        self.assertFalse(verdict(into=30_000_000))
        self.assertFalse(verdict(foreground=280_000_000))
        self.assertTrue(verdict(foreground=280_000_000, records=[{"reconstruct": "c01"}]))
        self.assertFalse(verdict(records=[{"misplaced": ["c01", "c02"]}]))
        path = "/v1/fragments/19/0/1?generation=2"
        self.assertTrue(misplaced_write(True, False, "PUT", path))
        for case in ((False, False, "PUT", path), (True, True, "PUT", path), (True, False, "GET", path)):
            self.assertFalse(misplaced_write(*case))

    def test_one_check_without_its_observation_leaves_the_others_alone(self):
        t = fixture_module()
        with TemporaryDirectory() as directory, patch.object(t, "ROOT", Path(directory)):
            with t.phase("fault"):
                raise client.ObservationTimeout("restart unobserved")
            t.judge("MIG-002", t.completion)
            t.judge("SLO-001", lambda: (True, {}))
            t.judge("SAF-001", lambda: (False, {"error": float("nan")}))
            verdicts = json.loads((Path(directory) / "verdicts.json").read_text())
        self.assertEqual([verdicts[f"S5-{name}"]["status"] for name in ("MIG-002", "SLO-001", "SAF-001")],
                         ["INCONCLUSIVE", "PASS", "FAIL"])

    def test_every_acknowledged_object_is_read_at_the_end(self):
        t = fixture_module()
        t.SEEN["final_reads"] = True
        base = [{"class": "baseline", "op": "get", "status": "ok"}] * 36
        with patch.object(t.history, "check_history", return_value={}):
            for status, passed in (("ok", True), ("info", False)):
                t.OPS[:] = [*base, {"class": "final", "op": "get", "status": status}]
                self.assertIs(t.safety()[0], passed)

    def test_range_reads_bytes_and_refreshes_a_layout_that_moved(self):
        t = fixture_module()
        data = bytes(range(256)) * 20480
        t.LEDGER["wide"] = {"data": data, "version": "1"}
        document = {"object_id": "9", "version": "1"}
        moved = client.Violation("STALE_LAYOUT")
        with patch.object(t, "CLUSTER") as cluster, patch.object(t, "dump"):
            cluster.view.return_value = cluster.object_view.return_value = response(document)
            cluster.read_range.side_effect = [moved, moved, data[t.CHUNK - 64:t.CHUNK + 64]]
            row = t.op("baseline", "range", "wide")
            self.assertEqual((row["status"], row["read_length"]), ("ok", 128))
            cluster.read_range.side_effect = [moved] * 3
            self.assertEqual(t.op("baseline", "range", "wide")["status"], "info")

    def test_unsynced_container_fails_and_a_vanished_one_is_skipped(self):
        dep = types.SimpleNamespace(scan=lambda objects: [{"valid": True, "path": "a"}, {"valid": False, "path": "b"}])
        for waiting, count in ((False, 1), (None, 0)):
            with patch.object(local_checks, "unallocated", return_value=waiting):
                self.assertEqual(local_checks.require_synced(dep, 9), count)
        with patch.object(local_checks, "unallocated", return_value=True), self.assertRaises(client.Violation):
            local_checks.require_synced(dep, 9)
        with TemporaryDirectory() as directory:
            deployment = local_checks.Deployment.__new__(local_checks.Deployment)
            deployment.endpoints = {"chunk": {"c01": {}}}
            (Path(directory) / "tdc").mkdir()
            with patch.object(deployment, "data_dir", return_value=Path(directory), create=True), \
                    patch.object(local_checks, "container_paths", return_value=[Path(directory) / "tdc/gone.tdc"]):
                self.assertEqual(deployment.scan(), [])

    def test_version_1_replica_is_a_valid_header_without_later_fields(self):
        payload = b"x" * 70000
        table = codec.block_table(payload)
        head = bytearray(128)
        head[:8] = b"TDWC" + (2).to_bytes(2, "little") + b"\x01\x00"
        head[20:24], head[28] = b"\xff" * 4, 0xff
        head[32:40] = head[40:48] = len(payload).to_bytes(8, "little")
        head[48:52] = codec.crc32c(payload).to_bytes(4, "little")
        head[52:60] = (65536).to_bytes(4, "little") + (2).to_bytes(4, "little")
        head[76:80] = (3).to_bytes(4, "little")
        header, body = codec.parse_container(local_checks.as_version_1(bytes(head) + table + payload))
        self.assertEqual((header["version"], header["replica_cycle"], body), (1, 0, payload))

    def test_submission_links_and_claims(self):
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve() / "tree"
            root.mkdir()
            (root / "STATUS.yaml").write_text("REQ-S5-A-0010: done\nREQ-S5-A-002: done\n")
            rows = [{"id": "REQ-S5-A-001"}, {"id": "REQ-S5-A-002"}]
            self.assertEqual(grader.missing_claims(root, rows), ["REQ-S5-A-001"])
            (root / "link").symlink_to("STATUS.yaml")
            linked = grader.source_digest(root)
            for target in ("absent", "/etc/hostname"):
                (root / "link").unlink()
                (root / "link").symlink_to(target)
                with self.assertRaises(grader.InvalidSubmission):
                    grader.source_digest(root)
            (root / "link").unlink()
            self.assertNotEqual(grader.source_digest(root), linked)


if __name__ == "__main__":
    unittest.main()
