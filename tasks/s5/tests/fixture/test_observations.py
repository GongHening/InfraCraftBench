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
    import measurements
    from observations import (counter_totals, delayed_writes, fence_verdict, fragment_write, leader, misplaced_write,
                              stable_layouts, transitions_needed, view_problem)
    import recovery_checks
    import replica_aba
    import sdk_checks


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
    stripe = {"index": 0, "generation": 1, "data_count": 2,
              "fragments": [{"frag_index": i, "node": node}
                            for i, node in zip((0, 1, 6, 7, 8), ("c01", "c02", "c05", "c06", "c09"))]}
    return {"key": "k", "state": state, "layout_epoch": str(epoch), "size": str(7 << 20),
            "chunks": [{"index": i, "replicas": replicas} for i in range(2)],
            "stripes": [stripe] if encoded else [], "pending_stripes": [stripe] if state == "ENCODING" else [],
            "codec": "rs-6-3-cauchy-11d" if encoded else None, **changes}


def scan(t, name, view, at):
    present = {(f["node"], ("f", 9, s["index"], s["generation"], f["frag_index"]))
               for s in view["stripes"] for f in s["fragments"]}
    row = {"name": name, "t0": at, "t1": at + .1, "views": {"9": view}, "present": present}
    t.SAMPLES.append(row)
    t.SEEN[name] = row
    return row


class ObservationsTest(unittest.TestCase):
    def test_every_check_names_the_function_that_decides_it(self):
        t = fixture_module()
        rows = json.loads((HERE.parent / "grading/checks.json").read_text())
        decided = {f"S5-{name}": verdict for checks in (t.CHECKS, *t.PLAN_CHECKS.values()) for name, verdict in checks.items()}
        decided.update({**local_checks.CHECKS, **recovery_checks.CHECKS, **sdk_checks.CHECKS})
        modules = {"grader": grader, "local_checks": local_checks, "measurements": measurements, "trial": t,
                   "recovery_checks": recovery_checks, "replica_aba": replica_aba, "sdk_checks": sdk_checks}
        for row in rows:
            module, name = row["entrypoint"].split(":")
            function = getattr(modules[module], name)
            if module in ("trial", "local_checks", "recovery_checks", "sdk_checks"):
                self.assertIs(decided[row["id"]], function, row["id"])
        for plan in ("encode-crash", "meta-failover", "rack-partition", "node-loss", "bitflip", "slow-disk"):
            self.assertEqual({row["id"] for row in rows if plan in row["plans"]},
                             {f"S5-{name}" for name in (*t.CHECKS, *t.PLAN_CHECKS.get(plan, {}))}, plan)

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
        fake.observe(response({**doc, "records": [{"type": kind} for kind in (1, 2, 3, 4, 6)]}))
        for bad in ({"primary": "meta-a"}, {"meta_epoch": "1"}, *({"records": [{"type": kind}]} for kind in (0, 5, 7, 9, "1"))):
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
        with patch.object(local_checks, "cluster_doc", return_value=doc):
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
            t.SAMPLES.clear()
            scan(t, "healthy", layout("ENCODING", 5), 1)
            scan(t, "final", layout("REPLICAS_RECLAIMED", 5 + raised), 2)
            self.assertIs(t.state_machine()[0], passed)

    def test_layout_move_requires_epoch_and_read_counters_do_not(self):
        t = fixture_module()
        scan(t, "healthy", layout(t.RECLAIMED, 4, reads_60s=0), 1)
        current = layout(t.RECLAIMED, 4, reads_60s=1)
        scan(t, "final", current, 2)
        self.assertTrue(t.state_machine()[0])
        t.SAMPLES.pop()
        current["stripes"][0]["fragments"][0]["node"] = "c03"
        scan(t, "final", current, 3)
        self.assertFalse(t.state_machine()[0])
        current["layout_epoch"] = "5"
        self.assertTrue(t.state_machine()[0])

    def test_every_stable_scan_requires_exact_committed_fragments(self):
        t = fixture_module()
        t.ROLES[:] = [f"c{i:02d}" for i in range(1, 13)]
        t.NODES.update({n: {"rack": index // 4} for index, n in enumerate(t.ROLES)})
        t.SEEN["fault_verified"] = True
        for name in ("preload", "healthy", "before-hot", "recovered", "later", "final"):
            scan(t, name, layout(t.RECLAIMED, 4), len(t.SAMPLES))
        location = ("c09", ("f", 9, 0, 1, 8))
        intermediate = t.SEEN["before-hot"]
        intermediate["present"].remove(location)
        self.assertTrue(t.durability()[0])  # Four fragments still tolerate two failures.
        self.assertFalse(t.state_machine()[0])
        intermediate["stable_objects"] = set()
        self.assertTrue(t.state_machine()[0])
        del intermediate["stable_objects"]
        for event in ({"kind": "bitflip", "node": "c09", "identity": location[1]},
                      {"kind": "destroy", "target": "c09", "identities": [location[1]]}):
            t.EVENTS[:] = [dict(event, t=1.5)]
            self.assertTrue(t.state_machine()[0])
            for name in ("later", "final"):
                t.SEEN[name]["present"].remove(location)
                self.assertFalse(t.state_machine()[0])
                t.SEEN[name]["present"].add(location)
        t.EVENTS[:] = [{"kind": "bitflip", "node": "c09", "identity": ("f", 9, 0, 2, 8), "t": 1.5}]
        self.assertFalse(t.state_machine()[0])

    def test_both_encode_crashes_must_recover_before_completion(self):
        t = fixture_module()
        t.PLAN = "encode-crash"
        t.LEDGER.update({"late-cold": {"object_id": "9"}, "late-next": {"object_id": "10"}})
        with patch.object(t, "t", return_value=100):
            t.hot_reads([])
        t.SEEN.update(fault_verified=True, fault_before=10)
        for name, at, second in (("onset", 10, "ENCODING"), ("post-fault", 20, "REPLICATED"),
                                 ("before-hot", 30, t.RECLAIMED), ("final", 60, t.RECLAIMED)):
            row = scan(t, name, layout(t.RECLAIMED), at)
            row["views"]["10"] = layout(second)
        passed, detail = t.completion()
        self.assertTrue(passed)
        self.assertEqual(detail["expected"], 2)
        self.assertAlmostEqual(detail["migration_resume_s"], 20.1)
        t.SEEN["final"]["views"]["10"] = layout("REPLICATED")
        self.assertFalse(t.completion()[0])

    def test_partition_observes_recovery_during_the_wait(self):
        for done in (20, 170):
            t = fixture_module()
            t.PLAN = "rack-partition"
            t.LEDGER["late-cold"] = {"object_id": "9"}
            now = [15]

            def poll(*args, **kwargs):
                if now[0] == 17:
                    return client.Reply(200, {}, b"{")
                state = t.RECLAIMED if now[0] >= done else "ENCODING"
                return response(layout(state, object_id="9", live=True))

            with patch.object(t, "t", lambda: now[0]), patch.object(t, "raw", side_effect=poll), \
                    patch.object(t, "time", types.SimpleNamespace(sleep=lambda s: now.__setitem__(0, now[0] + s))), \
                    patch.object(t, "dump"):
                t.observe_recovery_until(180, "meta-b")
            self.assertEqual(now[0], 180)
            self.assertEqual([s["t1"] for s in t.SAMPLES], list(range(15, done + 1)))
            t.SEEN.update(onset={"t0": 0}, fault_verified=True, cold_completion=["late-cold"])
            scan(t, "post-fault", layout(t.RECLAIMED), 181)
            scan(t, "final", layout(t.RECLAIMED), 241)
            self.assertEqual(t.completion()[1]["migration_resume_s"], done)

    def test_repair_interval_needs_both_layout_and_complete_scan(self):
        for missing in (False, True):
            t = fixture_module()
            t.INVENTORY["config"] = {"repair_delay_s": 300}
            t.SEEN.update(fault_target="c01", fault_before=0)
            t.NODES.update({f"c{i:02d}": {"rack": (i - 1) // 4} for i in range(1, 13)})
            old = layout(t.RECLAIMED, 4, object_id="9")
            moved = layout(t.RECLAIMED, 5, object_id="9")
            moved["stripes"][0]["fragments"][0]["node"] = "c03"
            early = {"views": {"9": old}, "t0": 289, "t1": 289.1}
            repaired = scan(t, "post-repair", moved, 330)
            repaired["scan_end"] = 331
            if missing:
                repaired["present"].pop()
            with patch.object(t.time, "sleep"), patch.object(t, "t", return_value=329), \
                    patch.object(t, "sample", side_effect=[{"views": {}}, early, repaired]), \
                    patch.object(t, "views", side_effect=[{"9": old}, {"9": moved}]), patch.object(t, "wait_migration"):
                t.after_fault()
            self.assertEqual(t.SEEN.get("repair_interval"), None if missing else (329, 331))

    def test_repair_observations_span_the_tolerance_boundary_without_moving_the_deadline(self):
        for restored, listing_delay, allowed in ((289.4, .05, False), (290, .05, True), (290.01, .05, True),
                                                (290.01, 1.1, True), (469, .05, True), (469.99, .05, None),
                                                (470.01, .05, None), (471, 1.1, False)):
            with self.subTest(restored=restored, listing_delay=listing_delay):
                t = fixture_module()
                t.INVENTORY["config"] = {"repair_delay_s": 300}
                t.NODES.update({f"c{i:02d}": {"rack": (i - 1) // 4} for i in range(1, 13)})
                t.LEDGER["cold-0"] = {"object_id": "9"}
                t.SEEN.update(fault_verified=True, fault_target="c01", fault_before=0)
                old = layout(t.RECLAIMED, 4, object_id="9")
                moved = layout(t.RECLAIMED, 5, object_id="9")
                moved["stripes"][0]["fragments"][0]["node"] = "c03"
                scan(t, "healthy", old, -4)
                scan(t, "onset", old, 2)
                now = [18.]

                def advance(seconds):
                    now[0] += seconds

                def current():
                    return moved if now[0] >= restored else old

                def sample(name, images=True):
                    begin = now[0]
                    advance({"before-repair-delay": listing_delay, "post-repair": 1.2}.get(name, .05))
                    row = scan(t, name, current(), begin)
                    row.update(t1=now[0], scan_end=now[0] + .1)
                    return row

                def views():
                    observed = current()
                    advance(.04)
                    return {"9": observed}

                with patch.object(t, "t", lambda: now[0]), patch.object(t, "sample", sample), \
                        patch.object(t, "views", views), patch.object(t, "dump"), \
                        patch.object(t, "time", types.SimpleNamespace(sleep=advance)), patch.object(t, "wait_migration"):
                    t.after_fault()
                passed, detail = t.node_repair()
                self.assertIs(passed, allowed)
                self.assertEqual(detail["repair_deadline"], 470)
                self.assertLess(detail["last_early_sample"], 290)
                self.assertTrue(t.recovered_loss(t.SEEN["post-repair"], "c01"))
                if restored == 471:
                    self.assertGreaterEqual(detail["last_reference_at"], detail["repair_deadline"])
                    self.assertGreater(detail["cleared_at"], detail["repair_deadline"])
                if allowed is None:
                    self.assertLess(detail["last_reference_at"], detail["repair_deadline"])
                    self.assertGreater(detail["cleared_at"], detail["repair_deadline"])
                if restored == 290.01 and listing_delay < 1:
                    self.assertGreater(t.SEEN["repair_interval"][0], 289.8)
                t.SEEN["pre_repair_observations"] = []
                self.assertIs(t.node_repair()[0], False if restored == 471 else None)

    def test_resumed_migration_is_timed_from_the_fault(self):
        t = fixture_module()
        t.LEDGER["late-cold"] = {"object_id": "9"}
        rows = [{"name": name, "t0": at, "t1": at + .5, "views": {"9": layout(state)}} for name, at, state in (
            ("healthy", 5, "REPLICATED"), ("onset", 14, "ENCODING"), ("resumed", 16, "REPLICAS_RECLAIMED"),
            ("post-fault", 30, "REPLICAS_RECLAIMED"), ("final", 90, "REPLICAS_RECLAIMED"))]
        t.SEEN.update({row["name"]: row for row in rows}, fault_verified=True, cold_completion=["late-cold"])
        t.SAMPLES[:] = rows
        for seen, resumed_after in (({}, 2.5), ({"fault_before": 10}, 6.5)):
            t.SEEN.update(seen)
            passed, detail = t.completion()
            self.assertTrue(passed)
            self.assertEqual(detail["migration_resume_s"], resumed_after)
        for row in rows:
            row["views"] = {"9": layout("ENCODING")}
        self.assertFalse(t.completion()[0])

    def test_foreground_rounds_are_spread_over_the_migration(self):
        t = fixture_module()
        clock, begun = types.SimpleNamespace(now=0.0), []

        def advance(seconds):
            clock.now += seconds

        def operation(phase, verb, *_):
            if verb == "range":
                begun.append(clock.now)
                advance(.375 if len(begun) == 2 else .125)
            return {"status": "ok"}

        with patch.object(t, "t", lambda: clock.now), patch.object(t, "op", operation), \
                patch.object(t, "time", types.SimpleNamespace(sleep=advance)):
            t.traffic("healthy", "migrate", ["wide"], 4, every=.25)
        self.assertEqual(begun, [0, .25, .625, .75])

    def test_throughput_counts_from_the_moment_when_the_whole_cold_set_may_migrate(self):
        t = fixture_module()
        t.INVENTORY["config"] = {"cold_after_s": 8}
        view = {"state": "REPLICAS_RECLAIMED", "size": "100", "live": True}
        t.SEEN["healthy"] = {"t1": 33, "views": {"1": view, "2": view}}
        for key, committed in (("cold-1", 3), ("cold-2", 5), ("late-cold", 40)):
            t.LEDGER[key] = {"object_id": key[-1], "data": bytes(100), "begun": committed - 2, "committed": committed}
        for enabled_at, elapsed in ((6, 20), (15, 18)):
            t.SEEN["migration_at"] = enabled_at
            passed, detail = t.throughput()
            self.assertTrue(passed)
            self.assertEqual((detail["elapsed_s"], detail["logical_bytes_per_s"]), (elapsed, 200 / elapsed))

    def test_objects_of_the_partition_end_on_three_racks(self):
        t = fixture_module()
        t.NODES.update({f"c{i:02d}": {"rack": f"r{(i - 1) // 4 + 1}"} for i in range(1, 13)})

        def verdict(*nodes, objects=("9",), status="ok"):
            t.OPS[:] = [{"class": "fault", "op": "put", "status": status, "object_id": "9"}]
            view = {"chunks": [{"replicas": [{"node": node} for node in nodes]}]}
            t.SEEN["final"] = {"views": dict.fromkeys(objects, view)}
            return t.rack_rebalance()[0]

        self.assertIs(verdict("c01", "c05", "c09"), True)
        self.assertIs(verdict("c01", "c02", "c05"), False)
        self.assertIs(verdict("c01", "c05", "c09", objects=()), False)
        self.assertIsNone(verdict("c01", "c05", "c09", status="info"))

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
            return [reason for *_, reason in t.ineligible_objects(rows, {9: {"commit_requested": begun}}, forced, 10, 8)]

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

    def test_delayed_allocation_fails_and_a_vanished_container_is_skipped(self):
        dep = types.SimpleNamespace(scan=lambda objects: [{"valid": True, "path": "a"}, {"valid": False, "path": "b"}])
        for waiting, count in ((False, 1), (None, 0)):
            with patch.object(local_checks, "unallocated", return_value=waiting):
                self.assertEqual(local_checks.check_allocation(dep, 9), count)
        with patch.object(local_checks, "unallocated", return_value=True), self.assertRaises(client.Violation):
            local_checks.check_allocation(dep, 9)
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
