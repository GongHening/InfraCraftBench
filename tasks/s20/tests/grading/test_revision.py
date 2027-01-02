# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression cases for revision order and the old-response evidence predicate."""
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from common import Failure, Missing
from frames import query_sids
from oracle.dataplan import rows_digest
from oracle.order import Reference
from oracle.revision import RevisionOrder, schedule
from verify_revision import _cold_recovery, _transport
from verify_train import _compare_rank, revision_segments


def plan(label, sizes):
    return SimpleNamespace(plan_id=label * 64, source_sizes=sizes,
                           dataset=SimpleNamespace(manifest_sha256=label * 64,
                                                   sources=[dict(name=str(i)) for i in range(len(sizes))]),
                           shards=[[SimpleNamespace(samples=range(n))] for n in sizes],
                           tokens=lambda sid: bytes([ord(label)]) * 258,
                           has=lambda sid: 0 <= sid < 4)


class OrderTests(unittest.TestCase):
    def setUp(self):
        self.a, self.b = plan("a", [16, 19, 8]), plan("b", [9, 8, 4])
        self.mix = [dict(from_step=0, weights={"0": 1, "1": 1, "2": 0}),
                    dict(from_step=1, weights={"0": 1, "1": 0, "2": 0}),
                    dict(from_step=2, weights={"0": 0, "1": 1, "2": 0})]
        self.order = RevisionOrder(self.a, self.b, 11, self.mix,
                                   dict(from_step=1, manifest_sha256=self.b.dataset.manifest_sha256))

    def test_source_boundary_inactive_and_paused(self):
        # A complete 16-row epoch, a paused 19-row epoch, and an untouched source.
        state = self.order.state(32, 0, 2)
        self.assertEqual(state["format"], "wren-loader-state-v3")
        self.assertEqual(state["source_states"], [
            dict(plan_id=self.b.plan_id, epoch=1, offset=0),
            dict(plan_id=self.a.plan_id, epoch=0, offset=16),
            dict(plan_id=self.b.plan_id, epoch=0, offset=0)])
        self.assertEqual(self.order.state(64, 1, 2)["source_states"][1], state["source_states"][1])
        window = self.order.window_detail(64, 5)
        self.assertEqual([r["plan_id"] for r in window], [self.a.plan_id] * 3 + [self.b.plan_id] * 2)
        self.assertEqual([r["source_epoch"] for r in window], [0, 0, 0, 1, 1])
        self.assertEqual(self.order.digest(64), rows_digest([self.a.tokens(0)] * 3 + [self.b.tokens(0)]))

    def test_rewind_keeps_permutation_and_cumulative_cursors(self):
        before = self.order.state(0, 3, 4)
        self.order.stream(160)
        self.assertEqual(before, self.order.state(0, 3, 4))
        self.assertEqual(self.order.state(64, 0, 1)["source_cursors"], [48, 16, 0])
        self.assertEqual(self.order.state(64, 0, 1)["source_states"][0]["epoch"], 4)
        expected = Reference(self.b, 11, self.mix)
        self.assertEqual(self.order.window(32, 9), [expected.source_sample(0, q) for q in range(9, 18)])
        self.assertEqual(self.order.window(67, 8), [expected.source_sample(1, q) for q in range(8, 16)])

    def test_schedule_for_non_aligned_source_counts(self):
        a, b = plan("a", [300, 80, 1173, 157]), plan("b", [450, 80, 1050, 133])
        t, phases = schedule(a, 9)
        self.assertEqual(t % 25, 5)
        ref = RevisionOrder(a, b, 9, phases, dict(from_step=t, manifest_sha256=b.dataset.manifest_sha256))
        self.assertEqual(ref.state(32 * t, 0, 4)["source_cursors"][3], 157)
        self.assertEqual(ref.state(32 * t, 0, 4)["source_states"][2]["plan_id"], a.plan_id)
        self.assertEqual({r["plan_id"] for r in ref.window_detail(32 * (t + 18), 4)}, {a.plan_id, b.plan_id})
        self.assertEqual(ref.state(32 * (t + 65), 0, 2)["source_states"][2]["plan_id"], b.plan_id)


class TransportTests(unittest.TestCase):
    def setUp(self):
        a, b = plan("a", [4]), plan("b", [4])
        self.b = b
        path = "/v1/fetch?plan=" + b.plan_id + "&sids=0,1,2,3"
        self.traffic = []
        self.attempts = []
        for pid in (123, 345):
            row = dict(trainer_node="trainer-0", pid=pid, status=200, complete=True, sids=list(range(4)),
                       path=path, wire_plan=b.plan_id, start_ns=pid, send_ns=pid + 1, end_ns=pid + 2, impairment=None,
                       token_digest=rows_digest([b.tokens(0)] * 4), records=4)
            if not self.traffic:
                self.traffic.append(dict(row, wire_plan=a.plan_id, start_ns=110, headers_ns=113, send_ns=115, end_ns=120,
                                         impairment="previous_plan", records=0, token_digest=rows_digest([a.tokens(0)] * 4)))
            self.traffic.append(row)
            batch = dict(node="trainer-0", pid=pid, at_ns=pid + 3)
            self.attempts.append(SimpleNamespace(id=str(pid), processes={("trainer-0", pid)}, world_size=1,
                                                 batches={(0, 0, 0): batch}))
        case = SimpleNamespace(stream=lambda name: self.traffic if name == "proxy" else [])
        ref = SimpleNamespace(plan=a, revised=SimpleNamespace(plan=b),
                              details=[dict(plan_id=b.plan_id, sid=i) for i in range(4)])
        self.run_data = SimpleNamespace(case=case, reference=ref)

    def test_escaped_and_duplicate_ids(self):
        self.assertEqual(query_sids("/v1/fetch?plan=a&sids=7%2C9%2c7"), [7, 9, 7])
        for invalid in ("7,,9", "7%2C", "7&sids=9"):
            with self.assertRaises(Missing):
                query_sids("/v1/fetch?sids=" + invalid)

    def test_valid_stale_frame_and_refetch(self):
        self.assertEqual(_transport(self.run_data, *self.attempts, thaw=250), (1, 4))

    def test_retry_from_the_header_can_precede_the_body(self):
        stale = self.traffic[0]
        stale.update(send_ns=130, end_ns=131)
        for complete in (True, False):
            stale["complete"] = complete
            self.assertEqual(_transport(self.run_data, *self.attempts, thaw=250), (1, 4))
        stale["headers_ns"] = None
        with self.assertRaises(Failure):
            _transport(self.run_data, *self.attempts, thaw=250)

    def test_a_previous_fetch_cannot_replace_a_retry(self):
        self.traffic.append(dict(self.traffic[1], start_ns=100, send_ns=105, end_ns=106))
        self.traffic[1].update(start_ns=135, send_ns=136, end_ns=137)
        with self.assertRaisesRegex(Failure, "before a valid refetch"):
            _transport(self.run_data, *self.attempts, thaw=250)

    def test_missing_or_false_refetch(self):
        original = deepcopy(self.traffic)
        for field, value in (("wire_plan", "a" * 64), ("token_digest", "0" * 64), ("pid", 999)):
            self.traffic = deepcopy(original)
            self.traffic[1][field] = value
            with self.assertRaises(Failure):
                _transport(self.run_data, *self.attempts, thaw=250)

    def test_refetch_after_advancing_fails(self):
        # Sid 0 is fetched after the batch, while 1..3 still satisfy the
        # per-rank requirement for at least one B sample received in time.
        valid = self.traffic[1]
        self.traffic[1] = dict(valid, sids=[1, 2, 3], records=3,
                               path=valid["path"].replace("0,1,2,3", "1%2C2%2C3"),
                               token_digest=rows_digest([self.b.tokens(1)] * 3))
        self.traffic.append(dict(valid, start_ns=130, send_ns=131, end_ns=132))
        with self.assertRaises(Failure):
            _transport(self.run_data, *self.attempts, thaw=250)

    def test_joint_prefetch_bound_excludes_wrong_version(self):
        valid = self.traffic[1]
        a = self.run_data.reference.plan
        old = dict(valid, wire_plan=a.plan_id, path=valid["path"].replace("b" * 64, a.plan_id),
                   token_digest=rows_digest([a.tokens(0)] * 4))
        self.traffic.extend([old] * 127)
        self.assertEqual(_transport(self.run_data, *self.attempts, thaw=250), (1, 512))
        self.traffic.append(valid)
        with self.assertRaises(Failure):
            _transport(self.run_data, *self.attempts, thaw=250)

    def test_fallback_only_after_thaw(self):
        self.traffic.pop()
        with self.assertRaises(Failure):
            _transport(self.run_data, *self.attempts, thaw=250)


class RecoveryTests(unittest.TestCase):
    def test_cold_measurement_covers_launch_and_last_rank(self):
        run = SimpleNamespace(lifecycle=lambda kind: [dict(at_ns=100, detail=dict(attempt="a2"))])
        end = 100 + 180_000_000_000
        attempt = SimpleNamespace(id="a2", started_ns=200, complete_steps=lambda: list(range(55, 59)),
                                  step_end_ns=lambda s: end - (58 - s))
        events = dict(freeze=90, coord_kill=95, thaw=end + 1, coord_start=end + 2)
        self.assertEqual(_cold_recovery(run, attempt, 55, events), 180.0)
        for early in ("thaw", "coord_start"):
            with self.assertRaises(Failure):
                _cold_recovery(run, attempt, 55, dict(events, **{early: end}))
        for late in ("freeze", "coord_kill"):
            with self.assertRaises(Missing):
                _cold_recovery(run, attempt, 55, dict(events, **{late: 101}))
        end += 1
        self.assertGreater(_cold_recovery(run, attempt, 55, dict(events, thaw=end + 1)), 180.0)

    def test_replay_includes_partial_killed_step_and_both_stores(self):
        first = SimpleNamespace(world_size=4, complete_steps=lambda: list(range(64)), ends={(64, 1): {}})
        second = SimpleNamespace(world_size=2, resumed_from_step=49, complete_steps=lambda: list(range(50, 138)))
        job = dict(data=dict(revision=dict(from_step=55)), checkpoint=dict(interval_steps=25))
        revised = SimpleNamespace(plan_id="b", write_store=lambda path: None)
        context = SimpleNamespace(out=Path("."), revised_plan=lambda seed: revised)
        run = SimpleNamespace(check_resume_points=lambda: None, ordered_attempts=lambda: [first, second],
                              job=job, max_steps=138, stream=[7, 7], case=SimpleNamespace(id="revision"),
                              reference=SimpleNamespace(details=[dict(plan_id="a"), dict(plan_id="b")]))
        with patch("verify_train.Run", return_value=run):
            replay = revision_segments(context, 11)
        self.assertEqual(replay["revised_positions"], [False, True])
        self.assertEqual(replay["segments"][0]["end_step"], 64)
        self.assertEqual(replay["segments"][1]["restore"], 49)
        self.assertEqual(replay["segments"][1]["start_step"], 50)
        rank = dict(rank=1, loss_hex="aa", loss_global_hex="ab", lr_hex="ac", sample_digest="ad")
        row = dict(step=64, ranks=[rank], param_sha256="ef")
        _compare_rank(run, row, 1, rank)
        with self.assertRaises(Failure):
            _compare_rank(run, row, 1, dict(rank, loss_global_hex="00"))


if __name__ == "__main__":
    unittest.main()
