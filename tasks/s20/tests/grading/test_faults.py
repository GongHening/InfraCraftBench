# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Worker states and sample origin under a slow path, and jobs with damaged checkpoints."""
import json
from pathlib import Path
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from common import Failure, Missing, canonical, sha256_hex
from oracle.order import Reference
import plan as suite
from prometheus import Exposition
from test_conformance import reference_plan
from measure import Attempt
from verify_faults import (_check_recovered_ownership, _check_transfer, _frozen_progress, _prefetch_depth,
                           _transport_evidence, fallbacks_counted, samples_without_fetch, slow_path)
from verify_train import _scheduled_commits, damaged_checkpoints

NS = 10**9
SEED = suite.SEEDS[0]


class SlowPathTests(unittest.TestCase):
    """Every step takes a second. The trainers starve from step 55 on, the path to data-1 is slow from 80 to 180."""

    def judge(self, reported=range(105, 186), state="slow", other=(), late=2, reassigned=True, resumed=True,
              inventory=None, recovery=None, probe_ns=None):
        """data-1 has this state at the reported times and then delivers `late` samples per second, others 64."""
        scrapes, traffic = [], []
        for second in range(302):  # Include scrapes after the job ends at 300 s.
            states = dict.fromkeys(suite.DATA_NODES, "up")
            if second in reported:
                states["data-1"] = state
            if second in other:
                states["data-2"] = "slow"
            moved = int(reassigned and any(at <= second for at in reported))
            ids = (inventory or {}).get(second, suite.DATA_NODES)
            workers = [dict(id=name, state=states.get(name, "up")) for name in ids]
            answers = {"/v1/workers": json.dumps(dict(workers=workers)),
                       "/metrics": f'wren_shard_reassignments_total{{reason="worker_slow"}} {moved}'}
            scrapes += [dict(target="coord", path=path, status=200, at_ns=second * NS, body=body)
                        for path, body in answers.items()]
            for node in suite.DATA_NODES:
                records = late if node == "data-1" and (second in reported or not resumed and second >= 180) else 64
                traffic.append(dict(worker=node, status=200, complete=True, records=records,
                                    start_ns=second * NS, end_ns=second * NS + 1))
        if probe_ns is not None:
            traffic.append(dict(worker="data-1", status=200, complete=True, records=64,
                                start_ns=probe_ns, end_ns=probe_ns + 1))
        if recovery:
            start, end = recovery
            traffic.append(dict(worker="data-1", status=200, complete=True, records=1, start_ns=start, end_ns=end))
        faults = dict(throttle=[dict(at_ns=55 * NS)], slow_path_off=[dict(at_ns=180 * NS)],
                      slow_path_on=[dict(at_ns=80 * NS, nodes=["data-1"], detail=dict(trigger=dict(step=80)))])
        ends = {(step, rank): dict(at_ns=step * NS) for step in range(300) for rank in range(4)}
        final = SimpleNamespace(id="a1", world_size=4, ends=ends)
        audit = [dict(at_ns=300 * NS - 3 + rank, record=dict(event="process_end", attempt_id="a1", rank=rank))
                 for rank in range(4)]
        streams = dict(scrapes=scrapes, proxy=traffic, audit=audit)
        run = SimpleNamespace(case=SimpleNamespace(id="starvation", stream=streams.get),
                              lifecycle=faults.get, check_exact=lambda: 300, final={299: final},
                              max_steps=300, attempts=dict(a1=final))
        with patch("verify_faults.Run", return_value=run):
            return slow_path(None, SEED)

    def test_detected_relieved_and_used_again(self):
        self.assertIn("data-1 reported slow after 25.0 s", self.judge())
        self.judge(late=16)

    def test_the_slow_path_must_be_attributed(self):
        for change in (dict(reported=()), dict(reported=range(165, 186)), dict(state="lost"), dict(reassigned=False)):
            with self.subTest(change), self.assertRaises(Failure):
                self.judge(**change)

    def test_only_the_affected_worker_is_accused(self):
        for change in (dict(other=range(60, 62)), dict(other=[150]), dict(reported=range(70, 186))):
            with self.subTest(change), self.assertRaises(Failure):
                self.judge(**change)

    def test_inventory_must_be_complete_during_observation(self):
        self.judge(inventory={54: [], 300: []})  # Startup and shutdown are outside this check.
        for second, ids in ((55, ["data-1"]), (110, [*suite.DATA_NODES, "data-1"]),
                            (190, [*suite.DATA_NODES[:-1], "other"])):
            with self.subTest(second=second), self.assertRaises(Failure):
                self.judge(inventory={second: ids})

    def test_slow_share_excludes_a_fetch_starting_at_the_five_second_boundary(self):
        # At 21 of 213 samples per second, one more complete fetch would push the share over 10%.
        self.judge(late=21, probe_ns=110 * NS)
        with self.assertRaises(Failure):
            self.judge(late=21, probe_ns=110 * NS + 1)

    def test_recovery_before_the_last_process_ends(self):
        # A complete fetch during final checkpointing still counts.
        self.judge(late=0, resumed=False, recovery=(299 * NS, 300 * NS - 1))
        for recovery in ((179 * NS, 181 * NS), (299 * NS, 300 * NS), (301 * NS, 302 * NS)):
            with self.subTest(recovery=recovery), self.assertRaises(Failure):
                self.judge(late=0, resumed=False, recovery=recovery)

    def test_the_worker_is_relieved_but_not_banned(self):
        for change in (dict(late=32), dict(reported=range(105, 300)), dict(late=0, resumed=False)):
            with self.subTest(change), self.assertRaises(Failure):
                self.judge(**change)


class OwnershipTests(unittest.TestCase):
    def setUp(self):
        self.rows = [self.inventory(1, [2, 2, 2, 2])]
        self.run = SimpleNamespace(case=SimpleNamespace(id="workers", stream=lambda _: self.rows))

    @staticmethod
    def inventory(at, counts, state="up"):
        workers = [dict(id=name, state=state if i == 0 else "up", shards=counts[i])
                   for i, name in enumerate(suite.DATA_NODES)]
        return dict(at_ns=at, target="coord", path="/v1/workers", status=200,
                    body=json.dumps(dict(workers=workers)))

    def test_moves_belong_to_the_affected_worker_and_outage(self):
        for state in ("lost", "slow"):
            self.rows[1:] = [self.inventory(3, [0, 3, 3, 2], state)]
            _check_transfer(self.run, "data-0", 2, 4, state)
            for counts in ([2, 0, 4, 2], [0, 2, 2, 2], [0, 5, 1, 3]):
                self.rows[1:] = [self.inventory(3, counts, state), self.inventory(4, [0, 3, 3, 2], state)]
                with self.assertRaises(Failure):
                    _check_transfer(self.run, "data-0", 2, 4, state)
            self.rows[1:] = [self.inventory(3, [0, 3, 3, 2])]
            with self.assertRaises(Failure):
                _check_transfer(self.run, "data-0", 2, 4, state)

    def test_recovery_permits_accounted_rebalancing(self):
        def judge(after, moves):
            self.rows[1:] = [self.inventory(3, [0, 0, 0, 0]), self.inventory(4, after)]
            scrapes = [(at, Exposition(f'wren_shard_reassignments_total{{reason="rebalance"}} {value}'))
                       for at, value in ((1, 5), (5, 5 + moves))]
            _check_recovered_ownership(self.run, scrapes, [dict(at_ns=2)], [dict(at_ns=3)], [dict(at_ns=4)])

        judge([2, 2, 2, 2], 0)
        judge([0, 2, 4, 2], 2)
        for counts in ([0, 2, 4, 2], [0, 2, 2, 2]):
            with self.assertRaises(Failure):
                judge(counts, 1)


class OriginTests(unittest.TestCase):
    def test_consumed_samples_need_an_earlier_response_to_the_same_process(self):
        batch = dict(node="trainer-0", pid=7, at_ns=50, sids=[1, 2, 3, 4])
        row = dict(trainer_node="trainer-0", pid=7, status=200, complete=True, records=4, sids=[1, 2, 3, 4], send_ns=40)

        def count(*traffic):
            attempt = SimpleNamespace(batches={(0, 0, 0): batch})
            return samples_without_fetch(SimpleNamespace(case=SimpleNamespace(stream=lambda _: traffic),
                                                         attempts=dict(a1=attempt)))

        self.assertEqual(count(row), 0)
        self.assertEqual(count(dict(row, sids=[3, 4], records=2), dict(row, sids=[2, 1], records=2)), 0)
        self.assertEqual(count(), 4)
        self.assertEqual(count(dict(row, sids=[1, 2], records=2), dict(row, sids=[3], records=1, send_ns=60)), 2)
        for change in (dict(pid=8), dict(trainer_node="trainer-1"), dict(send_ns=51), dict(complete=False),
                       dict(records=0), dict(status=409)):
            self.assertEqual(count(dict(row, **change)), 4)

    def test_the_coordinator_counts_what_no_worker_delivered(self):
        def scrape(*values):
            return Exposition("".join(f'wren_fallback_samples_total{{source="{name}"}} {value}\n'
                                      for name, value in zip("ab", values, strict=True)))

        def attempt(pid):
            return SimpleNamespace(batches={(0, 0, 0): dict(node="trainer-0", pid=pid, at_ns=50, sids=[1, 2, 3, 4])})

        killed, last = attempt(7), attempt(8)
        run = SimpleNamespace(case=SimpleNamespace(id="revision", stream=lambda _: []),
                              attempts=dict(a1=killed, a2=last))
        before = scrape(10, 0)
        fallbacks_counted(run, before, scrape(13, 5))
        fallbacks_counted(run, before, scrape(11, 3), [last])
        # The reports of an outage were lost, in part or altogether.
        for after, attempts in ((scrape(13, 4), None), (scrape(11, 2), [last]), (before, [last])):
            with self.assertRaises(Failure):
                fallbacks_counted(run, before, after, attempts)


class FreezeTests(unittest.TestCase):
    def test_only_batches_and_completions_during_the_full_outage_count(self):
        attempt = Attempt("a")
        attempt.world_size = 4
        traffic = []
        for rank in range(4):
            attempt.ends[1, rank] = dict(at_ns=80)
            for n in range(2):
                attempt.batches[1, rank, n] = dict(at_ns=60 + n, node=f"trainer-{rank}", pid=1, rank=rank,
                                                    sids=list(range(n*4, n*4+4)))
            traffic.append(dict(trainer_node=f"trainer-{rank}", pid=1, status=200, complete=True, records=8,
                                sids=list(range(8)), send_ns=15))
        run = SimpleNamespace(case=SimpleNamespace(id="fallback", stream=lambda _: traffic),
                              attempts=dict(a=attempt))
        freeze = dict(at_ns=20, detail=dict(frozen_ns=30), nodes=suite.DATA_NODES)
        thaw = dict(at_ns=90, nodes=suite.DATA_NODES)
        with self.assertRaisesRegex(Failure, "previously fetched"):
            _frozen_progress(run, freeze, thaw)
        traffic[-1]["send_ns"] = 100
        self.assertIn("8 unfetched", _frozen_progress(run, freeze, thaw))
        for record, when in ((attempt.ends[1, 3], 90), (attempt.batches[1, 0, 0], 25)):
            with patch.dict(record, at_ns=when), self.assertRaisesRegex(Failure, "no step"):
                _frozen_progress(run, freeze, thaw)
        with patch.dict(freeze, nodes=suite.DATA_NODES[:-1]), self.assertRaises(Missing):
            _frozen_progress(run, freeze, thaw)


class TransportEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.plan = SimpleNamespace(plan_id="p", has=lambda sid: 0 <= sid < 4)
        self.on, self.off = dict(at_ns=NS, detail=dict(delay_s=4)), dict(at_ns=15 * NS)
        self.traffic = [self.fetch(2, [0, 1], "reset"), self.fetch(3, [2], "truncate"),
                        self.fetch(4, [3], "delay"), self.fetch(5, [0, 2, 3]), self.fetch(6, [1])]
        batch = dict(at_ns=10 * NS, node="trainer-0", pid=7, sids=[0, 1, 2, 3])
        self.run = SimpleNamespace(case=SimpleNamespace(id="transport", stream=lambda _: self.traffic),
                                   attempts=dict(a=SimpleNamespace(batches={0: batch})))

    @staticmethod
    def fetch(second, ids, effect=None):
        start = second * NS
        reset, delayed = effect == "reset", effect == "delay"
        return dict(start_ns=start, end_ns=start + (4 * NS if delayed else 3) + 1, send_ns=start + 2,
                    trainer_node="trainer-0", pid=7, status=0 if reset else 200, complete=effect is None,
                    bytes=0 if reset or delayed else 100, records=0 if effect else len(ids),
                    impairment=effect, fault_ns=start + 1, held_ns=4 * NS if delayed else 0, wire_plan="p",
                    path="/v1/fetch?plan=p&sids=" + ",".join(map(str, ids)), sids=ids)

    def judge(self):
        return _transport_evidence(self.run, self.plan, self.on, self.off)

    def test_each_sid_may_retry_in_another_group(self):
        self.assertEqual(self.judge(), dict(reset=1, truncate=1, delay=1))
        # A successful retry of sid 0 cannot cover sid 1, even within one reset request.
        for other in (dict(pid=8), dict(send_ns=11 * NS, end_ns=12 * NS)):
            with patch.dict(self.traffic[-1], **other):
                with self.assertRaisesRegex(Failure, "sid 1"):
                    self.judge()
        self.traffic.pop()
        with self.assertRaisesRegex(Failure, "sid 1"):
            self.judge()
        # A cached copy can also supply the SID. A second failed request can lead to fallback.
        for row in (self.fetch(1, [1]), self.fetch(6, [1], "truncate")):
            self.traffic.append(row)
            self.judge()
            self.traffic.pop()

    def test_a_health_probe_or_another_plan_cannot_demonstrate_reset(self):
        for change in (self.fetch(2, [999], "reset"), dict(path="/v1/fetch?plan=q&sids=0,1")):
            with patch.dict(self.traffic[0], **change), self.assertRaisesRegex(Missing, "reset"):
                self.judge()
        with patch.dict(self.traffic[3], wire_plan="q"), self.assertRaises((Failure, Missing)):
            self.judge()


class PrefetchTests(unittest.TestCase):
    def test_measurement_counts_retries_and_all_consumption(self):
        def peak(records, batches):
            proxy = [dict(trainer_node="trainer-0", pid=1, status=200, complete=True, records=len(ids),
                          sids=ids, end_ns=10) for ids in records]
            audit = [dict(node="trainer-0", pid=1, at_ns=5, record=dict(event="batch", job="j"))
                     for _ in range(batches)]
            streams = dict(proxy=proxy, audit=audit)
            run = SimpleNamespace(case=SimpleNamespace(stream=streams.get), job=dict(name="j"))
            return _prefetch_depth(run)

        records = [list(range(start, min(start + 64, 600))) for start in range(0, 600, 64)]
        self.assertEqual(peak(records, 0), 600)
        self.assertEqual(peak(records, 32), 472)
        self.assertEqual(peak(records[:8], 0), 512)
        self.assertEqual(peak(records[:8] + [[0]], 0), 513)


class ScheduledCheckpointTests(unittest.TestCase):
    def test_early_commits_and_final_partial_interval(self):
        steps = list(range(24, 300, 25))
        retired = []
        commits = [dict(step=s) for s in steps]
        run = SimpleNamespace(kind="clean", case=SimpleNamespace(id="clean"), max_steps=300,
                              job=dict(checkpoint=dict(interval_steps=25)), commits=lambda: commits,
                              lifecycle=lambda _: retired)
        self.assertEqual(len(_scheduled_commits(run)), 12)
        commits.pop(0)
        with self.assertRaisesRegex(Missing, r"never observed \[24\]"):
            _scheduled_commits(run)
        retired.append(dict(detail=dict(step=24)))
        with self.assertRaisesRegex(Missing, r"retired during capture \[24\]"):
            _scheduled_commits(run)
        for bad in (49, 12):
            commits.insert(0, dict(step=bad))
            with self.assertRaises(Failure):
                _scheduled_commits(run)
            commits.pop(0)
        run.kind, run.max_steps = "coord-plan", 60
        commits[:] = [dict(step=s) for s in (24, 49, 59)]
        self.assertEqual(len(_scheduled_commits(run)), 3)


class CheckpointTests(unittest.TestCase):
    """The job of the checkpoint case. All checkpoints are damaged after step 16, the next kill follows step 6."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        plan = reference_plan()
        self.case = suite.training_case("checkpoint", SEED, [s["name"] for s in plan.dataset.sources])
        self.job = self.case["job"]
        self.reference = Reference(plan, SEED, self.job["data"]["mixture"])
        self.stream = self.reference.stream(32 * self.job["max_steps"])
        self.clock = 0
        self.rows = dict(audit=[], lifecycle=[], commits=[])

    def tick(self):
        self.clock += NS
        return self.clock

    def event(self, kind, **detail):
        self.rows["lifecycle"].append(dict(kind=kind, at_ns=self.tick(), detail=detail))

    def state(self, step, rank):
        return self.reference.fast_state(32 * step, rank, 4, self.job["max_steps"])

    def attempt(self, name, resumed, last):
        start = 0 if resumed is None else resumed + 1

        def audit(rank, event, **fields):
            record = dict(job=self.job["name"], attempt_id=name, W=4, rank=rank, event=event, **fields)
            self.rows["audit"].append(dict(node=f"trainer-{rank}", pid=rank + 1, at_ns=self.tick(), record=record))

        for rank in range(4):
            audit(rank, "process_start", resumed_from_step=resumed, position=32 * start,
                  loader_state_sha256=sha256_hex(canonical(self.state(start, rank))))
        for step in range(start, last + 1):
            for rank in range(4):
                for accumulation in range(2):
                    first = 32 * step + 4 * (4 * accumulation + rank)
                    sids = self.stream[first:first + 4]
                    audit(rank, "batch", step=step, accumulation=accumulation, sids=sids, tokens_sha256=str(sids))
                audit(rank, "step_end", step=step, loss_hex=str(step),
                      loader_state_sha256=sha256_hex(canonical(self.state(step + 1, rank))))
            if (step + 1) % 5 == 0:
                self.commit(step, name)

    def commit(self, step, attempt, weight=None):
        path = self.root / f"{step}-{len(self.rows['commits'])}"
        path.mkdir()
        header = json.dumps(dict(w=dict(dtype="U8", shape=[1], data_offsets=[0, 1]))).encode()
        tensors = struct.pack("<Q", len(header)) + header + bytes([step if weight is None else weight])
        states = [dict(loader=self.state(step + 1, rank)) for rank in range(4)]
        files = {"model.safetensors": tensors, "optim.safetensors": tensors,
                 "extra.json": json.dumps(dict(world_size=4, rank_states=states)).encode()}
        for name, data in files.items():
            (path / name).write_bytes(data)
        entries = [dict(path=name, sha256=sha256_hex(data), bytes=len(data)) for name, data in files.items()]
        manifest = dict(format="s20-checkpoint-v1", job=self.job["name"], step=step, world_size=4,
                        attempt_id=attempt, files=entries)
        (path / "manifest.json").write_text(json.dumps(manifest))
        self.rows["commits"].append(dict(job=self.job["name"], step=step, world_size=4, artifact=path.name,
                                         at_ns=self.tick()))

    def play(self, second=None, third=4, kept=(34, 39)):
        """The three attempts, given the checkpoints that the last two resume from and the final directories."""
        self.attempt("a1", None, 16)
        self.event("kill_all")
        for step in (14, 9):
            self.event("checkpoint_damaged", step=step)
        self.attempt("a2", second, 6 if second is None else second + 7)
        self.event("kill_all")
        self.attempt("a3", third, 39)
        files = ["extra.json", "manifest.json", "model.safetensors", "optim.safetensors"]
        self.event("job_directory", directories={str(step): files for step in kept})

    def judge(self):
        case = SimpleNamespace(id="checkpoint", stream=self.rows.__getitem__)
        bundle = SimpleNamespace(path=lambda name: self.root / name)
        return damaged_checkpoints(SimpleNamespace(
            case=lambda *_: case, spec=lambda _: self.case, reference=lambda *_: self.reference, tokens_digest=str,
            stream=lambda *_: self.stream, need_bundle=lambda: bundle), SEED)

    def test_damaged_checkpoints_do_not_exist_for_the_job(self):
        self.play()
        self.assertIn("damaged checkpoints [9, 14] neither restored nor counted, resumed from 4", self.judge())

    def test_wrong_resume_points(self):
        # The new checkpoint was not found, a damaged one was restored, or already the second attempt restored one.
        for change in (dict(third=None), dict(third=14), dict(second=14, third=19)):
            with self.subTest(change):
                self.setUp()
                self.play(**change)
                with self.assertRaises(Failure):
                    self.judge()

    def test_retained_directories(self):
        for kept in ((14, 39), (14, 34, 39), (39,)):
            with self.subTest(kept):
                self.setUp()
                self.play(kept=kept)
                with self.assertRaises(Failure):
                    self.judge()

    def test_damaged_steps_are_committed_again(self):
        self.play()
        self.rows["commits"] = [row for n, row in enumerate(self.rows["commits"]) if n < 3 or row["step"] != 14]
        with self.assertRaises(Failure):
            self.judge()

    def test_manifest_identifies_the_attempt_that_published_each_copy(self):
        self.play()
        original, replacement = [self.root / row["artifact"] / "manifest.json"
                                 for row in self.rows["commits"] if row["step"] == 14]
        for path, wrong in ((original, "a3"), (replacement, "a1")):
            intact = json.loads(path.read_text())
            for field, value in (("format", None), ("format", "other"), ("attempt_id", None), ("attempt_id", wrong)):
                with self.subTest(copy=path.parent.name, field=field, value=value):
                    changed = dict(intact)
                    if value is None:
                        del changed[field]
                    else:
                        changed[field] = value
                    path.write_text(json.dumps(changed))
                    with self.assertRaises(Failure):
                        self.judge()
            path.write_text(json.dumps(intact))

    def test_commits_are_equal_and_described_by_their_manifest(self):
        self.play()
        self.commit(39, "a3", weight=1)
        with self.assertRaises(Failure):
            self.judge()
        self.rows["commits"].pop()
        self.judge()
        (self.root / self.rows["commits"][-1]["artifact"] / "extra.json").write_bytes(b"{}")
        with self.assertRaises(Failure):
            self.judge()

    def test_the_damage_must_have_happened(self):
        self.play()
        kills = [row for row in self.rows["lifecycle"] if row["kind"] == "kill_all"]
        self.rows["lifecycle"].remove(kills[0])
        with self.assertRaises(Missing):
            self.judge()


if __name__ == "__main__":
    unittest.main()
