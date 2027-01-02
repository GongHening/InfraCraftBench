# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regressions for publication, retention and recovery observations."""
from collections import defaultdict
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

import driver

with patch.object(sys, "path", [str(Path(__file__).resolve().parent / "grading"), *sys.path]):
    import checks
    import ckptfmt
    import fixtures


class ObservationTests(unittest.TestCase):
    def test_both_imports_get_a_distinct_evaluation_stream(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            initial, advanced = "01" * 5056, "02" * 5056
            raw = dict(step=7, eval_rng_hex=initial, initial_eval_rng_hex=initial)
            dump = root / "state.json"
            dump.write_text(json.dumps(raw))
            replay = dict(steps=[dict(step=7, state=dict(eval_rng_hex=initial)),
                                 dict(step=19, state=dict(eval_rng_hex=initial), evaluation={})])
            with self.assertRaises(RuntimeError):
                driver.import_state(root, replay)
            replay["steps"][-1]["state"]["eval_rng_hex"] = advanced
            state = driver.import_state(root, replay)
            self.assertEqual(state, dict(raw, eval_rng_hex=advanced))
            self.assertEqual(json.loads(dump.read_text()), raw)

    def test_payload_fsync_tracks_the_published_file(self):
        step = "/shared/osprey/ckpt/j-000000000001/step-00000011"
        tmp, dst = step + "/.tmp-job-state.x.json", step + "/job-state.x.json"
        move = dict(op="rename", ts=3, path=tmp, other=dst)

        def durable(rows, flush, writes):
            return checks.durable_payload(dst, 8, rows, defaultdict(list, flush), defaultdict(list, writes))

        self.assertTrue(durable([], {step: [4], dst: [2]}, {dst: [1]}))
        self.assertTrue(durable([move], {step: [4], tmp: [2]}, {tmp: [1]}))
        self.assertTrue(durable([move], {step: [4], dst: [5]}, {tmp: [1]}))
        self.assertFalse(durable([move], {step: [2], tmp: [2]}, {tmp: [1]}))
        self.assertFalse(durable([move], {step: [4], tmp: [2]}, {tmp: [1], dst: [4]}))
        self.assertFalse(durable([move], {step: [4], tmp: [2]}, {tmp: [1], dst: [9]}))
        self.assertFalse(durable([move], {step: [4], dst: [9]}, {tmp: [1]}))
        self.assertFalse(durable([move], {step: [4], tmp: [4]}, {tmp: [1]}))
        self.assertFalse(durable([move, dict(op="truncate", ts=5, path=dst)],
                                 {step: [4], tmp: [2]}, {tmp: [1]}))
        self.assertFalse(durable([dict(move, ts=2, other=dst + ".old"), move],
                                 {step: [4], tmp: [1]}, {tmp: [0]}))
        first = step + "/.tmp-first"
        prior = dict(move, path=first, other=tmp, ts=2)
        self.assertTrue(durable([prior, move], {step: [4], first: [1]}, {first: [0]}))
        for op in ("create", "unlink"):
            replaced = dict(op=op, ts=2.5, path=tmp)
            self.assertFalse(durable([prior, replaced, move], {step: [4], first: [1]}, {first: [0]}))
        # A sync of the directory covers the entries that it has at that time.
        made = dict(op="create", ts=2, path=dst)
        self.assertTrue(durable([made], {step: [4], dst: [5]}, {dst: [3]}))
        self.assertTrue(durable([made, dict(made, ts=9)], {step: [4], dst: [5]}, {dst: [3]}))
        self.assertFalse(durable([made], {step: [1], dst: [5]}, {dst: [3]}))
        self.assertFalse(durable([made, dict(made, ts=6)], {step: [4], dst: [7]}, {dst: [6]}))

    def test_job_events_may_use_a_global_counter(self):
        for seq, expected in (([1, 2], True), ([110, 115, 116], True), ([1, 1], False),
                              ([3, 2], False), ([True, 2], False), ([], False)):
            self.assertEqual(checks.ordered_events([{"seq": s} for s in seq]), expected)

    def test_actual_rank_recovery_requires_all_ranks_and_the_next_step(self):
        def restored(steps, ranks):
            starts = [dict(attempt_id="a2", rank=r, restored_step=s) for r, s in ranks]
            return checks.restored_from("a2", 2, starts, steps, 5)

        self.assertTrue(restored([6, 7], [(0, 5), (1, 5)]))
        self.assertFalse(restored([6, 7], [(0, 5), (1, 11)]))
        self.assertFalse(restored([6, 7], [(0, 5), (0, 5)]))
        self.assertFalse(restored([6, 7], [(1, 5)]))
        self.assertFalse(restored([7, 8], [(0, 5), (1, 5)]))

    def test_retention_replays_exact_bytes_after_live_eviction(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            step = fixtures.make_v2(root, 23, 4, 12)
            self.assertIsNone(driver.capture_retention(step, 1))
            capture = driver.capture_retention(step, 128 * 1024**2)
            self.assertIsNotNone(capture)
            expected = (step / "manifest.json").read_bytes()
            # There is no link into the source tree, no retained checkpoint on disk,
            # and the job can remove its directory before inspector execution.
            self.assertTrue(all(p.stat().st_nlink == 1 for p in step.iterdir()))
            shutil.rmtree(step)
            self.assertFalse(step.exists())
            def inspect(path, inspector, reference):
                self.assertEqual(path.name, step.name)
                self.assertEqual((path / "manifest.json").read_bytes(), expected)
                return ckptfmt.validate_v2(ckptfmt.DirSource(path), path.name)
            driver.validate_retention(root, int(step.name[5:]), capture, inspect, None, None)
            files = capture[1]
            shard = next(n for n in files if n.endswith(".osd"))
            mode, data = files[shard]
            files[shard] = (mode, data[:-1] + bytes([data[-1] ^ 1]))
            with self.assertRaises(ckptfmt.Invalid) as failure:
                driver.validate_retention(root, int(step.name[5:]), capture, inspect, None, None)
            self.assertEqual(failure.exception.code, "shard_checksum_mismatch")
            self.assertFalse(step.exists())


if __name__ == "__main__":
    unittest.main()
