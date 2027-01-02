"""Offline tests of the checks that cut a server short: what clients see of writes that are not durable, and what else
they can do meanwhile; recoveries that do not get to their end; and snapshots that compete with everything else for
memory and space."""
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from native_grader.context import Inconclusive, TestFailure

from kv_stub import Context, Judge
from _key_history import Op
from _writer import Writer
import _writer
import crash
import recovery
import snapshots
import stalled_fsync


class VisibleTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with Context(*mistakes, **options) as ctx, patch.object(crash, "HELD_S", 0.3), \
                patch.object(crash, "quiet_volume"):
            crash.visible_before_durable(ctx)
        return ctx.notes

    def test_servers_that_let_the_others_wait(self):
        for mistakes in ((), ("one lock",), ("barrier",)):      # no mistakes in the eyes of this check
            with self.subTest(mistakes):
                notes = self.check(*mistakes)
                self.assertTrue(notes["fsync_held"])
                answers = notes["responses_before_the_cut"]
                self.assertEqual(set(answers["in_flight"].values()), {"none"})
                self.assertEqual(set(answers["beside"].values()), {"none", None})

    def test_a_server_whose_writes_need_no_fsync(self):
        notes = self.check(dsync=True)
        self.assertFalse(notes["fsync_held"])
        answers = notes["responses_before_the_cut"]
        self.assertEqual(set(answers["in_flight"].values()), {"OK"})
        self.assertEqual({name: answers["beside"][name] for name in ("PUT guarded", "GET removed", "PUT refused")},
                         {"PUT guarded": "VERSION_MISMATCH", "GET removed": "NOT_FOUND", "PUT refused": "NO_SPACE"})

    def test_responses_ahead_of_the_disk(self):
        for mistake in ("early reads", "early OK"):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, "do not explain the responses about key"):
                self.check(mistake)


class JudgeVisibleTest(unittest.TestCase):
    """A key holds 3 bytes, and while a PUT of 6 bytes is in flight one more request is answered."""
    BEFORE, AFTER = (1, b"old"), (2, b"longer")
    STORED = Op(0, 1, "PUT", "OK", *BEFORE)
    IN_FLIGHT = Op(2, 5, "PUT", "", value=AFTER[1])

    def judge(self, answer, lasting, write=IN_FLIGHT, refused=(), numbers=None):
        """lasting: what the key holds after the restart, or None."""
        last = Op(6, 7, "GET", "OK", *lasting) if lasting else Op(6, 7, "GET", "NOT_FOUND")
        ops = [self.STORED, write, *([answer] if answer else []), last]
        crash.judge_visible(Judge(), {b"key": b"old"}, {b"key": ops}, list(refused), numbers)

    def test_responses_that_need_the_write(self):
        removal = Op(2, 5, "DELETE", "")
        for answer, write, lasting in (
                (Op(3, 4, "GET", "OK", *self.AFTER), self.IN_FLIGHT, self.AFTER),
                (Op(3, 4, "SCAN", "OK", *self.AFTER), self.IN_FLIGHT, self.AFTER),
                (Op(3, 4, "PUT", "VERSION_MISMATCH", value=b"x", expected=1), self.IN_FLIGHT, self.AFTER),
                (Op(3, 4, "PUT", "OK", 3, b"x"), self.IN_FLIGHT, (3, b"x")),
                (Op(3, 4, "GET", "NOT_FOUND"), removal, None),
                (Op(3, 4, "DELETE", "NOT_FOUND"), removal, None)):
            with self.subTest(answer=answer):
                self.judge(answer, lasting, write)
                with self.assertRaisesRegex(TestFailure, "REQ-F1-DUR-007: the writes .* (PUT|DELETE): no response"):
                    self.judge(answer, self.BEFORE, write)

    def test_responses_from_the_state_before_the_write(self):
        for lasting in (self.BEFORE, self.AFTER):
            self.judge(None, lasting)
            self.judge(Op(3, 4, "GET", "OK", *self.BEFORE), lasting)
            self.judge(None, lasting, numbers=(1, 6))

    def test_an_acknowledged_write_that_is_gone(self):
        with self.assertRaisesRegex(TestFailure, "REQ-F1-DUR-007: the writes"):
            self.judge(None, self.BEFORE, Op(2, 5, "PUT", "OK", *self.AFTER))

    def test_refusals_and_numbers(self):
        free = crash.HELD_CAPACITY - 7      # besides 6 bytes there is room for one more, besides 9 bytes for none
        self.judge(None, self.AFTER, refused=[free], numbers=(1, 9))
        with self.assertRaisesRegex(TestFailure, "was answered NO_SPACE"):
            self.judge(None, self.BEFORE, refused=[free])
        with self.assertRaisesRegex(TestFailure, r"STATS answered LiveKeys and UsedBytes \(1, 9\)"):
            self.judge(None, self.BEFORE, numbers=(1, 9))


class StalledFsyncTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with Context(*mistakes, **options) as ctx, patch.multiple(
                stalled_fsync, KEYS=200, WRITERS=4, RESPONSE_S=1.0, quiet_volume=lambda ctx: ctx.stub._sync()):
            stalled_fsync.reads_go_on(ctx)
        observed = ctx.notes["reads_beside_the_held_fsync"]
        self.assertEqual(observed["sent"], 4 * stalled_fsync.IN_FLIGHT)
        if options.get("dsync"):
            self.assertEqual(observed["outcome"], "durable_without_fsync")
        else:
            self.assertGreater(observed["pending"], 0)
            self.assertLessEqual(observed["armed_at_ns"], observed["reads_start_ns"])
        return observed["fsync_held"], ctx.notes["puts_answered_before_the_cut"]

    def test_servers_that_go_on(self):
        self.assertEqual(self.check(), (True, 0))
        self.assertEqual(self.check("early reads"), (True, 0))      # that is for the check above to find
        held, answered = self.check(dsync=True)
        self.assertFalse(held)
        self.assertGreaterEqual(answered, 128)

    def test_mistakes(self):
        late = "REQ-F1-DUR-008: .* a HELLO or a read .* was not answered within 1000 ms"
        for mistake, message in (("one lock", late), ("barrier", late),
                                 ("early OK", "GET of a key returned NOT_FOUND; .* its PUT was answered OK")):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, message):
                self.check(mistake)

    def test_wrong_answers(self):
        with Context() as ctx, ctx.connect() as c:
            c.put(b"r1", b"one")
            c.put(b"r2", b"two")
            c.delete(b"r2")
            stalled_fsync.read_all(ctx, c, {b"r1": b"one", b"r2": None, b"r3": None})
            for stored in ({b"r1": b"two", b"r2": None}, {b"r1": None}, {b"r1": b"one", b"r2": b"two"}):
                with self.assertRaisesRegex(TestFailure, "GET of b'r[12]', which nobody writes, returned"):
                    stalled_fsync.read_all(ctx, c, stored)
            with self.assertRaisesRegex(TestFailure, "SCAN of keys that nobody writes returned 1 entries"):
                stalled_fsync.read_all(ctx, c, {})
            ctx.stub.execute = lambda *_: ("UNAVAILABLE", {})
            with self.assertRaisesRegex(TestFailure, "HELLO was answered UNAVAILABLE"):
                stalled_fsync.read_as_a_new_client(ctx, {})


class VolumeTest(unittest.TestCase):
    def test_checkpoint_requires_independent_overlap(self):
        now = time.monotonic_ns()
        state = {"armed_hit": True, "armed_path": "data", "armed_seen": 1, "armed_at_ns": now}
        self.assertEqual(crash.checkpoint(state, now, True)["outcome"], "held")
        self.assertEqual(crash.checkpoint(state, now + 1, True)["outcome"], "outside_window")
        self.assertEqual(crash.checkpoint(state, now, False)["outcome"], "outside_window")
        with self.assertRaises(Inconclusive):
            crash.checkpoint({"armed_hit": True}, now, True)
        point = crash.checkpoint(state, now, True)
        crash.confirm_cut(point, {"n1": state})
        with self.assertRaises(Inconclusive):
            crash.confirm_cut(point, {"n1": dict(state, armed_at_ns=now + 1)})

    def test_snapshot_retries_a_lower_ordinal_or_a_data_write(self):
        with patch.object(crash, "quiet_volume"), Context(snapshot_s=0.02) as ctx:
            with ctx.connect() as c:
                c.put(b"k", b"data")
            reach = ctx.volume._reach
            for op, nth, expected, first, skip in (
                    ("fsync", 3, "fsync", "fewer_calls", ()),
                    ("rename", 1, "write", "no_matching_call", ("rename",)),
                    ("rename", 1, "fsync", "no_matching_call", ("rename", "write"))):
                with self.subTest(op=op, skip=skip):
                    def observe(server, kind, when):
                        if kind not in skip:
                            reach(server, kind, when)
                    ctx.volume._reach = observe
                    result = crash.interrupt_snapshot(ctx, op, "before", nth)
                    self.assertTrue(result["interrupted"])
                    self.assertEqual(result["attempts"][0]["outcome"], first)
                    last = result["attempts"][-1]
                    self.assertEqual((last["op"], last["nth"], last["outcome"]), (expected, 1, "held"))
                    self.assertLessEqual(last["armed_at_ns"], last["cut_ns"])
                    ctx.restart()
                    with ctx.connect() as c:
                        self.assertEqual(c.get(b"k")["Value"], b"data")

    def test_a_snapshot_without_volume_calls_is_not_reported_as_interrupted(self):
        with patch.object(crash, "quiet_volume"), Context() as ctx:
            with ctx.connect() as c:
                c.put(b"k", b"data")
            with patch.object(ctx.volume, "_reach"):
                cut = crash.interrupt_snapshot(ctx, "rename", "before", 1)
            self.assertFalse(cut["interrupted"])
            self.assertEqual([p["op"] for p in cut["attempts"]], ["rename", "write", "fsync"])
            self.assertTrue(all(p["outcome"] == "no_matching_call" for p in cut["attempts"]))
            ctx.restart()
            with ctx.connect() as c:
                self.assertEqual(c.get(b"k")["Value"], b"data")

    def test_a_snapshot_that_is_in_progress(self):
        answers, asked = iter([(409, b""), (409, b""), (507, b"{}")]), []
        ctx = Judge()
        ctx.http = lambda *_, **__: next(answers)
        with patch("time.sleep"):
            self.assertEqual(crash.post_snapshot(ctx, "one", before_each=lambda: asked.append("again")), (507, {}))
        self.assertEqual(len(asked), 3)

    def changed(self, zeros):
        """How far back a bit is looked for when so many zeros have been written last."""
        asked = []

        def fs(method, path, body):
            asked.append(body["recent_bytes"])
            return {"flipped": [path] if not asked[-1] or asked[-1] > zeros else None}
        self.assertEqual(crash.change_a_bit(SimpleNamespace(seed=1, fs=fs), 4096), ["/flip"])
        return asked

    def test_a_bit_that_can_be_changed(self):
        self.assertEqual(self.changed(0), [4096])
        self.assertEqual(self.changed(100_000), [4096, 1 << 18])
        self.assertEqual(self.changed(1 << 30), [4096, 1 << 18, 1 << 24, 0])
        with self.assertRaises(Inconclusive):
            crash.change_a_bit(SimpleNamespace(seed=1, fs=lambda *_: {"flipped": None}), 4096)

    def test_a_server_that_is_still_writing(self):
        ctx, writes = Judge(), iter([(5, 1), (6, 1), (6, 2), (6, 2), (7, 2)])
        ctx.fs = lambda *_: dict(zip(("writes", "fsyncs"), next(writes)))
        with patch("time.sleep"):
            crash.quiet_volume(ctx)
        self.assertEqual(next(writes), (7, 2))


class WriterTest(unittest.TestCase):
    def test_what_has_to_be_there(self):
        with Context(overload=3) as ctx, patch.object(_writer, "RETRY_S", 0):
            writer = Writer(ctx, range(4), 100)
            with writer:
                self.assertTrue(writer.write())
                self.assertTrue(writer.write([1, 2]))
            self.assertEqual(writer.versions, {0: 1, 1: 2, 2: 2, 3: 1})
            self.assertEqual(len(writer.acknowledged), 6)
        with Context() as ctx, ctx.connect() as c:
            writer = Writer(ctx, range(4), 100)
            with writer:
                writer.write()
            writer.in_flight = {7: 1, 8: 3}         # of these two PUTs one has taken effect
            c.put(writer.key(1), writer.value(1, 2))
            writer.verify("now")
            self.assertEqual((writer.versions, writer.in_flight), ({0: 1, 1: 2, 2: 1, 3: 1}, {}))
            c.put(writer.key(3), writer.value(3, 2))
            with self.assertRaisesRegex(TestFailure, "later, GET of .* found 2; the last version .* read was 1$"):
                writer.verify("later")
            writer.in_flight = {9: 3}
            c.put(writer.key(0), b"")
            c.delete(writer.key(2))
            with self.assertRaisesRegex(TestFailure, "found 2; the last version acknowledged or read was 1$"):
                writer.verify("later")
            writer.versions = {2: 1}
            with self.assertRaisesRegex(TestFailure, "found NOT_FOUND"):
                writer.verify("later")
            writer.versions = {0: 2}
            with self.assertRaisesRegex(TestFailure, "does not hold the value of its version 2"):
                writer.verify("later")

    def test_what_a_server_may_answer(self):
        with Context(capacity=1000) as ctx, Writer(ctx, range(10), 200) as writer:
            with self.assertRaisesRegex(TestFailure, "a PUT that nothing prevents was answered NO_SPACE"):
                writer.write()
        with Context(capacity=1000) as ctx, Writer(ctx, range(10), 200) as writer:
            self.assertTrue(writer.write(may_be_full=True))
            self.assertEqual((sum(writer.versions.values()), writer.refused), (4, 6))
            ctx.kill_all()
            self.assertFalse(writer.write([0]))
            self.assertEqual(list(writer.in_flight.values()), [0])
        with Context() as ctx, Writer(ctx, range(1), 200) as writer, self.assertRaises(Inconclusive):
            writer.conn.recv_response = lambda timeout: SimpleNamespace(request_id=max(writer.in_flight),
                                                                        status="INTERNAL")
            writer.write()


class RecoveryTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with TemporaryDirectory() as out, patch.multiple(recovery, BLOCKS=12, BLOCK=1 << 12, BURST=16, SMALL=1 << 8), \
                patch.object(recovery, "quiet_volume"), Context(*mistakes, out=Path(out), **options) as ctx:
            recovery.interrupted(ctx)
        cuts = ctx.notes["with_always"][:len(recovery.CUTS)]
        self.assertTrue(all(cut["interrupted"] for cut in cuts))
        self.assertTrue(all(not cut["attempts"][-1]["ready_before_cut"] for cut in cuts))
        return [cut["armed_hit"] for cut in cuts]

    def test_correct_servers(self):
        self.assertEqual(self.check(), [True, False, True, False, False])
        self.assertEqual(self.check(compacts=True), [True] * 5)

    def test_mistakes(self):
        for mistake, options, message in (
                ("behind the torn record", {}, r"after a recovery that was cut .* found \d; the last version"),
                ("log removed first", {"compacts": True}, "after a recovery that was cut before its rename #1"),
                ("unsynced recovery", {}, "before the fsync of the last write, a recovery, and a power loss, GET of"),
                ("no last sync", {"drain_s": 0.2}, "with config.sync = batch, after SIGTERM and a later power loss")):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, message):
                self.check(mistake, **options)

    def test_acknowledged_writes_of_batch(self):
        with patch.multiple(recovery, BURST=16, SMALL=1 << 8), Context("unsynced recovery", sync="batch") as ctx, \
                self.assertRaisesRegex(TestFailure, "with config.sync = batch, after SIGKILL and a later power loss"):
            recovery.cut_after_restart(ctx)

    def test_numbers(self):
        ledger = SimpleNamespace(rows={b"live": (b"12345", 1, 0.0), b"deleted": (None, 2, 0.0)})
        with patch.multiple(recovery, BLOCKS=2, BLOCK=100), Context() as ctx, Writer(ctx, range(2), 100) as blocks:
            blocks.write()
            with ctx.connect() as c:
                c.put(b"live", b"12345")
                recovery.judge_stats(ctx, blocks, ledger, "with the deleted key reclaimed")
                c.put(b"deleted", b"")
                c.delete(b"deleted")
                recovery.judge_stats(ctx, blocks, ledger, "with its tombstone")
                c.put(b"deleted", b"")
                with self.assertRaisesRegex(TestFailure, "twice, STATS answered"):
                    recovery.judge_stats(ctx, blocks, ledger, "twice")


class FullStoreTest(unittest.TestCase):
    def check(self, *mistakes, quick_s=0.0, snapshot_s=0.3):
        with patch.multiple(snapshots, WRITERS=4, KEYS=64, VALUE=1024, MIB=1, EXTRA_RSS=1 << 14, QUICK_S=quick_s), \
                Context(*mistakes, capacity=70_000, snapshot_s=snapshot_s, write_s=0.02, recovery_s=0.1) as ctx:
            snapshots.full_store(ctx)
        self.assertEqual(ctx.notes["recovery"]["highest_rss_bytes"], 64 * (16 + 1024))
        return ctx.notes["snapshot_beside_writers"]

    def test_correct_servers(self):
        self.assertGreater(self.check()["acknowledged_puts"], 16)
        notes = self.check(quick_s=1.0, snapshot_s=0.02)        # the power is cut after the last of 80 PUTs
        self.assertEqual(notes["in_flight_at_the_cut"], 0)
        self.assertGreater(notes["acknowledged_puts"], 40)

    def test_mistakes(self):
        twice = 2 * 64 * (16 + 1024)
        for mistake, message in (("second copy", f"reached {twice} bytes while a snapshot of the nearly full store"),
                                 ("files in memory", f"reached {twice} bytes while the server recovered the nearly"),
                                 ("too much of the log", "after a power loss that followed the snapshot, GET of")):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, message):
                self.check(mistake)

    def test_progress(self):
        def judge(acknowledged, seconds=4.0, finished=False):
            snapshots.judge_progress(Judge(), 100.0, 100.0 + seconds, acknowledged, finished)
        judge([100.5, 102.0, 103.9])
        judge([100.5, 103.5], finished=True)
        judge([], seconds=0.9)
        with self.assertRaisesRegex(TestFailure, "no PUT was acknowledged in the middle 2.0 s"):
            judge([100.5, 103.5])


class NoRoomTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with patch.multiple(snapshots, BLOCKS=64, MIB=1 << 12, FEW=4, SMALL=1 << 8, LOG=1 << 15, GONE_S=0.5,
                            READY_S=0.5, on_node=lambda *_: ctx.volume.du()), \
                patch.object(snapshots, "quiet_volume"), Context(*mistakes, snapshot_s=0.1, **options) as ctx:
            snapshots.no_room(ctx)
        return [ctx.notes[f"snapshot_with_{room}_bytes_free"]["never_synced_bytes"] for room in (0, 131072)]

    def test_correct_servers(self):
        for options in ({}, {"compacts": True}):
            nothing, half = self.check(**options)
            self.assertEqual(nothing, 0)
            self.assertGreater(half, 100_000)

    def test_mistakes(self):
        for mistake, message in (("leftover", "the data files occupy [0-9]+ bytes more than before"),
                                 ("counted failure", "a snapshot that failed changed snapshots_total"),
                                 ("hidden failure", "a snapshot was answered 200, snapshots_total went from 1 to 1"),
                                 ("refusals after a failure", "PUTs are answered NO_SPACE"),
                                 ("room to start", "the server was not ready in time"),
                                 ("no index", "went from 0 to 1, and snapshot_index is -1, with")):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, message):
                self.check(mistake)


if __name__ == "__main__":
    unittest.main()
