"""Offline tests of the checks that let many clients write and read the same keys or compete for the same space: a
correct server passes, whatever freedom it uses, and every mistake is found."""
import unittest
from unittest.mock import patch

from native_grader.context import Inconclusive, TestFailure

from kv_stub import SCHEMA, Context
import _bulk
import d2_capacity
import d2_races


class ChannelTest(unittest.TestCase):
    def setUp(self):
        self.ctx = Context()
        self.addCleanup(self.ctx.power_loss)
        self.channel = _bulk.Channel(self.ctx)
        self.addCleanup(self.channel.close)
        self.keys = [b"key-%03d" % i for i in range(128)]

    def test_batches(self):
        requests = _bulk.Shape(SCHEMA, "PUT", 7, b"value", expected=0, ttl=True).batch(self.keys)
        fields = {"Key": b"key-005", "Value": b"value", "ExpectedVersion": 0, "TtlMs": 60_000}
        self.assertEqual(_bulk.with_ttl(requests[5:6], 60_000),
                         SCHEMA.request("PUT", 6, fields, ("CONDITIONAL", "TTL")))
        _, refused = self.channel.write(requests, _bulk.with_ttl(requests, 60_000))
        self.assertEqual(refused, [])
        self.assertEqual({key: row.version for key, row in self.ctx.stub.rows.items()}, dict.fromkeys(self.keys, 1))
        _, buf, reads = self.channel.exchange(b"".join(_bulk.Shape(SCHEMA, "GET", 7).batch(self.keys)), 128)
        answers = [r for _, r in self.channel.responses(buf, reads)]
        self.assertEqual([(r.request_id, r["Value"]) for r in answers], [(i, b"value") for i in range(1, 129)])
        self.assertEqual(reads[-1][0], len(buf))

    def test_refused_writes_are_sent_again(self):
        self.ctx.stub.overload = 3
        with patch.object(_bulk, "RETRY_S", 0):
            self.channel.write_all(_bulk.Shape(SCHEMA, "PUT", 7, b"").batch(self.keys))
            self.channel.write_all(_bulk.Shape(SCHEMA, "DELETE", 7).batch(self.keys))
        self.assertEqual({row.version for row in self.ctx.stub.rows.values()}, {2})

    def test_other_answers(self):
        requests = _bulk.Shape(SCHEMA, "PUT", 7, b"", expected=7).batch(self.keys[:2])
        with self.assertRaisesRegex(TestFailure, "nothing prevents was answered VERSION_MISMATCH"):
            self.channel.write_all(requests)
        with self.assertRaisesRegex(TestFailure, "do not carry the RequestIds"):
            self.channel.write_all(requests[:1] * 2)
        with self.assertRaisesRegex(TestFailure, "more bytes than"):
            self.channel.exchange(b"".join(requests), 1)
        with self.assertRaisesRegex(TestFailure, "too short for a header"):
            self.channel._step(bytearray(SCHEMA.length_field_value(15).to_bytes(4, "big")), 0, 1)
        with patch.object(_bulk, "RESPONSE_S", 0.2), self.assertRaisesRegex(TimeoutError, "1 of 3 responses missing"):
            self.channel.exchange(b"".join(requests), 3)
        internal = SCHEMA.response("PUT", 1, "INTERNAL")
        with patch.object(self.channel, "exchange", return_value=(0.0, bytearray(internal), [(len(internal), 0.0)])), \
                self.assertRaises(Inconclusive):
            self.channel.write(requests[:1])


class ExpiryRacesTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with Context(*mistakes, **options) as ctx, patch.multiple(
                d2_races, GROUPS=5, SPACING_S=0.15, AFTER_S=(0.005, 0.3), CUT_S=0.3, ENDS_S=(0.1, 0.9), ENDINGS=9):
            d2_races.expiry_races(ctx)
        return ctx.notes

    def test_a_correct_server(self):
        self.assertGreater(self.check()["operations"], 5 * 48 * 10)

    def test_the_freedom_of_a_correct_server(self):
        self.check(shift_s=-0.040)
        self.check(shift_s=0.080, overload=10)

    def test_operations_that_do_not_agree(self):
        for mistake in ("lagging clocks", "scan of expired keys", "blind sweeper", "forgotten versions"):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, "no order of the operations"):
                self.check(mistake)

    def test_an_expiry_outside_the_bounds(self):
        for shift_s in (-0.150, 0.200):
            with self.subTest(shift_s=shift_s), self.assertRaisesRegex(TestFailure, "no order of the operations"):
                self.check(shift_s=shift_s)

    def test_a_recovery_that_forgets_expired_keys(self):
        with self.assertRaisesRegex(TestFailure, "no order of the operations"):
            self.check("forgotten tombstones")


class CapacityRacesTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with Context(*mistakes, **options) as ctx, patch.multiple(d2_capacity, RACES=3, SECONDS=0.4, RETRY_S=0), \
                patch.object(_bulk, "RETRY_S", 0):
            d2_capacity.capacity_races(ctx)

    def test_a_correct_server(self):
        self.check()

    def test_writes_that_were_refused(self):
        self.check(overload=10)

    def test_a_check_that_is_not_one_step_with_the_write(self):
        for mistake, message in (("overshoot", "but .* have room"),
                                 ("reservation", "nothing prevents was answered NO_SPACE"),
                                 ("old length", "STATS after concurrent writes of the same keys"),
                                 ("refused writes in the log", "STATS after the power loss")):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, message):
                self.check(mistake)


class RenewalsTest(unittest.TestCase):
    def check(self, *mistakes, step=0):
        """The resident set size grows by `step` MiB in every round. The server takes a snapshot once its log holds
        400 KiB; each of its processes logs 325 KiB between two kills."""
        sizes = iter(range(100, 1 << 20, step)) if step else iter(lambda: 100, None)
        with Context(*mistakes, rss=lambda: next(sizes) << 20, log_limit=400 << 10) as ctx, patch.multiple(
                d2_capacity, CYCLES=1, LARGE=1 << 10, PASSES=20, SPACE=1 << 20, SPACE_S=0.5):
            d2_capacity.renewals(ctx)

    def test_memory_and_space_that_stay(self):
        self.check()
        self.check(step=5)      # 55 MiB from the fifth round to the sixteenth

    def test_memory_that_grows_with_the_writes(self):
        with self.assertRaisesRegex(TestFailure, f"grow by {77 << 20} bytes"):
            self.check(step=7)

    def test_a_log_that_grows_with_the_kills(self):
        with self.assertRaisesRegex(TestFailure, "still occupied .* after 6 times"):
            self.check("uncounted log")


if __name__ == "__main__":
    unittest.main()
