"""Offline tests of the checks that let many clients write and read the same keys or compete for the same space: a
correct server passes, whatever freedom it uses, and every mistake is found."""
import time
import unittest
from unittest.mock import patch

from native_grader.context import Inconclusive, TestFailure

import kv_stub
from kv_stub import SCHEMA, Context, Stub
import _bulk
import d2_capacity
import d2_races


class ChannelTest(unittest.TestCase):
    def setUp(self):
        self.stub = Stub()
        self.addCleanup(self.stub.close)
        self.channel = _bulk.Channel(Context(self.stub))
        self.addCleanup(self.channel.close)
        self.keys = [b"key-%03d" % i for i in range(128)]

    def test_batches(self):
        requests = _bulk.Shape(SCHEMA, "PUT", 7, b"value", expected=0, ttl=True).batch(self.keys)
        fields = {"Key": b"key-005", "Value": b"value", "ExpectedVersion": 0, "TtlMs": 60_000}
        self.assertEqual(_bulk.with_ttl(requests[5:6], 60_000),
                         SCHEMA.request("PUT", 6, fields, ("CONDITIONAL", "TTL")))
        _, refused = self.channel.write(requests, _bulk.with_ttl(requests, 60_000))
        self.assertEqual(refused, [])
        self.assertEqual({key: row.version for key, row in self.stub.rows.items()}, dict.fromkeys(self.keys, 1))
        _, buf, reads = self.channel.exchange(b"".join(_bulk.Shape(SCHEMA, "GET", 7).batch(self.keys)), 128)
        answers = [r for _, r in self.channel.responses(buf, reads)]
        self.assertEqual([(r.request_id, r["Value"]) for r in answers], [(i, b"value") for i in range(1, 129)])
        self.assertEqual(reads[-1][0], len(buf))

    def test_refused_writes_are_sent_again(self):
        self.stub.overload = 3
        with patch.object(_bulk, "RETRY_S", 0):
            self.channel.write_all(_bulk.Shape(SCHEMA, "PUT", 7, b"").batch(self.keys))
            self.channel.write_all(_bulk.Shape(SCHEMA, "DELETE", 7).batch(self.keys))
        self.assertEqual({row.version for row in self.stub.rows.values()}, {2})

    def test_other_answers(self):
        requests = _bulk.Shape(SCHEMA, "PUT", 7, b"", expected=7).batch(self.keys[:2])
        with self.assertRaisesRegex(TestFailure, "nothing prevents was answered VERSION_MISMATCH"):
            self.channel.write_all(requests)
        with self.assertRaisesRegex(TestFailure, "do not carry the RequestIds"):
            self.channel.write_all(requests[:1] * 2)
        with self.assertRaisesRegex(TestFailure, "more bytes than"):
            self.channel.exchange(b"".join(requests), 1)
        with patch.object(_bulk, "RESPONSE_S", 0.2), self.assertRaisesRegex(TimeoutError, "1 of 3 responses missing"):
            self.channel.exchange(b"".join(requests), 3)
        internal = SCHEMA.response("PUT", 1, "INTERNAL")
        with patch.object(self.channel, "exchange", return_value=(0.0, bytearray(internal), [(len(internal), 0.0)])), \
                self.assertRaises(Inconclusive):
            self.channel.write(requests[:1])


class RaceClock:
    """Replay the scheduled batches on their own connections, without host scheduling jitter."""
    sleep = staticmethod(time.sleep)
    time = staticmethod(time.time)
    now = 0.0

    def monotonic(self):
        return self.now

    def wait_to(self, deadline):
        # Distinguish consecutive batches sent immediately, including the final GETs.
        self.now = max(deadline, self.now + 1e-6)

    def run_all(self, jobs):
        order = []
        for lane, job in enumerate(jobs):
            _, steps, _, start = job.args
            order.extend((start + step.at, lane, i) for i, step in enumerate(steps))
        logs = [[] for _ in jobs]
        for _, lane, i in sorted(order):
            job = jobs[lane]
            channel, steps, frames, start = job.args
            logs[lane].extend(job.func(channel, [steps[i]], [frames[i]], start))
        return logs


class ExpiryRacesTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with Stub(*mistakes, **options) as stub, \
                patch.multiple(d2_races, GROUPS=5, SPACING_S=0.15, AFTER_S=(0.005, 0.3)):
            ctx = Context(stub)
            d2_races.expiry_races(ctx)
        return ctx.notes

    def on_schedule(self, *mistakes, **options):
        # The stub and both ends of each measured interval must use the same clock.
        clock = RaceClock()
        with patch.multiple(d2_races, time=clock, wait_to=clock.wait_to, run_all=clock.run_all), \
                patch.object(_bulk, "time", clock), patch.object(kv_stub, "time", clock):
            return self.check(*mistakes, **options)

    def concurrent(self, *mistakes):
        # Keep the real eight-way race. Complete all five groups'
        # initial reads before the first race can delay a later group's requests.
        with patch.multiple(d2_races, FIRST_S=1.8, ARMED_S=(-1.8, -1.7), BEFORE_S=(-0.95, -0.85)):
            return self.check(*mistakes)

    def test_a_correct_server(self):
        self.assertGreater(self.concurrent()["operations"], 5 * 48 * 10)

    def test_the_freedom_of_a_correct_server(self):
        self.on_schedule(shift_s=-0.040)
        self.on_schedule(shift_s=0.080, overload=10)

    def test_a_blind_sweeper(self):
        with self.assertRaisesRegex(TestFailure, "no order of the operations"):
            self.concurrent("blind sweeper")

    def test_operations_that_do_not_agree(self):
        for mistake in ("lagging clocks", "scan of expired keys", "forgotten versions"):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, "no order of the operations"):
                self.on_schedule(mistake)

    def test_an_expiry_outside_the_bounds(self):
        for shift_s in (-0.150, 0.200):
            with self.subTest(shift_s=shift_s), self.assertRaisesRegex(TestFailure, "no order of the operations"):
                self.on_schedule(shift_s=shift_s)


class CapacityRacesTest(unittest.TestCase):
    def check(self, *mistakes, **options):
        with Stub(*mistakes, **options) as stub, patch.multiple(d2_capacity, RACES=3, SECONDS=0.4, RETRY_S=0), \
                patch.object(_bulk, "RETRY_S", 0):
            d2_capacity.capacity_races(Context(stub))

    def test_a_correct_server(self):
        self.check()

    def test_writes_that_were_refused(self):
        self.check(overload=10)

    def test_one_order_for_space_versions_values_and_time(self):
        start = {b"a": (1, b"123"), b"b": (3, b"")}
        final = {b"a": None, b"b": (4, b"data")}
        free = d2_capacity.Write(0, 3, b"a", None, "OK", 2)
        grow = d2_capacity.Write(1, 2, b"b", b"data", "OK", 4)
        shed = d2_capacity.Write(0, 1, b"b", b"unused", "OVERLOADED")
        self.assertTrue(d2_capacity.serializable([grow, shed, free], start, 1, final))
        for change in ({"start": 4, "end": 5}, {"version": 3}):
            self.assertFalse(d2_capacity.serializable([grow, free._replace(**change)], start, 1, final))
        self.assertFalse(d2_capacity.serializable([grow, free], start, 1, {**final, b"b": (4, b"swap")}))
        self.assertFalse(d2_capacity.serializable([grow, free], start, 0, final))
        refused = grow._replace(status="NO_SPACE", version=0)
        self.assertTrue(d2_capacity.serializable([refused, free], start, 1, {**start, b"a": None}))
        self.assertFalse(d2_capacity.serializable([refused, free], start, 4, {**start, b"a": None}))

    def test_false_no_space_on_mixed_writes(self):
        # Equal-size expansion can work while shorter replacements fail.
        original = Stub._put

        def refuse(self, fields, row, growth, now):
            if row is not None and 8 <= len(fields["Value"]) < 1000:
                return "NO_SPACE", {}
            return original(self, fields, row, growth, now)

        with patch.object(Stub, "_put", refuse), self.assertRaisesRegex(TestFailure, "no serial order"):
            self.check()

    def test_shedding_every_expansion_proves_no_contention(self):
        original = Stub._put

        def shed(self, fields, row, growth, now):
            if len(fields["Value"]) == d2_capacity.STEP:
                return "OVERLOADED", {}
            return original(self, fields, row, growth, now)

        with patch.object(Stub, "_put", shed), self.assertRaisesRegex(Inconclusive, "capacity"):
            self.check()

    def test_a_check_that_is_not_one_step_with_the_write(self):
        for mistake, message in (("overshoot", "but .* have room"),
                                 ("reservation", "nothing prevents was answered NO_SPACE"),
                                 ("old length", "STATS after (concurrent writes of the same keys|mixed writes)|no serial order")):
            with self.subTest(mistake), self.assertRaisesRegex(TestFailure, message):
                self.check(mistake)


class RenewalsTest(unittest.TestCase):
    def check(self, *mistakes, step=0):
        """The resident set size grows by `step` MiB in every round."""
        sizes = iter(range(100, 1 << 20, step)) if step else iter(lambda: 100, None)
        with Stub(*mistakes) as stub, patch.multiple(d2_capacity, CYCLES=1):
            d2_capacity.renewals(Context(stub, rss=lambda: next(sizes) << 20))

    def test_memory_that_stays(self):
        self.check()
        self.check(step=5)      # 55 MiB from the fifth round to the sixteenth

    def test_memory_that_grows_with_the_writes(self):
        with self.assertRaisesRegex(TestFailure, f"grow by {77 << 20} bytes"):
            self.check(step=7)


if __name__ == "__main__":
    unittest.main()
