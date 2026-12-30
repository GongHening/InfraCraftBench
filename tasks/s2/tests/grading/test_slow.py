# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SLOW is sampled at Step acceptance, including near the 120 s boundary."""
import unittest

from evidence import Missing, validate_slowdown


START_NS = 120_000_000_000


class SlowTimingTest(unittest.TestCase):
    def setUp(self):
        # A Step accepted 29,171 ns before activation stays unscaled even
        # though it finishes after activation. All subsequent work is 4x.
        self.fault = dict(kind="SLOW", target="n2", started_ms=120000, ended_ms=240000, factor=4,
                          applied_ns=START_NS + 157181, first_effect_ns=START_NS + 10526504)
        self.steps = [dict(device="n2", id=0, started_ms=120000.128010, ended_ms=120010.124360,
                           unscaled_model_ns=9992700, charged_ns=9992700)]
        self.steps.extend(dict(device="n2", id=i+1, started_ms=120010.509155+i*41, ended_ms=120050.6+i*41,
                               unscaled_model_ns=10000000, charged_ns=40000000) for i in range(10))
        self.samples = [dict(device="n2", at_ms=t+10, slow_factor=4 if 120000 <= t < 240000 else 1)
                        for t in range(115000, 245001, 5000)]
        self.tokens = [dict(step_id=s["id"], at_ms=s["ended_ms"]) for s in self.steps[1:] for _ in range(10)]
        self.run = dict(seed=82021, faults=[self.fault], fault_samples=self.samples, device_steps=self.steps,
                        sequences=[dict(device="n2", tokens=self.tokens)])

    def check(self):
        validate_slowdown(self.run, ["n2"])

    def test_step_in_flight_at_activation(self):
        self.check()

    def test_exact_activation_is_inclusive(self):
        self.fault["applied_ns"] = START_NS + 128010
        with self.assertRaisesRegex(Missing, "ineffective slowdown"):
            self.check()

    def test_one_unscaled_step_after_activation(self):
        self.steps[5]["charged_ns"] = self.steps[5]["unscaled_model_ns"]
        with self.assertRaisesRegex(Missing, "ineffective slowdown"):
            self.check()

    def test_activation_outside_observed_window(self):
        for delta in (-1, 10000001, 100000001):
            with self.subTest(delta=delta), self.assertRaisesRegex(Missing, "SLOW activation"):
                self.fault["applied_ns"] = START_NS + delta
                self.check()

    def test_late_boundary_cannot_hide_scaled_steps(self):
        self.steps[0]["charged_ns"] *= 4
        with self.assertRaisesRegex(Missing, "charge before activation"):
            self.check()

    def test_first_effect_must_match_step(self):
        self.fault["first_effect_ns"] = START_NS + 5000000
        with self.assertRaisesRegex(Missing, "first SLOW effect"):
            self.check()

    def test_pre_activation_tokens_do_not_count(self):
        self.tokens[0].update(step_id=0, at_ms=self.steps[0]["ended_ms"])
        with self.assertRaisesRegex(Missing, "meaningful device work"):
            self.check()

    def test_missing_timing_never_grants_grace(self):
        # Even steps that are all slow do not replace the daemon's own record.
        self.steps[0]["charged_ns"] *= 4
        for name in ("first_effect_ns", "applied_ns"):
            del self.fault[name]
            with self.subTest(missing=name), self.assertRaisesRegex(Missing, "incomplete SLOW timing"):
                self.check()
