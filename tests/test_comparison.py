"""Exercise paired observations independently of the integration fixtures."""
import copy
from fractions import Fraction
import json
from types import SimpleNamespace
import unittest

from infracraftbench.scoring import comparison
from infracraftbench.scoring.checks import score_submission


def gates(**states):
    return [dict(id=key, gate=True, status=value) for key, value in states.items()]


def measured(**metrics):
    return dict(performance_metrics=metrics)


class ComparisonTests(unittest.TestCase):
    checks = gates(a="PASS", b="PASS")
    policy = {"duration": dict(check="a", direction="lower"), "rate": dict(check="b", direction="higher")}

    def compare(self, candidate, reference):
        return comparison.compare("S1", self.policy, self.checks, candidate, reference)

    def test_exact_inclusive_comparison_and_legal_zeros(self):
        for c, r, lower, higher in ((20, 19, "PASS", "PASS"), (19, 20, "PASS", "PASS"),
                                    (0, 0, "PASS", "PASS"), (0, 1, "PASS", "FAIL"),
                                    (1, 0, "FAIL", "PASS"), (.19, .2, "PASS", "PASS")):
            with self.subTest(candidate=c, reference=r):
                rows = self.compare(measured(duration=c, rate=c), measured(duration=r, rate=r))
                self.assertEqual(rows["owners"], {"a": lower, "b": higher})
        unit = 10**27
        rows = self.compare(measured(duration=20*unit+1, rate=95*unit-1),
                            measured(duration=19*unit, rate=100*unit))
        for row in json.loads(json.dumps(rows))["metrics"].values():
            self.assertEqual(row["status"], "FAIL")
            self.assertLess(row["attainment"], 1.0)

    def test_invalid_reference_requires_retry_invalid_candidate_loses_its_own_check(self):
        ok = measured(rate=100, duration=10)
        for bad in (None, True, -1, float("inf"), float("nan"), "1", [], {}):
            with self.subTest(bad=bad):
                sub = measured(rate=100, duration=bad)
                self.assertEqual(self.compare(sub, ok)["owners"], {"a": "FAIL", "b": "PASS"})
                with self.assertRaises(comparison.ReferenceError):
                    self.compare(ok, sub)
        for ref in (None, {}, {"performance_metrics": []}, measured(rate=100)):
            with self.assertRaises(comparison.ReferenceError):
                self.compare(ok, ref)

    def test_positive_throughput_is_not_a_zero_target(self):
        for task, key in (("S1", "jitter_tail_goodput_per_s"), ("S2", "baseline_rps"),
                          ("S5", "bitflip_migration_bytes_per_s"), ("S18", "clean_tokens_per_second")):
            with self.subTest(task=task):
                policy = {key: dict(check="a", direction="higher")}
                empty, good = measured(**{key: 0}), measured(**{key: 1})
                with self.assertRaises(comparison.ReferenceError):
                    comparison.compare(task, policy, self.checks, good, empty)
                self.assertEqual(comparison.compare(task, policy, self.checks, empty, good)["status"], "FAIL")
        # A complete observation of a low-traffic recovery window can be zero.
        policy = {"short_rps": dict(check="a", direction="higher")}
        zero = measured(short_rps=0)
        self.assertEqual(comparison.compare("S2", policy, self.checks, zero, zero)["status"], "PASS")

    def test_only_a_confirmed_absent_reference_event_is_exempt(self):
        policy = dict(self.policy, optional=dict(check="a", direction="lower", optional=True))
        valid = measured(rate=100, duration=10, optional=0)
        absent = measured(rate=100, duration=10)
        for missing in ({}, {"optional": ""}, {"optional": True}, {"rate": "absent"}, {"optional": "  "}):
            with self.assertRaises(comparison.ReferenceError):
                comparison.compare("S2", policy, self.checks, valid, dict(absent, performance_exemptions=missing))
        declared = {"optional": "no requests rejected"}
        with self.assertRaises(comparison.ReferenceError):
            comparison.compare("S2", policy, self.checks, valid, dict(valid, performance_exemptions=declared))
        for candidate in (valid, absent):
            report = comparison.compare("S2", policy, self.checks, candidate, dict(absent, performance_exemptions=declared))
            self.assertEqual(report["metrics"]["optional"]["status"], "NOT_APPLICABLE")
            self.assertEqual(report["metrics"]["optional"]["reason"], declared["optional"])
        report = comparison.compare("S2", policy, self.checks, dict(absent, performance_exemptions=declared), valid)
        self.assertEqual(report["owners"], {"a": "FAIL", "b": "PASS"})

    def test_workload_comparison_only_for_qualified_inline_tests(self):
        data = dict(measured(duration=10), performance_workloads={"a": "a"*64})
        checks = gates(a="PASS", b="FAIL", unrelated="FAIL")
        report = comparison.compare("F2-D2", self.policy, checks, data, data)
        self.assertEqual(report["eligible"], ["a"])
        self.assertEqual(report["owners"], {"a": "PASS"})
        self.assertEqual(list(report["metrics"]), ["duration"])
        self.assertEqual(comparison.compare("S1", self.policy, checks, data, None)["status"], "NOT_RUN")
        for bad in ({}, {"a": None}, {"a": "short"}, {"a": "A"*64}):
            invalid = dict(data, performance_workloads=bad)
            self.assertEqual(comparison.compare("F2-D2", self.policy, checks, invalid, data)["owners"], {"a": "FAIL"})
            with self.assertRaises(comparison.ReferenceError):
                comparison.compare("F2-D2", self.policy, checks, data, invalid)
        with self.assertRaisesRegex(comparison.ReferenceError, "workloads differ"):
            comparison.compare("F2-D2", self.policy, checks, data, dict(data, performance_workloads={"a": "b"*64}))

    def test_manifest_never_infers_pairing_from_a_prefix(self):
        for task, policy in (("F1-D1", {}), ("S99", self.policy), ("F3-D2", self.policy), ("X2", {})):
            with self.subTest(task=task), self.assertRaises(ValueError):
                comparison.eligible(task, policy, self.checks)
        self.assertEqual(comparison.eligible("F3-D2", {}, self.checks), [])

    def test_score_rejects_forged_owners_or_strategies(self):
        data = dict(measured(duration=10, rate=100), performance_workloads={"a": "a"*64, "b": "b"*64})
        report = comparison.compare("F1-D2", self.policy, self.checks, data, data)
        groups = [SimpleNamespace(name="g", checks=("a", "b"), points=100)]
        self.assertEqual(score_submission(groups, self.checks, self.policy, report)["score"], 100)
        for patch in (dict(eligible=["a"]), dict(status="FAIL"), dict(owners={"a": "PASS"}),
                      dict(strategy="separate"), dict(metrics={}), dict(strategy="unknown")):
            with self.assertRaises(ValueError):
                score_submission(groups, self.checks, self.policy, dict(report, **patch))


class WindowTests(unittest.TestCase):
    owner = "F1-D5-SLO-001"
    policy = {"w_put_ops_s": dict(check=owner, direction="higher"),
              "w_put_p99_ms": dict(check=owner, direction="lower")}
    checks = gates(**{owner: "PASS"})

    def run_data(self, rows):
        windows = [dict(w_put_ops_s=ops, w_put_p99_ms=ms, errors=errors) for ops, ms, errors in rows]
        metrics = {k: sorted(w[k] for w in windows)[1] for k in self.policy}
        return dict(performance_windows=windows, performance_metrics=metrics,
                    performance_workloads={self.owner: "d"*64})

    def compare(self, sub, ref):
        return comparison.compare("F1-D5", self.policy, self.checks, sub, ref)

    def test_joint_same_index_even_when_independent_medians_pass(self):
        ref = self.run_data([(100, 95, 0)]*3)
        sub = self.run_data([(95, 100, 0), (94, 100, 0), (95, 101, 0)])
        report = self.compare(sub, ref)
        self.assertEqual(report["status"], "FAIL")
        self.assertEqual([w["status"] for w in report["windows"]], ["PASS", "FAIL", "FAIL"])
        self.assertEqual(sub["performance_metrics"], {"w_put_ops_s": 95, "w_put_p99_ms": 100})

    def test_joint_same_index_even_when_independent_medians_fail(self):
        ref = self.run_data([(100, 10, 0), (20, 90, 0), (500, 1, 0)])
        sub = self.run_data([(95, 10, 0), (19, 90, 0), (1, 500, 0)])
        self.assertLess(Fraction(sub["performance_metrics"]["w_put_ops_s"], ref["performance_metrics"]["w_put_ops_s"]),
                        Fraction(95, 100))
        self.assertEqual(self.compare(sub, ref)["status"], "PASS")

    def test_both_sides_need_the_same_two_clean_windows(self):
        ref = self.run_data([(0, 95, 1), (100, 95, 0), (100, 95, 0)])
        sub = self.run_data([(95, 100, 0), (95, 100, 1), (95, 100, 0)])
        self.assertEqual(self.compare(ref, ref)["status"], "PASS")
        self.assertEqual(self.compare(sub, ref)["status"], "FAIL")
        broken = self.run_data([(100, 95, 0), (100, 95, 1), (100, 95, 2)])
        self.assertEqual(self.compare(broken, ref)["status"], "FAIL")
        with self.assertRaises(comparison.ReferenceError):
            self.compare(sub, broken)

    def test_missing_window_invalid_types_and_median_mismatch(self):
        ref = self.run_data([(100, 95, 0)]*3)
        for mutate in (lambda x: x["performance_windows"].pop(),
                       lambda x: x["performance_windows"][0].update(errors=False),
                       lambda x: x["performance_windows"][1].update(w_put_ops_s=0),
                       lambda x: x["performance_windows"][2].update(w_put_p99_ms=float("inf")),
                       lambda x: x["performance_metrics"].update(w_put_ops_s=999)):
            broken = copy.deepcopy(ref)
            mutate(broken)
            self.assertEqual(self.compare(broken, ref)["status"], "FAIL")
            with self.assertRaises(comparison.ReferenceError):
                self.compare(ref, broken)
