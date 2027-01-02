"""Offline tests of the checker that explains the history of one key with its expiry."""
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import kv_stub  # noqa: F401  (makes the suites importable)
from _key_history import Op, describe, explained
from native_grader.context import TestFailure
import d2_races

OLD, NEW = b"old", b"new"


def put(start, end, version, value=NEW, **more):
    return Op(start, end, "PUT", "OK", version, value, **more)


def armed(ttl_s=1.0):
    """The PUT that starts every history: the key expires between 0.950 and 1.101."""
    return put(0.0, 0.001, 1, OLD, ttl_s=ttl_s)


def live(start, end, version=1, value=OLD, kind="GET"):
    return Op(start, end, kind, "OK", version, value)


def gone(start, end, kind="GET"):
    return Op(start, end, kind, "NOT_FOUND")


def delete(start, end, version, expected=None):
    return Op(start, end, "DELETE", "OK", version, expected=expected)


def mismatch(start, end, expected, kind="PUT"):
    return Op(start, end, kind, "VERSION_MISMATCH", expected=expected)


class ExplainedTest(unittest.TestCase):
    def test_histories_of_a_correct_server(self):
        for name, ops in {
            "expires in time": [armed(), live(0.1, 0.94), gone(1.102, 1.103)],
            "expires early, within the bounds": [armed(), gone(0.94, 0.951), gone(1.0, 1.001)],
            "expires late, within the bounds": [armed(), live(1.1, 1.102), gone(1.1, 1.102)],
            "two reads at the moment of expiry": [armed(), live(1.000, 1.010), gone(1.000, 1.010), live(1.002, 1.003)],
            "create if absent": [armed(), mismatch(0.990, 0.991, 0), put(1.000, 1.001, 2, expected=0),
                                 mismatch(1.002, 1.003, 0), live(5.0, 5.1, 2, NEW)],
            "renewed just before": [armed(), put(0.999, 1.000, 2, expected=1, ttl_s=1.0), live(1.5, 1.6, 2, NEW),
                                    gone(2.2, 2.3)],
            "renewed too late": [armed(), mismatch(1.000, 1.001, 1), gone(1.002, 1.003), put(1.004, 1.005, 2)],
            "a write without a TTL ends the expiry": [armed(), put(0.5, 0.6, 2), live(9.0, 9.1, 2, NEW)],
            "deleted before it could expire": [armed(), delete(0.999, 1.000, 2, expected=1), put(1.001, 1.002, 3, expected=0)],
            "deleted too late": [armed(), gone(1.000, 1.001, "DELETE"), put(1.001, 1.002, 2)],
            "a scan is a read": [armed(), live(1.000, 1.001, kind="SCAN"), gone(1.002, 1.003, "SCAN")],
            "two writes at the moment of expiry": [
                armed(), put(1.000, 1.010, 2, b"a"), put(1.000, 1.010, 3, b"b", expected=2), live(1.02, 1.03, 3, b"b")],
        }.items():
            with self.subTest(name):
                self.assertTrue(explained(ops), describe(ops))

    def test_histories_that_no_order_explains(self):
        for name, ops in {
            "still there 100 ms later": [armed(), live(1.102, 1.103)],
            "gone more than 50 ms early": [armed(), gone(0.940, 0.949)],
            "alive again after it had expired": [armed(), gone(1.000, 1.001), live(1.002, 1.003)],
            "a scan finds what a GET has not found": [armed(), gone(1.000, 1.001), live(1.002, 1.003, kind="SCAN")],
            "a scan misses what is still found later": [armed(), gone(1.000, 1.001, "SCAN"), live(1.002, 1.003)],
            "renewed after it had expired": [armed(), gone(1.000, 1.001), put(1.002, 1.003, 2, expected=1, ttl_s=1.0)],
            "deleted after it had expired": [armed(), gone(1.000, 1.001), delete(1.002, 1.003, 2)],
            "a mismatch with nothing after it had expired": [armed(), gone(1.000, 1.001), mismatch(1.002, 1.003, 0)],
            "the expiry takes a later write with it": [armed(), put(1.000, 1.001, 2, expected=0), gone(1.2, 1.3)],
            "the expiry of an earlier write": [armed(), put(0.5, 0.6, 2), gone(1.2, 1.3)],
            "the version starts again": [armed(), gone(1.000, 1.001), put(1.002, 1.003, 1)],
            "the expiry counts as a write": [armed(), gone(1.000, 1.001), put(1.002, 1.003, 3)],
            "the value of another version": [armed(), live(0.5, 0.6, 1, NEW)],
            "two creations of the same key": [armed(), put(1.000, 1.010, 2, b"a", expected=0),
                                              put(1.000, 1.010, 3, b"b", expected=0)],
        }.items():
            with self.subTest(name):
                self.assertFalse(explained(ops), describe(ops))

    def test_reclaimed_bytes_after_a_slow_recovery(self):
        ops = {b"key": [armed(), gone(2, 3)]}
        for elapsed, used, allowed in ((59, 0, False), (65, 0, True), (65, 1, False), (65, 3, True)):
            control = SimpleNamespace(scan=lambda **kw: {"Entries": [], "NextCursor": b""},
                                      stats=lambda: {"LiveKeys": 0, "UsedBytes": used})
            with self.subTest(elapsed=elapsed, used=used), patch.object(
                    d2_races, "time", SimpleNamespace(monotonic=lambda: elapsed)):
                if allowed:
                    d2_races._agree(kv_stub.Judge(), control, ops)
                else:
                    with self.assertRaises(TestFailure):
                        d2_races._agree(kv_stub.Judge(), control, ops)

    def test_reclaim_after_restart(self):
        for prefix, deadline, continued in (
                ([armed(), delete(0.2, 0.3, 2)], 60.2, 3),
                ([armed()], 60.95, 2),
                ([armed(), live(1.05, 1.06)], 61.05, 2)):
            with self.subTest(prefix=prefix):
                self.assertFalse(explained([*prefix, put(55.0, deadline - 0.001, 1)]))
                self.assertTrue(explained([*prefix, put(55.0, deadline, 1)]))
                self.assertTrue(explained([*prefix, put(65, 65.1, continued)]))
                self.assertFalse(explained([*prefix, put(65, 65.1, continued + 1)]))

    def test_message(self):
        self.assertEqual(describe([armed(), mismatch(0.5, 0.501, 0)]),
                         "0.00-1.00 PUT with TTL 1000: OK version 1; 500.00-501.00 PUT if version 0: VERSION_MISMATCH")


if __name__ == "__main__":
    unittest.main()
