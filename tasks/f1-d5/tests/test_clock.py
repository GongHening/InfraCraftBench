"""Positive and defective traces for realtime admission and its external witnesses."""
from base64 import b64encode
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
with patch.object(sys, "path", [str(HERE / "grading"), *sys.path]):
    import clock_evidence as clock
    import external
    from model import Incomplete, Violation
    from wire import Response

MS = 1_000_000


class Clocks(unittest.TestCase):
    def row(self, deadline, wall=250, status="EXPIRED", version="0"):
        return {"start_ns": 20 * MS, "end_ns": 24 * MS,
                "utc_start_ns": 249 * MS, "utc_end_ns": 253 * MS,
                "request": {"deadline_ns": str(deadline * MS)},
                "reply": {"wall_ns": str(wall * MS), "monotonic_ns": str(31 * MS),
                          "pid": 15, "status": status, "version": version}}

    def test_equality_rejects_and_ambiguous_sample_does_not_count(self):
        row = self.row(250)
        self.assertFalse(clock.validate_sample(row, 0))
        self.assertIsNone(row["expected_status"])
        with self.assertRaisesRegex(Violation, "contradicts"):
            clock.validate_sample(self.row(250, status="OK", version="2"), 0)
        with self.assertRaisesRegex(Violation, "contradicts"):
            clock.validate_sample(self.row(248, version="2"), 0)

    def test_signed_offsets_change_admission(self):
        for delta in (180, -180):
            with self.subTest(delta=delta):
                rejected = delta > 0
                row = self.row(250 + delta // 2, 250 + delta, "EXPIRED" if rejected else "OK",
                               "0" if rejected else "2")
                self.assertEqual(clock.validate_sample(row, delta * MS), not rejected)
                self.assertNotEqual(row["expected_status"], row["unshifted_status"])
                row["reply"]["status"] = row["unshifted_status"]
                with self.assertRaisesRegex(Violation, "independent time bounds"):
                    clock.validate_sample(row, delta * MS)

    def test_raw_or_double_shifted_wall_fails_even_with_correct_status(self):
        for wall in (250, 610):
            with self.assertRaisesRegex(Violation, "outside requested"):
                clock.validate_sample(self.row(330, wall), 180 * MS)

    def test_missing_telemetry_and_bad_u64(self):
        for name in ("wall_ns", "pid", "monotonic_ns"):
            row = self.row(0)
            del row["reply"][name]
            with self.assertRaises(Incomplete):
                clock.validate_sample(row, 0)
        for bad in [None, True, 123, "-1", "00", "1.0", "1\n", "+1", str(2**64)]:
            with self.assertRaises(Violation):
                clock.number(bad)
        self.assertEqual(clock.number(str(2**64 - 1)), 2**64 - 1)

    def test_descheduled_observer_retries_only_its_own_timestamp(self):
        row = {}
        with patch("time.monotonic_ns", side_effect=[0, 5*MS, 6*MS, 6*MS+1, 10*MS, 10*MS+1]), \
                patch("time.time_ns", side_effect=[99*MS, 106*MS, 110*MS]):
            clock.stamp(row, "start")
            clock.stamp(row, "end")
        self.assertEqual((row["start_ns"], row["end_ns"]), (6*MS, 10*MS+1))
        self.assertEqual(len(row["interrupted_samples"]), 1)
        row["reply"] = self.row(0)["reply"]
        clock.bounds(row)
        row["utc_end_ns"] += 3*MS
        with self.assertRaisesRegex(Incomplete, "unstable observer"):
            clock.bounds(row)

    def test_control_is_replaced_before_shift_and_restored_if_report_lost(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(external, "CLOCK_CONTROLS", Path(temp)):
            path = Path(temp) / "n1" / "offset"
            path.parent.mkdir()
            path.write_text("0")
            service = SimpleNamespace(nodes={"n1": {}}, relay_tokens={"n1": "relay"}, events=[],
                                      node=lambda *_: {"offset_ms": 0, "services": {"storage": [{"offset_ns": 0}]}})
            with path.open() as initial:
                external.Storage.clock(service, "n1", -180*MS, before_shift=lambda: self.assertEqual(path.read_text(), "0"))
                self.assertEqual(initial.read(), "0")
                self.assertEqual(path.read_text(), "-180000000")
            service.node = lambda *_: {}
            with self.assertRaises(Incomplete):
                external.Storage.clock(service, "n1", 0)
            self.assertEqual(path.read_text(), "0")
            with self.assertRaises(Violation):
                external.Storage.clock(service, "n1", 200*MS+1)


class DeadlineFixture(unittest.TestCase):
    """Control the service clock and backing state independently of the reply."""

    def setUp(self):
        self.pid, self.restarts, self.ticks = 15, 0, 0
        self.value, self.version, self.offset, self.mode = b"old", 1, 0, ""
        self.events = []
        self.monitor = clock.ServiceClock(self, "n1", "unused", b"key", self.value, 1, self.get, 17)
        self.enterContext(patch.object(clock, "sample_request", side_effect=self.admit))
        self.enterContext(patch("time.sleep"))

    def node(self, role, path):
        return {"services": {"storage": {"state": "running", "pid": self.pid,
                                         "pids": [self.pid], "restarts": self.restarts}}}

    def get(self, key, direct):
        if self.mode == "missing":
            return None
        return Response("GET", "OK", 0, {"Version": self.version, "Value": self.value}, 1, 0, 1, 0)

    def admit(self, conn, key, value, margin, row):
        self.ticks += 50 * MS
        duration = (30 if self.mode == "wide" else 2) * MS
        utc = 10**18 + self.ticks
        wall = utc + self.offset
        mono = self.ticks + (self.offset if self.mode == "shifted monotonic" else 0)
        if self.mode == "frozen monotonic":
            mono = 0
        accept = margin > self.offset
        status, version = ("OK", str(self.version + 1)) if accept else ("EXPIRED", "0")
        if (accept and self.mode != "only reply") or (not accept and self.mode == "write expired"):
            self.value, self.version = value, self.version + 1
        pid = self.pid if self.mode != "foreign" else 90
        row.update(start_ns=self.ticks, end_ns=self.ticks+duration, utc_start_ns=utc,
                   utc_end_ns=utc+duration, http=200,
                   request={"deadline_ns": str(utc+margin), "key_b64": b64encode(key).decode(),
                            "value_b64": b64encode(value).decode()},
                   reply={"pid": pid, "wall_ns": str(wall), "monotonic_ns": str(mono),
                          "status": status, "version": version})

    def test_cross_step_and_restart(self):
        for index, self.offset in enumerate([0, 180*MS, -180*MS, -180*MS, 0]):
            if index == 3:
                self.pid += 1
                self.restarts += 1
                self.ticks = 0
            self.monitor.observe("synthetic", self.offset, restarted=index == 3)
            event = self.events[-1]
            self.assertEqual(event["decisive_requests"], 10)
            self.assertTrue(all(row["readback"]["status"] == "OK" for row in event["requests"]))
        self.assertEqual(self.version, 26)

    def test_receipts_do_not_replace_committed_effects(self):
        self.mode = "only reply"
        with self.assertRaisesRegex(Violation, "ordinary GET"):
            self.monitor.observe("incorrect state", 0)

    def test_expired_write_must_not_change_the_key(self):
        self.mode = "write expired"
        with self.assertRaisesRegex(Violation, "ordinary GET"):
            self.monitor.observe("incorrect state", 0)

    def test_missing_ordinary_get_is_inconclusive(self):
        self.mode = "missing"
        with self.assertRaisesRegex(Incomplete, "ordinary GET"):
            self.monitor.observe("missing read", 0)

    def test_frozen_monotonic_is_rejected(self):
        self.mode = "frozen monotonic"
        with self.assertRaisesRegex(Violation, "monotonic"):
            self.monitor.observe("frozen", 0)

    def test_monotonic_origin_must_survive_offset_change(self):
        self.monitor.observe("baseline", 0)
        self.mode, self.offset = "shifted monotonic", 180*MS
        with self.assertRaisesRegex(Violation, "monotonic"):
            self.monitor.observe("shift", self.offset)

    def test_wide_sample_is_not_a_pass(self):
        self.mode = "wide"
        with self.assertRaisesRegex(Incomplete, "insufficient clock resolution"):
            self.monitor.observe("low resolution", 0)

    def test_wrong_pid_and_missing_restart(self):
        self.monitor.observe("baseline", 0)
        with self.assertRaisesRegex(Incomplete, "fresh storage"):
            self.monitor.observe("not restarted", 0, restarted=True)
        self.mode = "foreign"
        with self.assertRaisesRegex(Incomplete, "request PID"):
            self.monitor.observe("foreign PID", 0)

    def test_restart_inside_batch_is_inconclusive(self):
        old = self.node(None, None)
        self.pid, self.restarts = 20, 1
        with patch.object(self, "node", side_effect=[old, self.node(None, None)]), \
                self.assertRaisesRegex(Incomplete, "changed during"):
            self.monitor.observe("restart", 0)


if __name__ == "__main__":
    unittest.main()
