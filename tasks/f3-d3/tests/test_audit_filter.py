"""Check the trace filter before any training case is launched."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent / "python"))
try:
    from multinode.multinode_audit_timing import AuditSendTrace
finally:
    sys.path.pop(0)


class AuditFilterTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.trace = object.__new__(AuditSendTrace)
        self.trace.instance = Path(folder.name)
        (self.trace.instance / "options").mkdir()
        self.live = {7: {"start_time_ticks": 42}}
        self.old = {**self.live, 11: {"start_time_ticks": 53}}

    def install(self, samples):
        with patch.object(self.trace, "_worker_threads", side_effect=samples), patch("time.sleep"):
            return self.trace._install_worker_filter()

    def test_exit_during_scan_or_after_install(self):
        seeds, installed, enabled = self.install([
            FileNotFoundError(), self.old, ProcessLookupError(), self.live, self.live])
        self.assertEqual(seeds, self.live)
        self.assertTrue(enabled)
        self.assertEqual(installed, {7})

    def test_recheck_birth_and_membership(self):
        changed = {7: {"start_time_ticks": 43}}
        seeds, installed, _ = self.install([self.old, self.live, self.live, changed, changed, changed])
        self.assertEqual(seeds, changed)
        self.assertEqual(installed, {7})

    def test_unstable_set_never_starts_capture(self):
        with self.assertRaisesRegex(RuntimeError, "did not stabilize"):
            self.install([self.live, self.old] * 20)

    def test_ownership_and_permissions_are_required(self):
        for error in (RuntimeError("unverified audit trace seed"), PermissionError()):
            with self.assertRaises(type(error)):
                self.install([error, self.live, self.live])

    def test_agents_that_were_started_again_are_added(self):
        self.install([self.live, self.live])
        self.trace.output = self.trace.instance / "audit-send.trace"
        with patch.object(self.trace, "_worker_threads", side_effect=[self.old, self.old]), patch("time.sleep"):
            self.trace.extend()
        self.assertEqual((self.trace.instance / "set_event_pid").read_text(), "7\n7 11\n")
        receipt = json.loads((self.trace.instance / "audit-filter-extensions.jsonl").read_text())
        self.assertEqual((receipt["installed"], receipt["event_fork"]), ([7, 11], True))

    def test_missing_kernel_filter_is_rejected(self):
        with patch.object(Path, "read_text", side_effect=["1", "11"]):
            with self.assertRaisesRegex(RuntimeError, "kernel rejected"):
                self.install([self.live, self.live])
