"""The controller can retire a successful assignment before finish() returns."""
import importlib.util
from pathlib import Path
import subprocess
import sys
from types import ModuleType
import unittest
from unittest.mock import Mock, patch


def load_reference(name):
    root = Path(__file__).resolve().parents[2] / "solution/app/codebase/platform"
    spec = importlib.util.spec_from_file_location(name, root / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ReferenceShutdownTests(unittest.TestCase):
    def setUp(self):
        coordinator = load_reference("coordinator")
        model = coordinator.Coordinator({"nodes": [], "tenants": []}, ":memory:", {}, 0)
        self.addCleanup(model.db.close)
        job = dict(job_id="j", state="RUNNING", attempt="new", trainer_slot=0, seq=0, slots=[],
                   spec=dict(initial_version=40, total_updates=10, checkpoint={"keep_last": 1},
                             max_staleness={"versions": 1}),
                   updates_applied=10, latest_checkpoint_version=50, latest_published_version=50)
        model.db.execute("INSERT INTO jobs VALUES (?,?,?)", ("j", "t", coordinator.encode(job)))
        self.model = model
        session = ModuleType("rlrt.session")
        session.rpc = lambda op, **args: model.rpc(dict(op=op, **args))
        with patch.dict(sys.modules, {"rlrt.session": session}):
            self.supervisor = load_reference("supervisor")
        self.assigned = dict(job="j", attempt="new")
        self.child = Mock()
        self.child.poll.return_value = None

    def finish(self):
        self.model.rpc(dict(op="finished", job_id="j", attempt_id="new"))
        self.assertIsNone(self.model.allocate(0, "supervisor", "launch"))

    def test_completed_trainer_can_exit_after_assignment_disappears(self):
        self.finish()
        self.supervisor.retire(self.child, self.assigned)
        self.child.wait.assert_called_once_with(timeout=2)
        self.child.terminate.assert_not_called()
        self.child.kill.assert_not_called()

    def test_cancellation_still_terminates_immediately(self):
        self.model.transition(self.model.get("j"), "CANCELLED")
        self.supervisor.retire(self.child, self.assigned)
        self.child.terminate.assert_called_once()
        self.child.wait.assert_called_once_with(timeout=2)

    def test_stale_attempt_does_not_inherit_grace(self):
        self.finish()
        self.supervisor.retire(self.child, dict(job="j", attempt="old"))
        self.child.terminate.assert_called_once()
        self.child.wait.assert_called_once_with(timeout=2)

    def test_grace_period_is_bounded(self):
        self.finish()
        self.child.wait.side_effect = [subprocess.TimeoutExpired("trainer", 2), 0]
        self.supervisor.retire(self.child, self.assigned)
        self.child.terminate.assert_called_once()
        self.assertEqual(self.child.wait.call_count, 2)
