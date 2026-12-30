# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Controller fault selection across exec, without live processes or signals."""
from pathlib import Path
import signal
import unittest
from unittest.mock import patch

from faults import Faults
from observe import Observer


CONTROLLER = "/opt/app/build/bin/heron-controller"
PID = 123456789
ARGV = CONTROLLER.encode() + b"\0--topology\0/etc/heron-topology.json\0"


class ControllerObserver(unittest.TestCase):
    def setUp(self):
        self.ticks = 310
        self.owner = "/case/controller"
        self.cmdline = b""
        self.exe = CONTROLLER
        self.obs = Observer(None, None)
        self.obs.cgroups["controller"] = Path("/sys/fs/cgroup/case/controller")
        self.obs.processes[(5, 25)] = {"role": "stage", "pid": 5, "node": "worker-0", "end_ns": None,
                                        "env": {"HERON_STAGE": "0", "HERON_ATTEMPT_ID": "a1"}}
        self.obs.audit = [{"pid": 5, "at_ns": 1, "record": {"event": "fwd_begin", "step": 4}}]
        plan = {"kind": "controller", "faults": [{"id": "f0", "kind": "controller_kill",
                                                   "trigger_step": 4, "restart_after_seconds": 5}]}
        self.faults = Faults(plan, self.obs, "job")
        self.send = self.mock(patch("faults.signal_registered", return_value=True))
        self.mock(patch.object(Path, "read_text", autospec=True, side_effect=self.read_text))
        self.mock(patch.object(Path, "read_bytes", autospec=True, side_effect=lambda p: self.cmdline))
        self.mock(patch("observe.os.readlink", side_effect=lambda p: self.exe))

    def mock(self, patcher):
        self.addCleanup(patcher.stop)
        return patcher.start()

    def read_text(self, path):
        self.assertEqual(path.parent, Path("/proc") / str(PID))
        if path.name == "stat":
            return f"{PID} (launcher) S " + "0 " * 18 + str(self.ticks)
        self.assertEqual(path.name, "cgroup")
        return "0::" + self.owner + "\n"

    def test_empty_argv_retried_on_next_sample(self):
        row = self.obs.register("controller", PID)
        self.assertEqual((row["argv"], row["role"]), ([""], "other"))
        self.cmdline = ARGV
        self.assertIs(self.obs.register("controller", PID), row)
        self.assertEqual((row["argv"][0], row["role"]), (CONTROLLER, "controller"))

    def test_creation_precedes_the_first_sample(self):
        self.ticks = 5900
        with (patch("observe.TICK_NS", 10_000_000), patch("observe.time.monotonic_ns", return_value=50_000_000_000),
              patch("observe.time.clock_gettime_ns", return_value=60_000_000_000)):
            row = self.obs.register("controller", PID)
        self.assertEqual((row["created_ns"], row["start_ns"]), (49_000_000_000, 50_000_000_000))

    def check_trigger_refresh(self, argv, exe):
        self.cmdline, self.exe = argv, exe
        row = self.obs.register("controller", PID)
        start_ns = row["start_ns"]
        self.faults.visit([])
        self.send.assert_not_called()
        self.assertTrue(self.faults.pending)
        self.cmdline, self.exe = ARGV, CONTROLLER
        events = [{"seq": 1}]
        self.faults.visit(events)
        self.send.assert_called_once_with(self.obs, row, signal.SIGKILL)
        self.assertEqual(row["start_ns"], start_ns)
        self.assertEqual((row["role"], row["exe"], row["argv"][0]),
                         ("controller", CONTROLLER, CONTROLLER))
        self.assertEqual(self.faults.rows[0]["detail"]["pid"], PID)
        self.assertEqual(self.faults.extras["before_kill"], events)
        self.assertFalse(self.faults.pending)
        self.assertIsNotNone(self.faults.controller_restart)

    def test_trigger_refreshes_empty_sample(self):
        self.check_trigger_refresh(b"", CONTROLLER)

    def test_trigger_refreshes_launcher(self):
        self.check_trigger_refresh(b"setsid\0" + ARGV, "/usr/bin/setsid")

    def test_pid_reused(self):
        self.cmdline = ARGV
        self.obs.register("controller", PID)
        self.ticks += 1
        self.faults.visit([])
        self.send.assert_not_called()
        self.assertTrue(self.faults.pending)

    def test_wrong_executable_with_controller_argv(self):
        self.cmdline = ARGV
        self.obs.register("controller", PID)
        self.exe = "/usr/bin/sleep"
        self.faults.visit([])
        self.send.assert_not_called()
        self.assertTrue(self.faults.pending)

    def test_changed_cgroup_rejected(self):
        self.cmdline = ARGV
        self.obs.register("controller", PID)
        self.owner = "/case/other"
        with self.assertRaisesRegex(ValueError, "belongs to"):
            self.faults.visit([])
        self.send.assert_not_called()
        self.assertEqual(self.obs.escaped["controller"], [PID])


if __name__ == "__main__":
    unittest.main()
