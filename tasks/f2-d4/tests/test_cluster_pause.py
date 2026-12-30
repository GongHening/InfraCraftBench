"""Signal delivery, thread evidence and cleanup for a replica service pause."""
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import cluster


class ServicePauseTests(unittest.TestCase):
    def setUp(self):
        self.node = SimpleNamespace(name="n2", container="worker")
        self.host = object.__new__(cluster.Cluster)
        self.host.fault_log = []
        self.host.paused = {}
        self.targets = {"worker": 71, "monitor": 83}
        self.host.services = Mock(return_value={"n2": [
            {"name": name, "pid": pid, "state": "running"} for name, pid in self.targets.items()
        ] + [{"name": "finished", "pid": 87, "state": "exited"}]})
        self.host.signal = Mock(side_effect=self.ack)
        self.stopped = "71 71 T\n71 72 T\n83 83 T\n"

    def ack(self, name, sig, *, node, group):
        return {"pid": self.targets[name], "signal": sig}

    def signals(self):
        calls = self.host.signal.call_args_list
        for call in calls:
            self.assertEqual(call.kwargs, {"node": self.node, "group": True})
        return sorted(call.args for call in calls)

    @patch.object(cluster, "docker")
    def test_confirm_service_threads_and_release_both_groups(self, docker):
        docker.return_value.stdout = self.stopped
        stopped = self.host.pause_services(self.node)
        resumed = self.host.resume_services(self.node)
        self.assertLessEqual(stopped, resumed)
        self.assertEqual(self.host.paused, {})
        self.assertEqual(self.signals(), sorted((name, sig) for name in self.targets for sig in ("STOP", "CONT")))
        first, last = self.host.fault_log
        self.assertEqual(first["threads"][71], {71: "T", 72: "T"})
        self.assertEqual(last["before_resume"], first["threads"])
        self.assertEqual(first["stopped_ns"], max(first["signals_ns"].values()))
        self.assertEqual(last["resumed_ns"], max(last["signals_ns"].values()))

    @patch.object(cluster, "docker")
    def test_require_leaders_and_all_children_to_be_stopped(self, docker):
        for sample in ("", "71 71 T\n", self.stopped + "91 91 S\n", self.stopped.replace("72 T", "72 R")):
            with self.subTest(sample=sample):
                docker.return_value.stdout = sample
                self.assertIsNone(self.host._stopped_threads(self.node, self.targets))

    def test_pid_changed_during_stop_resumes_all_peers(self):
        def wrong_pid(name, sig, **kwargs):
            if (name, sig) == ("monitor", "STOP"):
                return {"pid": 99, "signal": sig}
            return self.ack(name, sig, **kwargs)

        self.host.signal.side_effect = wrong_pid
        with self.assertRaisesRegex(cluster.InfraError, "SIGSTOP"):
            self.host.pause_services(self.node)
        self.assertFalse(self.host.paused)
        self.assertIn(("worker", "CONT"), self.signals())
        self.assertEqual(self.host.fault_log[0]["fault"], "service_signal_error")

    def test_observer_error_releases_services(self):
        self.host._stopped_threads = Mock(side_effect=OSError("observer unavailable"))
        with self.assertRaisesRegex(OSError, "observer unavailable"):
            self.host.pause_services(self.node)
        self.assertFalse(self.host.paused)
        self.assertIn(("monitor", "CONT"), self.signals())
        stop, cleanup = self.host.fault_log
        self.assertEqual(stop["fault"], "service_stop_unconfirmed")
        self.assertEqual(cleanup["fault"], "service_pause_cleanup")
        self.assertEqual(set(stop["signals_ns"]), set(self.targets))
        self.assertEqual(set(cleanup["signals_ns"]), set(self.targets))

    def test_failed_last_observation_keeps_resume_receipts(self):
        self.host.paused["n2"] = self.targets
        self.host._stopped_threads = Mock(side_effect=OSError("no thread view"))
        with self.assertRaisesRegex(OSError, "no thread view"):
            self.host.resume_services(self.node)
        self.assertFalse(self.host.paused)
        row, = self.host.fault_log
        self.assertEqual(row["fault"], "services_resumed")
        self.assertIsNone(row["before_resume"])
        self.assertEqual(set(row["signals_ns"]), set(self.targets))

    def test_early_resume_invalidates_the_observation(self):
        self.host.paused["n2"] = self.targets
        self.host._stopped_threads = Mock(return_value=None)
        with self.assertRaisesRegex(cluster.InfraError, "not stopped at release"):
            self.host.resume_services(self.node)
        self.assertFalse(self.host.paused)
        self.assertEqual(self.signals(), [("monitor", "CONT"), ("worker", "CONT")])

    def test_missing_service_does_not_block_release_of_its_peers(self):
        def gone(name, sig, **kwargs):
            if name == "worker":
                raise cluster.AgentError("service ended")
            return self.ack(name, sig, **kwargs)

        self.host.paused["n2"] = self.targets
        self.host._stopped_threads = Mock(return_value={71: {71: "T"}, 83: {83: "T"}})
        self.host.signal.side_effect = gone
        with self.assertRaisesRegex(cluster.InfraError, "SIGCONT"):
            self.host.resume_services(self.node)
        self.assertFalse(self.host.paused)
        self.assertIn(("monitor", "CONT"), self.signals())
        self.assertIn("monitor", self.host.fault_log[-1]["signals_ns"])

    def test_no_device_or_nested_pause(self):
        with self.assertRaises(cluster.InfraError):
            self.host.pause_services(SimpleNamespace(name="n4"))
        self.host.paused["n1"] = self.targets
        with self.assertRaises(cluster.InfraError):
            self.host.pause_services(self.node)
        self.host.signal.assert_not_called()

    def test_incomplete_pause_keeps_thread_witnesses_in_case_notes(self):
        self.host.nodes = [self.node]
        self.host.agent = Mock(return_value={"total_rss_bytes": 512})
        self.host.fault_log.append({"fault": "services_stopped", "threads": {71: {71: "T"}}})
        with tempfile.TemporaryDirectory() as root:
            notes = {}
            ctx = SimpleNamespace(cluster=self.host, out=Path(root), note=notes.__setitem__,
                                  cal={"node_rss_budget_bytes": 1024})
            with self.assertRaisesRegex(cluster.InfraError, "lost observer"):
                with cluster.sample_rss(ctx):
                    raise cluster.InfraError("lost observer")
            self.assertEqual(notes["node_events"], self.host.fault_log)
