"""Exercise the reference implementation's one-shot NodePort checks."""
import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch


path = Path(__file__).resolve().parents[2] / "solution/app/codebase/platform/deploy.py"
spec = importlib.util.spec_from_file_location("reference_deploy", path)
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)


def snapshot(**termination):
    return {"phase": "Running", "containerStatuses": [
        {"name": "check", "state": {"terminated": termination}},
    ]}


class ReferenceReadinessTests(unittest.TestCase):
    def test_only_purge_deletes_claims(self):
        for args in ([], ["--purge"]):
            with patch("sys.argv", ["deploy", "down", "--kubeconfig", "config", *args]), \
                    patch.object(deploy.subprocess, "run") as run:
                self.assertEqual(deploy.main(), 0)
                command = run.call_args.args[0]
                resources = command[command.index("delete") + 1].split(",")
                self.assertEqual("pvc" in resources, bool(args))
                self.assertIn("--ignore-not-found", command)

    def test_completed_check_before_pod_phase_transition(self):
        events = []
        statuses = iter([{"phase": "Pending"}, snapshot(exitCode=0, reason="Completed")])

        def kubectl(action, resource, *args, **kwargs):
            events.append((action, resource))
            if resource == "service":
                return json.dumps({"spec": {"ports": [{"nodePort": 30080}]}})
            if action == "get":
                self.assertIn("json", args)
                return json.dumps({"status": next(statuses)})

        control = {"metadata": {"labels": {deploy.COMPONENT: "control"}},
                   "status": {"hostIP": "192.0.2.1"},
                   "spec": {"volumes": [{"name": "app"}], "containers": [
                       {"image": "runtime", "volumeMounts": [{"name": "app", "mountPath": "/app"}]}]}}
        with patch.object(deploy.time, "sleep"):
            self.assertTrue(deploy.nodeports_ready(kubectl, [control], deploy.time.monotonic() + 30))
        self.assertEqual(events.count(("get", "pod")), 2)
        self.assertEqual(events[-1], ("delete", "pod"))

    def test_failed_or_interrupted_check_is_never_ready(self):
        for row in (snapshot(exitCode=1, reason="Error"), snapshot(exitCode=0, reason="Error"),
                    snapshot(exitCode=0, reason="Completed", signal=9),
                    snapshot(exitCode=0, reason="Completed") | {"phase": "Failed"}):
            with self.subTest(row=row):
                self.assertIs(deploy.nodeport_result(row), False)

    def test_only_the_current_check_can_finish_a_running_probe(self):
        other = snapshot(exitCode=0, reason="Completed")
        other["containerStatuses"][0]["name"] = "other"
        self.assertIsNone(deploy.nodeport_result(other))
        current = snapshot(exitCode=0, reason="Completed")
        container = current["containerStatuses"][0]
        container["lastState"], container["state"] = container["state"], {"running": {}}
        self.assertIsNone(deploy.nodeport_result(current))
        self.assertIs(deploy.nodeport_result({"phase": "Succeeded"}), True)
        self.assertIs(deploy.nodeport_result({"phase": "Failed"}), False)
