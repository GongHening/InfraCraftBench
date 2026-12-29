"""Offline tests of the trusted crash observer's container exit witness."""
import errno
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

with patch.dict(os.environ, {"CB_SINGLE_HOST_RUN": "s9-offline"}):
    import roles


class VerifyExitTest(unittest.TestCase):
    def setUp(self):
        self.roles = roles.RoleSet(None, Path("crash-91019"), SimpleNamespace(now=lambda: 12.5), None)
        self.roles.containers["n12"] = "owned-container"
        self.roles.addresses["n12"] = "198.18.0.210"

    def test_sigkill_with_unreachable_port_records_the_exit(self):
        for error in (TimeoutError(), ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
                      OSError(errno.EHOSTUNREACH, "host unreachable"),
                      OSError(errno.ENETUNREACH, "network unreachable")):
            with self.subTest(error=error), patch.object(roles, "docker", return_value="137") as docker, \
                    patch.object(roles.socket, "create_connection", side_effect=error) as connect:
                self.roles.verify_exit("n12", 300, 11.0, [300, 301])
                docker.assert_called_once_with("wait", "owned-container")
                connect.assert_called_once_with(("198.18.0.210", 7000), timeout=.4)
                self.assertEqual(self.roles.events.pop(), {
                    "t": 12.5, "node": "n12", "action": "SIGKILL", "pid": 300,
                    "status": 0, "exit_code": 137, "signal_t": 11.0, "members": [300, 301],
                })

    def test_non_sigkill_exit_is_rejected(self):
        with patch.object(roles, "docker", return_value="143"), \
                patch.object(roles.socket, "create_connection") as connect:
            with self.assertRaisesRegex(RuntimeError, "expected 137"):
                self.roles.verify_exit("n12", 300, 11.0)
            connect.assert_not_called()
        self.assertEqual(self.roles.events, [])

    def test_reachable_port_is_rejected_without_waiting_for_http(self):
        with patch.object(roles, "docker", return_value="137"), \
                patch.object(roles.socket, "create_connection"):
            with self.assertRaisesRegex(RuntimeError, "health port is still reachable"):
                self.roles.verify_exit("n12", 300, 11.0)
        self.assertEqual(self.roles.events, [])

    def test_probe_infrastructure_error_is_not_an_exit_witness(self):
        with patch.object(roles, "docker", return_value="137"), \
                patch.object(roles.socket, "create_connection", side_effect=PermissionError(errno.EACCES, "denied")):
            with self.assertRaises(PermissionError):
                self.roles.verify_exit("n12", 300, 11.0)
        self.assertEqual(self.roles.events, [])
