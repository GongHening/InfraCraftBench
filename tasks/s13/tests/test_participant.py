"""Verify the process server interpreter without starting Docker."""
import json
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

TESTS = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS.parents[2] / "src/infracraftbench/runner"))
import cb_sandbox


class ParticipantTests(unittest.TestCase):
    def test_s13_selects_system_python_only_for_the_process_server(self):
        driver = runpy.run_path(str(TESTS / "driver.py"))
        docker = SimpleNamespace(argv=["docker"], image="s13-runtime", label="run=s13", app=Path("/app-source"))
        name, role = "s13-participant", "edge"
        limits = ["--cpus", "4"]
        inspected = json.dumps([{"Mounts": [
            {"Destination": cb_sandbox.CONTROL, "Name": "process-volume", "Type": "volume"},
        ]}]).encode()
        inspect_result = SimpleNamespace(stdout=inspected, returncode=0)
        with patch.object(cb_sandbox.subprocess, "run", return_value=inspect_result) as run:
            with cb_sandbox.participant(docker.argv, docker.image, docker.label, role, name=name, loopback=False,
                                        options=[*driver["PRIVATE_RUNTIME_MASK"], "-v", "/app-source:/app:ro", *limits]) as default_flags:
                pass
            with driver["companion"](docker, role, name, options=limits) as s13_flags:
                pass

        commands = [call.args[0] for call in run.call_args_list]
        default_command, s13_command = [command for command in commands if command[1] == "run"]
        entrypoint = default_command.index("--entrypoint") + 1
        self.assertEqual(default_command[entrypoint:], ["python3", docker.image, "-I", "-B", cb_sandbox.SCRIPT])
        self.assertEqual(s13_command[entrypoint], "/usr/bin/python3")
        self.assertEqual(default_command[:entrypoint], s13_command[:entrypoint])
        self.assertEqual(default_command[entrypoint + 1:], s13_command[entrypoint + 1:])
        self.assertEqual(default_flags, s13_flags)
