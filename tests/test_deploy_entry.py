"""Exercise the command run inside a deployer without a container engine."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from cbtools.runtime.containers import ContainerCluster


class DeployerEntryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.entry = self.root / "deploy.sh"
        self.home = self.root / "new home"
        self.cluster = object.__new__(ContainerCluster)
        self.cluster.deployer_name = "deployer-test"

    def run_entry(self, *args):
        with patch("cbtools.runtime.containers.subprocess.run") as engine:
            self.cluster.deployer(list(args), timeout=10)
        command = engine.call_args.args[0]
        inside = command[command.index(self.cluster.deployer_name) + 1:]
        return subprocess.run(inside, cwd=self.root, env=dict(os.environ, HOME=str(self.home)),
                              capture_output=True, text=True, timeout=10)

    def test_executable_uses_its_interpreter_and_receives_arguments_unchanged(self):
        self.entry.write_text("#!/usr/bin/env python3\nimport json, sys\n"
                              "print(json.dumps(sys.argv[1:]))\nsys.exit(7)\n")
        self.entry.chmod(0o755)
        for verb in ("up", "status", "down"):
            with self.subTest(verb=verb):
                args = [verb, "path with spaces", "", "*.json"]
                result = self.run_entry(*args)
                self.assertEqual(result.returncode, 7, result.stderr)
                self.assertEqual(json.loads(result.stdout), args)
                self.assertTrue(self.home.is_dir())

    def test_shell_entry_without_executable_bit(self):
        self.entry.write_text('[[ -d "$HOME" ]] && printf "%s\\n" "$@"\n')
        self.entry.chmod(0o644)
        result = self.run_entry("up", "input file")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), ["up", "input file"])
