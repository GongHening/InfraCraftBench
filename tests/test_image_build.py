"""Verify the build boundary and per-run staging in temporary directories."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from infracraftbench.runner.resources import runtime_for

ROOT = Path(__file__).resolve().parents[1]
RUNNER = Path("src/infracraftbench/runner")


class ImageBuildTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "checkout"
        self.tests = self.source / "tasks/x3/tests"
        self.stage = self.source / RUNNER / "stage.sh"
        for directory in (self.tests, self.stage.parent, self.source / "images",
                          self.source / "assets", self.source / "infrastructure/cbtools"):
            directory.mkdir(parents=True)
        shutil.copy(ROOT / RUNNER / "stage.sh", self.stage)
        shutil.copy(ROOT / RUNNER / "sources.py", self.stage.parent)
        for name in ("LICENSE", "images/catalog.toml", "assets/catalog.toml", "infrastructure/cbtools/helper.py"):
            (self.source / name).write_text("input")
        (self.tests / "profile.json").write_text(json.dumps({"inputs": ["infrastructure/cbtools"]}))

    def export(self, name, task="X3", *, check=True):
        return subprocess.run([self.stage, self.root / name, task], check=check, text=True, capture_output=True)

    def test_each_run_sees_current_code_without_local_secrets(self):
        for name in ("example.env", ".env", "secret.pem", "secret.key", "old.pyc"):
            (self.tests / name).write_text("private")
        for version in ("initial", "edited"):
            (self.tests / "other.py").write_text(version)
            self.export(version)
            work = self.root / version
            tests = work / "tasks/x3/tests"
            self.assertEqual({p.name for p in tests.iterdir()}, {"other.py", "profile.json"})
            self.assertEqual((tests / "other.py").read_text(), version)
            self.assertTrue((work / "infrastructure/cbtools/helper.py").exists())
            self.assertTrue((work / "assets/catalog.toml").exists())
        self.assertEqual((self.root / "initial/tasks/x3/tests/other.py").read_text(), "initial")

    def test_no_other_task_even_if_declared(self):
        other = self.source / "tasks/other/tests"
        other.mkdir(parents=True)
        (other / "library.py").touch()
        (other / "private.py").touch()
        (self.tests / "profile.json").write_text(json.dumps({"inputs": ["tasks/other/tests/library.py"]}))
        self.assertNotEqual(self.export("with-library", check=False).returncode, 0)

    def test_no_implicit_infrastructure(self):
        (self.tests / "profile.json").write_text("{}")
        self.export("standalone")
        self.assertFalse((self.root / "standalone/infrastructure").exists())

    def test_no_symlink_or_path_escape(self):
        (self.tests / "external").symlink_to(self.source / "LICENSE")
        self.assertNotEqual(self.export("symlink", check=False).returncode, 0)
        (self.tests / "external").unlink()
        (self.tests / "profile.json").write_text(json.dumps({"inputs": ["tasks/../LICENSE"]}))
        self.assertNotEqual(self.export("escape", check=False).returncode, 0)

    def test_grader_build_context_has_no_tasks_or_python(self):
        engine = self.root / "docker"
        engine.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
        engine.chmod(0o755)
        result = subprocess.run([ROOT / "images/build.sh", "grader"], text=True, capture_output=True,
                                check=True, env=dict(os.environ, CB_DOCKER=str(engine)))
        command = result.stdout.splitlines()
        self.assertIn("infracraftbench-grader:local", command)
        self.assertEqual(command[-1], str(ROOT / "images/grader"))
        self.assertNotIn("TASK=", result.stdout)

    def test_paired_package_matches_the_build_and_staged_sources(self):
        engine = self.root / "docker"
        engine.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
        engine.chmod(0o755)
        result = subprocess.run([ROOT / "images/build.sh", "loadgen"], text=True, capture_output=True,
                                check=True, env=dict(os.environ, CB_DOCKER=str(engine)))
        command = result.stdout.splitlines()
        for task in ("F1-D2", "F1-D3", "F1-D4"):
            with self.subTest(task=task):
                ref, recipe, context = runtime_for(ROOT, task)["local_assets"]["idload"]
                self.assertEqual(command[command.index("--tag") + 1], ref)
                self.assertEqual(command[command.index("--file") + 1], str(recipe))
                self.assertEqual(command[-1], str(context))
                dest = self.root / task
                subprocess.run([ROOT / RUNNER / "stage.sh", dest, task], capture_output=True, check=True)
                for name in ("go.mod", "go.sum", "loadgen/Dockerfile", "loadgen/Dockerfile.dockerignore",
                             "loadgen/install-paired-idload", "loadgen/idload/main.go", "loadgen/idcheck/main.go",
                             "fault-injection/idfs/main.go", "internal/kvp/kvp.go", "internal/workload/workload.go"):
                    self.assertEqual((dest / "infrastructure" / name).read_bytes(), (context / name).read_bytes())

    def test_paired_tool_selection_and_incomplete_package(self):
        kit, paired = self.root / "kit", self.root / "paired"
        kit.mkdir()
        paired.mkdir()
        for source in (kit, paired):
            for name in ("idnode", "idfs", "idload", "idcheck"):
                (source / name).write_text(f"{source.name}/{name}")
                (source / name).chmod(0o755)
        installer = ROOT / "infrastructure/loadgen/install-paired-idload"
        env = dict(os.environ, CB_IDLOAD_DIR=str(paired))
        for volume, options in ((kit, []), (paired, ["--paired-idfs"])):
            target = self.root / ("with-" + volume.name)
            subprocess.run([installer, kit, target, *options], check=True, env=env)
            for tool, source in (("idnode", kit), ("idfs", volume), ("idload", paired), ("idcheck", paired)):
                self.assertEqual((target / tool).read_bytes(), (source / tool).read_bytes())
                self.assertTrue(os.access(target / tool, os.X_OK))
        (paired / "idcheck").unlink()
        target = self.root / "incomplete"
        self.assertNotEqual(subprocess.run([installer, kit, target], env=env).returncode, 0)
        self.assertFalse(target.exists())
