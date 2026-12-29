"""Test worktree exports without a Docker daemon."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


class ImageBuildTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        image = self.root / "tools/image"
        image.mkdir(parents=True)
        self.build = image / "build"
        shutil.copy(Path(__file__).resolve().parents[1] / "image/build", self.build)
        stage = image / "stage-inputs"
        stage.write_text('#!/bin/sh\ntest -d "$1/tasks"\n')
        stage.chmod(0o755)
        (self.root / "grader/scoring").mkdir(parents=True)
        self.tests = self.root / "tasks/x3/tests"
        self.tests.mkdir(parents=True)
        (self.tests.parent / "task.toml").write_text('[verifier]\nprofile = "example"\n')
        (self.tests / "profile.json").write_text("{}")
        (self.tests / "run").touch(mode=0o755)
        (self.tests / "old.py").touch()
        (self.root / ".gitignore").write_text("ignored.py\n")
        for args in (("init", "-q"), ("add", ".")):
            subprocess.run(["git", *args], cwd=self.root, check=True)
        self.engine = self.root / "engine"
        self.engine.write_text('#!/bin/bash\nset -eu\necho "$*"\ncd "${!#}/repo"\nfind . -type f\n')
        self.engine.chmod(0o755)

    def invoke(self, *args):
        return subprocess.run([self.build, *args], cwd=self.root, capture_output=True, text=True,
                              env=dict(os.environ, CB_DOCKER=str(self.engine), CB_GRADER_BASE="local"))

    def test_scoped_export_and_fingerprint(self):
        (self.tests / "old.py").unlink()
        for name in ("probe.py", "helper.h", "bench.env", ".env", "ignored.py", "local.json"):
            (self.tests / name).touch()
        (self.root / "bench.env").touch()
        (self.root / "grader/secret.py").touch()
        self.assertEqual(self.invoke("X3").returncode, 2)

        def fingerprint():
            result = self.invoke("--worktree", "X3")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("PROFILE=example", result.stdout)
            self.assertIn("tasks/x3/tests/probe.py", result.stdout)
            self.assertIn("tasks/x3/tests/helper.h", result.stdout)
            self.assertNotRegex(result.stdout, r"old.py|ignored.py|\.env|secret.py|local.json|\.git/")
            return re.search(r"COMMIT=worktree-([a-f0-9]{64})", result.stdout)[1]

        first = fingerprint()
        (self.tests / "ignored.py").write_text("ignored")
        self.assertEqual(first, fingerprint())
        (self.tests / "probe.py").write_text("changed")
        self.assertNotEqual(first, fingerprint())

    def test_untracked_build_inputs(self):
        patches = self.root / "tools/image/patches"
        patches.mkdir()
        modules = ("__init__.py", "checks.py", "comparison.py", "rubric.py", "verified_failure.py")
        for name in (*modules, "ranking.py", "replay.py"):
            (self.root / "grader/scoring" / name).touch()
        (self.tests / "rubric.json").touch()
        for name in ("f1-d4", "f3-d2", "supervisor", "paired-supervisor", "paired-f1-deep", "paired-idload", "paired-f1-common", "paired-f2", "paired-inference", "unrelated"):
            (patches / (name + ".patch")).touch()
        result = self.invoke("--worktree", "X3")
        self.assertEqual(result.returncode, 0, result.stderr)
        for name in modules:
            self.assertIn(f"./grader/scoring/{name}", result.stdout.splitlines())
        self.assertIn("./tasks/x3/tests/rubric.json", result.stdout.splitlines())
        for name in ("f1-d4", "f3-d2", "supervisor", "paired-supervisor", "paired-f1-deep", "paired-idload", "paired-f1-common", "paired-f2", "paired-inference"):
            self.assertIn(f"./tools/image/patches/{name}.patch", result.stdout.splitlines())
        self.assertNotRegex(result.stdout, r"ranking.py|replay.py|unrelated.patch")

    def test_s11_schedule_is_scoped_to_s11(self):
        home = self.root / "tasks/s11"
        shutil.copytree(self.tests.parent, home)
        subprocess.run(["git", "add", "tasks/s11"], cwd=self.root, check=True)
        oracle = home / "tests/grading/oracle"
        oracle.mkdir(parents=True)
        for name in ("fast.py", "fast-plans.json", "run-log.json"):
            (oracle / name).touch()
        result = self.invoke("--worktree", "S11")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("./tasks/s11/tests/grading/oracle/fast-plans.json", result.stdout.splitlines())
        self.assertIn("./tasks/s11/tests/grading/oracle/fast.py", result.stdout.splitlines())
        self.assertNotIn("run-log.json", result.stdout)
        other = self.invoke("--worktree", "X3")
        self.assertEqual(other.returncode, 0, other.stderr)
        self.assertNotIn("tasks/s11/", other.stdout)

    def test_declared_dependencies_only(self):
        names = ["LICENSE", "tasks/f1-d2/tests/run", "tasks/f3-d3/tests/grading/replay.py"]
        for name in names + ["tasks/f1-d2/tests/unrelated.py"]:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        subprocess.run(["git", "add", "LICENSE", "tasks"], cwd=self.root, check=True)
        (self.tests / "profile.json").write_text(json.dumps({"inputs": names + ["shared/cbtools"]}))
        result = self.invoke("--worktree", "X3")
        self.assertEqual(result.returncode, 0, result.stderr)
        for name in names:
            self.assertIn("./" + name, result.stdout.splitlines())
        self.assertNotIn("unrelated.py", result.stdout)
        (self.root / names[1]).unlink()
        self.assertIn("missing tracked profile input", self.invoke("--worktree", "X3").stderr)

    def test_no_symlink_or_path_escape(self):
        (self.tests / "secret.py").symlink_to(self.engine)
        self.assertIn("symlink", self.invoke("--worktree", "x3").stderr)
        self.assertEqual(self.invoke("--worktree", "../grader").returncode, 2)
