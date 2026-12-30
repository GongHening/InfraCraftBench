"""Exercise grade's image selection with a temporary checkout and a fake engine."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
RUNNER = Path("src/infracraftbench/runner")
IMAGE_ID = "sha256:" + "a" * 64
DEFAULT = "infracraftbench-grader:local"
ENGINE = r"""#!/usr/bin/env bash
set -eu
echo "$*" >> "$CALLS"
case "$1" in
    version) echo 28 ;;
    info) echo /nonexistent ;;
    image)
        [[ $2 == inspect && $3 == --format && $4 == '{{.Id}}' ]]
        if [[ $FAIL == inspect ]]; then exit 1; fi
        if [[ $5 == missing:* || $FAIL == missing || $FAIL == pull ]]; then
            [[ -e $CALLS.ready ]] || exit 1
        fi
        echo "$ID" ;;
    pull) [[ $FAIL != pull ]] && touch "$CALLS.ready" ;;
    build) touch "$CALLS.ready" ;;
    run) [[ $2 == --pull=never ]] ;;
    *) exit 1 ;;
esac
"""


class GraderImageTests(unittest.TestCase):
    def setUp(self):
        area = tempfile.TemporaryDirectory()
        self.addCleanup(area.cleanup)
        self.root = Path(area.name)
        self.calls = self.root / "calls"
        self.omit = ()
        (self.root / RUNNER).mkdir(parents=True)
        shutil.copy(ROOT / RUNNER / "grade.sh", self.root / RUNNER)
        shutil.copy(ROOT / RUNNER / "sources.py", self.root / RUNNER)
        (self.root / "images").mkdir()
        shutil.copy(ROOT / "images/build.sh", self.root / "images")
        engine = self.root / "docker"
        engine.write_text(ENGINE)
        engine.chmod(0o755)

    def grade(self, task, *args, fail="", toml=None):
        tests = self.root / "tasks" / task.lower() / "tests"
        tests.mkdir(parents=True, exist_ok=True)
        source = ROOT / "tasks" / task.lower() / "tests"
        if toml is None:
            toml = (source.parent / "task.toml").read_text()
        (tests.parent / "task.toml").write_text(toml)
        matrix = source / "grading/matrix_config.py"
        if matrix.is_file():
            (tests / "grading").mkdir(exist_ok=True)
            shutil.copy(matrix, tests / "grading")
        for name in ("performance.json", "rubric.json", "profile.json"):
            if name not in self.omit and (source / name).exists():
                shutil.copy(source / name, tests)
        command = ["bash", str(self.root / RUNNER / "grade.sh"), "--task", task]
        (self.root / "calls.ready").unlink(missing_ok=True)
        env = dict(PATH=str(self.root) + os.pathsep + os.environ["PATH"], CB_DOCKER="docker",
                   CALLS=str(self.calls), ID=IMAGE_ID, FAIL=fail, CB_API_KEY="secret-not-for-graders")
        self.calls.write_text("")
        result = subprocess.run([*command, "--pull-only", *args], env=env, capture_output=True, text=True,
                                stdin=subprocess.DEVNULL, timeout=10)
        self.log = self.calls.read_text()
        return result

    def test_all_tasks_use_one_environment_and_mount_current_code(self):
        for meta in sorted((ROOT / "tasks").glob("*/task.toml")):
            task = meta.parent.name.upper()
            with self.subTest(task=task):
                self.assertTrue((meta.parent / "tests/test.sh").is_file())
                result = self.grade(task)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("image inspect --format {{.Id}} " + DEFAULT + "\n", self.log)
                self.assertIn(f"{IMAGE_ID} --task {task} --pull-only", self.log)
                self.assertNotIn("build ", self.log)
                self.assertNotIn("pull ", self.log)

                self.assertNotIn("secret-not-for-graders", self.log)
                self.assertNotIn(f"source={self.root}/tasks,", self.log)
                self.assertEqual(self.log.count(f"source={self.root}/tasks/"), 1)
                inputs = json.loads((meta.parent / "tests/profile.json").read_bytes()).get("inputs", [])
                selected = [i for i in inputs if i.startswith("infrastructure/")]
                for name in (f"tasks/{task.lower()}", "src/infracraftbench", "assets/catalog.toml",
                             "images/catalog.toml", *selected):
                    self.assertIn(f"source={self.root}/{name},target=/opt/infracraftbench/source/{name},readonly", self.log)
                self.assertIn("--entrypoint /opt/infracraftbench/source/src/infracraftbench/runner/entrypoint.sh", self.log)

    def test_empty_cache_builds_the_common_grader_once(self):
        result = self.grade("F1-D2", fail="missing")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.log.count("\nbuild "), 1)
        self.assertIn(f"--tag {DEFAULT}", self.log)
        self.assertNotIn("TASK=", self.log)
        self.assertNotIn("\npull ", self.log)

    def test_custom_image_needs_no_per_task_label(self):
        result = self.grade("F1-D2", "--image", "missing:custom")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("pull missing:custom\n", self.log)
        self.assertNotIn(DEFAULT, self.log)
        self.assertNotIn("Config.Labels", self.log)

    def test_full_passes_through_without_building_an_image(self):
        result = self.grade("X3", "--full")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--task X3 --pull-only --full", self.log)
        self.assertNotIn("build ", self.log)

    def test_full_only_applies_to_x3(self):
        result = self.grade("S14", "--full")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.log, "")

    def test_unlisted_task_cannot_run_historical_image(self):
        result = self.grade("F1-D20", toml='')
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("missing or empty rubric", result.stderr)
        self.assertEqual(self.log, "")

    def test_failed_pull_or_inspection_never_starts_a_run(self):
        for failure in ("pull", "inspect"):
            with self.subTest(failure=failure):
                result = self.grade("S14", "--image", "custom", fail=failure)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertNotIn("\nrun ", self.log)

    def test_missing_rubric_cannot_fall_back_to_historical_image(self):
        self.omit = ("rubric.json",)
        result = self.grade("F1-D2")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.log, "")

    def test_invalid_id_fails_before_engine_access(self):
        result = self.grade("BAD.ID", "--image", "custom", toml="")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.log, "")
