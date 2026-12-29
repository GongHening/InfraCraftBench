"""Exercise grade's image selection with a temporary checkout and a fake engine."""
import os
from pathlib import Path
import tomllib
import shutil
import subprocess
import tempfile
import unittest


GRADER = Path(__file__).resolve().parents[2] / "grader"
IMAGE_ID = "sha256:" + "a" * 64
DERIVED_ID = "sha256:" + "c" * 64
PIN = "docker.io/congraaa/infracraftbench@sha256:" + "b" * 64
ENGINE = r"""#!/usr/bin/env bash
set -eu
echo "$*" >> "$CALLS"
case "$1" in
    version) echo 28 ;;
    info) echo /nonexistent ;;
    image)
        case "$2" in
            tag) [[ $3 == "$ID" && $4 == localhost/infracraftbench-grader:x3-full-base-* ]]; exit ;;
            rm) [[ $3 == localhost/infracraftbench-grader:x3-full-base-* ]]; exit ;;
            inspect) ;;
            *) exit 1 ;;
        esac
        if [[ $3 != --format ]]; then
            [[ $3 != missing:* && $FAIL != missing && $FAIL != pull ]]
            exit
        fi
        [[ $FAIL != inspect ]]
        [[ $4 == *org.infracraftbench.grader.task* && $4 == *org.infracraftbench.grader.rubric* &&
           $4 == *org.infracraftbench.grader.scoring* && $4 == *org.infracraftbench.grader.profile* ]]
        if [[ $5 == "$DERIVED_ID" ]]; then
            ID=$DERIVED_ID
            PROFILE=$DERIVED
        fi
        echo "$ID|$TASK|$RUBRIC|$SCORING|$PROFILE" ;;
    build)  # X3 --full creates a layer on top of the chosen grader.
        [[ $2 == -q && $* == *GRADER=localhost/infracraftbench-grader:x3-full-base-* && $FAIL != build ]]
        recipe=$(cat)
        [[ $recipe == *--install-full* && $recipe == *single-host-v7-full* ]]
        echo "$DERIVED_ID" ;;
    pull) [[ $FAIL != pull ]] ;;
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
        grader = self.root / "grader"
        grader.mkdir()
        shutil.copy(GRADER / "grade", grader)
        engine = self.root / "docker"
        engine.write_text(ENGINE)
        engine.chmod(0o755)

    def grade(self, task, *args, label=None, rubric="binary-v3", scoring="paired-v2", fail="", toml=None,
              profile=None, derived="single-host-v7-full"):
        tests = self.root / "tasks" / task.lower() / "tests"
        tests.mkdir(parents=True, exist_ok=True)
        source = GRADER.parent / "tasks" / task.lower() / "tests"
        if toml is None:
            toml = (source.parent / "task.toml").read_text()
        (tests.parent / "task.toml").write_text(toml)
        if profile is None:
            profile = tomllib.loads(toml).get("verifier", {}).get("profile", "")
        for name in ("performance.json", "rubric.json"):
            if name not in self.omit and (source / name).exists():
                shutil.copy(source / name, tests)
        wrapper = source / "test.sh"
        if wrapper.exists():
            script = shutil.copy(wrapper, tests)
            command = ["bash", script]
        else:
            command = ["bash", str(self.root / "grader/grade"), "--task", task]
        env = dict(PATH=str(self.root) + os.pathsep + os.environ["PATH"], CB_DOCKER="docker",
                   PROFILE=profile, DERIVED=derived, CALLS=str(self.calls), ID=IMAGE_ID, DERIVED_ID=DERIVED_ID,
                   FAIL=fail, TASK=label or task, RUBRIC=rubric, SCORING=scoring)
        self.calls.write_text("")
        result = subprocess.run([*command, "--pull-only", *args], env=env, capture_output=True, text=True,
                                stdin=subprocess.DEVNULL, timeout=10)
        self.log = self.calls.read_text()
        return result

    def test_wrappers_default_to_local_binary_images(self):
        for meta in sorted((GRADER.parent / "tasks").glob("*/task.toml")):
            task = meta.parent.name.upper()
            with self.subTest(task=task):
                self.assertTrue((meta.parent / "tests/test.sh").is_file())
                image = f"infracraftbench-grader:{task.lower()}"
                result = self.grade(task, scoring="" if task.startswith("F3-") else "paired-v2")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"image inspect {image}\n", self.log)
                self.assertIn(f"{IMAGE_ID} --task {task} --pull-only", self.log)
                self.assertNotIn("build ", self.log)
                self.assertNotIn("pull ", self.log)

    def test_missing_local_image_requires_build_and_never_pulls(self):
        toml = f'[verifier]\nprofile = "example"\n[grader]\nimage = "{PIN}"\n'
        for args in ((), ("--image", "infracraftbench-grader:f1-d2")):
            with self.subTest(args=args):
                result = self.grade("F1-D2", *args, toml=toml, fail="missing")
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("infracraftbench-grader:f1-d2 is missing locally", result.stderr)
                self.assertIn("tools/image/build --worktree F1-D2", result.stderr)
                self.assertNotIn(PIN, self.log)
                self.assertNotIn("pull ", self.log)
                self.assertNotIn("\nrun ", self.log)

    def test_explicit_image_requires_task_profile_even_with_legacy_registration(self):
        toml = f'[verifier]\nprofile = "example"\n[grader]\nimage = "{PIN}"\n'
        result = self.grade("F1-D2", "--image", "custom", toml=toml, profile="previous")
        self.assertEqual(result.returncode, 2)
        self.assertIn("does not match F1-D2 profile example", result.stderr)
        self.assertNotIn("\nrun ", self.log)

    def test_local_image_requires_matching_profile_before_full_expansion(self):
        toml = '[verifier]\nprofile = "single-host-v7"\n'
        for args in ((), ("--full",)):
            for profile in ("", "single-host-v6"):
                result = self.grade("X3", "--image", "local", *args, toml=toml, profile=profile)
                self.assertEqual(result.returncode, 2)
                self.assertNotIn("build ", self.log)
                self.assertNotIn("\nrun ", self.log)
        for derived, status in (("single-host-v6-full", 2), ("single-host-v7-full", 0)):
            result = self.grade("X3", "--image", "local", "--full", toml=toml,
                                profile="single-host-v7", derived=derived)
            self.assertEqual(result.returncode, status, result.stderr)
            self.assertIn("GRADER=localhost/infracraftbench-grader:x3-full-base-", self.log)
            self.assertEqual("\nrun " in self.log, status == 0)

    def test_obsolete_or_wrong_task_images_cannot_run(self):
        for task, options in (("F1-D2", {"rubric": ""}), ("F1-D2", {"label": "F1-D3"}),
                              ("X3", {"rubric": "dual-v1"}), ("X3", {"scoring": ""})):
            with self.subTest(task=task, options=options):
                result = self.grade(task, **options)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertNotIn("\nrun ", self.log)

    def test_uncached_override_is_pulled_and_checked(self):
        result = self.grade("F1-D2", "--image", "missing:tag")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("pull missing:tag\n", self.log)
        self.assertNotIn(PIN, self.log)
        self.assertIn(f"{IMAGE_ID} --task F1-D2 --pull-only", self.log)

    def test_x3_full_builds_from_verified_image_and_inspects_the_derived_image(self):
        for args, base in (((), "infracraftbench-grader:x3"), (("--image", "custom"), "custom")):
            with self.subTest(base=base):
                result = self.grade("X3", "--full", *args)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"image inspect {base}\n", self.log)
                tag = next(line.split()[-1] for line in self.log.splitlines() if line.startswith("image tag "))
                self.assertIn(f"image tag {IMAGE_ID} {tag}", self.log)
                self.assertIn(f"build -q --network=none --build-arg GRADER={tag} -", self.log)
                self.assertIn(f"image rm {tag}", self.log)
                self.assertIn(f"image inspect {DERIVED_ID}\n", self.log)
                self.assertIn(f"{DERIVED_ID} --task X3 --pull-only", self.log)

    def test_full_only_applies_to_x3(self):
        result = self.grade("S14", "--full")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.log, "")

    def test_unlisted_task_cannot_run_historical_image(self):
        result = self.grade("F1-D20", toml=f'[grader]\nimage = "{PIN}"\n')
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("missing or empty rubric", result.stderr)
        self.assertEqual(self.log, "")

    def test_failures_do_not_fall_back_to_an_old_image(self):
        cases = (("build", ("X3", "--full")), ("inspect", ("F1-D2",)),
                 ("pull", ("F1-D2", "--image", "missing:tag")))
        for stage, args in cases:
            with self.subTest(stage=stage):
                result = self.grade(*args, fail=stage)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertNotIn("\nrun ", self.log)
                self.assertNotIn(PIN, self.log)
                if stage == "build":
                    self.assertIn("\nimage rm localhost/infracraftbench-grader:x3-full-base-", self.log)

    def test_missing_rubric_cannot_fall_back_to_historical_image(self):
        self.omit = ("rubric.json",)
        result = self.grade("F1-D2")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.log, "")

    def test_invalid_id_fails_before_engine_access(self):
        result = self.grade("BAD.ID", "--image", "custom", toml="")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.log, "")
