"""Cross-check published task materials with the inputs used by the single-host grader."""
import csv
import hashlib
import json
import re
import sys
import unittest

from supervisor import single_host
from supervisor.config import checkout_root

ROOT = checkout_root()
TASKS = ROOT / "tasks"


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class MaterialTests(unittest.TestCase):
    def test_adapter_source_digests(self):
        for lock in TASKS.glob("*/tests/*/evaluator-lock.json"):
            for name, expected in json.loads(lock.read_bytes())["files"].items():
                source = lock.parent / name
                # S2's execute stages this protocol next to its grading sources.
                if source == TASKS / "s2/tests/grading/oracle/simaccel_admin.proto":
                    source = ROOT / "shared/simaccel/interfaces/simaccel_admin.proto"
                with self.subTest(lock=lock, name=name):
                    self.assertEqual(sha256(source), expected)

    def test_release_and_declared_inputs(self):
        for task in sorted(TASKS.glob("*/task.toml")):
            home = task.parent
            with self.subTest(task=home.name):
                tests = home / "tests"
                profile = single_host._profile(tests, home.name.upper())
                release = json.loads((tests / "release.json").read_bytes())
                self.assertEqual(release["repository"], "docker.io/congraaa/infracraftbench")
                self.assertEqual(sha256(tests / "profile.json"), release["profile_sha256"])
                single_host._inputs(ROOT, home, profile, None)
                self.assertIn("INFRACRAFTBENCH-CANARY", (home / "instruction.md").read_text())
                self.assertFalse((home / "environment/app/instruction.md").exists())

    @unittest.skipUnless(sys.version_info >= (3, 11), "tomllib requires Python 3.11")
    def test_task_table(self):
        import tomllib

        readme = (ROOT / "README.md").read_text()
        rows = re.findall(r"^\| \[([A-Z0-9-]+)\]\(tasks/([^/]+)/\) \| (.*)$", readme, re.M)
        tasks = {p.parent.name for p in TASKS.glob("*/task.toml")}
        self.assertCountEqual([directory for _, directory, _ in rows], tasks)
        for task, directory, row in rows:
            with self.subTest(task=task):
                home = TASKS / directory
                meta = tomllib.loads((home / "task.toml").read_text())
                profile = json.loads((home / "tests/profile.json").read_bytes())
                self.assertEqual(task, meta["metadata"]["id"])
                self.assertEqual(meta["verifier"]["profile"], profile["profile"])
                self.assertIn(f"`{profile['profile']}`", row)
                if "image" in meta.get("grader", {}):
                    image = meta["grader"]["image"]
                    self.assertRegex(image, r"^docker\.io/congraaa/infracraftbench@sha256:[a-f0-9]{64}$")
                    self.assertIn(f"`grader-{directory}-{image.split(':')[-1][:8]}`", row)
                hours = meta["agent"]["timeout_sec"] / 3600
                self.assertIn(f"| {hours:g} 小时 |", row)

    def test_rubric_covers_every_task(self):
        with (ROOT / "grader/rubric-v1.csv").open(encoding="utf-8-sig", newline="") as source:
            rows = csv.reader(source)
            next(rows)
            tasks = {row[0] for row in rows}
        self.assertEqual(tasks, {p.parent.name.upper() for p in TASKS.glob("*/task.toml")})

    def test_documented_plan_sizes(self):
        rows = (ROOT / "docs/scoring.md").read_text().splitlines()
        for home in sorted(TASKS.glob("*/tests")):
            task = home.parent.name.upper()
            with self.subTest(task=task):
                profile = json.loads((home / "profile.json").read_bytes())
                policy = home / "performance.json"
                metrics = json.loads(policy.read_bytes()) if policy.is_file() else {}
                gates = sum(check["gate"] for check in profile["checks"])
                expected = [len(profile["coverage"]["case_ids"]), gates,
                            len(profile["checks"]) - gates, len({r["check"] for r in metrics.values()})]
                prefix = f"| [{task}](../tasks/{task.lower()}/tests/profile.json) | "
                matches = [line for line in rows if line.startswith(prefix)]
                self.assertEqual(len(matches), 1)
                self.assertEqual(list(map(int, matches[0].split("|")[3:7])), expected)

    def test_immutable_files_and_evaluator_copies(self):
        for lock in TASKS.glob("*/environment/app/task/immutable.json"):
            app = lock.parent.parent
            for name, expected in json.loads(lock.read_bytes())["files"].items():
                with self.subTest(file=app / name):
                    self.assertEqual(sha256(app / name), expected)
        for copy in TASKS.glob("*/tests/*/contracts/task/**/*"):
            if copy.is_file():
                task, _, _, _, *path = copy.relative_to(TASKS).parts
                with self.subTest(copy=copy):
                    self.assertEqual(sha256(copy), sha256((TASKS / task / "environment/app").joinpath(*path)))

        # Files the evaluator consumes under other names or outside contracts/.
        for task, source, copy in (
            ("s11", "task/faults/plans.json", "tests/grading/oracle/plans.json"),
            ("s12", "task/workload/metadata.json", "tests/grading/oracle/metadata.json"),
            ("x2", "task/workload/generate.py", "tests/grading/oracle/workload.py"),
            ("x2", "platform/Dockerfile", "solution/app/platform/Dockerfile"),
            ("x5", "task/workload/generate.py", "tests/native/workload_gen.py"),
        ):
            with self.subTest(task=task, source=source):
                home = TASKS / task
                self.assertEqual(sha256(home / "environment/app" / source), sha256(home / copy))

    def test_f2_limits(self):
        for home in sorted(TASKS.glob("f2-d*")):
            with self.subTest(task=home.name):
                params = json.loads((home / "tests/package/tests/params.json").read_bytes())
                limits = params["params"]["limits"]
                reference = json.loads((home / "solution/app/params.json").read_bytes())
                self.assertEqual(reference["task"], home.name.upper())
                self.assertEqual(reference["limits"], limits)
                limit, burst = limits["max_in_flight"], limits["overload_burst"]
                docs = home / "environment/task"
                spec = (docs / "spec.md").read_text()
                self.assertIn(f"The in-flight limit of this variant is {limit} ", spec)
                self.assertRegex(spec, rf"(?m)^- Overload: .*\b{burst}\b")
                for path in (docs / "reqs.yaml", home / "tests/package/hidden/reqs.sentences.yaml",
                             home / "tests/package/hidden/requirements.yaml"):
                    text = " ".join(path.read_text().split())
                    values = re.findall(r"fewer than (\d+) (?:chat completion )?requests are in flight", text)
                    self.assertEqual(set(values), {str(limit)}, path)
