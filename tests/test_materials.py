"""Cross-check published task materials with the inputs used by the single-host grader."""
import hashlib
import json
import re
import sys
import unittest

from infracraftbench.runner import single_host
from infracraftbench.runner.resources import read_toml, runtime_for
from infracraftbench.paths import checkout_root

ROOT = checkout_root()
TASKS = ROOT / "tasks"


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class MaterialTests(unittest.TestCase):
    def test_runtime_and_declared_inputs(self):
        for task in sorted(TASKS.glob("*/task.toml")):
            home = task.parent
            with self.subTest(task=home.name):
                tests = home / "tests"
                profile = single_host._profile(tests, home.name.upper())
                runtime = runtime_for(ROOT, home.name)
                self.assertTrue(any(runtime.get(key) for key in ("tags", "image_environment", "assets", "archives")))
                inputs = single_host._inputs(ROOT, home, profile, None)
                self.assertIn(ROOT / "images/catalog.toml", inputs)
                self.assertIn(ROOT / "assets/catalog.toml", inputs)
                for name in profile.get("inputs", []):
                    self.assertNotEqual(name.split("/", 1)[0], "tasks")
                    self.assertIn(ROOT / name, inputs)
                self.assertIn("INFRACRAFTBENCH-CANARY", (home / "instruction.md").read_text())
                self.assertFalse((home / "environment/app/instruction.md").exists())
                self.assertTrue((home / "environment/Dockerfile").is_file())
                self.assertTrue((home / "solution/solve.sh").is_file())
                self.assertNotIn("grader", read_toml(task))
                self.assertNotIn("icb grade", (tests / "test.sh").read_text())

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

    def test_rubric_covers_every_task(self):
        tasks = {p.parent for p in TASKS.glob("*/task.toml")}
        self.assertEqual({p.parents[1] for p in TASKS.glob("*/tests/rubric.json")}, tasks)
        self.assertEqual(json.loads((ROOT / "src/infracraftbench/reporting/ranking.json").read_bytes()).keys(), {p.name.upper() for p in tasks})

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
                self.assertEqual(list(map(int, matches[0].split("|")[2:6])), expected)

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
                    original = (TASKS / task / "environment/app").joinpath(*path)
                    self.assertEqual(copy.read_bytes(), original.read_bytes())

        # Files the evaluator consumes under other names or outside contracts/.
        for task, source, copy in (
            ("s2", "task/faults/plans.json", "tests/grading/oracle/plans.json"),
            ("s2", "task/requirements.json", "tests/grading/oracle/requirements.json"),
            ("s2", "task/workload/metadata.json", "tests/grading/oracle/metadata.json"),
            ("s11", "task/faults/plans.json", "tests/grading/oracle/plans.json"),
            ("s12", "task/workload/metadata.json", "tests/grading/oracle/metadata.json"),
            ("x2", "task/workload/generate.py", "tests/grading/oracle/workload.py"),
            ("x2", "platform/Dockerfile", "solution/app/platform/Dockerfile"),
            ("x3", "task/workload/gen_jobs.py", "tests/grading/contracts/gen_jobs.py"),
            ("x3", "task/requirements.json", "tests/grading/requirements.json"),
            ("x5", "task/workload/generate.py", "tests/native/workload_gen.py"),
            ("x5", "task/requirements.json", "tests/native/requirements.json"),
        ):
            with self.subTest(task=task, source=source):
                home = TASKS / task
                self.assertEqual((home / "environment/app" / source).read_bytes(), (home / copy).read_bytes())

    def test_x5_device_contract(self):
        published = TASKS / "x5/environment/app/task/interfaces/simaccel-replay.md"
        interface = ROOT / "infrastructure/simaccel/docs/simaccel-replay.md"
        self.assertEqual(published.read_bytes(), interface.read_bytes())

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
