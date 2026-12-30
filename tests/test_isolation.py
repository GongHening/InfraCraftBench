"""Offline checks for what enters the agent build context and final image."""
import re
import unittest

from infracraftbench.paths import checkout_root
from infracraftbench.runner.resources import read_toml


ROOT = checkout_root()
TASKS = ROOT / "tasks"
IMAGE = re.compile(r"docker\.io/congraaa/infracraftbench:[\w][\w.-]*")
# Review the files crossing from an asset or runtime image into the agent image.
EXPORTS = {
    **{f"f2-d{level}": {"/infracraftbench-assets/vendor"} for level in (2, 3, 4)},
    "f3-d3": {"/infracraftbench-assets/runtime/venv/", "/infracraftbench-assets/corpus-v1/",
              "/infracraftbench-assets/runtime/runtime-lock.json"},
    "s2": {"/assets/resume-pilot-v2/runtime/shared/"},
    "x2": {"/opt/typescript/"},
    "s11": {"/opt/infracraftbench/lib/", "/opt/infracraftbench/share/"},
    "s12": {"/infracraftbench-assets/runtime/lib/libsimaccel.so",
            "/infracraftbench-assets/runtime/lib/libsimtok.so",
            "/infracraftbench-assets/runtime/share/simtok-v0.merges"},
    "s13": {"/opt/s13/lib/libsimaccel.so", "/opt/s13/lib/libsimtok.so",
            "/opt/s13/simaccel/simtok/vocab/simtok-v0.merges"},
    "s14": {"/opt/infracraftbench/lib/libsimaccel.so", "/opt/infracraftbench/lib/libsimtok.so",
            "/opt/infracraftbench/share/simtok-v0.merges"},
    "s18": {"/opt/infracraftbench/torch-venv/", "/datasets/corpus-v1/", "/opt/osprey/runtime-lock.json"},
}


class AgentIsolationTests(unittest.TestCase):
    def test_public_context(self):
        marker = (TASKS / "f1-d4/tests/canary.hidden.yaml").read_text()
        token = re.search(r'^hidden: "INFRACRAFTBENCH-HIDDEN-CANARY ([^"]+)"', marker, re.M)[1].encode()
        for meta in sorted(TASKS.glob("*/task.toml")):
            home = meta.parent
            with self.subTest(task=home.name):
                context = home / "environment"
                self.assertIn({p.name for p in context.iterdir()}, ({"Dockerfile", "app"}, {"Dockerfile", "task"}))
                for path in (home / "instruction.md", context, *context.rglob("*")):
                    self.assertFalse(path.is_symlink(), path)
                    if path.is_file():
                        self.assertFalse(token in path.read_bytes(), path)

    def test_agent_image_inputs(self):
        # Only explicitly selected files may cross into the public image.
        # Inspect the final stage separately from intermediate asset extraction.
        for meta in sorted(TASKS.glob("*/task.toml")):
            task = meta.parent.name
            with self.subTest(task=task):
                context = meta.parent / "environment"
                recipe = (context / "Dockerfile").read_text().replace("\\\n", " ")
                stages = re.split(r"(?im)^[ \t]*FROM\s+", recipe)[1:]
                self.assertTrue(stages)
                defaults = dict(re.findall(r"^ARG (ICB_[A-Z0-9_]+)=(\S+)", recipe, re.M))
                inputs = {**read_toml(ROOT / "images/catalog.toml")["images"],
                          **read_toml(ROOT / "assets/catalog.toml")["assets"]}
                for stage in stages:
                    name = stage.split()[0]
                    self.assertRegex(name, r"^\$\{ICB_[A-Z0-9_]+\}$")
                    arg = name[2:-1]
                    self.assertIn(arg[4:].lower().replace("_", "-"), inputs)
                    self.assertRegex(defaults[arg], IMAGE)
                donors = {s.split()[2] for s in stages[:-1] if len(s.splitlines()[0].split()) == 3}
                final = stages[-1]
                tree = "app" if (context / "app").is_dir() else "task"
                local, exports = [], []
                for args in re.findall(r"(?im)^[ \t]*COPY\s+(.+)$", final):
                    words = args.split()
                    if words[0].startswith("--from="):
                        source = words[0].split("=", 1)[1]
                        if not IMAGE.fullmatch(source):
                            self.assertIn(source, donors)
                        exports.extend(words[1:-1])
                    else:
                        local.append(words)
                self.assertEqual(local, [[f"{tree}/", f"/{tree}/"]])
                self.assertCountEqual(exports, EXPORTS.get(task, set()))
                if task in {"s12", "s13", "s14", "s18"}:
                    # Inheriting the donor's layers would undo the selective COPY.
                    self.assertNotEqual(stages[0].split()[0], final.split()[0])
                adds = re.findall(r"(?im)^[ \t]*ADD\s+(.+)$", recipe)
                self.assertFalse(adds)
                if task == "x2":
                    package = inputs["x2-simulator-tools"]["paths"]["CB_X2_TYPESCRIPT_TARBALL"]
                    self.assertIn("COPY --from=donor_x2_simulator_tools ", stages[-2])
                    self.assertIn(f"-C /tmp {package} ", stages[-2].replace("\n", " "))
                    self.assertNotIn("infracraftbench-assets", final)
