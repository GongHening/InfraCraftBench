"""Exercise runtime image selection without Docker or registry access."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from infracraftbench.paths import checkout_root
from infracraftbench.runner.resources import prepare_images, published_image, runtime_for


ROOT = checkout_root()


class RuntimeImages(unittest.TestCase):
    def resolve(self, runtime, env, local=(), **options):
        calls = []
        with patch.dict(prepare_images.__globals__, available=lambda _, ref: ref in local,
                        engine_run=lambda _, argv: calls.append(argv)):
            assets = prepare_images(["docker"], runtime, env, **options)
        return calls, assets

    def test_empty_cache_uses_tags_for_every_task(self):
        for path in sorted((ROOT / "tasks").glob("*/task.toml")):
            with self.subTest(task=path.parent.name):
                runtime = runtime_for(ROOT, path.parent.name)
                env = {"CB_IMAGE_REPOSITORY": "mirror/bench"}
                calls, _ = self.resolve(runtime, env, pull_only=True)
                tags = set(runtime.get("image_environment", {}).values())
                for section in ("tags", "assets", "archives"):
                    tags.update(runtime.get(section, {}))
                local = runtime["local_assets"]
                self.assertEqual({args[-1] for args in calls if args[0] == "pull"},
                                 {"mirror/bench:" + tag for tag in tags - local.keys()})
                self.assertEqual([args for args in calls if args[0] != "pull"], [
                    ["build", "--platform", runtime["platform"], "--file", str(file), "--tag", ref, str(context)]
                    for ref, file, context in local.values()
                ])

    def test_local_alias_archive_and_overrides_need_no_registry(self):
        runtime = dict(repository="registry/bench", platform="linux/amd64",
                       tags={"toolchain": ["builder:dev"]},
                       archives={"base": {"tag": "base:local"}},
                       assets={"kit": {"CB_KIT": "."}},
                       image_environment={"CB_NODE_IMAGE": "node"})
        env = {"CB_NODE_IMAGE": "my-node", "CB_KIT": "/local"}
        self.assertEqual(self.resolve(runtime, env, {"builder:dev", "base:local", "my-node"}), ([], {}))
        self.assertEqual(env["CB_NODE_IMAGE"], "my-node")

    def test_tag_only_missing_aliases(self):
        runtime = dict(repository="repo", platform="linux/amd64", tags={"base": ["a", "b"]})
        calls, _ = self.resolve(runtime, {}, {"a", "repo:base"})
        self.assertEqual(calls, [["image", "tag", "repo:base", "b"]])

    def test_direct_adapter_defaults_follow_the_configured_registry(self):
        with patch.dict("os.environ", CB_IMAGE_REPOSITORY="mirror/bench"):
            for task, key in (("S12", "CB_S12_IMAGE"), ("S14", "CB_S14_TOOLCHAIN")):
                expected = runtime_for(ROOT, task)["image_environment"][key]
                self.assertEqual(published_image(ROOT, task, key), f"mirror/bench:{expected}")

    def test_prepared_packages_need_no_pull(self):
        runtime = runtime_for(ROOT, "F1-D2")
        with tempfile.TemporaryDirectory() as cache:
            packages = [Path(cache) / name for name in runtime["packages"].values()]
            for package in packages:
                package.mkdir()
            aliases = {alias for names in runtime["tags"].values() for alias in names}
            calls, sources = self.resolve(runtime, {"CB_ASSET_DIR": cache}, aliases)
            self.assertEqual(calls, [])
            self.assertEqual(list(sources.values()), packages)
