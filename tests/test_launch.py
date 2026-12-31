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

    def test_qualification_requires_resolved_grader_node_build_and_asset_images(self):
        from infracraftbench.runner import reference_cache
        for task in ("F1-D2", "F1-D3", "F1-D4", "F2-D4"):
            with self.subTest(task=task):
                env = {"CB_GRADER_IMAGE": "sha256:" + "a"*64, "CB_REFERENCE_CACHE": "/private"}
                spec = runtime_for(ROOT, task)
                _, images = self.resolve(spec, env)
                with patch.object(reference_cache, "engine_run") as inspect:
                    names = [env["CB_GRADER_IMAGE"], *(a for group in spec["tags"].values() for a in group),
                             *(env[key] for key in spec["image_environment"]), *images.values()]
                    ids = ["sha256:" + "b"*64] * len(names)
                    inspect.return_value.stdout = "\n".join(ids)
                    reference_cache.bind_runtime(task, ["docker"], spec, images, env)
                    self.assertEqual(inspect.call_args.args[1][4:], names)
                    first = env["ICB_REFERENCE_RUNTIME"]
                    ids[-1] = "sha256:" + "f"*64
                    inspect.return_value.stdout = "\n".join(ids)
                    reference_cache.bind_runtime(task, ["docker"], spec, images, env)
                    self.assertNotEqual(first, env["ICB_REFERENCE_RUNTIME"])
                    images[next(iter(images))] = Path("/local/kit")
                    reference_cache.bind_runtime(task, ["docker"], spec, images, env)
                    self.assertNotIn("ICB_REFERENCE_RUNTIME", env)
