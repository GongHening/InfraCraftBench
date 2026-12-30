"""Resolve task dependencies, reuse Docker images and extract asset packages."""
from __future__ import annotations

import os
from pathlib import Path
import shlex
import subprocess

from ..paths import read_toml


def runtime_for(root: Path, task: str) -> dict:
    """Expand only the logical names selected in tasks/<id>/task.toml."""
    spec = read_toml(root / "tasks" / task.lower() / "task.toml")["runtime"]
    catalog = read_toml(root / "images/catalog.toml")
    packages = read_toml(root / "assets/catalog.toml")
    images = catalog["images"]
    aliases = [images[name] for name in spec.get("images", ())]
    assets = [packages["assets"][name] for name in spec.get("assets", ())]
    archives = [packages["archives"][name] for name in spec.get("archives", ())]
    return {
        **catalog["registry"],
        "tags": {item["tag"]: item["aliases"] for item in aliases},
        "image_environment": {var: images[name]["tag"] for var, name in spec.get("bindings", {}).items()},
        "assets": {item["tag"]: item["paths"] for item in assets},
        "local_assets": {item["tag"]: local_recipe(root, item) for item in assets if "local_image" in item},
        "archives": {item["tag"]: {"tag": item["image"], "file": item["file"]} for item in archives},
        "environment": spec.get("env", {}),
        "missing_links": spec.get("missing_links", {}),
        "packages": {packages[group][name]["tag"]: name
                     for group in ("assets", "archives") for name in spec.get(group, ())},
    }


def published_image(root: Path, task: str, binding: str) -> str:
    """Select the same default for an adapter invoked directly, outside the launcher."""
    runtime = runtime_for(root, task)
    repository = os.environ.get("CB_IMAGE_REPOSITORY") or runtime["repository"]
    return f"{repository}:{runtime['image_environment'][binding]}"


def docker_command():
    parts = shlex.split(os.environ.get("CB_DOCKER", "docker"))
    if not parts:
        raise ValueError("CB_DOCKER is empty")
    return parts


def descendants(pid):
    """The process IDs below a process, nearest first."""
    children = {}
    for entry in os.scandir("/proc"):
        if entry.name.isdigit():
            try:
                with open(os.path.join(entry.path, "stat")) as stream:
                    parent = int(stream.read().rsplit(")", 1)[1].split()[1])
            except (OSError, IndexError, ValueError):
                continue
            children.setdefault(parent, []).append(int(entry.name))
    found, queue = [], [pid]
    while queue:
        for child in children.get(queue.pop(0), []):
            found.append(child)
            queue.append(child)
    return found


def end_client(engine, process):
    """End an engine client that is still running, also one that sudo started as root."""
    if process.poll() is not None:
        return
    below = descendants(process.pid)
    try:
        process.terminate()
    except (ProcessLookupError, PermissionError):
        pass
    # A client behind sudo belongs to root and takes no signal from this account, and sudo does not pass
    # on a signal that comes from its own process group. The client itself is signalled through sudo.
    if Path(engine[0]).name == "sudo" and below:
        prefix = [engine[0]]
        for word in engine[1:]:
            if not word.startswith("-"):
                break
            prefix.append(word)
        subprocess.run([*prefix, "kill", "-TERM", *map(str, below)], check=False,
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def engine_run(engine, arguments, *, stdout=None, stderr=None, check=True):
    """Run one engine command to its end. If the launcher is interrupted meanwhile, the client is ended first."""
    command = [*engine, *arguments]
    with subprocess.Popen(command, stdout=stdout, stderr=stderr, text=True) as process:
        try:
            output, errors = process.communicate()
        except BaseException:
            end_client(engine, process)
            raise
    if check and process.returncode:
        raise subprocess.CalledProcessError(process.returncode, command, output, errors)
    return subprocess.CompletedProcess(command, process.returncode, output, errors)


def available(engine, reference):
    return engine_run(engine, ["image", "inspect", reference], stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL, check=False).returncode == 0


def local_recipe(root, item):
    context = root / item["context"]
    return item["local_image"], context / item["dockerfile"], context


def prepare_local_asset(engine, recipe, platform):
    """Build a source-only package once, independently of the grader image."""
    image, dockerfile, context = recipe
    if not available(engine, image):
        engine_run(engine, ["build", "--platform", platform, "--file", str(dockerfile),
                            "--tag", image, str(context)])
    return image


def prepare_images(engine, runtime, env, *, pull_only=False):
    """Prefer local development tags. Registry tags are defaults for an empty cache."""
    repository = env.get("CB_IMAGE_REPOSITORY") or runtime["repository"]
    images = {}

    def fetch(tag, override=None):
        ref = override or f"{repository}:{tag}"
        if not available(engine, ref):
            engine_run(engine, ["pull", "--platform", runtime["platform"], ref])
        return ref

    def package(tag):
        # A prepared asset directory is an optional alternative to the Docker cache.
        cache = env.get("CB_ASSET_DIR")
        if cache:
            local = Path(cache) / runtime["packages"][tag]
            if local.is_dir():
                return local
        recipe = runtime.get("local_assets", {}).get(tag)
        if recipe:
            return prepare_local_asset(engine, recipe, runtime["platform"])
        return fetch(tag)

    for tag, aliases in runtime.get("tags", {}).items():
        for alias in aliases:
            if not available(engine, alias):
                ref = fetch(tag)
                if not pull_only:
                    engine_run(engine, ["image", "tag", ref, alias])
    for key, tag in runtime.get("image_environment", {}).items():
        env[key] = fetch(tag, env.get(key))
    for tag, archive in runtime.get("archives", {}).items():
        if not available(engine, archive["tag"]):
            images[tag] = package(tag)
    for tag, variables in runtime.get("assets", {}).items():
        if not all(key.startswith("CB_") and env.get(key) for key in variables):
            images[tag] = package(tag)
    return images


def unpack(engine, reference, target):
    target.mkdir()
    # The container only lends its files. It has a name, so that it can be removed even when the launcher
    # is interrupted before the engine has answered with its ID.
    container = f"cb-asset-import-{os.getpid()}-{target.name}"
    try:
        engine_run(engine, ["create", "--name", container, "--network", "none", "--label",
                            "org.infracraftbench.role=asset-import", reference, "/unused"],
                   stdout=subprocess.DEVNULL)
        with subprocess.Popen(
            [*engine, "cp", container + ":/infracraftbench-assets/.", "-"],
            stdout=subprocess.PIPE,
        ) as copy:
            try:
                subprocess.run(
                    ["tar", "--extract", "--file", "-", "--directory", str(target), "--no-same-owner"],
                    stdin=copy.stdout, check=True,
                )
            except BaseException:
                end_client(engine, copy)
                raise
            finally:
                copy.stdout.close()
            if copy.wait():
                raise ValueError(f"Docker could not export assets from {reference}")
    finally:
        engine_run(engine, ["container", "rm", "--force", container],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    archive = target / "assets.tar.gz"
    if archive.is_file():
        subprocess.run(
            ["tar", "--extract", "--gzip", "--file", str(archive), "--directory", str(target), "--no-same-owner"],
            check=True,
        )
        archive.unlink()


def runtime_environment(runtime, environ):
    """Apply task defaults, preserving an explicit grading timeout from the caller."""
    env = dict(environ)
    for key, value in runtime.get("environment", {}).items():
        if key != "CB_GRADE_TIMEOUT_S" or not env.get(key, "").strip():
            env[key] = value
    return env


def stage_assets(engine, runtime, images, env, stage):
    """Expand the selected packages for a grading run or a local diagnostic."""
    for name, reference in images.items():
        path = Path(stage).resolve() / name
        if isinstance(reference, Path):
            # Keep both legs of a paired run independent of the next invocation.
            # An unpacked kit may need to restore a missing symlink.
            subprocess.run(["cp", "-a", "--reflink=auto", "--", reference, path], check=True)
        else:
            unpack(engine, reference, path)
        archive = runtime["archives"].get(name)
        if archive:
            engine_run(engine, ["image", "load", "--input", str(path / archive["file"])])
        for key, relative in runtime["assets"].get(name, {}).items():
            if key.startswith("CB_") and env.get(key):
                continue
            location = path / relative
            if target := runtime.get("missing_links", {}).get(key):
                location.parent.mkdir(exist_ok=True)
                if not location.is_symlink() and not location.exists():
                    location.symlink_to(target)
            env[key] = str(location)
