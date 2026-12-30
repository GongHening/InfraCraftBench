"""Build an agent image using only its public context and the current image catalogs."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from infracraftbench.runner.resources import docker_command, read_toml


def build_args(recipe: str, repository: str, inputs: dict) -> list[str]:
    """Standalone Dockerfile defaults remain usable with plain docker build."""
    args = []
    for arg in re.findall(r"^ARG (ICB_[A-Z0-9_]+)=", recipe, re.M):
        key = arg[4:].lower().replace("_", "-")
        args.extend(["--build-arg", f"{arg}={repository}:{inputs[key]['tag']}"])
    return args


def main():
    parser = argparse.ArgumentParser(prog="icb build environment", description=__doc__)
    parser.add_argument("task", type=str.lower)
    parser.add_argument("tag", nargs="?")
    args = parser.parse_args()
    context = ROOT / "tasks" / args.task / "environment"
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", args.task) or not (context / "Dockerfile").is_file():
        parser.error(f"unknown task {args.task!r}")
    catalog = read_toml(ROOT / "images/catalog.toml")
    registry = catalog["registry"]
    inputs = {**catalog["images"], **read_toml(ROOT / "assets/catalog.toml")["assets"]}
    repository = os.environ.get("CB_IMAGE_REPOSITORY") or registry["repository"]
    options = build_args((context / "Dockerfile").read_text(), repository, inputs)
    tag = args.tag or f"infracraftbench-agent:{args.task}"
    command = [*docker_command(), "build", "--platform", registry["platform"], "--tag", tag, *options, str(context)]
    os.execvp(command[0], command)


if __name__ == "__main__":
    main()
