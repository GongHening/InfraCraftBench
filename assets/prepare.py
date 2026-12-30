#!/usr/bin/env python3
"""List or unpack task assets into a reusable directory. No task is run."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "src"))
from infracraftbench.runner.resources import (
    available, docker_command, engine_run, local_recipe, prepare_local_asset, read_toml, unpack,
)


def main():
    catalog = read_toml(ROOT / "assets/catalog.toml")
    packages = {**catalog["assets"], **catalog["archives"]}
    parser = argparse.ArgumentParser(prog="icb assets", description=__doc__)
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument("--task", type=str.lower, help="all packages used by a task")
    scope.add_argument("--name", choices=sorted(packages), help="one package")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--out", type=Path, help="cache directory for CB_ASSET_DIR")
    action.add_argument("--list", action="store_true", help="print names and source tags")
    args = parser.parse_args()
    if args.task:
        manifest = ROOT / "tasks" / args.task / "task.toml"
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", args.task) or not manifest.is_file():
            parser.error(f"unknown task {args.task!r}")
        spec = read_toml(manifest)["runtime"]
        names = [*spec.get("assets", []), *spec.get("archives", [])]
    elif args.name:
        names = [args.name]
    elif args.list:
        names = sorted(packages)
    else:
        parser.error("choose --task ID or --name NAME to download packages")
    registry = read_toml(ROOT / "images/catalog.toml")["registry"]
    repository = os.environ.get("CB_IMAGE_REPOSITORY") or registry["repository"]
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
    for name in names:
        item = packages[name]
        ref = item.get("local_image") or f"{repository}:{item['tag']}"
        if args.list:
            print(name, ref, sep="\t")
            continue
        target = args.out.resolve() / name
        if target.is_dir():
            print(f"Reusing {target}")
            continue
        engine = docker_command()
        if "local_image" in item:
            prepare_local_asset(engine, local_recipe(ROOT, item), registry["platform"])
        elif not available(engine, ref):
            engine_run(engine, ["pull", "--platform", registry["platform"], ref])
        with tempfile.TemporaryDirectory(prefix=".icb-", dir=target.parent) as temp:
            folder = Path(temp) / name
            unpack(engine, ref, folder)
            folder.rename(target)
        print(target)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        sys.exit(f"assets: {exc}")
