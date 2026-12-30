"""InfraCraftBench commands for a source checkout.

    icb list                     List tasks and verification profiles
    icb build grader             Build the single shared grading environment
    icb build environment ID     Build one public agent environment
    icb assets --list            Inspect available asset packages
    icb grade --task ID ...      Grade a submission or the reference
    icb summarize DIR ...        Aggregate completed runs

Use icb COMMAND --help for details.
"""
from __future__ import annotations

import os
from pathlib import Path
import sys

from .paths import checkout_root


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("--help", "-h"):
        print(__doc__)
        return 0
    command = args.pop(0)
    try:
        root = checkout_root()
    except FileNotFoundError as exc:
        print(f"icb: {exc}", file=sys.stderr)
        return 2
    # An installed console script may live outside this checkout. Run its
    # commands with the checkout's modules and ranking weights in that case.
    if Path(__file__).resolve() != root / "src/infracraftbench/cli.py":
        os.execv(sys.executable, [sys.executable, "-B", str(root / "icb"), command, *args])
    scripts = {
        "grade": root / "src/infracraftbench/runner/grade.sh",
        "build": root / "images/build.sh",
        "assets": root / "assets/prepare.py",
    }
    if command in scripts:
        script = str(scripts[command])
        os.execv(script, [script, *args])
    if command == "summarize":
        from .reporting.summary import main as summarize

        return summarize(args)
    if command == "list":
        if args in (["--help"], ["-h"]):
            print("usage: icb list")
            return 0
        if args:
            print("usage: icb list", file=sys.stderr)
            return 2
        from .runner.resources import read_toml

        for manifest in sorted((root / "tasks").glob("*/task.toml")):
            spec = read_toml(manifest)
            print(spec["metadata"]["id"], spec["verifier"]["profile"], spec["metadata"]["title"], sep="\t")
        return 0
    print(f"icb: unknown command {command!r}. See icb --help.", file=sys.stderr)
    return 2
