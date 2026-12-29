"""Command routing; domain modules own their command options and implementation."""
from __future__ import annotations

import argparse
import importlib
import sys


COMMANDS = {
    "runtime": ("cbtools.runtime.prepare", "Assemble native tools, trace assets and grading runtime images"),
}


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] in COMMANDS:
        module, _ = COMMANDS[args[0]]
        return importlib.import_module(module).main(args[1:])
    parser = argparse.ArgumentParser(
        prog="python -m cbtools",
        description="InfraCraftBench grading tools.",
        epilog="Use python -m cbtools COMMAND --help for command options.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name, (_, description) in COMMANDS.items():
        commands.add_parser(name, help=description)
    parser.parse_args(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
