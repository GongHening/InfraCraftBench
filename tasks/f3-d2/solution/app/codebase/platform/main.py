# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Runner entrypoint; the implementation is the trainplat package next to this directory."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def main() -> int:
    from trainplat.runner import main as run
    return run()


if __name__ == "__main__":
    sys.exit(main())
