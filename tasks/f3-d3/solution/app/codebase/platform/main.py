# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The runner of a node: the controller, or the agent of a worker. The implementation is the trainplat package
next to this directory."""
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def main() -> int:
    from trainplat import agent, controller
    return controller.main() if os.environ["IDD_NODE_ROLE"] == "controller" else agent.main()


if __name__ == "__main__":
    sys.exit(main())
