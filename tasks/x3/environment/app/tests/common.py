# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Shared paths for the public component tests."""
from pathlib import Path
import sys

BASE = Path(__file__).resolve().parents[1]
WORKLOAD = BASE / "codebase" / "workload"
TOOLS = BASE / "codebase" / "tools"
SERVICES = BASE / "codebase" / "services"
VECTORS = BASE / "task" / "workload"
for path in (WORKLOAD, TOOLS):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))


def have_torch() -> bool:
    try:
        import torch  # noqa: F401
        import safetensors  # noqa: F401
    except ImportError:
        return False
    return True
