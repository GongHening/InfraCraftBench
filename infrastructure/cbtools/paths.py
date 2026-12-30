"""Locate Python code and task sources independently of package nesting or installation."""
from __future__ import annotations

import os
from pathlib import Path

PACKAGE_ROOT = Path(__file__).resolve().parent     # <checkout>/infrastructure/cbtools
IMPORT_ROOT = PACKAGE_ROOT.parent                  # <checkout>/infrastructure, the directory to put on PYTHONPATH


def repository_root(start: Path | None = None) -> Path:
    """Find a checkout, or use CB_REPO_ROOT when the task sources are staged somewhere else.

    A checkout is a directory with infrastructure/cbtools and tasks/. Falling back to cwd lets --help work
    without one; a command reports missing inputs when it actually needs them.
    """
    if override := os.environ.get("CB_REPO_ROOT"):
        return Path(override).expanduser().resolve()
    for anchor in (start or PACKAGE_ROOT, Path.cwd()):
        anchor = anchor.resolve()
        for candidate in (anchor, *anchor.parents):
            if (candidate / "infrastructure/cbtools").is_dir() and (candidate / "tasks").is_dir():
                return candidate
    return Path.cwd().resolve()
