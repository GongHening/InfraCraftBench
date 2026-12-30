"""Select grading inputs for one task. Invoked by grade.sh and stage.sh."""
import json
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[3]
IGNORED = {"runs", "local-data", "__pycache__", ".idd-build", ".git", ".venv", ".pytest_cache",
           ".ruff_cache", ".mypy_cache"}


def external_inputs(profile):
    """A task can request infrastructure, never files from another task."""
    names = profile.get("inputs", [])
    if not isinstance(names, list) or any(not isinstance(name, str) or not name for name in names):
        raise ValueError("profile inputs must be a list of checkout-relative paths")
    for name in names:
        path = Path(name)
        if (path.is_absolute() or ".." in path.parts or not path.parts
                or path.parts[0] == "tasks" or "\n" in name or "," in name):
            raise ValueError(f"invalid external grading input {name!r}")
        yield path


def sources(task):
    home = Path("tasks") / task.lower()
    roots = [home, Path("LICENSE"), Path("src/infracraftbench"),
             Path("images/catalog.toml"), Path("assets/catalog.toml")]
    profile = json.loads((ROOT / home / "tests/profile.json").read_bytes())
    for path in external_inputs(profile):
        if not any(path.is_relative_to(parent) for parent in roots):
            roots.append(path)
    for path in roots:
        if (ROOT / path).resolve() != ROOT / path:
            raise ValueError(f"invalid grading input {path}")
        yield path


def files(root):
    for path in (root.rglob("*") if root.is_dir() else [root]):
        relative = path.relative_to(ROOT)
        if any(part.startswith(".cb-grader.") or part in IGNORED
               or part.endswith((".env", ".pem", ".key", ".pyc", ".pyo", ".test")) for part in relative.parts):
            continue
        if path.resolve() != path:
            raise ValueError(f"invalid grading input {path}")
        if path.is_file() or path.is_dir():
            yield relative


if __name__ == "__main__":
    for source in sources(sys.argv[1]):
        if "--files" in sys.argv:
            for item in files(ROOT / source):
                sys.stdout.buffer.write(bytes(item) + b"\0")
        else:
            print(source)
