"""Locate the working checkout used for tasks, images and scoring."""
from pathlib import Path


def read_toml(path: Path) -> dict:
    try:
        import tomllib
    except ModuleNotFoundError:  # Ubuntu 22.04 ships Python 3.10
        import tomli as tomllib

    with path.open("rb") as stream:
        return tomllib.load(stream)


def checkout_root() -> Path:
    source = Path(__file__).resolve().parents[2]
    # Editable installs and the private grading copy resolve directly.
    # A regular installation can also run from inside a checkout.
    for root in (source, Path.cwd(), *Path.cwd().parents):
        if (root / "tasks").is_dir() and (root / "src/infracraftbench").is_dir():
            return root
    raise FileNotFoundError("Run icb in an InfraCraftBench checkout or install it with pip install -e .")


def task_order(task: str):
    return task[0], task[1:].zfill(3)


def available_tasks():
    """Discover task directories without loading any other task's configuration."""
    return tuple(sorted((p.parent.name.upper() for p in (checkout_root() / "tasks").glob("*/task.toml")),
                        key=task_order))
