"""An optional private, host-local cache of full reference attestations."""
import json
import os
from pathlib import Path
import re
import stat
import subprocess
from tempfile import NamedTemporaryFile

from .resources import engine_run
from ..scoring import qualification, replay


def bind_runtime(task, engine, runtime, images, env):
    """Disable reuse if we cannot identify all images or a kit is a mutable directory."""
    env.pop("ICB_REFERENCE_RUNTIME", None)
    if not env.get("CB_REFERENCE_CACHE") or task not in qualification.PREREQUISITES:
        return
    if (set(images) != set(runtime["assets"]) or any(isinstance(value, Path) for value in images.values())
            or any(env.get(k) for spec in runtime["assets"].values() for k in spec)
            or any(env.get(k) for k in ("CB_BUILD_IMAGE", "CB_NODE_IMAGE", "CB_F1_D4_PYTHON",
                                         "CB_F1_D3_VOLUME_ROOT", "CB_F1_D4_CIDR", "CB_F2_REPLAY_CASES"))):
        return
    names = [env.get("CB_GRADER_IMAGE"), *[a for aliases in runtime["tags"].values() for a in aliases],
             *(env[k] for k in runtime["image_environment"]), *images.values()]
    if not all(names):
        return
    try:
        ids = engine_run(engine, ["image", "inspect", "--format", "{{.Id}}", *names],
                         stdout=subprocess.PIPE).stdout.splitlines()
    except (OSError, subprocess.SubprocessError):
        return
    if len(ids) == len(names) and all(re.fullmatch("sha256:[a-f0-9]{64}", i) for i in ids):
        env["ICB_REFERENCE_RUNTIME"] = qualification.digest(json.dumps(ids).encode())


def location(task, receipt):
    if task not in qualification.PREREQUISITES or "reference_runtime_sha256" not in receipt:
        return None
    if not os.environ.get("CB_REFERENCE_CACHE"):
        return None
    path = Path(os.environ["CB_REFERENCE_CACHE"])
    try:
        info = path.stat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or path.resolve() != path):
            return None
        return path / (task + ".json")
    except (OSError, RuntimeError):
        return None


def load(path, receipt, profile, policy):
    if path is None:
        return None
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("unsafe reference qualification file")
        raw = path.read_bytes()
        plan = replay.qualified_profile(raw, receipt, profile, policy)
        return raw, plan
    except FileNotFoundError:
        return None
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError) as exc:
        receipt["warnings"].append(f"ignoring reference qualification: {exc}")
        return None


def invalidate(path, receipt):
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        receipt["warnings"].append(f"could not remove stale reference qualification: {exc}")


def save(path, folder, receipt, profile, policy):
    if path is None:
        return
    try:
        raw = qualification.pack(folder)
        replay.qualified_profile(raw, receipt, profile, policy, previous=False)
        stream = NamedTemporaryFile(dir=path.parent, delete=False)
        try:
            with stream:
                stream.write(raw)
            os.replace(stream.name, path)
        finally:
            Path(stream.name).unlink(missing_ok=True)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError) as exc:
        receipt["warnings"].append(f"could not save reference qualification: {exc}")
