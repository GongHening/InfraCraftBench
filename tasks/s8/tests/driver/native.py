"""Run native S8 behavior checks against a separate participant container."""
import os
from pathlib import Path
import runpy
import sys

GRADING = Path("/s8/grading")
sys.path.insert(0, str(GRADING))
import harness
import ltp

sys.path.insert(0, "/opt/cb-runner")
from cb_sandbox import Processes

UID = 23005
original_env = harness.child_environment
original_init = harness.Cluster.__init__


def child_environment(work, src):
    env = original_env(work, src)
    work.chmod(0o711)
    for path in (src, *src.rglob("*"), work / "home", work / "tmp"):
        os.chown(path, UID, UID, follow_symlinks=False)
    (work / "go-cache").mkdir(mode=0o700, exist_ok=True)
    os.chown(work / "go-cache", UID, UID)
    return env


def initialize(self, src, work, env, cluster_id):
    original_init(self, src, work, env, cluster_id)
    work.chmod(0o711)
    self.inventory_path.chmod(0o644)
    reports = work / "candidate-reports"
    reports.mkdir(mode=0o700)
    os.chown(reports, UID, UID)
    for process in self.inventory["processes"]:
        path = Path(process.get("data_dir", process.get("volume")))
        path.mkdir(mode=0o755, parents=True, exist_ok=True)
        for parent in path.parents:
            if parent == work:
                break
            parent.chmod(0o755)
        os.chown(path, UID, UID, follow_symlinks=False)


Processes(UID).install(harness, ltp)
harness.child_environment = child_environment
harness.Cluster.__init__ = initialize
sys.argv[0] = str(GRADING / "grader.py")
runpy.run_path(sys.argv[0], run_name="__main__")
