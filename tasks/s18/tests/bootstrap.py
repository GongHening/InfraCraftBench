#!/usr/bin/env python3
"""Run the S18 container evaluation topology."""
import argparse
import os
from pathlib import Path
import shlex
import subprocess
import sys


def refuse(reason):
    """Exit 3: this host cannot grade the task. Nothing of the submission has been touched."""
    print("S18 cannot be graded on this host: " + reason, flush=True)
    sys.exit(3)


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--repo", type=Path, required=True)
parser.add_argument("--out", type=Path, required=True)
parser.add_argument("--submission", type=Path)
args = parser.parse_args()
args.repo = args.repo.resolve()
args.out = args.out.resolve()
driver = Path(__file__).resolve().with_name("driver.py")
command = [sys.executable, "-B", str(driver), "--repo", str(args.repo), "--out", str(args.out)]
if args.submission:
    command.extend(("--submission", str(args.submission.resolve())))
if os.geteuid():
    # The observer opens /proc/<pid>/root and binds audit sockets across container UIDs.
    engine = shlex.split(os.environ.get("CB_DOCKER", "docker"))
    if engine and Path(engine[0]).name == "sudo":
        if len(engine) < 3 or engine[1] != "-n":
            refuse("Docker may be invoked through sudo -n only")
        engine = engine[2:]
    if not engine or Path(engine[0]).name != "docker":
        refuse("CB_DOCKER must select Docker")
    try:
        allowed = subprocess.run(["sudo", "-n", "true"], capture_output=True).returncode == 0
    except OSError:
        allowed = False
    if not allowed:
        refuse("the grading program needs root and sudo -n is not permitted")
    command = ["sudo", "-n", "env", "CB_DOCKER=" + shlex.join(engine),
               "DOCKER_HOST=" + os.environ.get("DOCKER_HOST", "unix:///var/run/docker.sock"),
               "CB_SINGLE_HOST_RUN=" + os.environ.get("CB_SINGLE_HOST_RUN", "s18-development"),
               "CB_S18_IMAGE=" + os.environ.get("CB_S18_IMAGE", "infracraftbench-s18-runtime:single-host-v1"),
               "CB_S18_BOOTSTRAP_CASES=" + os.environ.get("CB_S18_BOOTSTRAP_CASES", ""),
               *command]
os.execvp(command[0], command)
