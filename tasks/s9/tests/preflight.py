"""Check what this host must offer before any submission is touched. The last output line names what is missing."""
import argparse
from pathlib import Path
import shutil
import subprocess
import sys

parser = argparse.ArgumentParser()
parser.add_argument("--grader", type=Path, required=True)
parser.add_argument("--out", type=Path, required=True)
args = parser.parse_args()
sys.path.insert(0, str(args.grader))
import roles

try:
    # Cache volumes are mounted, and power loss is emulated, outside the containers.
    if subprocess.run(["sudo", "-n", "true"], stdin=subprocess.DEVNULL, capture_output=True).returncode:
        raise RuntimeError("sudo without a password is required")
    if not Path("/dev/fuse").exists():
        raise RuntimeError("/dev/fuse is required")
    available = next(int(line.split()[1]) for line in Path("/proc/meminfo").read_text().splitlines()
                     if line.startswith("MemAvailable:")) // 1024**2
    free = shutil.disk_usage(args.out).free // 1024**3
    if available < 30 or free < 10:
        raise RuntimeError(f"30 GiB of memory and 10 GiB of disk are required, {available} and {free} are free")
    roles.split_cpus()
    roles.free_subnets()
except Exception as exc:  # noqa: BLE001 - every reason belongs in the refusal
    sys.exit(f"S9 cannot be graded here: {exc}")
