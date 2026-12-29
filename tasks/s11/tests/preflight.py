"""Host requirements of S11 that only a container on the Docker host can observe. Exit 3 names what is missing."""
import os
from pathlib import Path
import sys

PHYSICAL_CORES = 20
X86_64_V3 = {"abm", "avx", "avx2", "bmi1", "bmi2", "f16c", "fma", "movbe"}


def physical_cores():
    """One available CPU of every physical core, as {(package, core): cpu}."""
    cpu_by_core = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        sysfs = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        package = int((sysfs / "physical_package_id").read_text())
        core = int((sysfs / "core_id").read_text())
        cpu_by_core.setdefault((package, core), cpu)
    return cpu_by_core


def problems(cores, cpuinfo, cgroup_v2):
    found = []
    if cores < PHYSICAL_CORES:
        found.append(f"{PHYSICAL_CORES} distinct physical CPU cores are required, {cores} are available")
    flags = next((set(line.partition(":")[2].split()) for line in cpuinfo.splitlines() if line.startswith("flags")), set())
    if X86_64_V3 - flags:
        found.append("the CPU lacks x86-64-v3 features: " + " ".join(sorted(X86_64_V3 - flags)))
    if not cgroup_v2:
        found.append("Docker does not use cgroup v2")
    return found


def main():
    found = problems(len(physical_cores()), Path("/proc/cpuinfo").read_text(),
                     Path("/sys/fs/cgroup/cgroup.controllers").is_file())
    for module in ("jsonschema", "yaml"):
        try:
            __import__(module)
        except ImportError:
            found.append("the build image has no Python module " + module)
    if found:
        print("; ".join(found))
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
