"""The CPU sets of a grading run of F3-D3 where the caller does not name them.

    host_cpus.py cases        for CB_F3_D3_CASE_CPUSETS: three pools, for example 0-5;6-11;12-17
    host_cpus.py setup        for CB_F3_D3_CPUSET: the first of these pools, for example 0-5
    host_cpus.py evaluator    for CB_F3_D3_EVALUATOR_CPUSET: two CPUs, for example 18,19

The adapter (run, next to this file) calls this program for each of the three variables that is empty.

A run uses 20 physical cores and one hardware thread of each. Three cases run at the same time, each in
a pool of six cores: the driver gives the first two CPUs of a pool to the controller and one of the other
four to each worker. The build and the deployment and loader probes run before the cases and use the
first pool. The native grader and the driver run on two further cores, away from the roles.

The rule. The CPUs this process may use are grouped into physical cores by the kernel's list of the
hardware threads that share a core. From each core its lowest usable CPU is taken, and the cores are
ordered by that CPU. The first 18 cores are the three pools, six consecutive cores each, and the next two
cores are the evaluator's.

Where CPUs 0-19 are the first hardware threads of 20 cores, the result is 0-5;6-11;12-17 for the cases,
0-5 for the set-up and 18,19 for the evaluator.

The choice is refused where the process may use fewer than 20 cores. The variables then have to name
the CPU sets; the driver checks what they name (case_cpu_pools in python/multinode/multinode_driver.py).
"""
import os
from pathlib import Path
import sys

POOLS = 3
POOL_CORES = 6
EVALUATOR_CORES = 2


def core_cpus():
    """The lowest usable CPU of each physical core, in ascending order."""
    cores, chosen = set(), []
    for cpu in sorted(os.sched_getaffinity(0)):
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        # Without the kernel's list a CPU counts as a core of its own.
        core = siblings.read_text().strip() if siblings.is_file() else str(cpu)
        if core not in cores:
            cores.add(core)
            chosen.append(cpu)
    return chosen


def cpu_list(cpus):
    """The CPUs in the syntax of taskset -c: ascending, three or more consecutive numbers as FIRST-LAST."""
    runs = []
    for cpu in sorted(cpus):
        if runs and cpu == runs[-1][-1] + 1:
            runs[-1].append(cpu)
        else:
            runs.append([cpu])
    return ",".join(f"{run[0]}-{run[-1]}" if len(run) > 2 else ",".join(map(str, run)) for run in runs)


def choose(purpose):
    """The CPU set for `purpose` by the rule above; RuntimeError where the choice is refused."""
    cpus = core_cpus()
    pooled = POOLS * POOL_CORES
    if len(cpus) < pooled + EVALUATOR_CORES:
        raise RuntimeError(
            f"F3-D3 grades on {pooled + EVALUATOR_CORES} physical cores, and this process may use {len(cpus)}; "
            "name the CPU sets in CB_F3_D3_CASE_CPUSETS, CB_F3_D3_CPUSET and CB_F3_D3_EVALUATOR_CPUSET")
    pools = [cpus[first:first + POOL_CORES] for first in range(0, pooled, POOL_CORES)]
    if purpose == "cases":
        return ";".join(cpu_list(pool) for pool in pools)
    if purpose == "setup":
        return cpu_list(pools[0])
    return cpu_list(cpus[pooled:pooled + EVALUATOR_CORES])


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("cases", "setup", "evaluator"):
        sys.stderr.write("usage: host_cpus.py cases|setup|evaluator\n")
        sys.exit(2)
    try:
        print(choose(sys.argv[1]))
    except RuntimeError as problem:
        sys.stderr.write(f"{problem}\n")
        sys.exit(2)
