"""Print the CPUs of one role of an S2 grading run, chosen among the CPUs this process may use.

    cpu_layout.py ROLE        prints a comma-separated list of CPU numbers

A run uses 20 physical cores. The CPUs this process may use are grouped into physical cores with the
kernel's list of the hardware threads that share a core, and the cores are ordered by their lowest
CPU number. Below, "core N" is the N-th core in that order, counted from 0; its "first" CPU is its
lowest usable CPU and its "second" CPU the next one.

    sut        first CPU of cores 0-11: the six participant nodes, two CPUs each
    facility   seven CPUs: the first CPU of cores 12-16, one per device daemon; the first CPU of
               core 18, to which no daemon is pinned; and the second CPU of core 17, which runs the
               daemons' startup verification and the probes of the node and SDK images
    client     first CPU of cores 17 and 19: the Python and the TypeScript load clients
    capture    first CPU of core 18: the HTTP capture process
    fault      second CPU of core 17: the fault observers
    driver     second CPU of core 18: the acquisition driver
    evaluator  both CPUs of cores 18 and 19: the offline build, the SDK checks and the native grader,
               none of which runs while an acquisition does
    merge      first CPU of core 18: merging and sealing the evidence

Cores 17, 18 and 19 therefore need two hardware threads each. Where CPUs 0-19 are the first threads
of 20 cores and CPUs 20-39 their second threads in the same order, the roles get, in the order above,
0-11; 12-16,18,37; 17,19; 18; 37; 38; 18,19,38,39; 18.
"""
import os
from pathlib import Path
import sys


def physical_cores():
    """The usable CPUs grouped by physical core; cores in the order of their lowest usable CPU."""
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        # Without the kernel's list a CPU counts as a core of its own.
        core = siblings.read_text().strip() if siblings.is_file() else str(cpu)
        cores.setdefault(core, []).append(cpu)
    return list(cores.values())


def layout():
    cores = physical_cores()
    if len(cores) < 20 or any(len(core) < 2 for core in cores[17:20]):
        sys.stderr.write("S2 needs 20 physical cores among the CPUs of the grading process, and two hardware "
                         f"threads on the last three of them; found {len(cores)} cores: {cores}\n")
        sys.exit(2)
    first = [core[0] for core in cores[:20]]
    second = {index: cores[index][1] for index in (17, 18, 19)}
    return {
        "sut": first[0:12],
        "facility": first[12:17] + [first[18], second[17]],
        "client": [first[17], first[19]],
        "capture": [first[18]],
        "fault": [second[17]],
        "driver": [second[18]],
        "evaluator": [first[18], first[19], second[18], second[19]],
        "merge": [first[18]],
    }


if __name__ == "__main__":
    roles = layout()
    if len(sys.argv) != 2 or sys.argv[1] not in roles:
        sys.stderr.write("usage: cpu_layout.py " + "|".join(roles) + "\n")
        sys.exit(2)
    print(",".join(str(cpu) for cpu in roles[sys.argv[1]]))
