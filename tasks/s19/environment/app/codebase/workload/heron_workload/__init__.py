# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable Heron workload library.

The evaluator mounts its own copy at /opt/heron/workload; stage processes must
import this package from there. Nothing here implements scheduling, transport,
checkpoint publication or recovery: those belong to the Heron platform.
"""

VERSION = "heron-workload-v2"
STAGES = 4
GLOBAL_BATCH = 32
