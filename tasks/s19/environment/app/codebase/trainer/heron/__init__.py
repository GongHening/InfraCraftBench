# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Heron pipeline-parallel stage runtime.

One process per pipeline stage. The node agent (codebase/controller) launches it
with the HERON_* environment documented in config.py; the immutable model,
sampler, numerics and checkpoint codec come from heron_workload.
"""

__version__ = "1.7.3"
