# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Osprey training runtime.

The immutable workload (``/opt/osprey/workload/train.py``) imports this package,
calls :func:`init` and drives an :class:`Engine`. Release 0.9 ships the
replicated engine: every rank holds the full AdamW state and rank 0 writes the
whole checkpoint through the node-local ``ckptd`` writer.
"""
from .context import Context, init
from .engine import ReplicatedEngine as Engine

__all__ = ["Context", "Engine", "init"]
__version__ = "0.9.4"
