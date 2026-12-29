# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Wren data loader client, embedded in trainer processes.

`open_loader(job, rank, world_size)` returns a loader that streams packed
samples from the Wren workers of the deployment named by $WREN_ENDPOINTS.
"""
from wrenloader.loader import STATE_FORMAT, Loader, open_loader

__all__ = ["Loader", "STATE_FORMAT", "open_loader"]
__version__ = "1.4.0"
