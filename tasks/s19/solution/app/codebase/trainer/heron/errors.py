# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The failure of a stage process that has its cause in another one.

Nothing here imports torch: the entry point needs the names before the runtime
is configured.
"""
from __future__ import annotations

# Exit status that tells the controller to look for the cause elsewhere
# (ExitPeerLost in controller/internal/agentapi/types.go).
PEER_LOST = 75


class PeerLost(RuntimeError):
    """A transfer or collective failed because another stage went away."""
